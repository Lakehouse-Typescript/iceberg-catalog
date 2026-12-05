// Workflow 18: a cross-language type contract test.
//
// A platform team ships ingestion SDKs in several languages and keeps one
// "contract" table that holds every Iceberg primitive at its limits: 64-bit
// extremes, 38-digit decimals, NaN and signed zeros, subnormal floats, the
// first and last representable dates, pre-epoch microsecond timestamps,
// fixed-width and empty binaries, and strings that break naive UTF-16 code
// (ZWJ emoji, right-to-left text, combining marks, NUL, U+10FFFF, and a
// 1 MiB payload). Rows written with the TypeScript client must come back
// byte-identical through a TypeScript scan, HTTP SQL in JSON and NDJSON,
// and an in-process SQL session. Typed parameters, UTF-8 sort order, and
// ANSI overflow behavior are checked along the way.
import assert from 'node:assert/strict';
import test from 'node:test';
import { encodeSqlValue } from '../../dist/catalog/sql/codec-encode.js';
import {
  collect,
  epochDay,
  isoDate,
  startLakehouse,
} from './lakehouse.mjs';

const longMin = -(2n ** 63n);
const longMax = 2n ** 63n - 1n;
const floatMax = 3.4028234663852886e38;
const floatMinSubnormal = Math.fround(1.401298464324817e-45);
const decimalMax = '9'.repeat(38);
const decimalMaxScaled = `9.${'9'.repeat(37)}`;
const decimalTiny = `0.${'0'.repeat(36)}1`;
const microsPerDay = 86_400_000_000n;
const bigString = 'x'.repeat(1 << 20);

const columns = [
  ['k', 'int', true],
  ['tag', 'string'],
  ['i', 'int'],
  ['l', 'long'],
  ['f', 'float'],
  ['d', 'double'],
  ['dec0', 'decimal(38,0)'],
  ['dec37', 'decimal(38,37)'],
  ['dt', 'date'],
  ['ts', 'timestamp'],
  ['tstz', 'timestamptz'],
  ['tm', 'time'],
  ['u', 'uuid'],
  ['b', 'binary'],
  ['fx', 'fixed[16]'],
  ['s', 'string'],
  ['bo', 'boolean'],
];

const contractSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: columns.map(([name, type, required = false], index) => ({
    id: index + 1,
    name,
    required,
    type,
  })),
};

const bytes = (...values) => new Uint8Array(values);
const iota = (length) => Uint8Array.from({ length }, (_, index) => index);

/** Edge rows in the TypeScript client's value representation. */
const contractRows = [
  {
    k: 1, tag: '🧊 edge', i: -2_147_483_648, l: longMin, f: -floatMax,
    d: -Number.MAX_VALUE, dec0: `-${decimalMax}`, dec37: `-${decimalMaxScaled}`,
    dt: epochDay('0001-01-01'), ts: -62_135_596_800_000_000n,
    tstz: -62_135_596_799_999_999n, tm: 0n,
    u: '00000000-0000-0000-0000-000000000000', b: bytes(0, 0, 0),
    fx: new Uint8Array(16), s: '', bo: false,
  },
  {
    k: 2, tag: '🧊 edge', i: 2_147_483_647, l: longMax, f: floatMax,
    d: Number.MAX_VALUE, dec0: decimalMax, dec37: decimalMaxScaled,
    dt: epochDay('9999-12-31'), ts: 253_402_300_799_999_999n,
    tstz: 253_402_300_799_999_999n, tm: microsPerDay - 1n,
    u: 'ffffffff-ffff-ffff-ffff-ffffffffffff', b: bytes(255, 254, 253),
    fx: new Uint8Array(16).fill(255), s: '\u{10FFFF}', bo: true,
  },
  {
    k: 3, tag: '', i: 0, l: 0n, f: Number.NaN, d: -0, dec0: '0',
    dec37: `-${decimalTiny}`, dt: -1, ts: -1n, tstz: -1n, tm: 1n,
    u: '123e4567-e89b-12d3-a456-426614174000', b: bytes(), fx: iota(16),
    s: 'nul:\u0000:end', bo: false,
  },
  {
    k: 4, tag: '日本', i: -1, l: -1n, f: Number.POSITIVE_INFINITY,
    d: Number.NEGATIVE_INFINITY, dec0: '-1', dec37: decimalTiny, dt: 0,
    ts: 0n, tstz: 1n, tm: 43_200_000_000n,
    u: 'f79c3e09-677c-4bbd-a479-3f349cb785e7', b: bytes(0),
    fx: bytes(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1),
    s: '👩‍👩‍👧‍👦 family', bo: true,
  },
  {
    k: 5, tag: 'RTL ←', i: 1, l: 1n, f: floatMinSubnormal,
    d: Number.MIN_VALUE, dec0: '12345678901234567890123456789012345678',
    dec37: '1.2345678901234567890123456789012345678',
    dt: epochDay('2000-02-29'), ts: 951_782_400_123_456n, tstz: -1_000n,
    tm: 120_000n, u: 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', b: iota(256),
    fx: null, s: 'שלום עולם', bo: null,
  },
  Object.fromEntries(columns.map(([name]) => [name, name === 'k' ? 6 : null])),
  { k: 7, tag: 'text', s: 'é' },
  { k: 8, tag: 'text', s: 'é' },
  { k: 9, tag: 'text', s: 'a�b' },
  { k: 10, tag: 'big', s: bigString },
].map((row) => Object.fromEntries(columns.map(([name]) =>
  [name, row[name] ?? null])));

function formatMicros(micros) {
  const days = micros / microsPerDay -
    (micros % microsPerDay < 0n ? 1n : 0n);
  let rest = micros - days * microsPerDay;
  const fraction = rest % 1_000_000n;
  rest /= 1_000_000n;
  const clock = [rest / 3600n, (rest / 60n) % 60n, rest % 60n]
    .map((part) => String(part).padStart(2, '0'))
    .join(':');
  const digits = String(fraction).padStart(6, '0').replace(/0+$/u, '');
  return `${isoDate(Number(days))}T${clock}${digits ? `.${digits}` : ''}`;
}

function numberWire(value) {
  if (Number.isNaN(value)) {
    return { $type: 'double', value: 'NaN' };
  }
  if (Object.is(value, -0)) {
    return { $type: 'double', value: '-0' };
  }
  if (!Number.isFinite(value)) {
    return { $type: 'double', value: value > 0 ? 'Infinity' : '-Infinity' };
  }
  return value;
}

/**
 * Independent oracle for the HTTP SQL wire format of one value, written
 * from the documented encoding rather than from the server's encoder.
 */
function wire(type, value) {
  if (value === null) {
    return null;
  }
  if (type === 'long') {
    return { $type: 'bigint', value: String(value) };
  }
  if (type === 'float' || type === 'double') {
    return numberWire(value);
  }
  if (type.startsWith('decimal')) {
    return { $type: 'decimal', value };
  }
  if (type === 'date') {
    return { $type: 'date', value: isoDate(value) };
  }
  if (type === 'timestamp' || type === 'timestamptz') {
    return {
      $type: 'timestamp',
      value: formatMicros(value),
      withTimeZone: type === 'timestamptz',
    };
  }
  if (type === 'time') {
    return { $type: 'time', microseconds: String(value) };
  }
  if (type === 'binary' || type.startsWith('fixed')) {
    return { $type: 'binary', base64: Buffer.from(value).toString('base64') };
  }
  return value;
}

const wireRow = (row) => columns.map(([name, type]) => wire(type, row[name]));
const expectedWire = contractRows.map(wireRow);

/** Canonical JSON so -0 and NaN tags compare by their encoded form. */
const asJson = (value) => JSON.parse(JSON.stringify(value));

test('18 every Iceberg primitive at its limits round-trips through four readers', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['contracts'] };
  const contract = { namespace: ['contracts'], name: 'primitives' };
  const select = 'SELECT * FROM primitives ORDER BY k';

  await t.test('define the contract table with an emoji identity partition', async () => {
    await catalog.createNamespace(['contracts'], { owner: 'platform-sdk' });
    await catalog.createTable(contract, contractSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 2, 'field-id': 1000, name: 'tag', transform: 'identity',
        }],
      },
    });
    const { columns: described, types } = await lake.query(
      'SELECT * FROM primitives', sql);
    assert.deepEqual(described, columns.map(([name]) => name));
    assert.deepEqual(
      types,
      columns.map(([, type]) => type.replace(',', ', ')),
    );
  });

  await t.test('reject an unpaired surrogate before it reaches storage', async () => {
    const before = await catalog.loadTableMetadata(contract);
    await assert.rejects(
      catalog.append(contract, [{ ...contractRows[0], s: 'a\uD800b' }]),
      /unpaired surrogate/u,
    );
    const response = await lake.sqlRequest(
      'INSERT INTO primitives (k, s) VALUES (99, $1)',
      { ...sql, mode: 'execute', parameters: ['a\uD800b'] },
    );
    assert.ok(
      response.status >= 400 && response.status < 500,
      `unpaired surrogate INSERT answered ${response.status}`,
    );
    const after = await catalog.loadTableMetadata(contract);
    assert.equal(after.metadataLocation, before.metadataLocation);
    lake.assertNoServerErrors();
  });

  await t.test('append the edge rows with the TypeScript client', async () => {
    await catalog.append(contract, contractRows);
    const [[count]] = await lake.rows(
      'SELECT COUNT(*) FROM primitives', sql);
    assert.equal(count, BigInt(contractRows.length));
  });

  await t.test('read every value back unchanged with a TypeScript scan', async () => {
    const scanned = await collect(catalog.scan(contract));
    scanned.sort((left, right) => left.k - right.k);
    assert.deepEqual(asJson(scanned.map(wireRow)), asJson(expectedWire));
  });

  await t.test('serve identical wire values over JSON and NDJSON', async () => {
    const response = await lake.sqlRequest(select, sql);
    assert.equal(response.status, 200);
    const body = await response.json();
    assert.deepEqual(body.rows, asJson(expectedWire));
    const frames = await lake.sqlRequest(select, {
      ...sql,
      accept: 'application/x-ndjson',
    }).then((stream) => stream.text()).then((text) =>
      text.split('\n').filter(Boolean).map((line) => JSON.parse(line)));
    assert.deepEqual(
      frames.filter(({ type }) => type === 'row').map(({ values }) => values),
      asJson(expectedWire),
    );
    assert.deepEqual(frames.at(-1), {
      type: 'complete',
      rowCount: contractRows.length,
    });
  });

  await t.test('agree with an in-process SQL session on the same snapshot', async () => {
    const session = lake.clientSql(catalog, ['contracts']);
    const result = await session.query(select);
    assert.deepEqual(asJson(encodeSqlValue(result.rows)), asJson(expectedWire));
  });

  await t.test('bind every typed parameter to the right row', async () => {
    const probes = [
      ['l', { $type: 'bigint', value: String(longMin) }, [1]],
      ['dec0', { $type: 'decimal', value: decimalMax }, [2]],
      ['dec37', { $type: 'decimal', value: `-${decimalTiny}` }, [3]],
      ['dt', { $type: 'date', value: '0001-01-01' }, [1]],
      ['ts', {
        $type: 'timestamp', value: '9999-12-31T23:59:59.999999',
        withTimeZone: false,
      }, [2]],
      ['tstz', {
        $type: 'timestamp', value: '1969-12-31T23:59:59.999999+00:00',
        withTimeZone: true,
      }, [3]],
      ['tm', { $type: 'time', microseconds: '120000' }, [5]],
      ['b', { $type: 'binary', base64: '' }, [3]],
      ['fx', {
        $type: 'binary',
        base64: Buffer.alloc(16, 255).toString('base64'),
      }, [2]],
      ['f', { $type: 'double', value: 'NaN' }, [3]],
      ['d', { $type: 'double', value: '-Infinity' }, [4]],
      ['d', { $type: 'double', value: '-0' }, [3]],
      ['u', 'f79c3e09-677c-4bbd-a479-3f349cb785e7', [4]],
      ['s', 'nul:\u0000:end', [3]],
      ['s', '', [1]],
    ];
    for (const [column, parameter, expected] of probes) {
      const rows = await lake.rows(
        `SELECT k FROM primitives WHERE ${column} = $1 ORDER BY k`,
        { ...sql, parameters: [parameter] },
      );
      assert.deepEqual(
        rows.map(([k]) => k),
        expected,
        `${column} = ${JSON.stringify(parameter)}`,
      );
    }
  });

  await t.test('send result values back to the server as parameters', async () => {
    // timestamptz is excluded: workflow 02 covers that round trip separately.
    const body = await lake.sqlRequest(select, sql).then((response) =>
      response.json());
    for (const row of body.rows.slice(0, 5)) {
      const k = row[0];
      for (const [index, [name, type]] of columns.entries()) {
        if (row[index] === null || type === 'timestamptz' || index === 0) {
          continue;
        }
        const matches = await lake.rows(
          `SELECT k FROM primitives WHERE ${name} = $1`,
          { ...sql, parameters: [row[index]] },
        );
        assert.ok(
          matches.some(([match]) => match === k),
          `row ${k} column ${name} did not match its own value`,
        );
      }
    }
  });

  await t.test('order strings by UTF-8 bytes with NULLS FIRST ascending', async () => {
    await lake.execute(
      'CREATE TABLE collation (s STRING) TBLPROPERTIES ' +
        "('format-version' = '2')",
      sql,
    );
    const values = ['😀', 'ｚ', '�', 'é', 'a', 'Z', '', null];
    await lake.execute(
      `INSERT INTO collation VALUES ${values.map((_, index) =>
        `($${index + 1})`).join(', ')}`,
      { ...sql, parameters: values },
    );
    const utf8Order = [null, '', 'Z', 'a', 'é', 'ｚ', '�', '😀'];
    const ascending = await lake.rows(
      'SELECT s FROM collation ORDER BY s', sql);
    assert.deepEqual(ascending.map(([value]) => value), utf8Order);
    const descending = await lake.rows(
      'SELECT s FROM collation ORDER BY s DESC', sql);
    assert.deepEqual(
      descending.map(([value]) => value),
      [...utf8Order.slice(1).reverse(), null],
    );
    assert.deepEqual(
      await lake.rows('SELECT MIN(s), MAX(s) FROM collation', sql),
      [['', '😀']],
    );
    const tags = await lake.rows(
      'SELECT DISTINCT tag FROM primitives ORDER BY tag', sql);
    assert.deepEqual(
      tags.map(([tag]) => tag),
      [null, '', 'RTL ←', 'big', 'text', '日本', '🧊 edge'],
    );
  });

  await t.test('count code points and keep canonically equal strings apart', async () => {
    const lengths = await lake.rows(
      'SELECT k, LENGTH(s) FROM primitives ' +
        'WHERE s IS NOT NULL AND k <> 10 ORDER BY k',
      sql,
    );
    assert.deepEqual(
      lengths,
      contractRows
        .filter(({ s, k }) => s !== null && k !== 10)
        .map(({ k, s }) => [k, [...s].length]),
    );
    const [[distinct]] = await lake.rows(
      'SELECT COUNT(DISTINCT s) FROM primitives WHERE k IN (7, 8)', sql);
    assert.equal(distinct, 2n);
  });

  await t.test('stop arithmetic at the edge of each numeric type', async () => {
    for (const expression of ['l + 1', 'dec0 + 1', 'dec0 * 10', 'i + 1']) {
      const failure = await lake.sqlFailure(
        `SELECT ${expression} FROM primitives WHERE k = 2`, sql);
      assert.equal(failure.status, 422, expression);
      assert.equal(failure.error.sqlCode, 'NUMERIC_OUT_OF_RANGE', expression);
    }
    assert.deepEqual(
      await lake.rows(
        'SELECT SUM(l), MAX(f), MIN(i) FROM primitives WHERE k IN (1, 2, 3)',
        sql,
      ),
      [[-1n, Number.NaN, -2_147_483_648]],
    );
  });

  await t.test('round-trip a 1 MiB string and bound string functions', async () => {
    const [[payload]] = await lake.rows(
      'SELECT s FROM primitives WHERE k = 10', sql);
    assert.equal(payload.length, bigString.length);
    assert.equal(payload, bigString);
    const frames = await lake.stream(
      'SELECT s FROM primitives WHERE k = 10', sql);
    assert.equal(frames[1].values[0], bigString);
    const limited = await lake.sqlFailure(
      'SELECT LENGTH(s) FROM primitives WHERE k = 10', sql);
    assert.equal(limited.status, 422);
    assert.equal(limited.error.sqlCode, 'LIMIT_EXCEEDED');
    lake.assertNoServerErrors();
  });
});
