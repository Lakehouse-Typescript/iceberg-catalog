// Workflow 29: partition transform torture.
//
// An archive team back-loads a ledger that spans two millennia: pre-epoch
// dates and timestamps, Long.MIN_VALUE and Long.MAX_VALUE keys, multibyte
// product codes, and NULL versus empty-string regions. Every partition
// tuple the writer derives is checked against an independent JavaScript
// implementation of the Iceberg spec transforms (Murmur3 buckets, code point
// truncation, floor-based integer truncation, negative temporal ordinals).
// Client-side planning must prune files without ever dropping a matching
// row, and a second table evolves its spec five times so that queries span
// every generation of files.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  isoDate,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const longMin = -(2n ** 63n);
const longMax = 2n ** 63n - 1n;
const microsPerHour = 3_600_000_000n;
const microsPerDay = 86_400_000_000n;
const regions = ['eu', 'us', '', null];
const codes = [
  'iceberg', 'ÄÖÜßxyz', '😀😁😂🤣x', '日本語のテキスト', 'ab', '',
  'éclair', null,
];

/** MurmurHash3 x86 32-bit, the hash the Iceberg spec uses for buckets. */
function murmur3(bytes) {
  const c1 = 0xcc9e2d51;
  const c2 = 0x1b873593;
  const mix = (value) => {
    let k = Math.imul(value, c1);
    k = (k << 15) | (k >>> 17);
    return Math.imul(k, c2);
  };
  let hash = 0;
  const blocks = bytes.length >> 2;
  for (let index = 0; index < blocks; index += 1) {
    const offset = index * 4;
    hash ^= mix(bytes[offset] | (bytes[offset + 1] << 8) |
      (bytes[offset + 2] << 16) | (bytes[offset + 3] << 24));
    hash = (hash << 13) | (hash >>> 19);
    hash = (Math.imul(hash, 5) + 0xe6546b64) | 0;
  }
  const tail = blocks * 4;
  let remainder = 0;
  for (let index = (bytes.length & 3) - 1; index >= 0; index -= 1) {
    remainder ^= bytes[tail + index] << (8 * index);
  }
  if (bytes.length & 3) {
    hash ^= mix(remainder);
  }
  hash ^= bytes.length;
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  return hash | 0;
}

function longBytes(value) {
  const bytes = new Uint8Array(8);
  new DataView(bytes.buffer).setBigInt64(0, value, true);
  return bytes;
}

const bucketLong = (value, count) =>
  (murmur3(longBytes(value)) & 0x7fffffff) % count;
const truncateLong = (value, width) =>
  value - (((value % width) + width) % width);
const truncateString = (value, width) =>
  value === null ? null : [...value].slice(0, width).join('');

function floorDivide(left, right) {
  const quotient = left / right;
  return left % right !== 0n && (left < 0n) !== (right < 0n)
    ? quotient - 1n
    : quotient;
}

function yearOrdinal(day) {
  return new Date(day * 86_400_000).getUTCFullYear() - 1970;
}

function monthOrdinal(day) {
  const date = new Date(day * 86_400_000);
  return (date.getUTCFullYear() - 1970) * 12 + date.getUTCMonth();
}

const dayOrdinal = (micros) => Number(floorDivide(micros, microsPerDay));
const hourOrdinal = (micros) => Number(floorDivide(micros, microsPerHour));
const microsOf = (iso) => BigInt(Date.parse(iso)) * 1000n;

const ledgerSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'code', required: false, type: 'string' },
    { id: 3, name: 'amount', required: true, type: 'long' },
    { id: 4, name: 'day', required: true, type: 'date' },
    { id: 5, name: 'ts', required: true, type: 'timestamptz' },
    { id: 6, name: 'region', required: false, type: 'string' },
  ],
};

const ledgerSpec = {
  'spec-id': 0,
  fields: [
    ['id', 1, 'bucket[16]', 'id_bucket'],
    ['code', 2, 'truncate[4]', 'code_trunc'],
    ['amount', 3, 'truncate[16]', 'amount_trunc'],
    ['day', 4, 'year', 'day_year'],
    ['day', 4, 'month', 'day_month'],
    ['ts', 5, 'day', 'ts_day'],
    ['ts', 5, 'hour', 'ts_hour'],
    ['region', 6, 'identity', 'region'],
  ].map(([, sourceId, transform, name], index) => ({
    'source-id': sourceId,
    'field-id': 1000 + index,
    name,
    transform,
  })),
};

function expectedLedgerPartition(row) {
  return {
    id_bucket: bucketLong(row.id, 16),
    code_trunc: truncateString(row.code, 4),
    amount_trunc: truncateLong(row.amount, 16n),
    day_year: yearOrdinal(row.day),
    day_month: monthOrdinal(row.day),
    ts_day: isoDate(dayOrdinal(row.ts)),
    ts_hour: hourOrdinal(row.ts),
    region: row.region,
  };
}

/** Builds ledger rows: spec edge values first, then seeded random rows. */
function generateLedger() {
  const random = seededRandom(29);
  const specialIds = [34n, -1n, 0n, longMin, longMax, -16n, -17n, 15n];
  const specialAmounts = [longMin, longMax, -1n, 0n, -16n, -17n, 15n, 16n];
  const specialDays = [-1, 0, -25_567, -719_162, 2_932_896, -365, 59];
  const specialTimes = [
    -1n, 0n, -microsPerHour, -microsPerHour - 1n, microsPerDay - 1n,
    microsOf('0001-01-01T00:00:00Z'), microsOf('9999-12-31T23:00:00Z'),
    microsOf('1900-01-01T00:00:00Z'),
  ];
  const randomLong = () => {
    const magnitude = (BigInt(random.integer(0, 2 ** 31)) << 31n) |
      BigInt(random.integer(0, 2 ** 31 - 1));
    return random.chance(0.5) ? -magnitude : magnitude;
  };
  return Array.from({ length: 240 }, (_, index) => ({
    id: specialIds[index] ?? randomLong(),
    code: index < codes.length ? codes[index] : random.pick(codes),
    amount: specialAmounts[index] ?? randomLong(),
    day: specialDays[index] ?? random.integer(-25_567, 47_482),
    ts: specialTimes[index] ??
      BigInt(random.integer(-2_208_988_800, 4_102_444_800)) * 1_000_000n +
        BigInt(random.integer(0, 999_999)),
    region: regions[index % regions.length],
  }));
}

function sortedIds(rows) {
  return rows.map(({ id }) => id).sort((left, right) =>
    (left < right ? -1 : Number(left > right)));
}

test('29 partition transforms at their edges, pruning, and five spec generations', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['archive'] };
  const ledger = { namespace: ['archive'], name: 'ledger' };
  const ledgerRows = generateLedger();

  await t.test('pin the Murmur3 oracle to the Iceberg spec test vectors', () => {
    assert.equal(murmur3(longBytes(34n)), 2_017_239_379);
    assert.equal(murmur3(new TextEncoder().encode('iceberg')), 1_210_000_089);
    assert.equal(murmur3(new Uint8Array([0, 1, 2, 3])), -188_683_207);
    assert.equal(bucketLong(34n, 16), 3);
    assert.equal(truncateLong(-1n, 16n), -16n);
    assert.equal(truncateLong(longMin, 16n), longMin);
    assert.equal(truncateLong(longMax, 16n), longMax - 15n);
    assert.equal(truncateString('😀😁😂🤣x', 4), '😀😁😂🤣');
    assert.equal(yearOrdinal(-1), -1);
    assert.equal(monthOrdinal(-25_567), -840);
    assert.equal(hourOrdinal(-1n), -1);
  });

  await t.test('accepts spec-valid integer truncate widths', async () => {
    await catalog.createNamespace(['archive'], { owner: 'records-mgmt' });
    await lake.execute(
      'CREATE TABLE odd_width_sql (v BIGINT) ' +
        'PARTITIONED BY (truncate(10, v))',
      sql,
    );
    await lake.execute(
      'INSERT INTO odd_width_sql VALUES (-11), (-1), (0), (9), (10)',
      sql,
    );
    assert.deepEqual(
      (await lake.rows('SELECT v FROM odd_width_sql ORDER BY v', sql))
        .map(([value]) => value),
      [-11n, -1n, 0n, 9n, 10n],
    );

    const apiTable = { namespace: ['archive'], name: 'odd_width_api' };
    await catalog.createTable(apiTable, {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'v', required: true, type: 'long' }],
    }, {
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 1,
          'field-id': 1000,
          name: 'v_trunc',
          transform: 'truncate[10]',
        }],
      },
    });
    await catalog.append(
      apiTable,
      [-11n, -1n, 0n, 9n, 10n].map((v) => ({ v })),
    );
    assert.deepEqual(
      (await collect(catalog.scan(apiTable))).map(({ v }) => v).sort(
        (left, right) => left < right ? -1 : Number(left > right),
      ),
      [-11n, -1n, 0n, 9n, 10n],
    );
  });

  await t.test('land two millennia of rows under an eight-field spec', async () => {
    await catalog.createTable(ledger, ledgerSchema, {
      formatVersion: 2,
      partitionSpec: ledgerSpec,
    });
    await catalog.append(ledger, ledgerRows);
    const [[rows, files]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT _file) FROM ledger', sql);
    assert.equal(rows, BigInt(ledgerRows.length));
    const tuples = new Set(ledgerRows.map((row) =>
      JSON.stringify(expectedLedgerPartition(row), (_, value) =>
        (typeof value === 'bigint' ? String(value) : value))));
    assert.equal(files, BigInt(tuples.size));
  });

  await t.test('derive every partition tuple exactly as the spec does', async () => {
    const rows = await lake.rows(
      'SELECT id, amount, ts, _partition FROM ledger', sql);
    assert.equal(rows.length, ledgerRows.length);
    const byKey = new Map(ledgerRows.map((row) =>
      [`${row.id}|${row.amount}`, row]));
    for (const [id, amount, , partition] of rows) {
      const source = byKey.get(`${id}|${amount}`);
      assert.ok(source, `unexpected row ${id}`);
      assert.deepEqual(
        partition.fields,
        expectedLedgerPartition(source),
        `partition tuple for id ${id}`,
      );
    }
  });

  await t.test('keep NULL and empty-string identity partitions apart', async () => {
    const counts = await lake.rows(
      "SELECT COALESCE(region, '<null>'), COUNT(*) FROM ledger " +
        'GROUP BY region ORDER BY 1',
      sql,
    );
    const expected = new Map();
    for (const { region } of ledgerRows) {
      const key = region ?? '<null>';
      expected.set(key, (expected.get(key) ?? 0n) + 1n);
    }
    assert.deepEqual(
      counts,
      [...expected].sort(([left], [right]) =>
        (left < right ? -1 : Number(left > right))),
    );
    const [[nullFiles, emptyFiles]] = await lake.rows(
      'SELECT COUNT_IF(partition.region IS NULL), ' +
        "COUNT_IF(partition.region = '') FROM ledger.files",
      sql,
    );
    assert.ok(nullFiles > 0n && emptyFiles > 0n);
    assert.equal(
      nullFiles + emptyFiles,
      BigInt(ledgerRows.filter(({ region }) =>
        region === null || region === '').length),
    );
  });

  await t.test('prune files with client planning without losing rows', async () => {
    const totalFiles = ledgerRows.length;
    const cases = [
      {
        where: { column: 'id', op: 'eq', value: 34n },
        sql: 'id = 34',
        matches: (row) => row.id === 34n,
      },
      {
        where: { column: 'id', op: 'eq', value: longMin },
        sql: 'id = -9223372036854775808',
        matches: (row) => row.id === longMin,
      },
      {
        where: { column: 'region', op: 'eq', value: '' },
        sql: "region = ''",
        matches: (row) => row.region === '',
      },
      {
        where: { column: 'region', op: 'is-null' },
        sql: 'region IS NULL',
        matches: (row) => row.region === null,
      },
      {
        where: { column: 'ts', op: 'lt', value: 0n },
        sql: "ts < TIMESTAMP_LTZ '1970-01-01T00:00:00Z'",
        matches: (row) => row.ts < 0n,
      },
      {
        where: { column: 'day', op: 'lt', value: '1900-01-01' },
        sql: "day < DATE '1900-01-01'",
        matches: (row) => row.day < -25_567,
      },
      {
        where: { column: 'code', op: 'starts-with', value: 'ÄÖÜ' },
        sql: "code LIKE 'ÄÖÜ%'",
        matches: (row) => row.code?.startsWith('ÄÖÜ') === true,
      },
      {
        where: {
          op: 'and',
          predicates: [
            { column: 'region', op: 'eq', value: 'eu' },
            { column: 'amount', op: 'lt', value: 0n },
          ],
        },
        sql: "region = 'eu' AND amount < 0",
        matches: (row) => row.region === 'eu' && row.amount < 0n,
      },
    ];
    for (const item of cases) {
      const expected = ledgerRows.filter(item.matches);
      assert.ok(expected.length > 0, `no rows for ${item.sql}`);
      // planTableFiles is the planner the client scan uses internally.
      const plan = await catalog.planTableFiles(ledger, {
        planning: 'client',
        where: item.where,
      });
      const planned = new Set(plan.tasks.map(({ file }) => file.path));
      const needed = await lake.rows(
        `SELECT DISTINCT _file FROM ledger WHERE ${item.sql}`, sql);
      for (const [path] of needed) {
        assert.ok(planned.has(path), `${item.sql} pruned ${path}`);
      }
      assert.ok(
        planned.size < totalFiles,
        `${item.sql} planned all ${totalFiles} files`,
      );
      const scanned = await collect(catalog.scan(ledger, {
        planning: 'client',
        columns: ['id'],
        where: item.where,
      }));
      assert.deepEqual(sortedIds(scanned), sortedIds(expected), item.sql);
      const [[count]] = await lake.rows(
        `SELECT COUNT(*) FROM ledger WHERE ${item.sql}`, sql);
      assert.equal(count, BigInt(expected.length), item.sql);
    }
  });

  const evolving = { namespace: ['archive'], name: 'postings' };
  const generations = [];

  await t.test('evolve one table through five partition specs', async () => {
    const random = seededRandom(2929);
    let nextId = 1n;
    const batch = (count) => Array.from({ length: count }, () => {
      const row = {
        id: nextId,
        ts: BigInt(random.integer(-200, 200)) * 3_600_000_000n * 7n +
          BigInt(random.integer(0, 3_599_999_999)),
        region: random.pick(regions),
        amount: BigInt(random.integer(-50_000, 50_000)),
      };
      nextId += 1n;
      return row;
    });
    await lake.execute(
      'CREATE TABLE postings (id BIGINT NOT NULL, ts TIMESTAMP_LTZ NOT ' +
        'NULL, region STRING, amount BIGINT) PARTITIONED BY (days(ts))',
      sql,
    );
    const evolutions = [
      undefined,
      () => lake.execute(
        'ALTER TABLE postings ADD PARTITION FIELD bucket(4, id) AS id_bucket',
        sql),
      () => lake.execute(
        'ALTER TABLE postings REPLACE PARTITION FIELD ts_day WITH hours(ts) ' +
          'AS ts_hour',
        sql),
      () => lake.execute(
        'ALTER TABLE postings DROP PARTITION FIELD id_bucket', sql),
      () => catalog.updatePartitionSpec(evolving, [
        { 'source-id': 3, name: 'region', transform: 'identity' },
        { 'source-id': 2, name: 'ts_month', transform: 'month' },
      ]),
    ];
    for (const [specId, evolve] of evolutions.entries()) {
      await evolve?.();
      const rows = batch(40);
      await catalog.append(evolving, rows);
      generations.push({ specId, rows });
    }
    const { metadata } = await catalog.loadTableMetadata(evolving);
    assert.equal(metadata['default-spec-id'], 4);
    assert.deepEqual(
      metadata['partition-specs'].map((spec) =>
        spec.fields.map(({ name, transform }) => `${name}:${transform}`)),
      [
        ['ts_day:day'],
        ['ts_day:day', 'id_bucket:bucket[4]'],
        ['id_bucket:bucket[4]', 'ts_hour:hour'],
        ['ts_hour:hour'],
        ['region:identity', 'ts_month:month'],
      ],
    );
    const perSpec = await lake.rows(
      'SELECT spec_id, SUM(record_count) FROM postings.files ' +
        'GROUP BY spec_id ORDER BY spec_id',
      sql,
    );
    assert.deepEqual(perSpec, generations.map(({ specId, rows }) =>
      [specId, BigInt(rows.length)]));
  });

  await t.test('answer queries that span every spec generation', async () => {
    const all = generations.flatMap(({ rows }) => rows);
    const cutoff = -3n * microsPerDay - 5n * microsPerHour;
    const checks = [
      ['ts < TIMESTAMP_LTZ \'1970-01-01T00:00:00Z\'', (row) => row.ts < 0n],
      ["region = 'eu'", (row) => row.region === 'eu'],
      ['region IS NULL', (row) => row.region === null],
      ["region = ''", (row) => row.region === ''],
      [
        "ts BETWEEN TIMESTAMP_LTZ '1969-12-28T19:00:00Z' AND " +
          "TIMESTAMP_LTZ '1970-01-03T00:00:00Z'",
        (row) => row.ts >= cutoff && row.ts <= 2n * microsPerDay,
      ],
      ['id IN (1, 41, 81, 121, 161, 200)', (row) =>
        [1n, 41n, 81n, 121n, 161n, 200n].includes(row.id)],
    ];
    for (const [predicate, matches] of checks) {
      const expected = all.filter(matches);
      const [[count, total]] = await lake.rows(
        `SELECT COUNT(*), SUM(amount) FROM postings WHERE ${predicate}`, sql);
      assert.equal(count, BigInt(expected.length), predicate);
      assert.equal(
        total,
        expected.length === 0
          ? null
          : expected.reduce((sum, row) => sum + row.amount, 0n),
        predicate,
      );
    }
  });

  await t.test('summarize each spec generation in the partitions table', async () => {
    const fields = ['ts_day', 'id_bucket', 'ts_hour', 'region', 'ts_month'];
    const specFields = [
      ['ts_day'],
      ['ts_day', 'id_bucket'],
      ['id_bucket', 'ts_hour'],
      ['ts_hour'],
      ['region', 'ts_month'],
    ];
    const transforms = {
      ts_day: (row) => dayOrdinal(row.ts),
      id_bucket: (row) => bucketLong(row.id, 4),
      ts_hour: (row) => hourOrdinal(row.ts),
      region: (row) => row.region,
      ts_month: (row) => monthOrdinal(dayOrdinal(row.ts)),
    };
    const expected = new Map();
    for (const { specId, rows } of generations) {
      for (const row of rows) {
        const tuple = Object.fromEntries(fields.map((field) => [
          field,
          specFields[specId].includes(field) ? transforms[field](row) : null,
        ]));
        const key = `${specId}|${JSON.stringify(tuple)}`;
        expected.set(key, (expected.get(key) ?? 0n) + 1n);
      }
    }
    const actual = await lake.rows(
      'SELECT spec_id, partition, record_count FROM postings.partitions',
      sql,
    );
    assert.deepEqual(
      new Map(actual.map(([specId, partition, records]) => [
        `${specId}|${JSON.stringify(JSON.parse(partition))}`,
        records,
      ])),
      expected,
    );
    lake.assertNoServerErrors();
  });

  await t.test('return .files bounds as binary values', async () => {
    const [[path]] = await lake.rows(
      'SELECT _file FROM ledger WHERE id = 34', sql);
    const [[lowerBounds]] = await lake.rows(
      'SELECT lower_bounds FROM ledger.files WHERE file_path = $1',
      { ...sql, parameters: [path] },
    );
    assert.equal(lowerBounds.kind, 'map');
    assert.ok(Array.isArray(lowerBounds.entries));
    const bounds = new Map(lowerBounds.entries.map(([field, bound]) =>
      [field, bound]));
    // Field 1 is the long key: an 8-byte little-endian single-value bound.
    assert.deepEqual(bounds.get(1), {
      $type: 'binary',
      base64: Buffer.from(longBytes(34n)).toString('base64'),
    });
    for (const value of bounds.values()) {
      assert.equal(value.$type, 'binary');
    }
  });
});
