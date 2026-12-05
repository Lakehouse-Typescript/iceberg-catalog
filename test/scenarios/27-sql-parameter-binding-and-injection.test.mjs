// Scenario 27: an internal BI API forwards user input as SQL parameters.
//
// The analytics portal lets account managers search the customer directory,
// page through results, filter by lists of IDs, pin a report to a snapshot
// or a quarter-close tag, and save per-user preferences. Its backend never
// builds SQL from user text: everything travels in `parameters` to
// `POST /v1/sql`, including the namespace the user picked. A pentest feeds
// the portal classic injection strings, LIKE wildcards, unicode tricks,
// typed values at the edge of their ranges, malformed typed values,
// placeholders that do not line up, nested JSON, and hostile namespaces.
// Every value must be bound exactly or rejected with a clean 4xx, no
// statement may run beyond the one that was sent, and the tables must end
// exactly as the intended statements left them.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  engineerToken,
  money,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const bi = { namespace: ['bi'] };
const sandbox = ["bi'; DROP TABLE customers; --"];
const firstNames = [
  'Ada', 'Grace', 'Linus', 'Edsger', 'Barbara', 'Ken', 'Margaret', 'Dennis',
];
const segments = ['retail', 'smb', 'enterprise'];
const edgeIds = [2n ** 53n + 1n, 2n ** 63n - 1n, -(2n ** 63n)];
// Names a pentester types into the search box. Each is also a real
// customer, so a correct lookup must find exactly that customer.
const hostileNames = [
  "'; DROP TABLE customers; --",
  "Robert'); DROP TABLE students;--",
  '`customers`; DELETE FROM customers',
  "O'Brien \\' OR 1=1 --",
  '$1 $2 $$x$$ ${3}',
  '/* comment */ -- trailing',
  'nul\u0000byte',
  '‮evil‬ override',
  '﻿bom',
  '🧊 cold',
  "it''s doubled",
  '%_\\',
  '\\u0027 is not an escape here',
  'line\nbreak; DROP TABLE customers',
  '?',
  ':name',
];
const tautologies = [
  "' OR '1'='1",
  "' OR 1=1 --",
  "x' UNION SELECT name FROM customers --",
  '1; DROP TABLE customers',
];
const skus = [
  '10_0', '1000', '10x0', '100%', '100', 'a\\b', 'ab', '50% off',
  '_hidden', 'hidden', 'x%y_z',
];

const bigint = (value) => ({ $type: 'bigint', value: String(value) });
const decimal = (value) => ({ $type: 'decimal', value });
const date = (value) => ({ $type: 'date', value });
const zoned = (value) => ({ $type: 'timestamp', value, withTimeZone: true });
const local = (value) => ({ $type: 'timestamp', value, withTimeZone: false });
const binary = (base64) => ({ $type: 'binary', base64 });
const double = (value) => ({ $type: 'double', value });
const show = (value) => JSON.stringify(value, (_, item) =>
  (typeof item === 'bigint' ? `${item}n` : item));

function directory() {
  const random = seededRandom(2727);
  const regular = Array.from({ length: 30 }, (_, index) => ({
    id: BigInt(index + 1),
    name: `${random.pick(firstNames)} ${index + 1}`,
    segment: random.pick(segments),
    cents: BigInt(random.integer(-50_000, 5_000_000)),
  }));
  const edges = edgeIds.map((id, index) => ({
    id,
    name: `edge ${index}`,
    segment: 'edge',
    cents: BigInt(random.integer(0, 100)),
  }));
  const hostile = hostileNames.map((name, index) => ({
    id: BigInt(101 + index),
    name,
    segment: random.pick(segments),
    cents: BigInt(random.integer(0, 1_000_000)),
  }));
  return { firstLoad: [...regular, ...edges], hostile };
}

function insertSql(table, rows, width) {
  let next = 0;
  const tuples = rows.map(() => `(${Array.from({ length: width }, () => {
    next += 1;
    return `$${next}`;
  }).join(', ')})`);
  return `INSERT INTO ${table} VALUES ${tuples.join(', ')}`;
}

const byId = (left, right) => {
  if (left.id === right.id) {
    return 0;
  }
  return left.id < right.id ? -1 : 1;
};

// An independent LIKE oracle: `%`, `_`, and an escape character.
function likeRegExp(pattern, escape = '\\') {
  const quote = (text) => text.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&');
  let source = '';
  for (let index = 0; index < pattern.length; index += 1) {
    const char = pattern[index];
    if (char === escape) {
      index += 1;
      source += quote(pattern[index]);
    } else if (char === '%') {
      source += '[\\s\\S]*';
    } else if (char === '_') {
      source += '[\\s\\S]';
    } else {
      source += quote(char);
    }
  }
  return new RegExp(`^${source}$`, 'u');
}

const escapeLike = (text, escape = '\\') =>
  [...text].map((char) =>
    (char === escape || char === '%' || char === '_' ? escape : '') + char,
  ).join('');

function utc(text) {
  return new Date(Date.parse(text)).toISOString().replace(/(?:\.000)?Z$/u, '');
}

// Formats an epoch millisecond instant at a fixed +05:30 offset.
function atIndiaOffset(epochMs) {
  const shifted = new Date(epochMs + 330 * 60_000).toISOString();
  return `${shifted.slice(0, 23)}+05:30`;
}

test('27 SQL parameter binding and injection through a BI API', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const { firstLoad, hostile } = directory();
  const customers = [...firstLoad, ...hostile].sort(byId);
  const audit = hostile.map(({ id, name }) => ({ id, note: name }));
  const snapshotCounts = new Map();
  let firstSnapshot;

  const bound = (parameters, options = {}) =>
    ({ ...bi, ...options, parameters });
  const post = (body, headers = {}) => fetch(`${lake.base}/v1/sql`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${engineerToken}`,
      'content-type': 'application/json',
      ...headers,
    },
    body,
  });
  const expectError = async (sql, parameters, status, code, options) => {
    const failure = await lake.sqlFailure(sql, bound(parameters, options));
    assert.equal(failure.status, status,
      `${sql} ${show(parameters)}: ${show(failure)}`);
    if (code) {
      assert.equal(failure.error.sqlCode, code,
        `${sql} ${show(parameters)}`);
    }
    return failure.error;
  };
  const tableState = async (name) => {
    const [[rows]] = await lake.rows(`SELECT COUNT(*) FROM ${name}`, bi);
    const [[snapshots]] = await lake.rows(
      `SELECT COUNT(*) FROM ${name}.snapshots`, bi);
    const { metadataLocation } = await catalog.loadTableMetadata({
      namespace: ['bi'],
      name,
    });
    return { rows, snapshots, metadataLocation };
  };
  const customerRows = () => customers.map(({ id, name, segment, cents }) =>
    [id, name, segment, money(cents)]);

  await t.test('load the customer directory through parameterized inserts', async () => {
    await catalog.createNamespace(['bi']);
    await lake.execute(
      'CREATE TABLE customers (id BIGINT, name STRING, segment STRING, ' +
        'balance DECIMAL(18,2))', bi);
    await lake.execute('CREATE TABLE audit (id BIGINT, note STRING)', bi);
    await lake.execute('CREATE TABLE products (id INT, sku STRING)', bi);
    const parameters = (rows) => rows.flatMap(({
      id, name, segment, cents,
    }) => [id, name, segment, decimal(money(cents))]);
    await lake.execute(insertSql('customers', firstLoad, 4),
      bound(parameters(firstLoad)));
    const { metadata } = await catalog.loadTableMetadata({
      namespace: ['bi'],
      name: 'customers',
    });
    firstSnapshot = metadata.snapshots[0];
    const tagged = await lake.rest('POST',
      '/v1/namespaces/bi/tables/customers', {
        requirements: [],
        updates: [{
          action: 'set-snapshot-ref',
          'ref-name': 'q3-close',
          type: 'tag',
          'snapshot-id': firstSnapshot['snapshot-id'],
        }],
      });
    assert.equal(tagged.status, 200, show(tagged.body));
    await lake.execute(insertSql('customers', hostile, 4),
      bound(parameters(hostile)));
    await lake.execute(insertSql('audit', audit, 2),
      bound(audit.flatMap(({ id, note }) => [id, note])));
    await lake.execute(insertSql('products', skus, 2),
      bound(skus.flatMap((sku, index) => [index + 1, sku])));

    assert.deepEqual(
      await lake.rows(
        'SELECT id, name, segment, balance FROM customers ORDER BY id', bi),
      customerRows(),
    );
    snapshotCounts.set('customers', 2n);
    snapshotCounts.set('audit', 1n);
    snapshotCounts.set('products', 1n);
  });

  await t.test('bind injection payloads as inert values', async () => {
    const before = await tableState('customers');
    for (const customer of hostile) {
      assert.deepEqual(
        await lake.rows('SELECT id FROM customers WHERE name = $1',
          bound([customer.name])),
        [[customer.id]],
        JSON.stringify(customer.name),
      );
      assert.deepEqual(
        await lake.rows('SELECT $1 AS v', bound([customer.name])),
        [[customer.name]],
      );
    }
    for (const payload of tautologies) {
      assert.deepEqual(
        await lake.rows('SELECT COUNT(*) FROM customers WHERE name = $1',
          bound([payload])),
        [[0n]],
        payload,
      );
    }

    // A "sanitizer" that doubles quotes is not enough: the dialect reads
    // \' as an escaped quote, so the payload closes the string itself.
    const payload = "\\' OR 1=1 --";
    const doubled = `'${payload.replaceAll("'", "''")}'`;
    assert.deepEqual(
      await lake.rows(
        `SELECT COUNT(*) FROM customers WHERE name = ${doubled}`, bi),
      [[BigInt(customers.length)]],
    );
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM customers WHERE name = $1',
        bound([payload])),
      [[0n]],
    );

    // Placeholders inside comments, literals, and identifiers stay text.
    assert.deepEqual(
      await lake.rows("SELECT $1 AS a, '$2' AS b, $$$2$$ AS c -- $3",
        bound(['x'])),
      [['x', '$2', '$2']],
    );
    assert.deepEqual(
      await lake.rows('SELECT $1 AS v /* $2 */', bound(['x'])),
      [['x']],
    );
    await expectError('SELECT `$2` FROM customers', ['x', 'y'], 400,
      'COLUMN_NOT_FOUND');
    const after = await tableState('customers');
    assert.deepEqual(after, before);
  });

  await t.test('write hostile values with parameterized DML', async () => {
    const before = await tableState('audit');
    const rewritten = "x' WHERE 1=1; --";
    await lake.execute('UPDATE audit SET note = $1 WHERE id = $2',
      bound([rewritten, audit[0].id]));
    audit[0].note = rewritten;
    const updated = await tableState('audit');
    assert.equal(updated.snapshots, before.snapshots + 1n);
    // Neither DML statement below matches a row, so no commit happens.
    await lake.execute('DELETE FROM audit WHERE note = $1',
      bound(["' OR 1=1 --"]));
    await lake.execute('UPDATE audit SET note = $1 WHERE id = $2',
      bound(['never', bigint(2n ** 63n - 1n)]));
    assert.deepEqual(await tableState('audit'), updated);
    assert.deepEqual(
      await lake.rows('SELECT id, note FROM audit ORDER BY id', bi),
      audit.map(({ id, note }) => [id, note]),
    );
    snapshotCounts.set('audit', updated.snapshots);
  });

  await t.test('escape LIKE wildcards that arrive inside parameters', async () => {
    const search = async (pattern, escapeClause = '') => (await lake.rows(
      `SELECT sku FROM products WHERE sku LIKE $1${escapeClause} ORDER BY id`,
      bound([pattern]),
    )).map(([sku]) => sku);
    const oracle = (pattern, escape) => skus.filter((sku) =>
      likeRegExp(pattern, escape).test(sku));

    for (const input of ['10_0', '100%', '%', '_', '\\', 'hidden']) {
      const naive = `%${input}%`;
      const escaped = `%${escapeLike(input)}%`;
      assert.deepEqual(await search(naive), oracle(naive), naive);
      assert.deepEqual(await search(escaped), oracle(escaped), escaped);
      assert.deepEqual(
        oracle(escaped),
        skus.filter((sku) => sku.includes(input)),
        `escaped ${input} must mean "contains"`,
      );
    }
    // The difference the portal team must not forget.
    assert.deepEqual(await search('%10_0%'), ['10_0', '1000', '10x0']);
    assert.deepEqual(await search('%10\\_0%'), ['10_0']);
    assert.deepEqual(await search('%%%'), skus);
    assert.deepEqual(await search('%\\%%'), ['100%', '50% off', 'x%y_z']);
    // A naive trailing backslash changes the meaning: "ends with %".
    assert.deepEqual(await search('%\\%'), ['100%']);
    assert.deepEqual(await search('%\\\\%'), ['a\\b']);

    const bang = `%${escapeLike('10_0', '!')}%`;
    assert.deepEqual(await search(bang, " ESCAPE '!'"), ['10_0']);
    await expectError('SELECT sku FROM products WHERE sku LIKE $1',
      ['abc\\'], 400, 'INVALID_ARGUMENT');
    assert.deepEqual(
      (await lake.rows(
        'SELECT sku FROM products WHERE sku LIKE $1 ESCAPE $2 ORDER BY id',
        bound(['%!%%', '!']),
      )).map(([sku]) => sku),
      ['100%', '50% off', 'x%y_z'],
    );
  });

  await t.test('keep placeholder numbering strict', async () => {
    assert.deepEqual(await lake.rows('SELECT $1 AS v', bound([1, 2, 3])),
      [[1]]);
    assert.deepEqual(await lake.rows('SELECT $01 AS v', bound(['one'])),
      [['one']]);
    assert.deepEqual(
      await lake.rows('SELECT $1 AS a, $3 AS c', bound(['a', 'b', 'c'])),
      [['a', 'c']],
    );
    assert.deepEqual(
      await lake.rows('SELECT $1 || $1 AS v', bound(['ab'])),
      [['abab']],
    );
    for (const [sql, parameters] of [
      ['SELECT $1 + $2 AS v', [1]],
      ['SELECT $1 AS a, $3 AS c', ['a', 'b']],
      ['SELECT $0 AS v', [1]],
      ['SELECT $99999999999999999999 AS v', [1]],
    ]) {
      await expectError(sql, parameters, 400, 'MISSING_PARAMETER');
    }
    for (const sql of [
      'SELECT $1x AS v',
      'SELECT $1$ AS v',
      'SELECT $-1 AS v',
      'SELECT $ 1 AS v',
      'SELECT ? AS v',
      'SELECT :name AS v',
      'SELECT @p AS v',
      'SELECT * FROM $1',
    ]) {
      await expectError(sql, ['customers'], 400, 'SYNTAX_ERROR');
    }
    // A table name cannot be smuggled in through a quoted placeholder.
    await expectError('SELECT COUNT(*) FROM `$1`', ['customers'], 404);
  });

  await t.test('bind typed parameters exactly at their limits', async () => {
    await lake.execute(
      'CREATE TABLE typed (id INT, big BIGINT, amount DECIMAL(38,0), ' +
        'tiny DECIMAL(38,37), at TIMESTAMPTZ, wall TIMESTAMP_NTZ, ' +
        'day DATE, bytes BINARY, score DOUBLE)', bi);
    const random = seededRandom(27_271);
    const noise = Buffer.from(Array.from({ length: 16 }, () =>
      random.integer(0, 255))).toString('base64');
    const nines = '9'.repeat(38);
    const rows = [
      [1, edgeIds[0], nines, `-9.${'9'.repeat(37)}`,
        '2026-03-08T01:30:00+05:30', '2026-03-08T01:30:00', '2024-02-29',
        'AP8=', 'NaN'],
      [2, edgeIds[1], `-${nines}`, `0.${'0'.repeat(36)}1`,
        '2026-11-01T01:30:00-07:00', '9999-12-31T23:59:59.999999',
        '0001-01-01', '', 'Infinity'],
      [3, edgeIds[2], '0', '1', '2026-11-01T01:30:00-08:00',
        '1970-01-01T00:00:00', '1970-01-01', noise, '-Infinity'],
    ];
    await lake.execute(insertSql('typed', rows, 9), bound(rows.flatMap(([
      id, big, amount, tiny, at, wall, day, bytes, score,
    ]) => [
      id, bigint(big), decimal(amount), decimal(tiny), zoned(at),
      local(wall), date(day), binary(bytes), double(score),
    ])));
    snapshotCounts.set('typed', 1n);
    const tinyScale = (text) => {
      const [whole, fraction = ''] = text.split('.');
      return `${whole}.${fraction.padEnd(37, '0')}`;
    };
    assert.deepEqual(
      await lake.rows('SELECT * FROM typed ORDER BY id', bi),
      rows.map(([id, big, amount, tiny, at, wall, day, bytes, score]) => [
        id, big, amount, tinyScale(tiny), utc(at), wall, day,
        binary(bytes), Number(score),
      ]),
    );

    const probe = async (column, parameter) => (await lake.rows(
      `SELECT id FROM typed WHERE ${column} = $1 ORDER BY id`,
      bound([parameter]),
    )).map(([id]) => id);
    assert.deepEqual(await probe('big', bigint(2n ** 53n + 1n)), [1]);
    assert.deepEqual(await probe('big', bigint(2n ** 53n)), []);
    assert.deepEqual(await probe('big', bigint(-(2n ** 63n))), [3]);
    assert.deepEqual(await probe('amount', decimal(nines)), [1]);
    assert.deepEqual(await probe('amount', decimal(`${'9'.repeat(37)}8`)),
      []);
    assert.deepEqual(
      await probe('tiny', decimal(`0.${'0'.repeat(36)}1`)), [2]);
    // One instant, three spellings.
    for (const spelling of [
      '2026-03-07T20:00:00Z',
      '2026-03-07T12:00:00-08:00',
      '2026-03-08T01:30:00.000000+05:30',
    ]) {
      assert.deepEqual(await probe('at', zoned(spelling)), [1], spelling);
    }
    // 01:30 happens twice when Pacific time falls back; offsets keep the
    // two readings one hour apart.
    assert.deepEqual(await probe('at', zoned('2026-11-01T09:30:00Z')), [3]);
    assert.deepEqual(await probe('wall', local('2026-03-08T01:30:00')), [1]);
    assert.deepEqual(await probe('day', date('2024-02-29')), [1]);
    assert.deepEqual(await probe('bytes', binary(noise)), [3]);
    assert.deepEqual(await probe('bytes', binary('')), [2]);
    assert.deepEqual(await probe('score', double('NaN')), [1]);
    assert.deepEqual(await probe('score', double('-Infinity')), [3]);

    assert.deepEqual(
      await lake.rows('SELECT $1 - $1 AS v', bound([double('Infinity')])),
      [[Number.NaN]],
    );
    await expectError('SELECT $1 * $1 AS v', [decimal(nines)], 422,
      'NUMERIC_OUT_OF_RANGE');
    await expectError('SELECT $1 + 1 AS v', [bigint(edgeIds[1])], 422,
      'NUMERIC_OUT_OF_RANGE');
  });

  await t.test('reuse one statement with differently typed parameters', async () => {
    const sum = (parameters) =>
      lake.query('SELECT $1 + $2 AS v', bound(parameters));
    const cases = [
      [[1, 2], 'integer', 3],
      [[1.5, 2], 'double', 3.5],
      [[0.1, 0.2], 'double', 0.1 + 0.2],
      [[decimal('0.1'), decimal('0.2')], 'decimal(2,1)', '0.3'],
      [[2 ** 53 - 1, 2], 'bigint', 2n ** 53n + 1n],
      [[bigint(2n ** 62n), bigint(2n ** 62n - 1n)], 'bigint',
        2n ** 63n - 1n],
      [[date('2024-02-28'), 1], 'date', '2024-02-29'],
      [['1', '2'], 'double', 3],
      [[null, 1], 'integer', null],
    ];
    for (const [parameters, type, value] of cases) {
      const result = await sum(parameters);
      assert.deepEqual(
        [result.types[0], result.rows[0][0]],
        [type, value],
        show(parameters),
      );
    }
    await expectError('SELECT $1 + $2 AS v', ['a', 'b'], 400,
      'INVALID_ARGUMENT');
    await expectError('SELECT $1 + $2 AS v', [true, 1], 400,
      'INVALID_ARGUMENT');

    const lookup = async (parameter) => (await lake.rows(
      'SELECT id FROM customers WHERE id = $1', bound([parameter]),
    )).map(([id]) => id);
    for (const parameter of [7, '7', ' 7', '07', bigint(7),
      decimal('7.0')]) {
      assert.deepEqual(await lookup(parameter), [7n],
        show(parameter));
    }
    // A fractional key matches nothing instead of being truncated.
    for (const parameter of [7.5, decimal('7.5'), null]) {
      assert.deepEqual(await lookup(parameter), [],
        show(parameter));
    }
    for (const parameter of ['7e0', 'seven', true, date('2026-01-07')]) {
      await expectError('SELECT id FROM customers WHERE id = $1',
        [parameter], 400, 'INVALID_ARGUMENT');
    }
  });

  await t.test('reject malformed typed parameters with a clean 400', async () => {
    const malformed = [
      bigint('01'), bigint(' 1'), bigint('1e3'), { $type: 'bigint', value: 1 },
      { $type: 'bigint', value: '1', unit: 'cents' },
      decimal('9'.repeat(39)), decimal('1e38'), decimal('1e-39'),
      decimal(''), decimal('1,5'), decimal('NaN'),
      date('2026-02-30'), date('2023-02-29'), date('2026-13-01'),
      date('2026-1-01'), date('+12026-01-01'),
      local('2026-03-08T01:30:00+05:30'),
      zoned('not-a-timestamp'),
      zoned('2026-03-08T01:30:00+24:00'),
      zoned('2026-03-08T23:59:60Z'),
      zoned('2026-03-08T01:30:00.1234567891Z'),
      { $type: 'timestamp', value: '2026-03-08T01:30:00Z' },
      binary('AAE'), binary('AA==AA=='), binary('_-8='), binary('AA E='),
      { $type: 'binary', base64: 1 },
      double('nan'), double('+Infinity'), double('1.5'), double('infinity'),
      { $type: 'time', microseconds: '86400000000' },
      { $type: 'time', microseconds: '-1' },
      { $type: 'BIGINT', value: '1' },
      { $type: 'uuid', value: '00000000-0000-0000-0000-000000000000' },
    ];
    for (const parameter of malformed) {
      await expectError('SELECT $1 AS v', [parameter], 400,
        'INVALID_ARGUMENT');
    }
    const before = await tableState('typed');
    for (const parameter of [decimal('9'.repeat(39)), date('2026-02-30'),
      binary('AAE')]) {
      await expectError('INSERT INTO typed (id, amount, day, bytes) ' +
        'VALUES (9, $1, $1, $1)', [parameter], 400, 'INVALID_ARGUMENT',
      { mode: 'execute' });
    }
    // Values that parse but do not fit the column are refused too.
    await expectError('INSERT INTO typed (id, tiny) VALUES (9, $1)',
      [decimal('10')], 400, 'INVALID_ARGUMENT', { mode: 'execute' });
    await expectError('INSERT INTO typed (id, at) VALUES (9, $1)',
      [local('2026-03-08T01:30:00')], 400, 'INVALID_ARGUMENT',
      { mode: 'execute' });
    assert.deepEqual(await tableState('typed'), before);
  });

  await t.test('reject bigint parameters outside the signed 64-bit range', async () => {
    for (const value of [2n ** 63n, -(2n ** 63n) - 1n, 10n ** 40n]) {
      await expectError('SELECT $1 AS v', [bigint(value)], 400);
    }
    const response = await post(JSON.stringify({
      query: 'SELECT $1 - 1 AS v',
      namespace: ['bi'],
      parameters: ['PLACEHOLDER'],
    }).replace('"PLACEHOLDER"', String(2n ** 63n)));
    const body = await response.json();
    if (response.status === 200) {
      assert.equal(body.columns[0].type, 'decimal', JSON.stringify(body));
      assert.deepEqual(body.rows, [[decimal(String(2n ** 63n - 1n))]]);
    } else {
      assert.equal(response.status, 400, JSON.stringify(body));
    }
  });

  await t.test('bind nested struct, list, and map parameters', async () => {
    await lake.execute(
      'CREATE TABLE prefs (id INT, pref STRUCT<theme: STRING, size: INT>, ' +
        'tags ARRAY<STRING>, quotas MAP<STRING, BIGINT>)', bi);
    const quota = (entries) => ({
      $type: 'map',
      entries: entries.map(([key, value]) => [key, bigint(value)]),
    });
    const prefRows = [
      [1, { theme: "dark'; --", size: 3 }, ['a', "b'); DROP", null],
        [['rows', 2n ** 53n + 1n], ["'; --", -1n]]],
      [2, { kind: 'struct', fields: { theme: '$1', size: null } }, [],
        []],
      [3, null, null, null],
    ];
    await lake.execute(insertSql('prefs', prefRows, 4),
      bound(prefRows.flatMap(([id, pref, tags, quotas]) => [
        id, pref, tags, quotas && quota(quotas),
      ])));
    snapshotCounts.set('prefs', 1n);
    const struct = (fields) => ({ kind: 'struct', fields });
    const list = (elements) => ({ kind: 'list', elements });
    const map = (entries) => ({ kind: 'map', entries });
    assert.deepEqual(
      await lake.rows('SELECT * FROM prefs ORDER BY id', bi),
      [
        [1, struct({ theme: "dark'; --", size: 3 }),
          list(['a', "b'); DROP", null]),
          map([['rows', 2n ** 53n + 1n], ["'; --", -1n]])],
        [2, struct({ theme: '$1', size: null }), list([]), map([])],
        [3, null, null, null],
      ],
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT id FROM prefs WHERE pref.theme = $1.theme ' +
          "AND tags[1] = $2[1] AND quotas['rows'] = $3['rows']",
        bound([{ theme: "dark'; --" }, ['x', "b'); DROP"],
          quota([['rows', 2n ** 53n + 1n]])])),
      [[1]],
    );
    // Map keys must be present; the column type forbids null keys.
    await expectError('INSERT INTO prefs (id, quotas) VALUES (4, $1)',
      [{ $type: 'map', entries: [[null, bigint(1n)]] }], 400, undefined,
      { mode: 'execute' });
    await expectError('INSERT INTO prefs (id, pref) VALUES (4, $1)',
      [{ theme: 'x', size: 1, admin: true }], 400, undefined,
      { mode: 'execute' });

    const nest = (depth) => {
      let value = 1;
      for (let level = 0; level < depth; level += 1) {
        value = [value];
      }
      return value;
    };
    const [[deep]] = await lake.rows('SELECT $1 AS v', bound([nest(60)]));
    let depth = 0;
    for (let cursor = deep; cursor !== 1; cursor = cursor.elements[0]) {
      depth += 1;
    }
    assert.equal(depth, 60);
    await expectError('SELECT $1 AS v', [nest(70)], 400,
      'INVALID_ARGUMENT');
    const prototypeKeys = JSON.parse(
      '{"__proto__":{"polluted":true},"constructor":"c","toString":"s"}');
    assert.deepEqual(
      await lake.rows('SELECT $1 AS v', bound([prototypeKeys])),
      [[struct(JSON.parse(
        '{"__proto__":{"kind":"struct","fields":{"polluted":true}},' +
          '"constructor":"c","toString":"s"}'))]],
    );
    assert.equal({}.polluted, undefined);
    assert.deepEqual(await tableState('prefs').then(({ rows }) => rows), 3n);
  });

  await t.test('keep user objects shaped like internal values as structs', async () => {
    const schedule = { kind: 'date', day: 5, note: 'weekly digest' };
    assert.deepEqual(
      await lake.rows('SELECT $1.note AS v, $1.kind AS k',
        bound([schedule])),
      [['weekly digest', 'date']],
    );
    const record = {
      $type: 'record',
      entries: [['kind', 'list'], ['elements', ['a']], ['owner', 'ops']],
    };
    assert.deepEqual(
      await lake.rows('SELECT $1.owner AS v', bound([record])),
      [['ops']],
    );
    assert.deepEqual(
      await lake.rows('SELECT $1.every AS v',
        bound([{ kind: 'interval', every: 'P1D' }])),
      [['P1D']],
    );
  });

  await t.test('page, filter, and time travel with parameters', async () => {
    const ids = customers.map(({ id }) => id);
    const pages = [];
    for (let offset = 0; ; offset += 7) {
      const page = await lake.rows(
        'SELECT id FROM customers ORDER BY id LIMIT $1 OFFSET $2',
        bound([7, offset]));
      if (page.length === 0) {
        break;
      }
      pages.push(page.map(([id]) => id));
    }
    assert.equal(pages.length, Math.ceil(ids.length / 7));
    assert.deepEqual(pages.flat(), ids);
    assert.deepEqual(
      await lake.rows('SELECT id FROM customers ORDER BY id LIMIT $1',
        bound([bigint(2n)])),
      ids.slice(0, 2).map((id) => [id]),
    );
    assert.deepEqual(
      await lake.rows('SELECT id FROM customers ORDER BY id LIMIT $1',
        bound([0])),
      [],
    );
    for (const limit of [-1, '5', 2.5, null, bigint(2n ** 53n + 1n),
      bigint(2n ** 63n - 1n)]) {
      await expectError('SELECT id FROM customers LIMIT $1', [limit], 400,
        'INVALID_ARGUMENT');
    }
    // A parameter in ORDER BY is a constant, not a column ordinal.
    assert.deepEqual(
      await lake.rows('SELECT id FROM customers ORDER BY $1 DESC, id',
        bound([2])),
      ids.map((id) => [id]),
    );

    const random = seededRandom(2_727_27);
    const candidates = Array.from({ length: 150 }, () => {
      const id = random.pick(ids);
      if (random.chance(0.1)) {
        return String(id);
      }
      return random.chance(0.5) ? -random.integer(1, 99) : bigint(id);
    });
    const wanted = new Set(candidates.map((value) =>
      BigInt(typeof value === 'object' ? value.value : value)));
    const inList = candidates.map((_, index) => `$${index + 1}`).join(', ');
    assert.deepEqual(
      await lake.rows(
        `SELECT id FROM customers WHERE id IN (${inList}) ORDER BY id`,
        bound(candidates)),
      ids.filter((id) => wanted.has(id)).map((id) => [id]),
    );
    assert.deepEqual(
      await lake.rows(
        `SELECT COUNT(*) FROM customers WHERE id NOT IN (${inList})`,
        bound(candidates)),
      [[BigInt(ids.filter((id) => !wanted.has(id)).length)]],
    );
    assert.deepEqual(
      await lake.rows(
        `SELECT COUNT(*) FROM customers WHERE id NOT IN (${inList}, $151)`,
        bound([...candidates, null])),
      [[0n]],
    );
    await expectError('SELECT id FROM customers WHERE id IN ($1)',
      [[1, 2]], 400, 'INVALID_ARGUMENT');

    const firstCount = [[BigInt(firstLoad.length)]];
    const snapshotId = firstSnapshot['snapshot-id'];
    const asOf = 'SELECT COUNT(*) FROM customers VERSION AS OF $1';
    assert.deepEqual(await lake.rows(asOf, bound([bigint(snapshotId)])),
      firstCount);
    assert.deepEqual(await lake.rows(asOf, bound(['q3-close'])), firstCount);
    // A raw JSON integer keeps every digit of the snapshot ID.
    const raw = await post(
      `{"query":"${asOf}","namespace":["bi"],` +
        `"parameters":[${snapshotId}]}`);
    assert.equal(raw.status, 200);
    assert.deepEqual((await raw.json()).rows, [[bigint(firstLoad.length)]]);
    // A client that parsed the ID into a double sends a different number;
    // it must miss cleanly instead of reading another snapshot.
    const rounded = Number(snapshotId);
    if (BigInt(rounded) === BigInt(snapshotId)) {
      assert.deepEqual(await lake.rows(asOf, bound([rounded])), firstCount);
    } else {
      await expectError(asOf, [rounded], 404, 'SNAPSHOT_NOT_FOUND');
    }
    await expectError(asOf, ["q3-close' OR '1'='1"], 404,
      'SNAPSHOT_NOT_FOUND');
    for (const target of ['', null, 1.5, decimal('1'), true]) {
      await expectError(asOf, [target], 400, 'INVALID_ARGUMENT');
    }
    const atTime = 'SELECT COUNT(*) FROM customers TIMESTAMP AS OF $1';
    const committed = Number(firstSnapshot['timestamp-ms']);
    assert.deepEqual(
      await lake.rows(atTime, bound([zoned(atIndiaOffset(committed))])),
      firstCount,
    );
    assert.deepEqual(
      await lake.rows(atTime, bound([zoned('2999-01-01T00:00:00Z')])),
      [[BigInt(customers.length)]],
    );
    await expectError(atTime, [zoned('2000-01-01T00:00:00Z')], 404,
      'SNAPSHOT_NOT_FOUND');
    await expectError(atTime, ['not a time'], 400, 'INVALID_ARGUMENT');
  });

  await t.test('confine the namespace field to safe, existing namespaces', async () => {
    await catalog.createNamespace(sandbox);
    await lake.execute('CREATE TABLE customers (id BIGINT)',
      { namespace: sandbox });
    await lake.execute('INSERT INTO customers VALUES ($1)',
      { namespace: sandbox, parameters: [bigint(1n)] });
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM customers',
        { namespace: sandbox }),
      [[1n]],
    );
    const count = (namespace) => post(JSON.stringify({
      query: 'SELECT COUNT(*) FROM customers',
      namespace,
    }));
    for (const namespace of [
      ['..'], ['bi', '..'], ['bi/../x'], ['bi\\x'], ['bi\u0000'], ['\t'],
      [], [''], ['   '], 'bi', [1], [['bi']], { 0: 'bi' },
    ]) {
      const response = await count(namespace);
      const body = await response.json();
      assert.equal(response.status, 400, JSON.stringify(namespace));
      assert.equal(body.rows, undefined);
    }
    for (const namespace of [
      ['BI'], ['bi', 'nested'], ['__proto__'], ['constructor'], ['bi '],
      ["bi'"],
    ]) {
      const response = await count(namespace);
      assert.equal(response.status, 404, JSON.stringify(namespace));
      await response.body?.cancel();
    }
    assert.equal({}.polluted, undefined);
  });

  await t.test('leave every table exactly as the intended statements did', async () => {
    assert.deepEqual(
      (await catalog.listTables(['bi'])).map(({ name }) => name).sort(),
      ['audit', 'customers', 'prefs', 'products', 'typed'],
    );
    assert.deepEqual(
      (await catalog.listTables(sandbox)).map(({ name }) => name),
      ['customers'],
    );
    const expectedRows = {
      customers: BigInt(customers.length),
      audit: BigInt(audit.length),
      products: BigInt(skus.length),
      typed: 3n,
      prefs: 3n,
    };
    for (const [name, rows] of Object.entries(expectedRows)) {
      const state = await tableState(name);
      assert.deepEqual(
        [state.rows, state.snapshots],
        [rows, snapshotCounts.get(name)],
        name,
      );
    }
    assert.deepEqual(
      await lake.rows(
        'SELECT id, name, segment, balance FROM customers ORDER BY id', bi),
      customerRows(),
    );
    assert.equal(lake.server.getMetrics().activeSqlRequests, 0);
    const health = await fetch(`${lake.base}/health`);
    assert.equal(health.status, 200);
    await health.body?.cancel();
    lake.assertNoServerErrors();
  });
});
