// Reference port of test/scenarios/27-sql-parameter-binding-and-injection
// .test.mjs: a BI API that forwards user input to Spark SQL (Iceberg Java)
// on Apache Polaris.
//
// Same story, seeds, data, and oracle: hostile search strings, LIKE
// wildcards, typed values at their limits, nested values, paging, and time
// travel must return exactly the intended rows or fail cleanly, and every
// table must end as the intended statements left it. What differs:
// - The Spark shim inlines `$n` parameters as SQL literals (strings with
//   backslash escapes, `BD` decimals, `X''` binaries). Hostile strings
//   still travel as parameters, so each check exercises Spark's literal
//   parser on them. Typed values that the original binds through the
//   catalog's parameter codec are written here as Spark literals
//   (`L` bigints, `TIMESTAMP '...+05:30'`, `X'..'`, `named_struct`, `array`,
//   `map`), so Spark itself parses their limits and offsets.
// - Steps that only test the parameter codec or the SQL endpoint (placeholder
//   numbering, malformed typed values, parameter type inference, objects
//   shaped like codec tags, nesting limits, the `namespace` request field)
//   are HARNESS skips or omitted with a comment: the shim is not under test.
// - Spark names its errors with its own condition codes and the shim maps
//   them to statuses (CAST_INVALID_INPUT and overflows are 422, an unknown
//   snapshot is an Iceberg ValidationException, 400); the port checks the
//   class of the status and the Spark condition instead of the catalog's
//   codes. Metadata tables are qualified (`bi.customers.snapshots`).
// - The sandbox namespace whose name is an injection string is its own
//   subtest, which also holds the original's final check of its tables.
// - With Spark's defaults, `${...}` inside an inlined string literal is
//   replaced by variable substitution, so every statement here runs with
//   spark.sql.variable.substitute=false; the default behaviour is recorded
//   as an UNSUPPORTED subtest.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeSqlValue,
  money,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

// Spark rewrites `${...}` everywhere in the statement text, string
// literals included, unless variable substitution is off (see below).
const noSubstitution = { 'spark.sql.variable.substitute': 'false' };
const bi = { namespace: ['bi'], sparkConf: noSubstitution };
const sandbox = ["bi'; DROP TABLE customers; --"];
const inSandbox = { namespace: sandbox, sparkConf: noSubstitution };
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

/** Spark's own literal for a typed value (Spark parses it, not the shim). */
function sparkLiteral(value) {
  switch (value.$type) {
    case 'bigint':
      return `${value.value}L`;
    case 'decimal':
      return `${value.value}BD`;
    case 'date':
      return `DATE '${value.value}'`;
    case 'timestamp':
      return value.withTimeZone
        ? `TIMESTAMP_LTZ '${value.value}'`
        : `TIMESTAMP_NTZ '${value.value}'`;
    case 'binary':
      return `X'${Buffer.from(value.base64, 'base64').toString('hex')}'`;
    case 'double':
      return `CAST('${value.value}' AS DOUBLE)`;
    default:
      return assert.fail(`no Spark literal for ${show(value)}`);
  }
}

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

/** The UTC wall clock of an instant, as the shim encodes TIMESTAMP_LTZ. */
function utc(text) {
  return new Date(Date.parse(text)).toISOString().replace(/\.000Z$/u, '');
}

// Formats an epoch millisecond instant at a fixed +05:30 offset.
function atIndiaOffset(epochMs) {
  const shifted = new Date(epochMs + 330 * 60_000).toISOString();
  return `${shifted.slice(0, 23)}+05:30`;
}

/** The shim tags maps `$type: 'map'`; the original's codec says `kind`. */
function mapValue(value) {
  return value === null
    ? null
    : { kind: 'map', entries: decodeSqlValue(value.entries) };
}

test('27 reference: SQL parameter binding and injection through a BI API', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const { firstLoad, hostile } = directory();
  const customers = [...firstLoad, ...hostile].sort(byId);
  const audit = hostile.map(({ id, name }) => ({ id, note: name }));
  const snapshotCounts = new Map();
  let firstSnapshot;

  const bound = (parameters, options = {}) =>
    ({ ...bi, ...options, parameters });
  /** A clean refusal: a 4xx and, when given, the Spark condition. */
  const expectError = async (sql, parameters, statuses, code, options) => {
    const failure = await lake.sqlFailure(sql, bound(parameters, options));
    assert.ok(statuses.includes(failure.status),
      `${sql} ${show(parameters)}: ${show(failure)}`);
    if (code) {
      assert.ok(String(failure.error.code).startsWith(code),
        `${sql} ${show(parameters)}: ${failure.error.code}`);
    }
    return failure.error;
  };
  const tableState = async (name) => {
    const [[rows]] = await lake.rows(`SELECT COUNT(*) FROM ${name}`, bi);
    const [[snapshots]] = await lake.rows(
      `SELECT COUNT(*) FROM bi.${name}.snapshots`, bi);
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
    // Spark has no dollar-quoted strings, so the original's `$$$2$$`
    // column is left out.
    assert.deepEqual(
      await lake.rows("SELECT $1 AS a, '$2' AS b -- $3", bound(['x'])),
      [['x', '$2']],
    );
    assert.deepEqual(
      await lake.rows('SELECT $1 AS v /* $2 */', bound(['x'])),
      [['x']],
    );
    await expectError('SELECT `$2` FROM customers', ['x', 'y'], [400],
      'UNRESOLVED_COLUMN');
    const after = await tableState('customers');
    assert.deepEqual(after, before);
  });

  await t.test('keep ${...} inside hostile values verbatim with Spark defaults', {
    skip: 'UNSUPPORTED Spark: spark.sql.variable.substitute (default true, ' +
      'documented) rewrites ${...} in the whole statement text before ' +
      "parsing, string literals included: '$1 $2 $$x$$ ${3}' is stored as " +
      "'$1 $2 $$x$$ ', and '${env:HOME}' or '${system:user.name}' inside a " +
      'literal returns the driver\'s environment; anything that inlines ' +
      'user text must turn it off, as this port does for every statement',
  }, () => {});

  await t.test('write hostile values with parameterized DML', {
    todo: 'BUG Iceberg Spark: a DELETE and an UPDATE whose filters match ' +
      'no row still commit an empty snapshot each (audit goes from 2 to 4 ' +
      'snapshots), as in test/reference/08 and 20',
  }, async () => {
    const before = await tableState('audit');
    const rewritten = "x' WHERE 1=1; --";
    await lake.execute('UPDATE audit SET note = $1 WHERE id = $2',
      bound([rewritten, audit[0].id]));
    audit[0].note = rewritten;
    const updated = await tableState('audit');
    assert.equal(updated.snapshots, before.snapshots + 1n);
    snapshotCounts.set('audit', updated.snapshots);
    // Neither DML statement below matches a row, so no commit happens.
    await lake.execute('DELETE FROM audit WHERE note = $1',
      bound(["' OR 1=1 --"]));
    await lake.execute('UPDATE audit SET note = $1 WHERE id = $2',
      bound(['never', bigint(2n ** 63n - 1n)]));
    assert.deepEqual(
      await lake.rows('SELECT id, note FROM audit ORDER BY id', bi),
      audit.map(({ id, note }) => [id, note]),
    );
    assert.deepEqual(await tableState('audit'), updated);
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
      ['abc\\'], [400], 'INVALID_FORMAT.ESC_AT_THE_END');
    // The original also refuses `ESCAPE $2`; the shim inlines $2 as the
    // literal '!', so Spark never sees a parameter there (HARNESS).
  });

  await t.test('keep placeholder numbering strict', {
    skip: 'HARNESS: `$n` placeholders are found and numbered by the Spark ' +
      'shim, which inlines literals before Spark parses the statement',
  }, () => {});

  await t.test('bind typed parameters exactly at their limits', async () => {
    await lake.execute(
      'CREATE TABLE typed (id INT, big BIGINT, amount DECIMAL(38,0), ' +
        'tiny DECIMAL(38,37), at TIMESTAMP_LTZ, wall TIMESTAMP_NTZ, ' +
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
    // Spark parses every typed literal itself, offsets included.
    await lake.execute('INSERT INTO typed VALUES ' + rows.map(([
      id, big, amount, tiny, at, wall, day, bytes, score,
    ]) => `(${[
      String(id), bigint(big), decimal(amount), decimal(tiny), zoned(at),
      local(wall), date(day), binary(bytes), double(score),
    ].map((value) => (typeof value === 'string'
      ? value : sparkLiteral(value))).join(', ')})`).join(', '), bi);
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

    const probe = async (column, value) => (await lake.rows(
      `SELECT id FROM typed WHERE ${column} = ${sparkLiteral(value)} ` +
        'ORDER BY id', bi,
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
    await expectError(
      `SELECT ${sparkLiteral(decimal(nines))} * ` +
        `${sparkLiteral(decimal(nines))} AS v`,
      [], [422], 'NUMERIC_VALUE_OUT_OF_RANGE');
    await expectError(`SELECT ${sparkLiteral(bigint(edgeIds[1]))} + 1 AS v`,
      [], [422], 'ARITHMETIC_OVERFLOW');
  });

  await t.test('reuse one statement with differently typed parameters', async () => {
    // The original's first half asks the parameter codec to type `$1 + $2`
    // for each binding (HARNESS: the shim inlines literals, and Spark types
    // each literal on its own). Kept: how a BIGINT key compares with values
    // of other types once they reach Spark.
    const lookup = async (literal) => (await lake.rows(
      `SELECT id FROM customers WHERE id = ${literal}`, bi,
    )).map(([id]) => id);
    for (const literal of ['7', "'7'", "' 7'", "'07'", '7L', '7.0BD']) {
      assert.deepEqual(await lookup(literal), [7n], literal);
    }
    // A fractional key matches nothing instead of being truncated.
    for (const literal of ['7.5', '7.5BD', "CAST('7.5' AS DOUBLE)", 'NULL']) {
      assert.deepEqual(await lookup(literal), [], literal);
    }
    // ANSI casts fail with CAST_INVALID_INPUT, which the shim maps to 422.
    for (const literal of ["'7e0'", "'seven'", 'TRUE', "DATE '2026-01-07'"]) {
      await expectError(`SELECT id FROM customers WHERE id = ${literal}`,
        [], [400, 422]);
    }
  });

  await t.test('reject malformed typed parameters with a clean 400', {
    skip: 'HARNESS: malformed `$type` values (leading zeros, 1e3, bad ' +
      'base64, 24:00 offsets, ...) are validated by the parameter codec; ' +
      'the Spark shim parses them with java.time/BigDecimal/Base64 before ' +
      'Spark sees a literal',
  }, () => {});

  await t.test('refuse typed values that do not fit the column', async () => {
    // The tail of the original's malformed-parameter subtest: values that
    // parse but do not fit the column are refused, and nothing commits.
    const before = await tableState('typed');
    await expectError('INSERT INTO typed (id, tiny) VALUES (9, 10BD)', [],
      [400, 422], 'CAST_OVERFLOW_IN_TABLE_INSERT', { mode: 'execute' });
    assert.deepEqual(await tableState('typed'), before);
  });

  await t.test('refuse a wall-clock timestamp for an instant column', {
    skip: 'UNSUPPORTED Spark: ANSI store assignment casts TIMESTAMP_NTZ ' +
      'into a TIMESTAMP_LTZ column in the session time zone (documented), ' +
      'so INSERT INTO typed (id, at) VALUES (9, TIMESTAMP_NTZ ...) commits',
  }, () => {});

  await t.test('reject bigint parameters outside the signed 64-bit range', async () => {
    // A typed BIGINT literal (`L`) must fit in 64 bits.
    for (const value of [2n ** 63n, -(2n ** 63n) - 1n, 10n ** 40n]) {
      await expectError(`SELECT ${value}L AS v`, [], [400],
        'INVALID_NUMERIC_LITERAL_RANGE');
    }
    // An untyped integer literal may widen to a decimal or be refused.
    const response = await lake.sqlRequest(
      `SELECT ${2n ** 63n} - 1 AS v`, bi);
    const body = await response.json();
    if (response.status === 200) {
      assert.match(body.columns[0].type, /^decimal/u, JSON.stringify(body));
      assert.deepEqual(body.rows, [[decimal(String(2n ** 63n - 1n))]]);
    } else {
      assert.equal(response.status, 400, JSON.stringify(body));
    }
  });

  await t.test('bind nested struct, list, and map parameters', async () => {
    await lake.execute(
      'CREATE TABLE prefs (id INT, pref STRUCT<theme: STRING, size: INT>, ' +
        'tags ARRAY<STRING>, quotas MAP<STRING, BIGINT>)', bi);
    // Spark constructors carry the nesting; the hostile strings are still
    // parameters.
    await lake.execute(
      "INSERT INTO prefs VALUES (1, named_struct('theme', $1, 'size', 3), " +
        "array('a', $2, NULL), map('rows', $3, $4, $5)), " +
        "(2, named_struct('theme', '$1', 'size', CAST(NULL AS INT)), " +
        'CAST(array() AS ARRAY<STRING>), ' +
        'CAST(map() AS MAP<STRING, BIGINT>)), (3, NULL, NULL, NULL)',
      bound(["dark'; --", "b'); DROP", bigint(2n ** 53n + 1n), "'; --",
        bigint(-1n)]),
    );
    snapshotCounts.set('prefs', 1n);
    const struct = (fields) => ({ kind: 'struct', fields });
    const list = (elements) => ({ kind: 'list', elements });
    const map = (entries) => ({ kind: 'map', entries });
    assert.deepEqual(
      (await lake.rows('SELECT * FROM prefs ORDER BY id', bi))
        .map(([id, pref, tags, quotas]) => [id, pref, tags,
          mapValue(quotas)]),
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
        "SELECT id FROM prefs WHERE pref.theme = named_struct('theme', $1)" +
          ".theme AND tags[1] = array('x', $2)[1] " +
          "AND quotas['rows'] = map('rows', $3)['rows']",
        bound(["dark'; --", "b'); DROP", bigint(2n ** 53n + 1n)])),
      [[1]],
    );
    // Map keys must be present; the column type forbids null keys.
    await expectError('INSERT INTO prefs (id, quotas) VALUES (4, ' +
      'map(NULL, 1L))', [], [400], undefined, { mode: 'execute' });
    await expectError('INSERT INTO prefs (id, pref) VALUES (4, ' +
      "named_struct('theme', 'x', 'size', 1, 'admin', true))", [], [400],
    'INCOMPATIBLE_DATA_FOR_TABLE', { mode: 'execute' });

    // The original's 60/70-level nesting limit belongs to the parameter
    // codec (HARNESS). Prototype-named fields stay ordinary struct fields.
    const prototypeKeys = await lake.rows(
      "SELECT named_struct('__proto__', named_struct('polluted', true), " +
        "'constructor', 'c', 'toString', 's') AS v", bi);
    assert.deepEqual(
      prototypeKeys,
      [[struct(JSON.parse(
        '{"__proto__":{"kind":"struct","fields":{"polluted":true}},' +
          '"constructor":"c","toString":"s"}'))]],
    );
    assert.equal({}.polluted, undefined);
    assert.deepEqual(await tableState('prefs').then(({ rows }) => rows), 3n);
  });

  await t.test('keep user objects shaped like internal values as structs', {
    skip: 'HARNESS: whether `{kind: "date"}` or `{$type: "record"}` is a ' +
      'struct or a codec tag is decided by the parameter codec; the shim ' +
      'refuses object parameters it does not know',
  }, () => {});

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
      await expectError('SELECT id FROM customers LIMIT $1', [limit], [400],
        'INVALID_LIMIT_LIKE_EXPRESSION');
    }
    // The original's `ORDER BY $1` is a constant there; inlined by the
    // shim it becomes a column ordinal (HARNESS), so it is left out.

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
    // A list bound to one placeholder and a raw JSON integer parameter are
    // parameter-codec checks (HARNESS) and are left out.

    const firstCount = [[BigInt(firstLoad.length)]];
    const snapshotId = firstSnapshot['snapshot-id'];
    const asOf = 'SELECT COUNT(*) FROM customers VERSION AS OF $1';
    assert.deepEqual(await lake.rows(asOf, bound([bigint(snapshotId)])),
      firstCount);
    assert.deepEqual(await lake.rows(asOf, bound(['q3-close'])), firstCount);
    // A client that parsed the ID into a double sends a different number;
    // it must miss cleanly instead of reading another snapshot. Iceberg
    // reports the unknown id as a ValidationException (400 in the shim).
    const rounded = Number(snapshotId);
    if (BigInt(rounded) === BigInt(snapshotId)) {
      assert.deepEqual(await lake.rows(asOf, bound([rounded])), firstCount);
    } else {
      const error = await expectError(asOf, [bigint(BigInt(rounded))],
        [400, 404]);
      assert.ok(error.message.includes(String(BigInt(rounded))),
        error.message);
    }
    await expectError(asOf, ["q3-close' OR '1'='1"], [400, 404]);
    for (const target of ['', null, 1.5, decimal('1'), true]) {
      await expectError(asOf, [target], [400]);
    }
    // Spark parses the offset of the time travel timestamp itself.
    const atTime = (literal) =>
      `SELECT COUNT(*) FROM customers TIMESTAMP AS OF '${literal}'`;
    const committed = Number(firstSnapshot['timestamp-ms']);
    assert.deepEqual(await lake.rows(atTime(atIndiaOffset(committed)), bi),
      firstCount);
    assert.deepEqual(await lake.rows(atTime('2999-01-01T00:00:00Z'), bi),
      [[BigInt(customers.length)]]);
    const tooEarly = await expectError(atTime('2000-01-01T00:00:00Z'), [],
      [400, 404]);
    assert.match(tooEarly.message, /Cannot find a snapshot older than/u);
    await expectError(atTime('not a time'), [], [400],
      'INVALID_TIME_TRAVEL_TIMESTAMP_EXPR');
  });

  await t.test('query a sandbox namespace whose name is an injection string', {
    todo: 'BUG Polaris: the default namespace location is built by string ' +
      'concatenation and parsed as a java.net.URI, so the legal name ' +
      '"bi\'; DROP TABLE customers; --" (it contains spaces) is refused ' +
      'with 400 "Illegal character in path", as in test/reference/19',
  }, async () => {
    await catalog.createNamespace(sandbox);
    await lake.execute('CREATE TABLE customers (id BIGINT)', inSandbox);
    await lake.execute('INSERT INTO customers VALUES ($1)',
      { ...inSandbox, parameters: [bigint(1n)] });
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM customers', inSandbox),
      [[1n]],
    );
    // From the original's final check.
    assert.deepEqual(
      (await catalog.listTables(sandbox)).map(({ name }) => name),
      ['customers'],
    );
  });

  await t.test('confine the namespace field to safe, existing namespaces', {
    skip: 'HARNESS: the `namespace` request field belongs to the SQL ' +
      'endpoint; the Spark shim quotes each part for USE and falls back ' +
      'to the catalog root when it does not exist',
  }, () => {});

  await t.test('leave every table exactly as the intended statements did', {
    todo: 'BUG Iceberg Spark: the empty DELETE and UPDATE snapshots above ' +
      'leave `audit` with 4 snapshots instead of 2',
  }, async () => {
    assert.deepEqual(
      (await catalog.listTables(['bi'])).map(({ name }) => name).sort(),
      ['audit', 'customers', 'prefs', 'products', 'typed'],
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT id, name, segment, balance FROM customers ORDER BY id', bi),
      customerRows(),
    );
    const health = await fetch(`${lake.state.spark}/health`);
    assert.equal(health.status, 200);
    await health.body?.cancel();
    lake.assertNoServerErrors();
    const expectedRows = {
      customers: BigInt(customers.length),
      audit: BigInt(audit.length),
      products: BigInt(skus.length),
      typed: 3n,
      prefs: 3n,
    };
    const actual = {};
    const expected = {};
    for (const [name, rows] of Object.entries(expectedRows)) {
      const state = await tableState(name);
      actual[name] = [state.rows, state.snapshots];
      expected[name] = [rows, snapshotCounts.get(name)];
    }
    assert.deepEqual(actual, expected);
  });
});
