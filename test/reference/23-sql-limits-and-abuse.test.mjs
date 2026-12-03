// Reference workflow 23: Spark SQL under hostile and careless traffic.
//
// The same drill as test/workflows/23, run against Spark SQL with the
// Iceberg Java runtime and Apache Polaris. Runaway notebooks send generated
// IN lists, deeply nested expressions, recursive CTEs without a stop
// condition, regexes copied from Stack Overflow, and multi-statement text.
// Every bad request must fail with a clean error and never wedge the
// engine, and the next well-behaved query must succeed. Writes must stay
// impossible for a read-only principal.
//
// The trio enforces per-request limits in its HTTP SQL endpoint (result,
// scan, memory, length, token, timeout, and queue limits). Spark has no such
// endpoint, so those checks are UNSUPPORTED here; request-validation checks
// that only exercise the shim are HARNESS skips. The read-only deployment
// becomes a Polaris principal that can only read.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const lab = { namespace: ['lab'] };
const events = { namespace: ['lab'], name: 'events' };
const rowSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'k', required: true, type: 'int' },
    { id: 3, name: 's', required: true, type: 'string' },
  ],
};

async function expectError(response, status, code) {
  const body = await response.json();
  assert.equal(response.status, status, JSON.stringify(body));
  assert.equal(typeof body.error?.type, 'string');
  if (code) {
    assert.equal(body.error.code, code, JSON.stringify(body));
  }
  assert.equal(body.rows, undefined);
  return body.error;
}

function rows(count, offset, random) {
  return Array.from({ length: count }, (_, index) => ({
    id: BigInt(offset + index),
    k: index % 7,
    s: `r${random.integer(0, 1_000_000)}`,
  }));
}

test('23 reference: Spark SQL under runaway and hostile requests', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(2323);
  const query = (sql, options = {}) =>
    lake.sqlRequest(sql, { ...lab, ...options });

  await t.test('seed tables for the limit drill', async () => {
    await catalog.createNamespace(['lab']);
    await catalog.createTable(events, rowSchema);
    await catalog.append(events, rows(3_000, 0, random));
    await catalog.append(events, rows(3_000, 3_000, random));
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM events', lab);
    assert.equal(count, 6_000n);
  });

  await t.test('cap result rows, scanned rows, and working memory', {
    skip: 'UNSUPPORTED Spark: no per-query result-row, scanned-row, or ' +
      'working-memory limits; SELECT * returns all 6,000 rows',
  }, () => {});

  await t.test('run long statements and generated IN lists correctly',
    async () => {
      // No length or token limits: a 25,000-character literal and a
      // 3,500-item IN list both run.
      assert.deepEqual(
        await lake.rows(`SELECT LENGTH('${'x'.repeat(25_000)}') AS v`, lab),
        [[25_000]],
      );
      const ids = Array.from({ length: 3_500 }, (_, index) => index);
      const [[matched]] = await lake.rows(
        `SELECT COUNT(*) FROM events WHERE id IN (${ids})`, lab);
      assert.equal(matched, 3_500n);
      const [[nested]] = await lake.rows(
        `SELECT ${'('.repeat(300)}1${')'.repeat(300)} AS v`, lab);
      assert.equal(nested, 1);
      const [[shallow]] = await lake.rows(
        `SELECT ${'ABS('.repeat(200)}-7${')'.repeat(200)} AS v`,
        lab,
      );
      assert.equal(shallow, 7);
    });

  await t.test('reject 5,000-deep nesting with a clean error', {
    todo: 'BUG Spark: SELECT ((((…1…))))) nested 3,000+ levels throws a ' +
      'raw java.lang.StackOverflowError instead of the ' +
      'FAILED_TO_PARSE_TOO_COMPLEX error; around 1,000 levels the outcome ' +
      'varies with JIT state (200, 400, or StackOverflowError)',
  }, async () => {
    const response = await query(
      `SELECT ${'('.repeat(5_000)}1${')'.repeat(5_000)} AS v`);
    const body = await response.json();
    assert.ok(
      response.status === 400 || response.status === 422,
      `nesting 5000 returned ${response.status}: ${body.error?.type}`,
    );
    assert.equal(typeof body.error.code, 'string');
  });

  await t.test('stop recursive CTE bombs at the recursion limit',
    async () => {
      const counter = (level) =>
        'WITH RECURSIVE r(n)' +
        (level === undefined ? '' : ` MAX RECURSION LEVEL ${level}`) +
        ' AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) ' +
        'SELECT COUNT(*) FROM r';
      const unbounded = await expectError(
        await query(counter()), 400, 'RECURSION_LEVEL_LIMIT_EXCEEDED');
      assert.match(unbounded.message, /limit 100 reached/u);
      // Spark has no server-wide cap: a binding may raise its own level,
      // and an endless recursion still stops at that level.
      const raised = await expectError(
        await query(counter(1_000)), 400, 'RECURSION_LEVEL_LIMIT_EXCEEDED');
      assert.match(raised.message, /limit 1000 reached/u);
      const bounded = await lake.rows(
        'WITH RECURSIVE r(n) MAX RECURSION LEVEL 40 AS (SELECT 1 ' +
          'UNION ALL SELECT n + 1 FROM r WHERE n < 40) ' +
          'SELECT COUNT(*), SUM(n) FROM r',
        lab,
      );
      assert.deepEqual(bounded, [[40n, 820n]]);
    });

  await t.test('evaluate catastrophic regexes quickly', async () => {
    // java.util.regex in JDK 21 short-circuits these nested quantifiers.
    const started = performance.now();
    const [[backtrack, rlike]] = await lake.rows(
      "SELECT COUNT_IF(REGEXP_LIKE(REPEAT('a', 64) || s, '^(a+)+$')), " +
        "COUNT_IF(s RLIKE '^(r|r[0-9])+(x+x+)+y$') FROM events WHERE k = 0",
      lab,
    );
    assert.equal(backtrack, 0n);
    assert.equal(rlike, 0n);
    assert.ok(performance.now() - started < 10_000);
  });

  await t.test('match a long input against an alternation loop', {
    todo: 'BUG Spark: REGEXP_LIKE uses java.util.regex, whose recursive ' +
      'matcher throws StackOverflowError for ^(a|aa)+$ on a 15,000-char ' +
      'input; the error surfaces as an internal error, not a result',
  }, async () => {
    try {
      const [[long]] = await lake.rows(
        "SELECT REGEXP_LIKE(REPEAT('a', 15000) || '!', '^(a|aa)+$') AS v",
        lab,
      );
      assert.equal(long, false);
    } finally {
      lake.takeServerErrors();
    }
  });

  await t.test('time out a runaway join and release its slot', {
    skip: 'UNSUPPORTED Spark: no per-statement timeout for SQL queries',
  }, () => {});

  await t.test('shed load with 429 when every slot is busy', {
    skip: 'UNSUPPORTED Spark: no SQL admission control; jobs queue in the ' +
      'scheduler instead of being rejected',
  }, () => {});

  await t.test('reject malformed requests before the engine runs', {
    skip: 'HARNESS: request validation belongs to an HTTP SQL endpoint; ' +
      'the reference shim only forwards statements to Spark',
  }, () => {});

  await t.test('bind thousands of parameters and reject missing ones', {
    skip: 'HARNESS: the shim inlines $n parameters as literals; Spark\'s ' +
      'own positional markers are a Scala/Java API, not part of SQL text',
  }, () => {});

  await t.test('refuse multi-statement text', async () => {
    // spark.sql() parses one statement; BEGIN ... END scripts are a
    // separate, explicit SQL scripting feature.
    for (const sql of [
      'SELECT 1; DROP TABLE events',
      "SELECT 1; INSERT INTO events VALUES (1, 1, 'x')",
    ]) {
      await expectError(
        await query(sql, { mode: 'execute' }), 400, 'PARSE_SYNTAX_ERROR');
    }
    for (const harmless of [
      "SELECT 'a;b' AS v",
      'SELECT 1 AS v -- ; DROP TABLE events',
      "SELECT 1 AS v /* ; INSERT INTO events VALUES (5, 5, '5') */",
    ]) {
      assert.equal((await lake.rows(harmless, lab)).length, 1);
    }
    const metadata = await catalog.loadTableMetadata(events);
    assert.equal(metadata.metadata.snapshots.length, 2);
    assert.equal(metadata.metadata.schemas.length, 1);
    assert.equal(await catalog.countRows(events), 6_000n);
  });

  await t.test('keep a read-only principal read-only', async () => {
    const reader = await lake.principal('reader', [
      { type: 'catalog', privilege: 'CATALOG_READ_PROPERTIES' },
      { type: 'namespace', namespace: ['lab'],
        privilege: 'NAMESPACE_READ_PROPERTIES' },
      { type: 'namespace', namespace: ['lab'], privilege: 'TABLE_LIST' },
      { type: 'namespace', namespace: ['lab'], privilege: 'TABLE_READ_DATA' },
    ]);
    const asReader = { ...lab, mode: 'execute', token: reader.token };
    for (const sql of [
      "INSERT INTO events VALUES (99, 1, 'x')",
      'CREATE TABLE lab.copy USING iceberg AS SELECT * FROM events',
      'DELETE FROM events WHERE id = 0',
      "CALL system.rewrite_manifests(table => 'lab.events')",
    ]) {
      const response = await lake.sqlRequest(sql, asReader);
      const body = await response.json();
      assert.equal(response.status, 403, `${sql}: ${JSON.stringify(body)}`);
    }
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM events',
        { ...lab, token: reader.token }),
      [[6_000n]],
    );
    assert.deepEqual(await catalog.listTables(['lab']), [events]);
    assert.equal(
      (await catalog.loadTableMetadata(events)).metadata.snapshots.length, 2);
  });

  await t.test('finish the drill with a healthy engine', async () => {
    const health = await fetch(`${lake.state.spark}/health`);
    assert.equal(health.status, 200);
    await health.body?.cancel();
    assert.deepEqual(await lake.rows('SELECT 1 AS v', lab), [[1]]);
    lake.assertNoServerErrors();
  });
});
