// Workflow 23: the SQL endpoint under hostile and careless traffic.
//
// A shared SQL endpoint is a magnet for runaway notebooks: SELECT * on a
// large table, accidental cartesian joins, recursive CTEs without a stop
// condition, regexes copied from Stack Overflow, generated IN lists, and
// scripts that hammer the endpoint in parallel. The platform team configures
// tight limits and runs a drill: every bad request must fail fast with a
// typed 4xx/5xx error body, never crash or wedge the server, and the next
// well-behaved query must succeed. Writes must stay impossible through query
// mode, multi-statement tricks, or a deployment with SQL writes disabled.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  engineerToken,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const limits = {
  http: { maxRequestBodyBytes: 64 * 1024 },
  sql: {
    query: {
      maxResultRows: 500,
      maxScannedRows: 8_000,
      maxWorkingMemoryBytes: 4 * 1024 * 1024,
      maxSqlLength: 20_000,
      maxSqlTokens: 3_000,
      maxRecursionLevel: 50,
    },
  },
};
// A second deployment runs the timeout and load-shedding drills, so a slow
// CI machine cannot push the ordinary queries above into a timeout.
const busyLimits = {
  sql: { timeoutMs: 1_000, maxConcurrentRequests: 2, maxQueuedRequests: 0 },
};
const lab = { namespace: ['lab'] };
const events = { namespace: ['lab'], name: 'events' };
const dimension = { namespace: ['lab'], name: 'dim' };
const rowSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'k', required: true, type: 'int' },
    { id: 3, name: 's', required: true, type: 'string' },
  ],
};
// 3,000 x 3,000 pairs scan only 6,000 rows but take far longer than 1s.
const runaway =
  'SELECT COUNT(*) FROM dim a CROSS JOIN dim b ' +
  "WHERE a.s || b.s = 'never'";

async function expectError(response, status, code) {
  const body = await response.json();
  assert.equal(response.status, status, JSON.stringify(body));
  assert.equal(typeof body.error?.code, 'number');
  assert.equal(typeof body.error?.type, 'string');
  if (code) {
    assert.equal(body.error.sqlCode, code, JSON.stringify(body));
  }
  assert.equal(body.rows, undefined);
  return body.error;
}

async function waitForIdle(lake) {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (lake.server.getMetrics().activeSqlRequests === 0) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.fail('SQL work kept running after its request ended');
}

function rows(count, offset, random) {
  return Array.from({ length: count }, (_, index) => ({
    id: BigInt(offset + index),
    k: index % 7,
    s: `r${random.integer(0, 1_000_000)}`,
  }));
}

test('23 SQL limits contain runaway and hostile requests', async (t) => {
  const lake = await startLakehouse(t, { limits });
  const catalog = await lake.connect();
  const random = seededRandom(2323);
  const query = (sql, options = {}) =>
    lake.sqlRequest(sql, { ...lab, ...options });
  const post = (init) => fetch(`${lake.base}/v1/sql`, {
    method: 'POST',
    ...init,
    headers: {
      authorization: `Bearer ${engineerToken}`,
      ...init.headers,
    },
  });
  const json = { 'content-type': 'application/json' };

  let busy;
  const busyQuery = (sql) => busy.sqlRequest(sql, lab);

  await t.test('seed tables for the limit drill', async () => {
    await catalog.createNamespace(['lab']);
    await catalog.createTable(events, rowSchema);
    await catalog.append(events, rows(3_000, 0, random));
    await catalog.append(events, rows(3_000, 3_000, random));
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM events', lab);
    assert.equal(count, 6_000n);

    busy = await startLakehouse(t, { limits: busyLimits });
    const busyCatalog = await busy.connect();
    await busyCatalog.createNamespace(['lab']);
    await busyCatalog.createTable(dimension, rowSchema);
    await busyCatalog.append(dimension, rows(3_000, 0, random));
  });

  await t.test('cap result rows, scanned rows, and working memory', async () => {
    const tooMany = await expectError(
      await query('SELECT * FROM events'),
      422,
      'LIMIT_EXCEEDED',
    );
    assert.match(tooMany.message, /maxResultRows/u);
    assert.equal(
      (await lake.rows('SELECT id FROM events ORDER BY id DESC LIMIT 3',
        lab)).length,
      3,
    );
    const grouped = await lake.rows(
      'SELECT k, COUNT(*) FROM events GROUP BY k ORDER BY k',
      lab,
    );
    assert.deepEqual(
      grouped.map(([, count]) => count).reduce((sum, count) => sum + count),
      6_000n,
    );
    const scanned = await expectError(
      await query('SELECT COUNT(*) FROM events a JOIN events b ' +
        'ON a.id = b.id'),
      422,
      'LIMIT_EXCEEDED',
    );
    assert.match(scanned.message, /maxScannedRows/u);
    const memory = await expectError(
      await query('SELECT COLLECT_LIST(REPEAT(s, 2000)) FROM events'),
      422,
      'LIMIT_EXCEEDED',
    );
    assert.match(memory.message, /maxWorkingMemoryBytes/u);
  });

  await t.test('reject statements that are too long, too wide, or too deep', async () => {
    const long = await expectError(
      await query(`SELECT '${'x'.repeat(25_000)}' AS v`),
      422,
      'LIMIT_EXCEEDED',
    );
    assert.match(long.message, /maxSqlLength/u);
    const ids = Array.from({ length: 3_500 }, (_, index) => index);
    const wide = await expectError(
      await query(`SELECT COUNT(*) FROM events WHERE id IN (${ids})`),
      422,
      'LIMIT_EXCEEDED',
    );
    assert.match(wide.message, /maxSqlTokens/u);
    // A generated IN list under the token limit still runs correctly.
    const [[matched]] = await lake.rows(
      `SELECT COUNT(*) FROM events WHERE id IN (${ids.slice(0, 1_000)})`,
      lab,
    );
    assert.equal(matched, 1_000n);
    // Deep nesting is bounded by the parser instead of the JS stack.
    for (const depth of [300, 1_000]) {
      const response = await query(
        `SELECT ${'('.repeat(depth)}1${')'.repeat(depth)} AS v`,
      );
      assert.ok(
        response.status === 400 || response.status === 422,
        `nesting ${depth} returned ${response.status}`,
      );
      await response.body?.cancel();
    }
    const [[shallow]] = await lake.rows(
      `SELECT ${'ABS('.repeat(200)}-7${')'.repeat(200)} AS v`,
      lab,
    );
    assert.equal(shallow, 7);
  });

  await t.test('stop recursive CTE bombs at the recursion limit', async () => {
    const counter = (level) =>
      'WITH RECURSIVE r(n)' +
      (level === undefined ? '' : ` MAX RECURSION LEVEL ${level}`) +
      ' AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT COUNT(*) FROM r';
    const unbounded = await expectError(
      await query(counter()),
      422,
      'LIMIT_EXCEEDED',
    );
    assert.match(unbounded.message, /maxRecursionLevel/u);
    // A binding cannot raise the server's level; the lower limit wins.
    await expectError(await query(counter(1_000)), 422, 'LIMIT_EXCEEDED');
    const bounded = await lake.rows(
      'WITH RECURSIVE r(n) MAX RECURSION LEVEL 40 AS (SELECT 1 ' +
        'UNION ALL SELECT n + 1 FROM r WHERE n < 40) ' +
        'SELECT COUNT(*), SUM(n) FROM r',
      lab,
    );
    assert.deepEqual(bounded, [[40n, 820n]]);
  });

  await t.test('evaluate catastrophic regexes in linear time', async () => {
    // A backtracking engine needs 2^n steps here; a linear one does not.
    const started = performance.now();
    const [[backtrack, rlike]] = await lake.rows(
      "SELECT COUNT_IF(REGEXP_LIKE(REPEAT('a', 64) || s, '^(a+)+$')), " +
        "COUNT_IF(s RLIKE '^(r|r[0-9])+(x+x+)+y$') FROM events WHERE k = 0",
      lab,
    );
    assert.equal(backtrack, 0n);
    assert.equal(rlike, 0n);
    assert.ok(performance.now() - started < 10_000);
    const [[long]] = await lake.rows(
      "SELECT REGEXP_LIKE(REPEAT('a', 15000) || '!', '^(a|aa)+$') AS v",
      lab,
    );
    assert.equal(long, false);
  });

  await t.test('time out a runaway join and release its slot', async () => {
    const started = performance.now();
    const error = await expectError(
      await busyQuery(runaway),
      504,
      'LIMIT_EXCEEDED',
    );
    assert.match(error.message, /timed out/u);
    assert.ok(performance.now() - started < 10_000);
    await waitForIdle(busy);
    const logged = busy.takeServerErrors();
    assert.deepEqual(logged.map(({ status }) => status), [504]);
    const [[count]] = await busy.rows('SELECT COUNT(*) FROM dim', lab);
    assert.equal(count, 3_000n);
  });

  await t.test('shed load with 429 when every slot is busy', async () => {
    const slow = [busyQuery(runaway), busyQuery(runaway)];
    for (let attempt = 0; attempt < 200; attempt += 1) {
      if (busy.server.getMetrics().activeSqlRequests === 2) {
        break;
      }
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.equal(busy.server.getMetrics().activeSqlRequests, 2);
    const shed = await Promise.all([
      busyQuery('SELECT 1 AS v'),
      busyQuery('SELECT COUNT(*) FROM dim'),
      busyQuery(runaway),
    ]);
    for (const response of shed) {
      assert.ok(Number(response.headers.get('retry-after')) >= 1);
      const error = await expectError(response, 429, 'LIMIT_EXCEEDED');
      assert.equal(error.type, 'TooManyRequestsException');
    }
    for (const response of await Promise.all(slow)) {
      await expectError(response, 504, 'LIMIT_EXCEEDED');
    }
    await waitForIdle(busy);
    assert.deepEqual(
      busy.takeServerErrors().map(({ status }) => status),
      [504, 504],
    );
    assert.deepEqual(await busy.rows('SELECT 1 AS v', lab), [[1]]);
  });

  await t.test('reject malformed requests before the engine runs', async () => {
    const cases = [
      [{ headers: json, body: '{"query": "SELECT 1"' }, 400],
      [{ headers: { 'content-type': 'text/plain' },
        body: '{"query":"SELECT 1"}' }, 415],
      [{ headers: json }, 400],
      [{ headers: json, body: '[]' }, 400],
      [{ headers: json, body: '{"query": 42}' }, 400],
      [{ headers: json, body: '{"query": "SELECT 1", "mode": "banana"}' },
        400],
      [{ headers: json,
        body: '{"query": "SELECT 1", "namespace": "lab"}' }, 400],
      [{ headers: json, body: JSON.stringify({
        query: 'SELECT $1',
        parameters: [{ $type: 'bigint', value: '12x' }],
      }) }, 400],
      [{ headers: json, body: JSON.stringify({
        query: 'SELECT $1',
        parameters: [{ $type: 'evil', value: 1 }],
      }) }, 400],
      [{ headers: json, body: JSON.stringify({
        query: 'SELECT 1',
        padding: 'x'.repeat(100_000),
      }) }, 413],
    ];
    for (const [init, status] of cases) {
      await expectError(await post(init), status);
    }
    const wrongMethod = await fetch(`${lake.base}/v1/sql`, {
      headers: lake.headers(),
    });
    assert.ok(wrongMethod.status >= 400 && wrongMethod.status < 500);
    await wrongMethod.body?.cancel();

    // JSON quirks resolve deterministically and never pollute prototypes.
    const polluted = await post({
      headers: json,
      body: '{"query":"SELECT 1 AS v","__proto__":{"polluted":true},' +
        '"query":"SELECT 2 AS v"}',
    });
    assert.deepEqual((await polluted.json()).rows, [[2]]);
    assert.equal({}.polluted, undefined);
  });

  await t.test('bind thousands of parameters and reject missing ones', async () => {
    const parameters = Array.from({ length: 10_000 }, (_, index) => index + 1);
    assert.deepEqual(
      await lake.rows('SELECT $1 + $10000 AS v', { ...lab, parameters }),
      [[10_001]],
    );
    for (const [sql, bound] of [
      ['SELECT $1 + $2 AS v', [1]],
      ['SELECT $10001 AS v', parameters],
      ['SELECT $0 AS v', [1]],
    ]) {
      await expectError(
        await query(sql, { parameters: bound }),
        400,
        'MISSING_PARAMETER',
      );
    }
  });

  await t.test('refuse writes smuggled through query mode', async () => {
    const smuggled = [
      ['SELECT 1; DROP TABLE events', 'execute'],
      ["SELECT 1; INSERT INTO events VALUES (1, 1, 'x')", 'execute'],
      ["INSERT INTO events VALUES (-1, 0, 'smuggled')", 'query'],
      ['ALTER TABLE events ADD COLUMN backdoor STRING', 'query'],
      ["CALL system.expire_snapshots(table => 'lab.events', " +
        'retain_last => 1)', 'query'],
    ];
    for (const [sql, mode] of smuggled) {
      const response = await query(sql, { mode });
      assert.equal(response.status, 400, sql);
      await response.body?.cancel();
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

  await t.test('keep a read-only deployment read-only', async () => {
    const readOnly = await startLakehouse(t, {
      sql: { writeEnabled: false },
    });
    const client = await readOnly.connect();
    await client.createNamespace(['lab']);
    await client.createTable(events, rowSchema);
    await client.append(events, rows(10, 0, random));
    for (const sql of [
      "INSERT INTO events VALUES (99, 1, 'x')",
      'CREATE TABLE lab.copy AS SELECT * FROM events',
      'DELETE FROM events',
      "CALL system.rewrite_manifests(table => 'lab.events')",
    ]) {
      const response = await readOnly.sqlRequest(sql, {
        ...lab,
        mode: 'execute',
      });
      const error = await expectError(response, 403, 'ACCESS_DENIED');
      assert.match(error.message, /writes are disabled/u);
    }
    assert.deepEqual(await readOnly.rows('SELECT COUNT(*) FROM events', lab),
      [[10n]]);
    assert.deepEqual(await client.listTables(['lab']), [events]);
    readOnly.assertNoServerErrors();
  });

  await t.test('finish the drill with idle, healthy servers', async () => {
    for (const deployment of [lake, busy]) {
      await waitForIdle(deployment);
      const metrics = deployment.server.getMetrics();
      assert.equal(metrics.activeRequests, 0);
      assert.equal(metrics.activeSqlRequests, 0);
      const health = await fetch(`${deployment.base}/health`);
      assert.equal(health.status, 200);
      await health.body?.cancel();
      deployment.assertNoServerErrors();
    }
  });
});
