import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readdir } from 'node:fs/promises';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  engineerToken,
  eventually,
  metadataOf,
  pointer,
  scalar,
  sqlStatus,
  startLakehouse,
} from './edge.mjs';

// What happens when the engineer points DBeaver, a notebook, and a BI tool
// at `POST /v1/sql`: a 5 MB stack trace in a log table, aggregates that must
// not wobble, views that loop or drift, SQL pasted from Confluence, Ctrl-C,
// and a flaky VPN that retries a write.

const namespace = ['workbench'];
const sql = { namespace };

test('297 a 5 MB stack trace and a 15k-row export', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const id = { namespace, name: 'logs' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', required: true, type: 'long' },
      { id: 2, name: 'level', required: true, type: 'string' },
      { id: 3, name: 'message', required: false, type: 'string' },
    ],
  });
  const trace = `java.net.SocketTimeoutException: Read timed out\n${
    '\tat org.apache.kafka.clients.NetworkClient.poll(NetworkClient.java:42)\n'
      .repeat(80_000)}`;
  assert.ok(trace.length > 5_000_000);
  await catalog.append(id, Array.from({ length: 200 }, (_, index) => ({
    id: BigInt(index),
    level: index === 13 ? 'ERROR' : 'INFO',
    message: index === 13 ? trace : `request ${index} served`,
  })));

  // Queries that never touch the big column are unaffected by it.
  assert.deepEqual(await lake.rows(
    "SELECT id FROM logs WHERE level = 'ERROR'", sql,
  ), [[13n]]);
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM logs', sql), 200);

  // Searching it either works or fails with a limit the engineer can raise,
  // never with a 5xx or a wrong answer.
  const search = "SELECT id FROM logs WHERE message LIKE '%SocketTimeout%'";
  const limited = await sqlStatus(lake, search, sql);
  if (limited.status === 200) {
    assert.deepEqual(limited.body.rows, [[{ $type: 'bigint', value: '13' }]]);
  } else {
    assert.equal(limited.status, 422);
    assert.equal(limited.body.error.sqlCode, 'LIMIT_EXCEEDED');
    assert.match(limited.body.error.message, /maxStringLength/u);
  }
  const roomy = await startLakehouse(t, {
    database: lake.directory + '/catalog.sqlite',
    warehouse: lake.warehouse,
    limits: { sql: { query: { maxStringLength: 16 * 1024 * 1024 } } },
  });
  assert.deepEqual(await roomy.rows(search, sql), [[13n]]);
  assert.deepEqual(await roomy.rows(
    'SELECT length(message) FROM logs WHERE id = 13', sql,
  ), [[trace.length]]);

  // The whole row streams intact.
  const frames = await lake.stream(
    'SELECT id, message FROM logs WHERE id IN (12, 13, 14) ORDER BY id', sql,
  );
  const rows = frames.filter((frame) => Array.isArray(frame?.row ?? frame))
    .map((frame) => frame.row ?? frame);
  const big = JSON.stringify(frames, (_, value) =>
    (typeof value === 'bigint' ? String(value) : value))
    .includes('SocketTimeoutException');
  assert.ok(big, 'the stack trace streamed');
  assert.ok(rows.length === 0 || rows.length === 3);

  // A literal bigger than the request limit is refused before parsing,
  // and nothing changes.
  const before = await pointer(catalog, id);
  const huge = await sqlStatus(lake,
    `INSERT INTO logs VALUES (999, 'WARN', '${'x'.repeat(2_000_000)}')`, sql);
  assert.equal(huge.status, 413);
  assert.equal(await pointer(catalog, id), before);

  // A 15k-row export: JSON refuses clearly; NDJSON either delivers every
  // row or ends with an error frame, never a quiet partial file.
  await lake.execute('CREATE TABLE workbench.numbers (n INT)', sql);
  await lake.execute('INSERT INTO numbers SELECT a FROM ' +
    '(SELECT explode(sequence(1, 15000)) AS a)', sql);
  const json = await sqlStatus(lake, 'SELECT n FROM numbers', sql);
  assert.equal(json.status, 422);
  assert.equal(json.body.error.sqlCode, 'LIMIT_EXCEEDED');
  const stream = await lake.sqlRequest('SELECT n FROM numbers',
    { ...sql, accept: 'application/x-ndjson' });
  const lines = (await stream.text()).split('\n').filter(Boolean)
    .map((line) => JSON.parse(line));
  const last = lines.at(-1);
  const dataFrames = lines.filter((line) => line.type !== 'error' &&
    line.type !== 'columns' && line.type !== 'end');
  assert.ok(last.type === 'error' || dataFrames.length >= 15_000,
    `a partial export ended with ${JSON.stringify(last)}`);
  lake.assertNoServerErrors();
  roomy.assertNoServerErrors();
});

test('298 aggregates over doubles do not wobble between runs', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const id = { namespace, name: 'sensor' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'g', required: true, type: 'int' },
      { id: 2, name: 'x', required: true, type: 'double' },
    ],
  });
  // Values whose sum depends on the order of addition.
  const values = [
    1e16, 1, -1e16, 0.1, 0.2, 3.3e-5, -0.3, 2 ** 53, 7, -(2 ** 53),
  ];
  for (let file = 0; file < 30; file += 1) {
    await catalog.append(id, Array.from({ length: 20 }, (_, index) => ({
      g: index % 3,
      x: values[(file * 7 + index) % values.length] * (1 + file / 10),
    })));
  }
  const query = 'SELECT SUM(x), AVG(x), STDDEV_SAMP(x), VAR_POP(x), ' +
    'MIN(x), MAX(x) FROM sensor';
  const grouped = 'SELECT g, SUM(x) FROM sensor GROUP BY g ORDER BY g';
  const first = await lake.rows(query, sql);
  const firstGrouped = await lake.rows(grouped, sql);
  const sequential = [];
  for (let run = 0; run < 8; run += 1) {
    sequential.push(await lake.rows(query, sql));
  }
  const concurrent = await Promise.all(Array.from({ length: 6 }, () =>
    lake.rows(query, sql)));
  for (const result of [...sequential, ...concurrent]) {
    assert.deepEqual(result, first, 'the dashboard number changed on reload');
  }
  for (let run = 0; run < 4; run += 1) {
    assert.deepEqual(await lake.rows(grouped, sql), firstGrouped);
  }
  // The in-process session over the same snapshot agrees with the server.
  const session = lake.clientSql(catalog, namespace);
  const local = (await session.query(query)).rows.map(Object.values);
  assert.deepEqual(local, first);

  // Exact decimals are the reconciliation-safe answer: compaction cannot
  // move them.
  const exact = 'SELECT SUM(CAST(x AS DECIMAL(38, 6))) FROM sensor';
  const beforeCompaction = await lake.rows(exact, sql);
  await lake.execute("CALL system.rewrite_data_files(table => " +
    "'workbench.sensor', rewrite_all => TRUE)", sql);
  assert.deepEqual(await lake.rows(exact, sql), beforeCompaction);
  lake.assertNoServerErrors();
});

test('299 views that loop, chain, drift, and pin tags', async (t) => {
  const lake = await startLakehouse(t);
  await lake.execute('CREATE NAMESPACE workbench');
  const viewBody = (name, query, fields = [
    { id: 1, name: 'id', required: false, type: 'int' },
  ]) => ({
    name,
    schema: { type: 'struct', 'schema-id': 0, fields },
    'view-version': {
      'version-id': 1,
      'schema-id': 0,
      'timestamp-ms': Date.now(),
      summary: { 'engine-name': 'spark' },
      'default-namespace': namespace,
      representations: [{ type: 'sql', dialect: 'spark', sql: query }],
    },
    properties: {},
  });
  const createView = async (name, query, fields) => {
    const response = await lake.rest('POST', '/v1/namespaces/workbench/views',
      viewBody(name, query, fields));
    assert.equal(response.status, 200, JSON.stringify(response.body));
  };

  // Spark never validates a view body against other views, so a cycle can
  // reach the catalog. Querying it must fail fast with a 4xx.
  await createView('loop_a', 'SELECT id FROM loop_b');
  await createView('loop_b', 'SELECT id FROM loop_a');
  await createView('loop_self', 'SELECT id FROM loop_self');
  for (const name of ['loop_a', 'loop_b', 'loop_self']) {
    const started = performance.now();
    const result = await sqlStatus(lake, `SELECT * FROM ${name}`, sql);
    assert.ok(result.status >= 400 && result.status < 500,
      `${name}: ${result.status}`);
    assert.ok(performance.now() - started < 10_000);
  }
  const session = lake.clientSql(await lake.connect(), namespace);
  await assert.rejects(session.query('SELECT * FROM loop_a'), (error) => {
    assert.ok(!(error instanceof RangeError), 'stack overflow');
    return true;
  });

  // A 60-deep chain of semantic-layer views resolves.
  await lake.execute('CREATE TABLE workbench.base_ids (id INT)', sql);
  await lake.execute('INSERT INTO base_ids VALUES (1), (2)', sql);
  let previous = 'base_ids';
  for (let level = 0; level < 60; level += 1) {
    await createView(`chain_${level}`, `SELECT id FROM ${previous}`);
    previous = `chain_${level}`;
  }
  assert.deepEqual(await lake.rows(`SELECT SUM(id) FROM ${previous}`, sql),
    [[3n]]);

  // The table under a view is rebuilt with another column type. The view
  // still promises an int; it must not hand out text labeled as one.
  await lake.execute('CREATE TABLE workbench.amounts (amount INT)', sql);
  await lake.execute('INSERT INTO amounts VALUES (5)', sql);
  await lake.execute(
    'CREATE VIEW workbench.amount_v AS SELECT amount FROM amounts', sql);
  await lake.execute('DROP TABLE workbench.amounts', sql);
  await lake.execute('CREATE TABLE workbench.amounts (amount STRING)', sql);
  await lake.execute("INSERT INTO amounts VALUES ('five')", sql);
  const drifted = await sqlStatus(lake, 'SELECT * FROM amount_v', sql);
  if (drifted.status === 200) {
    const [column] = drifted.body.columns;
    const [[cell]] = drifted.body.rows;
    assert.ok(column.icebergType !== 'int' || typeof cell === 'number',
      `the view labeled ${JSON.stringify(cell)} as ${column.icebergType}`);
  } else {
    assert.ok(drifted.status >= 400 && drifted.status < 500,
      `${drifted.status}`);
  }

  // An end-of-day view pinned to a tag follows the tag, and fails cleanly
  // once the tag is gone.
  await lake.execute('CREATE TABLE workbench.orders (id INT)', sql);
  await lake.execute('INSERT INTO orders VALUES (1), (2)', sql);
  await lake.execute('ALTER TABLE workbench.orders CREATE TAG eod', sql);
  await lake.execute("CREATE VIEW workbench.orders_eod AS SELECT COUNT(*) " +
    "AS n FROM orders VERSION AS OF 'eod'", sql);
  await lake.execute('INSERT INTO orders VALUES (3)', sql);
  assert.deepEqual(await lake.rows('SELECT n FROM orders_eod', sql), [[2n]]);
  // Spark's CREATE OR REPLACE TAG is not in this dialect; it fails cleanly.
  const replace = await sqlStatus(lake,
    'ALTER TABLE workbench.orders CREATE OR REPLACE TAG eod', sql);
  assert.equal(replace.status, 400);
  await lake.execute('ALTER TABLE workbench.orders DROP TAG eod', sql);
  await lake.execute('ALTER TABLE workbench.orders CREATE TAG eod', sql);
  assert.deepEqual(await lake.rows('SELECT n FROM orders_eod', sql), [[3n]]);
  await lake.execute('ALTER TABLE workbench.orders DROP TAG eod', sql);
  const orphaned = await sqlStatus(lake, 'SELECT n FROM orders_eod', sql);
  assert.equal(orphaned.status, 404);
  lake.assertNoServerErrors();
});

test('300 SQL pasted from Confluence, Slack, and a Windows laptop',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    await lake.execute('CREATE NAMESPACE workbench');
    await lake.execute('CREATE TABLE workbench.items (id INT, `größe` STRING)',
      sql);
    await lake.execute("INSERT INTO items VALUES (1, 'S'), (2, 'M')", sql);
    const id = { namespace, name: 'items' };
    const works = [
      ['\uFEFFSELECT COUNT(*) FROM items', [[2n]]],
      ['SELECT COUNT(*)\r\nFROM items\r\nWHERE id > 0\r\n', [[2n]]],
      ['SELECT\tCOUNT(*)\tFROM\titems;', [[2n]]],
      ["SELECT id FROM items WHERE `größe` = 'M' -- don't forget", [[2]]],
      ["SELECT 'a;b' /* ; DROP TABLE items; */", [['a;b']]],
      ["SELECT 'it''s', length('a\\tb')", [["it's", 3]]],
      ['SELECT COUNT(*) AS `🚀 total` FROM items', [[2n]]],
    ];
    for (const [query, expected] of works) {
      const result = await sqlStatus(lake, query, sql);
      assert.equal(result.status, 200, `${JSON.stringify(query)}: ${
        JSON.stringify(result.body)}`);
      assert.deepEqual(await lake.rows(query, sql), expected, query);
    }
    // A non-breaking space between keywords is read as whitespace.
    assert.deepEqual(await lake.rows('SELECT\u00a0COUNT(*)\u00a0FROM items',
      sql), [[2n]]);
    // Typography that word processors add inside the statement must fail
    // as syntax errors, with a position, and never run anything.
    const before = await pointer(catalog, id);
    const broken = [
      'SELECT COUNT(*) FROM items WHERE `größe` = \u2018M\u2019',
      'SELECT COUNT(*) FROM items WHERE `größe` = \u201cM\u201d',
      'SELECT\u200b COUNT(*) FROM items',
      'DELETE FROM items WHERE id = 1\u037e',
    ];
    for (const query of broken) {
      const result = await sqlStatus(lake, query, sql);
      assert.equal(result.status, 400, JSON.stringify(query));
      assert.match(result.body.error.message, /line \d+, column \d+/u);
    }
    // Two statements pasted together never run the first one alone.
    for (const query of [
      'DELETE FROM items WHERE id = 1; DROP TABLE items',
      "INSERT INTO items VALUES (3, 'L');\nSELECT * FROM items",
    ]) {
      const result = await sqlStatus(lake, query, { ...sql, mode: 'execute' });
      assert.ok(result.status >= 400 && result.status < 500, query);
    }
    assert.equal(await pointer(catalog, id), before);
    assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM items', sql), 2);
    // Server and in-process SQL read the same escapes the same way.
    const session = lake.clientSql(catalog, namespace);
    const local = await session.query("SELECT 'a\\tb' AS v, length('a\\tb') " +
      'AS n');
    assert.deepEqual(local.rows.map(Object.values),
      await lake.rows("SELECT 'a\\tb', length('a\\tb')", sql));
    lake.assertNoServerErrors();
  });

test('301 Ctrl-C storms and runaway queries free their slots', async (t) => {
  const lake = await startLakehouse(t, {
    limits: {
      sql: { maxConcurrentRequests: 2, maxQueuedRequests: 2, timeoutMs: 1_500 },
    },
  });
  await lake.execute('CREATE NAMESPACE workbench');
  const runaway = 'SELECT COUNT(*) FROM ' +
    '(SELECT explode(sequence(1, 4000)) AS a) x CROSS JOIN ' +
    '(SELECT explode(sequence(1, 4000)) AS b) y WHERE a % 7 = b % 5';
  const post = (query, signal) => fetch(`${lake.base}/v1/sql`, {
    method: 'POST',
    signal,
    headers: lake.headers(),
    body: JSON.stringify({ query, mode: 'query', namespace }),
  });

  // The runaway query hits the statement timeout with a clean envelope.
  const timedOut = await sqlStatus(lake, runaway, sql);
  assert.equal(timedOut.status, 504);
  assert.equal(timedOut.body.error.type, 'RequestTimeoutException');

  // Three rounds of an analyst mashing Ctrl-C in DBeaver.
  for (let round = 0; round < 3; round += 1) {
    const controllers = Array.from({ length: 4 }, () => new AbortController());
    const pending = controllers.map((controller) =>
      post(runaway, controller.signal).then((response) => response.status,
        (error) => error.name));
    await new Promise((resolve) => setTimeout(resolve, 150));
    for (const controller of controllers) {
      controller.abort();
    }
    await Promise.all(pending);
    const recovered = await eventually(async () => {
      const result = await sqlStatus(lake, 'SELECT 1', sql);
      return result.status === 200 && result;
    }, { timeoutMs: 8_000 });
    assert.equal(recovered.status, 200);
  }

  // A burst over capacity gets 429 with Retry-After, never a 5xx.
  const burst = await Promise.all(Array.from({ length: 7 }, () =>
    sqlStatus(lake, runaway, sql)));
  const statuses = burst.map(({ status }) => status);
  assert.ok(statuses.includes(429), statuses.join(','));
  for (const result of burst) {
    assert.ok([200, 429, 504].includes(result.status), `${result.status}`);
    if (result.status === 429) {
      assert.ok(Number(result.headers.get('retry-after')) >= 1);
    }
  }
  await eventually(async () =>
    (await sqlStatus(lake, 'SELECT 1', sql)).status === 200);
  // Timeouts are logged for operators; nothing else is.
  assert.deepEqual(lake.takeServerErrors()
    .filter(({ status }) => status !== 504), []);
});

/** An in-memory idempotency store, as the app supplies one. */
function memoryIdempotencyStore() {
  const entries = new Map();
  return {
    entries,
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
        if (existing.fingerprint !== request.fingerprint) {
          return new Response(JSON.stringify({ error: {
            message: 'Idempotency-Key reused with another request',
            type: 'ConflictException', code: 409,
          } }), {
            status: 409,
            headers: { 'content-type': 'application/json' },
          });
        }
        return existing.response.clone();
      }
      const response = await execute();
      if (response.status < 500) {
        entries.set(key, {
          fingerprint: request.fingerprint, response: response.clone(),
        });
      }
      return response;
    },
  };
}

/** A UUIDv7-shaped key, as the Iceberg REST spec asks for. */
function uuidV7() {
  const hex = randomUUID().replaceAll('-', '');
  const time = Date.now().toString(16).padStart(12, '0');
  const value = `${time}7${hex.slice(13, 16)}${
    ((parseInt(hex[16], 16) & 0x3) | 0x8).toString(16)}${hex.slice(17, 32)}`;
  return `${value.slice(0, 8)}-${value.slice(8, 12)}-${value.slice(12, 16)}-${
    value.slice(16, 20)}-${value.slice(20)}`;
}

test('302 Ctrl-C during a write and a VPN that retries it', async (t) => {
  const store = memoryIdempotencyStore();
  const lake = await startLakehouse(t, { idempotency: { store } });
  const catalog = await lake.connect();
  await lake.execute('CREATE NAMESPACE workbench');
  await lake.execute('CREATE TABLE workbench.facts (n INT)', sql);
  const id = { namespace, name: 'facts' };

  // Ctrl-C right after sending a big INSERT ... SELECT: the statement lands
  // completely or not at all.
  const controller = new AbortController();
  const aborted = fetch(`${lake.base}/v1/sql`, {
    method: 'POST',
    signal: controller.signal,
    headers: lake.headers(),
    body: JSON.stringify({
      query: 'INSERT INTO facts SELECT a FROM ' +
        '(SELECT explode(sequence(1, 60000)) AS a)',
      mode: 'execute',
      namespace,
    }),
  }).catch((error) => error);
  await new Promise((resolve) => setTimeout(resolve, 60));
  controller.abort();
  await aborted;
  let settled;
  await eventually(async () => {
    const count = await scalar(lake, 'SELECT COUNT(*) FROM facts', sql);
    const stable = settled === count;
    settled = count;
    await new Promise((resolve) => setTimeout(resolve, 300));
    return stable;
  }, { timeoutMs: 30_000 });
  assert.ok([0, 60_000].includes(settled), `a partial write: ${settled}`);
  const location = (await metadataOf(catalog, id)).location;
  await lake.execute("CALL system.remove_orphan_files(table => " +
    "'workbench.facts', older_than => CURRENT_TIMESTAMP, dry_run => FALSE)",
  sql);
  const live = (await lake.rows('SELECT file_path FROM facts.files', sql))
    .map(([path]) => path.split('/').at(-1)).sort();
  const onDisk = await readdir(fileURLToPath(`${location}/data`))
    .catch(() => []);
  assert.deepEqual(onDisk.sort(), live);

  // The VPN drops the response and the BI tool retries with the same
  // Idempotency-Key. The row must land once.
  await lake.execute('DELETE FROM facts', sql);
  const key = uuidV7();
  const send = (query) => fetch(`${lake.base}/v1/sql`, {
    method: 'POST',
    headers: lake.headers(engineerToken, { 'idempotency-key': key }),
    body: JSON.stringify({ query, mode: 'execute', namespace }),
  });
  const insert = 'INSERT INTO facts VALUES (42)';
  const first = await send(insert);
  assert.equal(first.status, 200);
  const firstBody = await first.text();
  const retried = await send(insert);
  assert.equal(retried.status, 200);
  assert.equal(await retried.text(), firstBody,
    'the retry did not replay the first answer');
  assert.deepEqual(await lake.rows('SELECT n FROM facts', sql), [[42]]);
  // The same key on a different statement is a client bug, not a write.
  const reused = await send('INSERT INTO facts VALUES (43)');
  assert.ok(reused.status >= 400 && reused.status < 500, `${reused.status}`);
  assert.deepEqual(await lake.rows('SELECT n FROM facts', sql), [[42]]);
  // REST commits already behave this way.
  const commitKey = uuidV7();
  const commit = () => lake.rest('POST',
    '/v1/namespaces/workbench/tables/facts',
    {
      requirements: [],
      updates: [{ action: 'set-properties', updates: { owner: 'bi' } }],
    }, { headers: { 'idempotency-key': commitKey } });
  assert.equal((await commit()).status, 200);
  const metadataLog = (await metadataOf(catalog, id))['metadata-log'].length;
  assert.equal((await commit()).status, 200);
  assert.equal((await metadataOf(catalog, id))['metadata-log'].length,
    metadataLog);
  lake.assertNoServerErrors();
});
