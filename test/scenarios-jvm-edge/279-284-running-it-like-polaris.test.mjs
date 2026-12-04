import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { chmod, copyFile, readdir } from 'node:fs/promises';
import http from 'node:http';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  RestCatalog,
} from 'iceberg-typescript/rest';
import {
  Topic,
  allowAll,
  bearerToken,
  bronzeSchema,
  createSQLiteCatalogServer,
  engineerToken,
  eventually,
  exists,
  holdDatabaseLock,
  icebergSink,
  mainLineage,
  metadataOf,
  pointer,
  replicaClient,
  runsAsRoot,
  scalar,
  sharedPageTokenKey,
  sqlStatus,
  startLakehouse,
  startReplica,
  startRestartable,
  withEnvelope,
} from './edge.mjs';

// The first weeks of running the catalog the way Polaris ran in production:
// two replicas behind a load balancer on one database, a backup job that
// grabs the database lock, a storage volume that turns read-only, writers
// that pile up on one table, a rolling deploy, and an online backup restored
// after a disaster.

const ordersMapper = withEnvelope((record) => {
  const body = JSON.parse(record.value);
  return { order_id: BigInt(body.id), amount_cents: BigInt(body.cents) };
});
const ordersSchema = bronzeSchema([
  { name: 'order_id', required: true, type: 'long' },
  { name: 'amount_cents', required: true, type: 'long' },
]);
const orderValue = (index) =>
  JSON.stringify({ id: index, cents: (index * 37) % 1000 });

test('279 two replicas share one catalog database', async (t) => {
  const lake = await startLakehouse(t, {
    pageTokenEncryptionKey: sharedPageTokenKey,
  });
  const replica = await startReplica(t, lake, {
    pageTokenEncryptionKey: sharedPageTokenKey,
  });
  const namespace = ['replicas'];
  const sql = { namespace };
  const id = { namespace, name: 'orders' };
  await lake.execute('CREATE NAMESPACE replicas');
  await lake.execute('CREATE TABLE replicas.orders (id BIGINT, via STRING)',
    sql);

  // Read-your-writes across the load balancer: no replica serves a cached
  // table that another replica already changed.
  assert.equal(
    (await replica.rest('GET', '/v1/namespaces/replicas/tables/orders'))
      .status,
    200,
  );
  for (let round = 0; round < 3; round += 1) {
    await lake.execute(`INSERT INTO orders VALUES (${round}, 'a')`, sql);
    const seen = await replica.sql('SELECT COUNT(*) FROM orders', sql);
    assert.equal(seen.status, 200);
    assert.deepEqual(seen.rows, [[BigInt(2 * round + 1)]]);
    await replica.sql(`INSERT INTO orders VALUES (${100 + round}, 'b')`, sql);
    assert.equal(
      await scalar(lake, 'SELECT COUNT(*) FROM orders', sql), 2 * round + 2,
    );
  }

  // An ETag issued by replica B must not validate after replica A commits.
  const first = await replica.rest('GET',
    '/v1/namespaces/replicas/tables/orders');
  const etag = first.headers.get('etag');
  assert.ok(etag, 'loadTable returns an ETag');
  assert.equal((await replica.rest('GET',
    '/v1/namespaces/replicas/tables/orders', undefined,
    { 'if-none-match': etag })).status, 304);
  await lake.execute("INSERT INTO orders VALUES (7, 'a')", sql);
  const after = await replica.rest('GET',
    '/v1/namespaces/replicas/tables/orders', undefined,
    { 'if-none-match': etag });
  assert.equal(after.status, 200, 'B answered 304 for a table A changed');
  assert.notEqual(after.headers.get('etag'), etag);

  // A Java writer that loaded the table from B and commits after A moved
  // main gets a conflict, not a silent overwrite.
  const staleHead = after.body.metadata['current-snapshot-id'];
  await lake.execute("INSERT INTO orders VALUES (8, 'a')", sql);
  const stale = await replica.rest('POST',
    '/v1/namespaces/replicas/tables/orders', {
      requirements: [{
        type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': staleHead,
      }],
      updates: [{ action: 'set-properties', updates: { owner: 'b' } }],
    });
  assert.equal(stale.status, 409);
  assert.equal((await metadataOf(await lake.connect(), id))
    .properties?.owner, undefined);

  // Writers on both replicas, with Java's retry settings, all land on one
  // linear history.
  await lake.execute(
    'ALTER TABLE orders SET TBLPROPERTIES (' +
      "'commit.retry.num-retries' = '60', " +
      "'commit.retry.min-wait-ms' = '5', " +
      "'commit.retry.max-wait-ms' = '120')",
    sql,
  );
  const results = await Promise.all(Array.from({ length: 10 }, (_, index) =>
    index % 2
      ? replica.sql(`INSERT INTO orders VALUES (${1000 + index}, 'b')`, sql)
      : sqlStatus(lake, `INSERT INTO orders VALUES (${1000 + index}, 'a')`,
        sql)));
  assert.deepEqual(results.map(({ status }) => status),
    Array(10).fill(200));
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT id) FROM orders WHERE id >= 1000', sql,
  ), [[10n, 10n]]);
  const metadata = await metadataOf(await lake.connect(), id);
  assert.equal(mainLineage(metadata).length, metadata.snapshots.length,
    'every snapshot is on the main line');

  // Page tokens minted by A continue on B; a replica with another key
  // refuses them cleanly.
  for (const name of ['p1', 'p2', 'p3', 'p4', 'p5']) {
    await lake.execute(`CREATE TABLE replicas.${name} (id INT)`, sql);
  }
  const page1 = await lake.rest('GET',
    '/v1/namespaces/replicas/tables?pageSize=2&pageToken=');
  assert.equal(page1.status, 200);
  const token = page1.body['next-page-token'];
  assert.ok(token);
  const names = page1.body.identifiers.map(({ name }) => name);
  let next = token;
  while (next) {
    const page = await replica.rest('GET',
      `/v1/namespaces/replicas/tables?pageSize=2&pageToken=${
        encodeURIComponent(next)}`);
    assert.equal(page.status, 200);
    names.push(...page.body.identifiers.map(({ name }) => name));
    next = page.body['next-page-token'];
  }
  assert.deepEqual(names.sort(), ['orders', 'p1', 'p2', 'p3', 'p4', 'p5']);
  const foreign = await startReplica(t, lake, {
    pageTokenEncryptionKey: 'a-different-deployment-key-0123456789abcdefgh',
  });
  const refused = await foreign.rest('GET',
    `/v1/namespaces/replicas/tables?pageSize=2&pageToken=${
      encodeURIComponent(token)}`);
  assert.equal(refused.status, 400);
  lake.assertNoServerErrors();
});

test('280 another process holds the catalog database lock', async (t) => {
  const lake = await startLakehouse(t, { busyTimeoutMs: 1_500 });
  const catalog = await lake.connect();
  const namespace = ['locks'];
  const sql = { namespace };
  const id = { namespace, name: 'orders' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, ordersSchema);
  const database = join(lake.directory, 'catalog.sqlite');
  const topic = new Topic('orders', 'orders-v1', 2);
  const source = topic.source();
  const batch = (count) => Array.from({ length: count }, (_, index) =>
    topic.produce(index % 2, orderValue(index)));
  await icebergSink(catalog, id, source, ordersMapper).sink
    .processBatch(batch(4));

  // A short lock, as a second replica's commit takes: writes wait for it.
  const short = await holdDatabaseLock(database, 600);
  const waited = await sqlStatus(lake,
    "INSERT INTO orders VALUES ('manual', 0, 1, 1, 1)", sql);
  assert.equal(waited.status, 200);
  await short.released;

  // Right after that commit, another process takes the lock for several
  // seconds. WAL mode lets readers through, so dashboards and loadTable must
  // keep answering while it holds the lock.
  const before = waited.body.metadataLocation;
  const long = await holdDatabaseLock(database, 5_000);
  await t.test('280a reads keep working while a writer holds the lock',
    async () => {
      assert.equal((await lake.rest('GET',
        '/v1/namespaces/locks/tables/orders')).status, 200);
      const read = await sqlStatus(lake, 'SELECT COUNT(*) FROM orders', sql);
      assert.equal(read.status, 200, JSON.stringify(read.body));
      assert.equal((await sqlStatus(lake,
        'SELECT COUNT(*) FROM orders.snapshots', sql)).status, 200);
    });

  // Writes either ride out the lock and land once, or fail with a clean
  // retryable error; nothing lands halfway. The sink may retry or give up.
  const [insert, commit, during] = await Promise.all([
    sqlStatus(lake, "INSERT INTO orders VALUES ('manual', 0, 2, 2, 2)", sql),
    lake.rest('POST', '/v1/namespaces/locks/tables/orders', {
      requirements: [],
      updates: [{ action: 'set-properties', updates: { owner: 'ops' } }],
    }),
    icebergSink(catalog, id, source, ordersMapper).sink
      .processBatch(batch(4)).catch((error) => error),
  ]);
  await long.released;
  for (const { status, body } of [insert, commit]) {
    assert.ok([200, 409, 503].includes(status), `${status}`);
    if (status !== 200) {
      assert.equal(typeof body.error.message, 'string');
    }
  }
  assert.equal(await scalar(lake,
    'SELECT COUNT(*) FROM orders WHERE kafka_offset = 2 AND ' +
      "topic_identity = 'manual'", sql), insert.status === 200 ? 1 : 0);
  assert.equal((await metadataOf(catalog, id)).properties.owner,
    commit.status === 200 ? 'ops' : undefined);
  if (insert.status !== 200 && commit.status !== 200 &&
    during instanceof Error) {
    assert.equal(await pointer(catalog, id), before);
  }
  for (const entry of lake.takeServerErrors()) {
    assert.equal(entry.status, 503);
    assert.match(String(entry.message), /database is locked/u);
  }

  // After the lock clears, a restart replays whatever did not land.
  await icebergSink(catalog, id, source, ordersMapper).sink
    .processBatch(topic.log);
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
      "FROM orders WHERE topic_identity = 'orders-v1'",
    sql,
  ), [[8n, 8n]]);

  await t.test('280b a write waiting on the lock does not freeze the server',
    async () => {
      const held = await holdDatabaseLock(database, 1_200);
      const started = performance.now();
      const ticks = [];
      const timer = setInterval(() => ticks.push(performance.now()), 20);
      const write = sqlStatus(lake,
        "INSERT INTO orders VALUES ('manual', 0, 3, 3, 3)", sql);
      await held.released;
      await write;
      clearInterval(timer);
      const gaps = ticks.map((tick, index) =>
        tick - (index ? ticks[index - 1] : started));
      assert.ok(Math.max(...gaps) < 400,
        `the event loop stalled for ${Math.round(Math.max(...gaps))} ms`);
    });
  lake.assertNoServerErrors();
});

test('281 the storage volume turns read-only mid-stream', {
  skip: runsAsRoot && 'root ignores file permissions',
}, async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['volume'];
  const sql = { namespace };
  const id = { namespace, name: 'orders' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, ordersSchema);
  const topic = new Topic('orders', 'orders-v1', 3);
  const source = topic.source();
  const sink = () => icebergSink(catalog, id, source, ordersMapper).sink;
  const produce = (count) => topic.burst(count, orderValue);
  await sink().processBatch(produce(9));
  const location = (await metadataOf(catalog, id)).location;
  const dataDirectory = fileURLToPath(`${location}/data`);
  const metadataDirectory = fileURLToPath(`${location}/metadata`);
  const restore = [];
  t.after(async () => {
    for (const directory of restore) {
      await chmod(directory, 0o755).catch(() => {});
    }
  });

  // EBS hiccup: the data directory becomes read-only.
  restore.push(dataDirectory);
  await chmod(dataDirectory, 0o555);
  const before = await pointer(catalog, id);
  const stuck = produce(9);
  await assert.rejects(sink().processBatch(stuck));
  const insert = await sqlStatus(lake,
    "INSERT INTO orders VALUES ('manual', 0, 9, 9, 9)", sql);
  assert.ok(insert.status >= 500, `a storage failure is a server error: ${
    insert.status}`);
  assert.doesNotMatch(JSON.stringify(insert.body), /\/home\/|EACCES/u,
    'the client error does not leak server paths');
  assert.equal(await pointer(catalog, id), before);
  await chmod(dataDirectory, 0o755);

  // The remount: the sink replays the stuck batch exactly once.
  await sink().processBatch(topic.log);
  await sink().processBatch(produce(9));
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
      'FROM orders',
    sql,
  ), [[27n, 27n]]);

  // Now the metadata directory goes read-only: data files land, the commit
  // cannot, and the table stays where it was.
  restore.push(metadataDirectory);
  await chmod(metadataDirectory, 0o555);
  const head = await pointer(catalog, id);
  const filesBefore = (await readdir(dataDirectory)).length;
  const blocked = await sqlStatus(lake,
    "INSERT INTO orders VALUES ('manual', 0, 99, 99, 99)", sql);
  assert.ok(blocked.status >= 500);
  await chmod(metadataDirectory, 0o755);
  assert.equal(await pointer(catalog, id), head);
  const stray = (await readdir(dataDirectory)).length - filesBefore;
  assert.ok(stray >= 0);

  // Orphan cleanup removes whatever the failed commit left behind and keeps
  // every live file.
  await lake.execute(
    "CALL system.remove_orphan_files(table => 'volume.orders', " +
      'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)',
    sql,
  );
  const live = (await lake.rows('SELECT file_path FROM orders.files', sql))
    .map(([path]) => fileURLToPath(path).split('/').at(-1)).sort();
  assert.deepEqual((await readdir(dataDirectory)).sort(), live);
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM orders', sql), 27);
  for (const entry of lake.takeServerErrors()) {
    assert.match(String(entry.message), /EACCES|permission denied/u);
  }
});

test('282 writers pile up on one table', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['contention'];
  const sql = { namespace };
  const id = { namespace, name: 'events' };
  await lake.execute('CREATE NAMESPACE contention');
  await lake.execute('CREATE TABLE contention.events (id BIGINT, src STRING)',
    sql);

  // With the defaults some of twelve racing INSERTs may give up, but each
  // one either commits completely or answers a clean, retryable 409.
  const defaults = await Promise.all(Array.from({ length: 12 }, (_, index) =>
    sqlStatus(lake, `INSERT INTO events VALUES (${index}, 'sql')`, sql)));
  const committed = defaults.filter(({ status }) => status === 200).length;
  for (const { status, body } of defaults) {
    assert.ok([200, 409].includes(status), `unexpected ${status}`);
    if (status === 409) {
      assert.equal(typeof body.error?.code, 'string');
    }
  }
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM events', sql),
    committed);

  // Java's commit retry properties are honored by SQL and by the client.
  await lake.execute('DELETE FROM events', sql);
  await lake.execute(
    'ALTER TABLE events SET TBLPROPERTIES (' +
      "'commit.retry.num-retries' = '80', " +
      "'commit.retry.min-wait-ms' = '5', " +
      "'commit.retry.max-wait-ms' = '150')",
    sql,
  );
  const racing = await Promise.allSettled([
    ...Array.from({ length: 10 }, (_, index) =>
      lake.execute(`INSERT INTO events VALUES (${100 + index}, 'sql')`, sql)),
    ...Array.from({ length: 6 }, async (_, index) => {
      const client = await lake.connect();
      await client.append(id, [{ id: BigInt(200 + index), src: 'client' }]);
    }),
  ]);
  assert.deepEqual(racing.filter(({ status }) => status === 'rejected')
    .map(({ reason }) => reason.message), []);
  assert.deepEqual(await lake.rows(
    'SELECT src, COUNT(*), COUNT(DISTINCT id) FROM events GROUP BY src ' +
      'ORDER BY src',
    sql,
  ), [['client', 6n, 6n], ['sql', 10n, 10n]]);
  const metadata = await metadataOf(catalog, id);
  assert.equal(mainLineage(metadata).length, metadata.snapshots.length);
  lake.assertNoServerErrors();
});

/** A POST over a Node keep-alive agent, which holds idle sockets open. */
function keepAlivePost(agent, url, body) {
  return new Promise((resolve, reject) => {
    const request = http.request(url, {
      agent,
      method: 'POST',
      headers: {
        authorization: `Bearer ${engineerToken}`,
        'content-type': 'application/json',
      },
    }, (response) => {
      let text = '';
      response.setEncoding('utf8');
      response.on('data', (chunk) => {
        text += chunk;
      });
      response.on('end', () => resolve({
        status: response.statusCode,
        headers: response.headers,
        body: JSON.parse(text),
        at: performance.now(),
      }));
    });
    request.on('error', reject);
    request.end(JSON.stringify(body));
  });
}

test('283 a rolling deploy drains in-flight requests', async (t) => {
  // node --test tracks every promise, which slows this CPU-bound query
  // down several times; the drain window must cover it.
  const { lake, restart } = await startRestartable(t, {
    shutdownTimeoutMs: 40_000,
  });
  const namespace = ['deploy'];
  const sql = { namespace };
  await lake.execute('CREATE NAMESPACE deploy');
  await lake.execute('CREATE TABLE deploy.numbers (n INT)', sql);
  const slow = 'SELECT COUNT(*) FROM ' +
    '(SELECT explode(sequence(1, 2000)) AS a) x CROSS JOIN ' +
    '(SELECT explode(sequence(1, 300)) AS b) y';
  const pause = (milliseconds) =>
    new Promise((resolve) => setTimeout(resolve, milliseconds));
  // A later request that round-trips proves the server already read the
  // earlier ones from their sockets, so they count as in flight.
  const settle = async () => {
    await pause(250);
    assert.equal((await fetch(`${lake.base}/health`)).status, 200);
  };
  for (let round = 0; round < 3; round += 1) {
    const query = sqlStatus(lake, slow, sql).catch((error) => error);
    const insert = sqlStatus(lake,
      'INSERT INTO numbers SELECT a FROM ' +
        '(SELECT explode(sequence(1, 20000)) AS a)',
      sql,
    ).catch((error) => error);
    // SIGTERM arrives once both requests are on the server.
    await settle();
    await restart();
    const [queried, inserted] = await Promise.all([query, insert]);
    // Graceful shutdown finishes what it accepted.
    assert.equal(queried.status, 200,
      `round ${round}: ${queried.message} ${queried.cause?.code ?? ''}`);
    assert.deepEqual(queried.body.rows,
      [[{ $type: 'bigint', value: '600000' }]]);
    assert.equal(inserted.status, 200,
      `round ${round}: ${inserted.message} ${inserted.cause?.code ?? ''}`);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT n) FROM numbers', sql,
    ), [[BigInt(20_000 * (round + 1)), 20_000n]]);
  }

  // Java's HTTP client keeps idle connections for minutes. Once the last
  // in-flight answer is out, the old pod must exit instead of waiting for
  // those clients to hang up.
  const agent = new http.Agent({ keepAlive: true });
  t.after(() => agent.destroy());
  const inflight = keepAlivePost(agent, `${lake.base}/v1/sql`, {
    query: slow, mode: 'query', namespace,
  });
  await settle();
  const restarting = restart().then(() => performance.now());
  const answered = await inflight;
  assert.equal(answered.status, 200);
  const lingered = await restarting - answered.at;
  assert.ok(lingered < 3_000,
    `shutdown waited ${Math.round(lingered)} ms on an idle keep-alive socket`);
  assert.equal((await sqlStatus(lake, 'SELECT 1', sql)).status, 200);
  lake.assertNoServerErrors();
});

test('284 an online backup restores to a consistent catalog', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['dr'];
  const sql = { namespace };
  const id = { namespace, name: 'orders' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, ordersSchema);
  await lake.execute('CREATE TABLE dr.ledger (n INT)', sql);
  const topic = new Topic('orders', 'orders-v1', 2);
  const source = topic.source();
  const sinkFor = (client) =>
    icebergSink(client, id, source, ordersMapper).sink;
  const batches = [];
  for (let index = 0; index < 6; index += 1) {
    batches.push(topic.burst(10, (offset) =>
      orderValue(index * 10 + offset)));
  }
  for (const batch of batches.slice(0, 3)) {
    await sinkFor(catalog).processBatch(batch);
  }

  // `VACUUM INTO` from another process while the sink and SQL keep writing.
  const backup = join(lake.directory, 'backup.sqlite');
  const vacuum = spawn(process.execPath, ['--no-warnings', '-e', `
    const { DatabaseSync } = require('node:sqlite');
    const db = new DatabaseSync(process.argv[1]);
    db.exec('PRAGMA busy_timeout = 10000');
    db.exec("VACUUM INTO '" + process.argv[2].replaceAll("'", "''") + "'");
    db.close();
  `, join(lake.directory, 'catalog.sqlite'), backup], {
    stdio: 'inherit', env: { ...process.env, NODE_OPTIONS: '' },
  });
  await Promise.all([
    once(vacuum, 'exit').then(([code]) => assert.equal(code, 0)),
    sinkFor(catalog).processBatch(batches[3]),
    lake.execute('INSERT INTO dr.ledger SELECT a FROM ' +
      '(SELECT explode(sequence(1, 500)) AS a)', sql),
  ]);
  for (const batch of batches.slice(4)) {
    await sinkFor(catalog).processBatch(batch);
  }
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM orders', sql), 60);

  // Disaster: the primary database is gone. Restore the backup on a new
  // server that points at the same warehouse.
  const restored = join(lake.directory, 'restored.sqlite');
  await copyFile(backup, restored);
  const server = await createSQLiteCatalogServer({
    database: restored,
    warehouse: lake.warehouse,
    authenticate: bearerToken(engineerToken),
    authorizationManagement: allowAll,
    sql: { writeEnabled: true },
    logger: () => {},
  });
  t.after(() => server.close());
  const { port } = await server.listen(0, '127.0.0.1');
  const base = `http://127.0.0.1:${port}`;
  const dr = replicaClient(base);
  const drCatalog = await RestCatalog.connect(base, {
    token: engineerToken, allowLocalFileIO: true,
  });

  // Every restored pointer exists on storage and each table is at a state
  // it really had: never a torn half-commit.
  for (const name of ['orders', 'ledger']) {
    const loaded = await drCatalog.loadTableMetadata({ namespace, name });
    assert.ok(await exists(loaded.metadataLocation), name);
  }
  const [[ledger]] = (await dr.sql('SELECT COUNT(*) FROM ledger', sql)).rows;
  assert.ok([0n, 500n].includes(ledger), `torn ledger: ${ledger}`);
  const [[orders]] = (await dr.sql('SELECT COUNT(*) FROM orders', sql)).rows;
  assert.ok([30n, 40n].includes(orders), `torn orders: ${orders}`);

  // The Kafka checkpoint rewound with the table, so replaying the topic
  // against the restored catalog lands exactly what the backup missed.
  await sinkFor(drCatalog).processBatch(topic.log);
  assert.deepEqual((await dr.sql(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
      'FROM orders',
    sql,
  )).rows, [[60n, 60n]]);
  await eventually(async () => (await dr.sql('SELECT 1', sql)).status === 200);
  lake.assertNoServerErrors();
});
