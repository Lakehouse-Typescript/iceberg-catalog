import assert from 'node:assert/strict';
import {
  mkdirSync, realpathSync, symlinkSync,
} from 'node:fs';
import {
  mkdir, readdir, rm, stat, symlink, writeFile,
} from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  Topic,
  bronzeSchema,
  icebergSink,
  metadataOf,
  pointer,
  scalar,
  snapshotSummaries,
  sqlStatus,
  startLakehouse,
  startZonedServer,
  withEnvelope,
} from './edge.mjs';

// Platform work the engineer used to do with Polaris and Spark procedures,
// redone on the TypeScript stack: symlinked volumes, hostile table names,
// paging while jobs churn, an S3 lifecycle rule that ate data files, a
// container with a local time zone, and an intern's DELETE without WHERE.

const orderValue = (index) =>
  JSON.stringify({ id: index, cents: (index * 37) % 1000 });
const ordersMapper = withEnvelope((record) => {
  const body = JSON.parse(record.value);
  return { order_id: BigInt(body.id), amount_cents: BigInt(body.cents) };
});
const ordersSchema = bronzeSchema([
  { name: 'order_id', required: true, type: 'long' },
  { name: 'amount_cents', required: true, type: 'long' },
]);

test('303 a warehouse behind symlinks', async (t) => {
  // /data -> /mnt/ebs-1, the way the ops team mounted the volume.
  const lake = await startLakehouse(t, (directory) => {
    mkdirSync(join(directory, 'ebs-1'));
    symlinkSync(join(directory, 'ebs-1'), join(directory, 'data'));
    return { warehouse: join(directory, 'data') };
  });
  const catalog = await lake.connect();
  const namespace = ['volumes'];
  const sql = { namespace };
  await lake.execute('CREATE NAMESPACE volumes');
  for (const name of ['a', 'b']) {
    await lake.execute(`CREATE TABLE volumes.${name} (id INT)`, sql);
    await lake.execute(`INSERT INTO volumes.${name} VALUES (1), (2)`, sql);
    await lake.execute(`INSERT INTO volumes.${name} VALUES (3)`, sql);
  }
  await lake.execute("CALL system.rewrite_data_files(table => 'volumes.a', " +
    'rewrite_all => TRUE)', sql);
  const location = async (name) => fileURLToPath(
    (await metadataOf(catalog, { namespace, name })).location);
  const aData = join(await location('a'), 'data');
  const bData = join(await location('b'), 'data');
  const aFiles = (await readdir(aData)).sort();

  // Someone "shared" A's files into B with a symlink, and linked a folder
  // outside the warehouse while debugging.
  const outside = join(lake.directory, 'home-dir');
  await mkdir(outside);
  await writeFile(join(outside, 'notes.txt'), 'keep me');
  await symlink(aData, join(bData, 'shared-from-a'));
  await symlink(outside, join(bData, 'debug'));
  await writeFile(join(bData, 'stray.parquet'), 'not referenced');
  await lake.execute("CALL system.remove_orphan_files(table => 'volumes.b', " +
    'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)', sql);
  assert.deepEqual((await readdir(aData)).sort(), aFiles,
    'orphan cleanup of B followed a symlink into A');
  assert.deepEqual(await readdir(outside), ['notes.txt']);
  assert.ok(!(await readdir(bData)).includes('stray.parquet'),
    'the real orphan in B survived');
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM a', sql), 3);
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM b', sql), 3);
  await rm(join(bData, 'shared-from-a'));
  await rm(join(bData, 'debug'));

  // The same metadata spelled through the real path is still A's: it must
  // not register as a second table that shares A's files.
  const metadataLocation = await pointer(catalog, { namespace, name: 'a' });
  const real = pathToFileURL(realpathSync(fileURLToPath(metadataLocation)))
    .href;
  assert.notEqual(real, metadataLocation);
  const alias = await lake.rest('POST', '/v1/namespaces/volumes/register', {
    name: 'a_alias', 'metadata-location': real,
  });
  assert.ok(alias.status >= 400 && alias.status < 500, `${alias.status}`);
  // Writing through the symlinked path keeps working end to end.
  await lake.execute('INSERT INTO volumes.a VALUES (4)', sql);
  await lake.execute("CALL system.expire_snapshots(table => 'volumes.a', " +
    "older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)", sql);
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM a', sql), 4);
  lake.assertNoServerErrors();
});

test('304 table names that break filesystems', async (t) => {
  const lake = await startLakehouse(t);
  await lake.execute('CREATE NAMESPACE names');
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'int' }],
  };
  const tablesDirectory = join(lake.warehouse, 'names');
  const create = (name) => lake.rest('POST', '/v1/namespaces/names/tables',
    { name, schema });
  const quote = (name) => `names.\`${name.replaceAll('`', '``')}\``;
  const usable = async (name, value = 7) => {
    await lake.execute(`INSERT INTO ${quote(name)} VALUES (${value})`,
      { namespace: ['names'] });
    assert.deepEqual(await lake.rows(`SELECT id FROM ${quote(name)}`,
      { namespace: ['names'] }), [[value]], name);
  };
  // NAME_MAX is 255 bytes, not 255 characters.
  for (const name of ['x'.repeat(200), 'y'.repeat(250), '€'.repeat(100),
    '😀'.repeat(70)]) {
    const before = await readdir(tablesDirectory).catch(() => []);
    const created = await create(name);
    if (created.status === 200) {
      await usable(name);
    } else {
      assert.ok(created.status >= 400 && created.status < 500,
        `${Buffer.byteLength(name)} bytes: ${created.status}`);
      assert.deepEqual(await readdir(tablesDirectory).catch(() => []),
        before, 'a refused name left a directory behind');
    }
  }
  // Same text, different Unicode normalization: two tables, two folders,
  // and dropping one leaves the other alone.
  const composed = 'caf\u00e9';
  const decomposed = 'cafe\u0301';
  assert.equal((await create(composed)).status, 200);
  assert.equal((await create(decomposed)).status, 200);
  const catalog = await lake.connect();
  const locationOf = async (name) => (await metadataOf(catalog,
    { namespace: ['names'], name })).location;
  assert.notEqual(await locationOf(composed), await locationOf(decomposed));
  await usable(composed, 7);
  await usable(decomposed, 8);
  await lake.rest('DELETE', `/v1/namespaces/names/tables/${
    encodeURIComponent(decomposed)}?purgeRequested=true`);
  assert.deepEqual(await lake.rows(`SELECT id FROM ${quote(composed)}`,
    { namespace: ['names'] }), [[7]]);
  // A trailing space is a different table with its own folder.
  assert.equal((await create('orders ')).status, 200);
  assert.equal((await create('orders')).status, 200);
  assert.notEqual(await locationOf('orders '), await locationOf('orders'));
  // Path syntax is refused outright.
  for (const name of ['.', '..', 'a/b', 'a\\b', 'a\u0000b', 'a\nb']) {
    const refused = await create(name);
    assert.equal(refused.status, 400, JSON.stringify(name));
  }
  lake.assertNoServerErrors();
});

test('305 paging through tables while jobs create and drop them',
  async (t) => {
    const lake = await startLakehouse(t);
    await lake.execute('CREATE NAMESPACE churn');
    const sql = { namespace: ['churn'] };
    const stable = Array.from({ length: 45 }, (_, index) =>
      `stable_${String(index).padStart(2, '0')}`);
    for (const name of stable) {
      await lake.execute(`CREATE TABLE churn.${name} (id INT)`, sql);
    }
    let churning = true;
    const churn = (async () => {
      let index = 0;
      while (churning) {
        const name = `tmp_${String(index).padStart(4, '0')}`;
        await lake.execute(`CREATE TABLE churn.${name} (id INT)`, sql);
        if (index % 2) {
          await lake.execute(`DROP TABLE churn.tmp_${
            String(index - 1).padStart(4, '0')}`, sql);
        }
        index += 1;
      }
    })();
    try {
      for (let pass = 0; pass < 4; pass += 1) {
        const seen = [];
        let token = '';
        do {
          const page = await lake.rest('GET',
            `/v1/namespaces/churn/tables?pageSize=7&pageToken=${
              encodeURIComponent(token)}`);
          assert.equal(page.status, 200);
          seen.push(...page.body.identifiers.map(({ name }) => name));
          token = page.body['next-page-token'];
        } while (token);
        assert.equal(new Set(seen).size, seen.length,
          `pass ${pass} listed a table twice`);
        assert.deepEqual(seen.filter((name) => name.startsWith('stable_'))
          .sort(), stable, `pass ${pass} skipped a stable table`);
      }
    } finally {
      churning = false;
      await churn;
    }
    lake.assertNoServerErrors();
  });

test('306 an S3 lifecycle rule ate data files', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['lifecycle'];
  const sql = { namespace };
  const id = { namespace, name: 'orders' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, ordersSchema);
  const topic = new Topic('orders', 'orders-v1', 2);
  const sink = () => icebergSink(catalog, id, topic.source(), ordersMapper)
    .sink;
  for (let batch = 0; batch < 8; batch += 1) {
    await sink().processBatch(topic.burst(10, (index) =>
      orderValue(batch * 10 + index)));
  }
  const files = (await lake.rows('SELECT file_path FROM orders.files', sql))
    .map(([path]) => path);
  assert.equal(files.length, 8);

  // The lifecycle rule expires three objects.
  const eaten = [files[1], files[4], files[6]];
  for (const file of eaten) {
    await rm(fileURLToPath(file));
  }
  const broken = await sqlStatus(lake, 'SELECT COUNT(*) FROM orders', sql);
  assert.ok(broken.status >= 400, `a read over lost files: ${broken.status}`);
  assert.doesNotMatch(JSON.stringify(broken.body), /\/home\//u);

  // Detect: metadata tables still answer without the data.
  const missing = [];
  for (const [path] of await lake.rows('SELECT file_path FROM orders.files',
    sql)) {
    try {
      await stat(fileURLToPath(path));
    } catch (error) {
      if (error.code === 'ENOENT') {missing.push(path);}
    }
  }
  assert.deepEqual(missing.sort(), [...eaten].sort());

  // Repair: drop the dead references, then replay exactly the lost offsets
  // through a dedicated repair stream so a rerun cannot double them.
  await catalog.removeFiles(id, missing);
  const present = new Set((await lake.rows(
    'SELECT kafka_partition, kafka_offset FROM orders', sql,
  )).map(([partition, offset]) => `${partition}/${offset}`));
  const lost = topic.log.filter(({ partition, offset }) =>
    !present.has(`${partition}/${offset}`));
  assert.equal(lost.length, 30);
  const repair = () => icebergSink(catalog, id,
    { ...topic.source(), sourceId: 'orders-repair-2026-12-04' },
    ordersMapper, { initialization: 'allow-existing' }).sink;
  await repair().processBatch(lost);
  await repair().processBatch(lost);
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
      'FROM orders',
    sql,
  ), [[80n, 80n]]);
  // The main stream kept its checkpoint through the surgery.
  const before = await pointer(catalog, id);
  await sink().processBatch(topic.log);
  assert.equal(await pointer(catalog, id), before);
  await sink().processBatch(topic.burst(10, (index) => orderValue(80 + index)));
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
      'FROM orders',
    sql,
  ), [[90n, 90n]]);
  lake.assertNoServerErrors();
});

test('307 a catalog container that runs in a local time zone', async (t) => {
  const lake = await startLakehouse(t);
  const zones = ['UTC', 'Pacific/Chatham', 'America/St_Johns', 'Asia/Kolkata'];
  const servers = [];
  for (const zone of zones) {
    servers.push(await startZonedServer(t, lake.directory, zone));
  }
  assert.deepEqual(servers.map(({ offset }) => offset !== 0),
    [false, true, true, true], 'the child processes did not take TZ');
  const setup = [
    'CREATE NAMESPACE tz',
    'CREATE TABLE tz.events (id INT, ts TIMESTAMPTZ, wall TIMESTAMP, ' +
      'd DATE) PARTITIONED BY (days(ts), hours(ts))',
    'INSERT INTO tz.events VALUES ' +
      "(1, TIMESTAMP '2026-03-29T01:30:00Z', " +
      "TIMESTAMP '2026-03-29 02:30:00', DATE '2026-03-29'), " +
      "(2, TIMESTAMP '2026-12-31T23:30:00-05:00', " +
      "TIMESTAMP '2026-12-31 23:30:00', DATE '2026-12-31'), " +
      "(3, TIMESTAMP '1969-12-31T23:59:59.999999Z', " +
      "TIMESTAMP '1969-12-31 23:59:59', DATE '1969-12-31')",
  ];
  const battery = [
    'SELECT id, CAST(ts AS DATE), EXTRACT(HOUR FROM ts), ' +
      "date_trunc('day', ts), CAST(wall AS DATE), d + 1, " +
      "datediff(d, DATE '2026-01-01'), date_format(ts, 'yyyy-MM-dd HH:mm'), " +
      'CAST(d AS TIMESTAMP), EXTRACT(HOUR FROM wall) FROM tz.events ' +
      'ORDER BY id',
    'SELECT partition, record_count FROM tz.events.partitions ' +
      'ORDER BY partition',
    "SELECT id FROM tz.events WHERE ts >= TIMESTAMP '2027-01-01T00:00:00Z'",
    "SELECT id FROM tz.events WHERE d = DATE '2026-12-31'",
    "SELECT to_date('31/12/2026', 'dd/MM/yyyy'), " +
      "CAST('2026-07-01' AS TIMESTAMP), " +
      "CAST(TIMESTAMP '2026-07-01 23:30:00' AS DATE), " +
      'CURRENT_DATE = CAST(CURRENT_TIMESTAMP AS DATE)',
  ];
  const results = [];
  for (const server of servers) {
    for (const statement of setup) {
      const done = await server.sql(statement, { namespace: ['tz'] });
      assert.equal(done.status, 200, `${server.zone}: ${statement}`);
    }
    const answers = [];
    for (const query of battery) {
      const answer = await server.sql(query, { namespace: ['tz'] });
      assert.equal(answer.status, 200, `${server.zone}: ${query}`);
      answers.push(answer.body.rows);
    }
    results.push(answers);
  }
  for (let index = 1; index < servers.length; index += 1) {
    assert.deepEqual(results[index], results[0],
      `${servers[index].zone} answered differently from UTC`);
  }
  assert.deepEqual(results[0][2], [[2]]);
  assert.deepEqual(results[0][3], [[2]]);
  assert.deepEqual(results[0][4][0][3], true);

  // The client in a laptop's local zone writes the same instants and dates.
  const catalog = await lake.connect();
  const namespace = ['tz'];
  await catalog.createNamespace(namespace);
  const id = { namespace, name: 'client_events' };
  await catalog.createTable(id, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', required: true, type: 'int' },
      { id: 2, name: 'ts', required: true, type: 'timestamptz' },
      { id: 3, name: 'd', required: true, type: 'date' },
    ],
  });
  const previous = process.env.TZ;
  process.env.TZ = 'America/St_Johns';
  try {
    assert.notEqual(new Date('2026-06-01T00:00:00Z').getTimezoneOffset(), 0);
    await catalog.append(id, [
      { id: 1, ts: new Date('2026-12-31T23:30:00Z'), d: '2026-12-31' },
      { id: 2, ts: '2026-01-01T00:15:00-03:30', d: '2026-01-01' },
    ]);
  } finally {
    if (previous === undefined) {
      delete process.env.TZ;
    } else {
      process.env.TZ = previous;
    }
  }
  assert.deepEqual(await lake.rows(
    "SELECT id, date_format(ts, 'yyyy-MM-dd HH:mm'), d FROM client_events " +
      'ORDER BY id',
    { namespace },
  ), [[1, '2026-12-31 23:30', '2026-12-31'],
    [2, '2026-01-01 03:45', '2026-01-01']]);
  lake.assertNoServerErrors();
});

test("308 the intern's DELETE without WHERE during streaming", async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['prod'];
  const sql = { namespace };
  const exact = async (name) => lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
      `FROM ${name}`,
    sql,
  );
  await catalog.createNamespace(namespace);
  // One incident, replayed on two copies of the table.
  const replay = async (name) => {
    const id = { namespace, name };
    await catalog.createTable(id, ordersSchema);
    const topic = new Topic('orders', 'orders-v1', 2);
    const sink = () => icebergSink(catalog, id, topic.source(), ordersMapper)
      .sink;
    let produced = 0;
    const stream = async (batches) => {
      for (let batch = 0; batch < batches; batch += 1) {
        await sink().processBatch(topic.burst(10, () =>
          orderValue(produced++)));
      }
    };
    await stream(5);
    // Friday 17:04: the intern meant to add a WHERE clause.
    await lake.execute(`DELETE FROM ${name}`, sql);
    const [deleted] = (await snapshotSummaries(catalog, id)).slice(-1);
    assert.equal(deleted.operation, 'delete');
    // The sink keeps streaming on top of the empty table.
    await stream(3);
    assert.equal(await scalar(lake, `SELECT COUNT(*) FROM ${name}`, sql), 30);
    const history = await snapshotSummaries(catalog, id);
    const position = history.findIndex(({ id: snapshot }) =>
      String(snapshot) === String(deleted.id));
    return {
      id, topic, sink, stream,
      beforeDelete: history[position - 1].id,
      afterwards: history.slice(position + 1)
        .filter(({ operation }) => operation === 'append')
        .map(({ id: snapshot }) => snapshot),
    };
  };

  // The safe fix keeps history moving forward: put the deleted rows back
  // from the snapshot before the DELETE.
  const forward = await replay('orders');
  await lake.execute('INSERT INTO orders SELECT * FROM orders VERSION AS OF ' +
    `${forward.beforeDelete}`, sql);
  assert.deepEqual(await exact('orders'), [[80n, 80n]]);
  // The sink restarts and redelivers everything since its last group
  // commit; its checkpoint is still at the head, so nothing doubles.
  await forward.sink().processBatch(forward.topic.log);
  await forward.stream(2);
  assert.deepEqual(await exact('orders'), [[100n, 100n]]);

  // The Spark-procedure fix: roll back, then cherry-pick the appends that
  // came after the DELETE. The data is right...
  const picked = await replay('orders_picked');
  assert.equal(picked.afterwards.length, 3);
  await lake.execute('CALL system.rollback_to_snapshot(' +
    `'prod.orders_picked', ${picked.beforeDelete})`, sql);
  for (const snapshot of picked.afterwards) {
    await catalog.cherryPick(picked.id, snapshot);
  }
  assert.deepEqual(await exact('orders_picked'), [[80n, 80n]]);
  await t.test('308b the Kafka checkpoint survives a cherry-pick', async () => {
    await picked.sink().processBatch(picked.topic.log);
    assert.deepEqual(await exact('orders_picked'), [[80n, 80n]]);
  });
  lake.assertNoServerErrors();
});
