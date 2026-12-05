import assert from 'node:assert/strict';
import { readdir, stat } from 'node:fs/promises';
import { dirname } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  DeterministicTopic,
  FakeKafkaJsConsumer,
  Topic,
  assertExactlyOnce,
  bronzeSchema,
  exactlyOnceCounts,
  farFuture,
  head,
  icebergSink,
  isTableCommit,
  metadataOf,
  pointer,
  rejectsWithCode,
  rejectsWithoutSideEffects,
  runKafkaJsSink,
  scalar,
  seededRandom,
  shuffled,
  sqlStatus,
  startLakehouse,
  startProxy,
  withEnvelope,
} from './bulletproof.mjs';

// Kafka topics as they exist in a company that ran Kafka Connect for years:
// thousands of partitions with offsets past 2^53, topic and group names that
// only Kafka's naming rules limit, producers that ship fields before the
// table has them, a quiet topic that shares a table with a loud one under
// aggressive maintenance, a shadow pipeline promoted through a branch, and a
// consumer group that rebalances while the catalog is slow. The Iceberg sink
// for Kafka Connect kept offsets in snapshot summaries and survived all of
// it; lakehouse-kafka must too.

const checkpointPrefix = 'kafka.lakehouse-ts.v1.';

/** The table property where lakehouse-kafka keeps a branch checkpoint. */
function propertyKey(sourceId, branch = 'main') {
  return `${checkpointPrefix}${encodeURIComponent(sourceId)}.branch.${
    encodeURIComponent(branch)}`;
}

/** The snapshot-summary key where lakehouse-kafka keeps a checkpoint. */
function summaryKey(sourceId) {
  return `${checkpointPrefix}${encodeURIComponent(sourceId)}`;
}

async function properties(catalog, id) {
  return (await metadataOf(catalog, id)).properties ?? {};
}

async function storedCheckpoint(catalog, id, sourceId, branch) {
  const encoded = (await properties(catalog, id))[
    propertyKey(sourceId, branch)];
  return encoded === undefined ? undefined : JSON.parse(encoded);
}

/** The error behind a failed batch: the first failed sink's, or the batch's. */
async function batchFailure(promise) {
  try {
    await promise;
  } catch (error) {
    const failed = [...error?.statuses?.values?.() ?? []]
      .find((status) => status.error !== undefined);
    return failed?.error ?? error;
  }
  return assert.fail('expected the batch to fail');
}

function plain(value) {
  return JSON.parse(JSON.stringify(value, (_, item) =>
    typeof item === 'bigint' ? item.toString() : item));
}

test('327 a 2,048-partition topic with offsets past 2^53', async (t) => {
  const lake = await startLakehouse(t);
  const proxy = await startProxy(t, lake.base);
  const catalog = await proxy.connect();
  const namespace = ['firehose'];
  const sql = { namespace };
  const id = { namespace, name: 'clicks' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'page', required: false, type: 'string' },
  ]), {
    properties: {
      'write.metadata.previous-versions-max': '4',
      'write.metadata.delete-after-commit.enabled': 'true',
    },
  });
  // The ingress records every commit body the sink sends.
  const commitBytes = [];
  proxy.delay((info) => {
    if (isTableCommit(info, 'clicks')) {
      commitBytes.push(info.body.length);
    }
    return false;
  }, 0);

  // A topic that a MirrorMaker migration left with offsets past 2^53, which
  // a JavaScript number cannot hold exactly.
  const partitions = 2048;
  const topic = new Topic('clickstream', 'Zq3Z9Kf1TqS5YbGq-5aGQw', partitions);
  const past53 = 2n ** 53n;
  topic.next = topic.next.map((_, partition) =>
    past53 + 1n + BigInt(partition) * 1_000_003n);
  const random = seededRandom(327);
  const map = withEnvelope((record) => ({ page: record.value }));
  const sink = (client = catalog) =>
    icebergSink(client, id, topic.source(), map).sink;
  const all = [...Array(partitions).keys()];
  let produced = 0;
  // Sparse traffic: each poll touches about 5% of the partitions, and
  // compaction left gaps between offsets.
  const poll = () => shuffled(all, random).slice(0, 102)
    .flatMap((partition) => Array.from(
      { length: random.integer(1, 2) },
      () => {
        produced += 1;
        return topic.produce(partition, `/page/${produced}`, {
          offset: topic.next[partition] + BigInt(random.integer(0, 3)),
        });
      },
    ));
  const metadataPath = async () => fileURLToPath(
    (await catalog.loadTableMetadata(id)).metadataLocation);
  const metadataBytes = [];
  for (let batch = 1; batch <= 32; batch += 1) {
    await sink().processBatch(poll());
    metadataBytes.push((await stat(await metadataPath())).size);
    if (batch % 8 === 0) {
      await lake.execute('CALL system.expire_snapshots(table => ' +
        `'firehose.clicks', older_than => ${farFuture}, retain_last => 3)`,
      sql);
    }
  }
  await assertExactlyOnce(lake, 'clicks', produced, sql);
  const finalBytes = (await stat(await metadataPath())).size;

  // The checkpoint covers every partition the topic touched, exactly.
  const checkpoint = await storedCheckpoint(catalog, id, 'clickstream');
  const touched = [...new Set(topic.log.map(({ partition }) => partition))];
  assert.equal(Object.keys(checkpoint.nextOffsets).length, touched.length);
  assert.ok(touched.length > 1500, `${touched.length} partitions touched`);
  for (const partition of touched) {
    assert.equal(checkpoint.nextOffsets[partition],
      topic.next[partition].toString());
  }
  const checkpointBytes = JSON.stringify(checkpoint).length;
  t.diagnostic(`checkpoint ${checkpointBytes} B, largest commit ` +
    `${Math.max(...commitBytes)} B, metadata.json peak ` +
    `${Math.max(...metadataBytes)} B, after expiry ${finalBytes} B`);
  // Every commit carries the checkpoint twice (summary and property), far
  // below the catalog's default 4 MiB request limit.
  assert.equal(commitBytes.length, 32);
  assert.ok(Math.max(...commitBytes) < 4 * 1024 * 1024);
  assert.ok(Math.max(...commitBytes) < 4 * checkpointBytes + 64 * 1024,
    `commit bodies of ${Math.max(...commitBytes)} bytes`);
  // Metadata stays bounded: expiry keeps a handful of snapshots, each with
  // one checkpoint, instead of growing by one checkpoint per commit forever.
  assert.ok(Math.max(...metadataBytes) < 16 * checkpointBytes,
    `metadata grew to ${Math.max(...metadataBytes)} bytes`);
  const snapshots = await scalar(lake,
    'SELECT COUNT(*) FROM clicks.snapshots', sql);
  assert.ok(snapshots <= 3, `${snapshots} snapshots retained`);
  assert.ok(finalBytes < (snapshots + 3) * 2 * checkpointBytes,
    `${finalBytes} bytes for ${snapshots} snapshots`);
  // Old metadata files are deleted after each commit.
  const metadataFiles = (await readdir(dirname(await metadataPath())))
    .filter((name) => name.endsWith('.metadata.json'));
  assert.ok(metadataFiles.length <= 5,
    `${metadataFiles.length} metadata files kept`);

  // A restarted pod replays the whole log from a rewound group: nothing
  // doubles, and new records still land.
  const restarted = await lake.connect();
  for (let start = 0; start < topic.log.length; start += 700) {
    await sink(restarted).processBatch(topic.log.slice(start, start + 700));
  }
  await assertExactlyOnce(lake, 'clicks', produced, sql);
  await sink(restarted).processBatch(poll());
  await assertExactlyOnce(lake, 'clicks', produced, sql);

  // 64-bit offsets survive SQL exactly.
  const highest = topic.log.reduce((max, { offset }) =>
    (offset > max ? offset : max), 0n);
  const [[max]] = await lake.rows('SELECT MAX(kafka_offset) FROM clicks',
    sql);
  assert.equal(max, highest);
  const [last] = topic.log.slice(-1);
  assert.deepEqual(await lake.rows(
    'SELECT kafka_partition, page FROM clicks ' +
      `WHERE kafka_offset = ${last.offset}`,
    sql,
  ), [[last.partition, last.value]]);
  assert.equal(await scalar(lake,
    `SELECT COUNT(*) FROM clicks WHERE kafka_offset > ${past53}`, sql),
  produced);
  lake.assertNoServerErrors();
});

test('328 topic and group names that Kafka allows', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['names'];
  const sql = { namespace };
  const id = { namespace, name: 'firehose' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'source', required: true, type: 'string' },
    { name: 'body', required: false, type: 'string' },
  ]));
  // Kafka allows 249 characters of [a-zA-Z0-9._-]; '.' and '_' collide in
  // Kafka's own metric names but are different topics.
  const long = 'dc1.tenant_0042.orders-'.repeat(11).slice(0, 248);
  assert.equal(`${long}.`.length, 249);
  const sources = [
    { topic: 'orders.v1', groupId: 'etl|eu' },
    { topic: 'orders_v1', groupId: 'etl%7Ceu' },
    { topic: 'us-east.orders.v1', groupId: 'mirror/maker 2' },
    { topic: `${long}.`, groupId: 'g=1 ü 支払い' },
    { topic: `${long}_`, groupId: 'g=1 ü 支払い' },
    // Two clusters with the same topic name, told apart by sourceId; the
    // second sourceId is the first one's percent-encoding, as a careless
    // templating job produced it.
    { topic: 'payments', groupId: 'pay', sourceId: 'eu|payments/2026 ✓' },
    {
      topic: 'payments',
      groupId: 'pay',
      sourceId: encodeURIComponent('eu|payments/2026 ✓'),
    },
  ].map((source, index) => ({
    ...source,
    sourceId: source.sourceId ?? source.topic,
    log: new Topic(source.topic, `identity-${index}`, 2),
  }));
  const keys = sources.map(({ sourceId }) => propertyKey(sourceId));
  assert.equal(new Set(keys).size, sources.length);
  const map = (name) => withEnvelope((record) => ({
    source: name, body: record.value,
  }));
  const sinkFor = (source, groupId = source.groupId, options = {}) =>
    icebergSink(
      catalog, id,
      {
        ...source.log.source(groupId),
        ...(source.sourceId !== source.topic &&
          { sourceId: source.sourceId }),
      },
      map(source.sourceId),
      options,
    ).sink;
  let produced = 0;
  for (let round = 0; round < 4; round += 1) {
    for (const [index, source] of sources.entries()) {
      const records = source.log.burst(3 + (round % 2), (item) =>
        `${source.sourceId}#${round}.${item}`);
      produced += records.length;
      if (round === 0 && index > 0) {
        // Onboarding another topic into a table that already has history
        // takes an explicit decision.
        await rejectsWithCode(sinkFor(source).processBatch(records),
          'UNINITIALIZED_TABLE');
        await sinkFor(source, source.groupId,
          { initialization: 'allow-existing' }).processBatch(records);
        continue;
      }
      await sinkFor(source).processBatch(records);
    }
    if (round % 2 === 1) {
      // Every pod restarts from a rewound group: nothing doubles.
      for (const source of sources) {
        await sinkFor(source).processBatch(source.log.log);
      }
    }
  }
  const exact = async () => (await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT source, kafka_partition, ' +
      'kafka_offset) FROM firehose', sql))[0].map(Number);
  assert.deepEqual(await exact(), [produced, produced]);
  // Group IDs are not part of the checkpoint: a renamed group continues.
  await sinkFor(sources[0], 'etl|eu-v2').processBatch(sources[0].log.log);
  assert.deepEqual(await exact(), [produced, produced]);

  // Each source keeps its own checkpoint under a key that survives the
  // catalog byte for byte, through REST and through SQL.
  const response = await lake.rest('GET',
    '/v1/namespaces/names/tables/firehose');
  assert.equal(response.status, 200);
  const stored = response.body.metadata.properties;
  const sqlProperties = new Map(await lake.rows(
    'SELECT key, value FROM firehose.properties', sql));
  for (const source of sources) {
    const key = propertyKey(source.sourceId);
    const value = JSON.parse(stored[key]);
    assert.equal(value.topicIdentity, source.log.identity, key);
    assert.deepEqual(value.nextOffsets, Object.fromEntries(
      source.log.next.map((next, partition) =>
        [String(partition), next.toString()])), key);
    assert.equal(sqlProperties.get(key), stored[key]);
  }
  const ours = Object.keys(stored)
    .filter((key) => key.startsWith(checkpointPrefix));
  assert.deepEqual(ours.sort(), [...keys].sort());
  // The latest snapshot names the source that wrote it, under its own key.
  const metadata = await metadataOf(catalog, id);
  const current = metadata.snapshots.find((snapshot) =>
    snapshot['snapshot-id'] === metadata['current-snapshot-id']);
  assert.ok(Object.hasOwn(current.summary,
    summaryKey(sources.at(-1).sourceId)));
  // Spark's SHOW TBLPROPERTIES is not parsed; the metadata table is the way.
  const show = await sqlStatus(lake, 'SHOW TBLPROPERTIES firehose', sql);
  assert.equal(show.status, 400);
  assert.equal(show.body.error.sqlCode, 'SYNTAX_ERROR');
  lake.assertNoServerErrors();
});

test('329 producers drift ahead of the table', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['drift'];
  const sql = { namespace };
  const id = { namespace, name: 'orders' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'order_id', required: true, type: 'long' },
    { name: 'qty', required: false, type: 'int' },
    { name: 'placed_at', required: false, type: 'timestamptz' },
    {
      name: 'customer',
      required: false,
      type: {
        type: 'struct',
        fields: [
          { id: 100, name: 'name', required: false, type: 'string' },
          { id: 101, name: 'tier', required: false, type: 'string' },
        ],
      },
    },
    {
      name: 'attrs',
      required: false,
      type: {
        type: 'map',
        'key-id': 102,
        key: 'string',
        'value-id': 103,
        value: 'int',
        'value-required': false,
      },
    },
    { name: 'status', required: true, type: 'string' },
  ]));
  // A schemaless JSON passthrough, the way a Connect job was configured.
  const topic = new Topic('orders.json', 'orders-json-v1', 2);
  let fallbackToKafkaTime = false;
  const map = withEnvelope((record) => {
    const value = JSON.parse(record.value);
    if (fallbackToKafkaTime && Number.isNaN(Date.parse(value.placed_at))) {
      value.placed_at = new Date(Number(record.timestamp));
    }
    return value;
  });
  const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
  let orderId = 0;
  let quantityName = 'qty';
  const order = (fields = {}) => ({
    order_id: ++orderId,
    [quantityName]: 2,
    placed_at: '2026-12-04T10:00:00+01:00',
    customer: { name: 'Ada', tier: 'gold' },
    attrs: { coupons: 1 },
    status: 'placed',
    ...fields,
  });
  const produce = (values) => values.map((value, index) =>
    topic.produce(index % 2, JSON.stringify(value)));
  let landed = 0;
  // Each drift fails loudly, names the field, and moves nothing; the fix
  // makes the very same records land.
  const drift = async (values, expected, fix) => {
    const records = produce(values);
    const before = await pointer(catalog, id);
    const failure = await batchFailure(sink().processBatch(records));
    assert.equal(failure.icebergCode, 'INVALID_ARGUMENT', failure.message);
    assert.match(failure.message, expected);
    assert.equal(await pointer(catalog, id), before);
    await fix();
    await sink().processBatch(records);
    landed += records.length;
    await assertExactlyOnce(lake, 'orders', landed, sql);
    return records;
  };
  await sink().processBatch(produce([order(), order()]));
  landed += 2;

  // A field the table does not have yet.
  await drift([order({ channel: 'web' }), order({ channel: 'app' })],
    /Unknown field channel/u,
    () => lake.execute('ALTER TABLE orders ADD COLUMN channel STRING', sql));
  // A renamed field: the producer team now sends quantity.
  quantityName = 'quantity';
  await drift([order({ quantity: 5 }), order({ quantity: 6 })],
    /Unknown field quantity/u,
    () => lake.execute('ALTER TABLE orders RENAME COLUMN qty TO quantity',
      sql));
  // A wholesale order past 2^31.
  await drift([order({ quantity: 3_000_000_000 })],
    /32-bit/u,
    () => lake.execute('ALTER TABLE orders ALTER COLUMN quantity TYPE BIGINT',
      sql));
  // A nested field; Spark's dotted ALTER is not parsed, Java's UpdateSchema
  // is the way.
  await drift([order({ customer: { name: 'Bo', tier: 'new', region: 'eu' } })],
    /Unknown field region/u,
    async () => {
      await rejectsWithoutSideEffects(lake, catalog, id,
        ['ALTER TABLE orders ADD COLUMN customer.region STRING'],
        { status: 400, code: 'SYNTAX_ERROR' }, sql);
      await catalog.updateSchema(id, (update) => update
        .addColumn('region', 'string', { parent: 'customer' }));
    });
  // A required field the producer stopped sending.
  const unsent = (value) => {
    const copy = { ...value };
    delete copy.status;
    return copy;
  };
  await drift([unsent(order())], /Missing required field status/u,
    () => lake.execute('ALTER TABLE orders ALTER COLUMN status DROP NOT NULL',
      sql));
  // Free text where a timestamp belongs: the mapper falls back to Kafka time.
  await drift([order({ placed_at: 'yesterday' })], /Invalid timestamptz/u,
    () => {
      fallbackToKafkaTime = true;
    });
  // A map value past int.
  await drift([order({ attrs: { coupons: 2 ** 40 } })], /32-bit|integer/u,
    async () => {
      await rejectsWithoutSideEffects(lake, catalog, id,
        ['ALTER TABLE orders ALTER COLUMN attrs.value TYPE BIGINT'],
        { status: 400, code: 'SYNTAX_ERROR' }, sql);
      await catalog.updateSchema(id, (update) => update
        .updateColumn('attrs.value', 'long'));
    });

  // Every drifted record landed with its values, nothing defaulted to NULL.
  const rows = await lake.rows('SELECT order_id, quantity, channel, ' +
    'customer.region, status, attrs, placed_at FROM orders ORDER BY order_id',
  sql);
  assert.equal(rows.length, landed);
  const byId = new Map(rows.map((row) => [Number(row[0]), plain(row)]));
  assert.deepEqual(byId.get(3).slice(1, 3), ['2', 'web']);
  assert.deepEqual(byId.get(5).slice(1, 2), ['5']);
  assert.deepEqual(byId.get(7).slice(1, 2), ['3000000000']);
  assert.equal(byId.get(8)[3], 'eu');
  assert.equal(byId.get(9)[4], null);
  assert.notEqual(byId.get(10)[6], null);
  assert.deepEqual(byId.get(11)[5], {
    kind: 'map', entries: [['coupons', String(2 ** 40)]],
  });
  assert.equal(byId.get(1)[6], '2026-12-04T09:00:00');

  await t.test('329b epoch milliseconds are not read as microseconds',
    async () => {
    fallbackToKafkaTime = false;
    const millis = Date.parse('2026-12-04T09:00:00Z');
    const records = produce([order({ placed_at: millis })]);
    await sink().processBatch(records);
    // Kafka Connect's RecordConverter reads a number as epoch millis.
    const [[placed]] = await lake.rows('SELECT placed_at FROM orders ' +
      `WHERE kafka_offset = ${records[0].offset} AND kafka_partition = ` +
      `${records[0].partition}`, sql);
    assert.equal(placed, '2026-12-04T09:00:00');
  });
  lake.assertNoServerErrors();
});

test('330 a quiet topic and a loud topic under aggressive maintenance',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['shared'];
    const sql = { namespace };
    const id = { namespace, name: 'events' };
    await catalog.createNamespace(namespace);
    await catalog.createTable(id, bronzeSchema([
      { name: 'source', required: true, type: 'string' },
      { name: 'body', required: false, type: 'string' },
    ]));
    const loud = new Topic('clicks', 'clicks-v1', 2);
    const quiet = new Topic('refunds', 'refunds-v1', 1);
    const map = (name) => withEnvelope((record) => ({
      source: name, body: record.value,
    }));
    const sink = (topic, options) => icebergSink(catalog, id, topic.source(),
      map(topic.name), options).sink;
    let produced = 0;
    const stream = async (topic, count, options) => {
      produced += count;
      await sink(topic, options).processBatch(topic.burst(count, (index) =>
        `${topic.name}-${topic.log.length + index}`));
    };
    const exact = async () => (await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT source, kafka_partition, ' +
        'kafka_offset) FROM events', sql))[0].map(Number);
    const maintain = async () => {
      await lake.execute(
        "CALL system.rewrite_data_files(table => 'shared.events')", sql);
      await lake.execute("CALL system.rewrite_manifests('shared.events')",
        sql);
      await lake.execute('CALL system.expire_snapshots(table => ' +
        `'shared.events', older_than => ${farFuture}, retain_last => 2, ` +
        'clean_expired_metadata => true)', sql);
    };
    const quietSnapshotsLeft = async () => (await metadataOf(catalog, id))
      .snapshots.filter((snapshot) =>
        Object.hasOwn(snapshot.summary ?? {}, summaryKey('refunds'))).length;
    const restartBoth = async () => {
      for (const topic of [loud, quiet]) {
        await sink(topic).processBatch(topic.log);
      }
      assert.deepEqual(await exact(), [produced, produced]);
    };

    await stream(quiet, 3);
    await stream(loud, 10, { initialization: 'allow-existing' });
    for (let batch = 1; batch < 6; batch += 1) {
      await stream(loud, 10);
    }
    await stream(quiet, 2);
    for (let batch = 0; batch < 6; batch += 1) {
      await stream(loud, 10);
    }
    await maintain();
    // The quiet topic's last checkpoint snapshot is gone; only its table
    // property remembers where it stopped.
    assert.equal(await quietSnapshotsLeft(), 0);
    await restartBoth();
    await stream(loud, 10);
    await stream(quiet, 4);
    await stream(loud, 10);
    await stream(loud, 10);
    await maintain();
    assert.equal(await quietSnapshotsLeft(), 0);
    await restartBoth();

    // An engineer cleans up "unknown" properties. Spark's UNSET is not
    // parsed; Java's UpdateProperties removes it.
    const key = propertyKey('refunds');
    await rejectsWithoutSideEffects(lake, catalog, id,
      [`ALTER TABLE events UNSET TBLPROPERTIES ('${key}')`],
      { status: 400, code: 'SYNTAX_ERROR' }, sql);
    await catalog.updateProperties(id, {}, [key]);
    // With neither a snapshot nor a property left, the quiet sink refuses
    // to guess: no replay from offset 0, no silent skip.
    const before = await pointer(catalog, id);
    await rejectsWithCode(sink(quiet).processBatch(quiet.log),
      'CHECKPOINT_EXPIRED');
    assert.equal(await pointer(catalog, id), before);
    assert.deepEqual(await exact(), [produced, produced]);
    // `initialization: 'allow-existing'` starts the source over at the
    // configured initial position: for a full replay that is offset 0.
    const fresh = icebergSink(catalog, id, quiet.source(), map('refunds'),
      { initialization: 'allow-existing' });
    const restart = await fresh.adapter.checkpoint();
    assert.equal(restart.initialized, false);
    assert.equal(restart.nextOffsets.size, 0);
    // The runbook: recover the watermark from the rows themselves, then
    // feed only what is past it.
    const watermark = new Map((await lake.rows(
      'SELECT kafka_partition, MAX(kafka_offset) + 1 FROM events ' +
        "WHERE source = 'refunds' GROUP BY kafka_partition", sql))
      .map(([partition, next]) => [partition, next]));
    const pending = quiet.burst(3, (index) => `refunds-late-${index}`);
    produced += pending.length;
    await fresh.sink.processBatch(quiet.log.filter(({ partition, offset }) =>
      offset >= (watermark.get(partition) ?? 0n)));
    assert.deepEqual(await exact(), [produced, produced]);
    // Its commit wrote a checkpoint again, so the default sink resumes.
    await sink(quiet).processBatch(quiet.log);
    await stream(quiet, 2);
    assert.deepEqual(await exact(), [produced, produced]);
    lake.assertNoServerErrors();
  });

test('331 a shadow pipeline cutover through a branch', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['cutover'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const v1 = withEnvelope((record) => ({ amount: record.value, band: null }));
  const v2 = withEnvelope((record) => ({
    amount: record.value,
    band: record.value >= 500n ? 'large' : 'small',
  }));
  // One table per scenario, each fed by its own copy of the topic.
  const setup = async (name) => {
    const id = { namespace, name };
    await catalog.createTable(id, bronzeSchema([
      { name: 'amount', required: true, type: 'long' },
      { name: 'band', required: false, type: 'string' },
    ]));
    const topic = new Topic('orders', 'orders-v1', 2);
    const sink = (mapper, groupId, branch) => icebergSink(catalog, id,
      topic.source(groupId), mapper, branch ? { branch } : {}).sink;
    const batches = [];
    const batch = () => {
      const records = topic.burst(10, () =>
        BigInt(100 * (topic.log.length % 9)));
      batches.push(records);
      return records;
    };
    const exact = () => exactlyOnceCounts(lake, name, sql);
    return { id, topic, sink, batch, batches, exact };
  };
  const shadowHead = async (id) =>
    (await metadataOf(catalog, id)).refs.shadow['snapshot-id'];

  // The shadow job, v2, writes a branch under its own consumer group; the
  // checkpoint follows the topic, not the group.
  const promote = async (s, v1Batches, v2Batches) => {
    for (let index = 0; index < 3; index += 1) {
      await s.sink(v1, 'orders-v1').processBatch(s.batch());
    }
    await catalog.createRef(s.id, 'shadow', await head(catalog, s.id),
      'branch');
    const shadowFrom = s.batches.length;
    for (let index = 0; index < Math.max(v1Batches, v2Batches); index += 1) {
      s.batch();
    }
    const at = (count) => s.batches.slice(shadowFrom, shadowFrom + count)
      .flat();
    await s.sink(v2, 'orders-v2', 'shadow').processBatch(at(v2Batches));
    await s.sink(v1, 'orders-v1').processBatch(at(v1Batches));
    // Data quality checks the shadow branch before the cutover.
    const [[shadowRows, banded]] = await lake.rows(
      `SELECT COUNT(*), COUNT(band) FROM ${s.id.name} ` +
        "VERSION AS OF 'shadow'", sql);
    assert.deepEqual([Number(shadowRows), Number(banded)],
      [10 * (3 + v2Batches), 10 * v2Batches]);
    // Spark's REPLACE BRANCH is not parsed, set_current_snapshot is not
    // implemented, and fast_forward refuses diverged branches; Java's
    // ManageSnapshots.setCurrentSnapshot is the way.
    const target = await shadowHead(s.id);
    await rejectsWithoutSideEffects(lake, catalog, s.id, [
      `ALTER TABLE ${s.id.name} REPLACE BRANCH main AS OF VERSION ${target}`,
    ], { status: 400, code: 'SYNTAX_ERROR' }, sql);
    await rejectsWithoutSideEffects(lake, catalog, s.id, [
      `CALL system.set_current_snapshot('cutover.${s.id.name}', ${target})`,
    ], { status: 501, code: 'UNSUPPORTED_FEATURE' }, sql);
    if (v1Batches > 0) {
      const forward = await sqlStatus(lake,
        `CALL system.fast_forward('cutover.${s.id.name}', 'main', 'shadow')`,
        sql);
      assert.ok(forward.status >= 400 && forward.status < 500,
        `fast_forward answered ${forward.status}`);
    }
    await catalog.setCurrentSnapshot(s.id, target);
    assert.equal(String(await head(catalog, s.id)), String(target));
    // v2 takes over main and continues from where its group stopped.
    await s.sink(v2, 'orders-v2').processBatch(
      s.batches.slice(shadowFrom + v2Batches).flat());
    await s.sink(v2, 'orders-v2').processBatch(s.batch());
    return s;
  };

  await t.test('331 a shadow that is ahead of main takes over cleanly',
    async () => {
      const s = await promote(await setup('orders_ahead'), 1, 3);
      const total = s.topic.log.length;
      assert.deepEqual(await s.exact(), [total, total]);
    });

  await t.test('331b a shadow that is behind main resumes from its own ' +
    'checkpoint', async () => {
    const s = await promote(await setup('orders_behind'), 3, 1);
    const total = s.topic.log.length;
    assert.deepEqual(await s.exact(), [total, total]);
  });

  await t.test('331c a rolled-back main reprocesses the rolled-back batches',
    async () => {
      const s = await setup('orders_rollback');
      const sink = () => s.sink(v1, 'orders-v1');
      await sink().processBatch(s.batch());
      await sink().processBatch(s.batch());
      const good = await head(catalog, s.id);
      await sink().processBatch(s.batch());
      await sink().processBatch(s.batch());
      // The last two commits came from a bad deploy: roll back, redeploy,
      // and let the sink reprocess them from Kafka.
      await lake.execute('CALL system.rollback_to_snapshot(' +
        `'cutover.orders_rollback', ${good})`, sql);
      assert.deepEqual(await s.exact(), [20, 20]);
      await sink().processBatch(s.topic.log);
      await sink().processBatch(s.batch());
      const total = s.topic.log.length;
      assert.deepEqual(await s.exact(), [total, total]);
    });
  lake.assertNoServerErrors();
});

test('332 a slow catalog and a rebalance storm', async (t) => {
  const lake = await startLakehouse(t);
  const direct = await lake.connect();
  const namespace = ['storm'];
  const sql = { namespace };
  const id = { namespace, name: 'payments' };
  await direct.createNamespace(namespace);
  await direct.createTable(id, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'kafka_partition', required: true, type: 'int' },
      { id: 2, name: 'kafka_offset', required: true, type: 'long' },
      { id: 3, name: 'order_id', required: true, type: 'long' },
    ],
  }, { formatVersion: 2 });
  const random = seededRandom(332);
  const latency = seededRandom(3320);
  const topic = new DeterministicTopic('payments', 'payments-v1', 6);
  const source = {
    topic: 'payments', groupId: 'payments-sink', topicIdentity: 'payments-v1',
  };
  const map = (record) => ({
    kafka_partition: record.partition,
    kafka_offset: BigInt(record.offset),
    order_id: BigInt(JSON.parse(Buffer.from(record.value)).orderId),
  });
  // Three pods, each behind its own sidecar that slows commits down.
  const slowDown = (proxy) => proxy.delay(
    (info) => isTableCommit(info, 'payments'),
    () => latency.integer(0, 80));
  const pods = await Promise.all([0, 1, 2].map(async (pod) => {
    const proxy = await startProxy(t, lake.base);
    slowDown(proxy);
    return { pod, proxy, catalog: await proxy.connect() };
  }));
  // Rules match in order, so a held commit goes in front of the latency.
  const holdNextCommit = (pod) => {
    pod.proxy.clear();
    const gate = pod.proxy.hold((info) => isTableCommit(info, 'payments'));
    slowDown(pod.proxy);
    return gate;
  };
  // The broker's view of the group: committed offsets, and which member
  // owns which partition in the current generation.
  const group = Array.from({ length: 6 }, () => 0n);
  let owners = new Map();
  const consume = (pod, partitions, generation) => {
    const consumer = new FakeKafkaJsConsumer(topic, topic.records, group,
      { assignment: partitions });
    const sink = icebergSink(pod.catalog, id, source, map,
      { writerEpoch: BigInt(generation) }).sink;
    const run = runKafkaJsSink(consumer, sink, {
      maxBatchWaitMs: 0, maxBufferedRecords: 4,
    });
    return { consumer, run, partitions, generation };
  };
  // The broker accepts offset commits only from the current owner.
  const settle = (member) => {
    for (const partition of member.partitions) {
      if (owners.get(partition) === member) {
        group[partition] = member.consumer.groupOffsets[partition];
      }
    }
  };
  const checkpointOf = async () => {
    const reader = icebergSink(direct, id, source, map).adapter;
    return (await reader.checkpoint()).nextOffsets;
  };
  const groupNeverAhead = async (label) => {
    const checkpoint = await checkpointOf();
    group.forEach((committed, partition) => {
      assert.ok(committed <= (checkpoint.get(partition) ?? 0n),
        `${label}: group offset ${committed} for partition ${partition} ` +
          `is ahead of the Iceberg checkpoint ${checkpoint.get(partition)}`);
    });
  };
  let crashes = 0;
  const generationRun = async (generation, assignment) => {
    owners = new Map();
    const members = assignment.map((partitions, pod) => {
      if (partitions.length === 0) {
        return undefined;
      }
      const member = consume(pods[pod], partitions, generation);
      for (const partition of partitions) {
        owners.set(partition, member);
      }
      return member;
    }).filter(Boolean);
    const results = await Promise.allSettled(members.map(({ run }) => run));
    crashes += results.filter(({ status }) => status === 'rejected').length;
    members.forEach(settle);
    await groupNeverAhead(`generation ${generation}`);
  };
  const deal = () => {
    const assignment = [[], [], []];
    for (const partition of shuffled([0, 1, 2, 3, 4, 5], random)) {
      assignment[random.integer(0, 2)].push(partition);
    }
    return assignment;
  };

  let generation = 0;
  for (; generation < 4; generation += 1) {
    topic.produce(random.integer(18, 30));
    await generationRun(generation, deal());
  }

  // Generation 4: pod 0 owns three partitions and hangs inside a commit.
  topic.produce(24);
  const gate = holdNextCommit(pods[0]);
  const zombie = consume(pods[0], [0, 1, 2], generation);
  owners = new Map([0, 1, 2].map((partition) => [partition, zombie]));
  const zombieOutcome = zombie.run.then(() => 'finished', (error) => error);
  await gate.arrived;
  // The session times out; generation 5 hands its partitions to the others.
  generation += 1;
  topic.produce(12);
  await generationRun(generation, [[], [0, 1, 2, 3], [4, 5]]);
  // The zombie's commit finally reaches the catalog.
  await gate.release();
  const outcome = await zombieOutcome;
  settle(zombie);
  if (outcome !== 'finished') {
    assert.ok(['WRITER_FENCED', 'SINK_COMMIT_FAILED'].includes(outcome.code),
      outcome.message);
  }
  await groupNeverAhead('after the zombie commit');

  // A second zombie whose sidecar is killed before the commit leaves it.
  generation += 1;
  topic.produce(18);
  const lost = holdNextCommit(pods[1]);
  const ghost = consume(pods[1], [3, 4, 5], generation);
  owners = new Map([3, 4, 5].map((partition) => [partition, ghost]));
  const ghostOutcome = ghost.run.then(() => 'finished', (error) => error);
  await lost.arrived;
  generation += 1;
  await generationRun(generation, [[3, 4, 5], [], [0, 1, 2]]);
  await lost.release('refuse');
  await ghostOutcome;
  settle(ghost);
  await groupNeverAhead('after the lost commit');

  for (generation += 1; generation < 10; generation += 1) {
    topic.produce(random.integer(18, 30));
    await generationRun(generation, deal());
  }
  // The storm passes: one pod drains everything.
  for (const pod of pods) {
    pod.proxy.clear();
  }
  await generationRun(generation, [[0, 1, 2, 3, 4, 5], [], []]);
  const produced = topic.records.length;
  const [[rows, coordinates, orders]] = await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset), ' +
      'COUNT(DISTINCT order_id) FROM payments', sql);
  assert.deepEqual([rows, coordinates, orders].map(Number),
    [produced, produced, produced]);
  // The table holds every offset; the group may trail it, never lead it.
  const checkpoint = await checkpointOf();
  assert.deepEqual(topic.nextOffsets.map((_, partition) =>
    checkpoint.get(partition)), topic.nextOffsets);
  await groupNeverAhead('after the storm');
  t.diagnostic(`${crashes} pod runs crashed and were replaced`);
  lake.assertNoServerErrors();
});
