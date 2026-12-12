import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import {
  KafkaPartitionReader,
  bronzeSchema,
  brokerOffsetBounds,
  createTopic,
  icebergSink,
  kafkaPlatform,
  produceAll,
  readAll,
  realKafkaJsConsumer,
  rejectsWithCode,
  runKafkaJsSink,
  scalar,
  startKafka,
  startLakehouse,
  text,
  tpKey,
  withEnvelope,
} from './streaming.mjs';

// The Kafka Connect replacement on a real broker: a kafka-platform KRaft
// broker feeds the lakehouse-kafka runner, which commits into this catalog.
// Every case checks Iceberg against what the broker says it holds.

let kafka;
let admin;
before(async () => {
  const started = performance.now();
  kafka = await startKafka();
  admin = await kafka.client({ idempotent: true });
  kafka.startupMs = performance.now() - started;
});
after(() => kafka?.close());

const envelopeColumns =
  'COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset)';

/** Iceberg rows per partition must end exactly at the broker's end offset. */
async function assertMatchesBroker(lake, table, topic, sql) {
  const reader = new KafkaPartitionReader(admin);
  const partitions = await reader.partitionsFor([topic]);
  const ends = await reader.listOffsets(partitions, -1n);
  const landed = new Map((await lake.rows(
    `SELECT kafka_partition, MAX(kafka_offset) + 1 FROM ${table} ` +
      'GROUP BY kafka_partition',
    sql,
  )).map(([partition, next]) => [tpKey(topic, partition), next]));
  for (const { partition } of partitions) {
    const key = tpKey(topic, partition);
    assert.equal(landed.get(key) ?? 0n, ends.get(key),
      `partition ${partition} of ${topic}`);
  }
}

test('309 exactly once over a real broker through two crashes', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['realkafka'];
  const sql = { namespace };
  const id = { namespace, name: 'payments' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'payment_id', required: true, type: 'long' },
    { name: 'cents', required: true, type: 'long' },
  ]));
  await createTopic(admin, 'payments', 4);
  const payment = (index) => ({
    key: `acct-${index % 37}`,
    value: JSON.stringify({ id: index, cents: (index * 7919) % 10_000 }),
  });
  await produceAll(admin, 'payments',
    Array.from({ length: 2_000 }, (_, index) => payment(index)));
  const source = {
    topic: 'payments', groupId: 'payments-sink', topicIdentity: 'payments-v1',
  };
  const map = withEnvelope((record) => {
    const body = JSON.parse(text(record.value));
    return { payment_id: BigInt(body.id), cents: BigInt(body.cents) };
  });
  const run = (consumer) => runKafkaJsSink(consumer,
    icebergSink(catalog, id, source, map).sink,
    { maxBatchWaitMs: 0, fetchOffsetBounds: brokerOffsetBounds(admin) });

  // The pod dies after 700 records; its last group commits survive.
  const groupOffsets = new Map();
  await run(realKafkaJsConsumer(admin, 'payments',
    { groupOffsets, stopAfterRecords: 700 }));
  const landedFirst = await scalar(lake, 'SELECT COUNT(*) FROM payments', sql);
  assert.ok(landedFirst >= 700 && landedFirst < 2_000, `${landedFirst}`);

  // The replacement pod starts from a group offset snapshot that is older
  // than Iceberg (the commit to Kafka was lost): the runner seeks forward to
  // the Iceberg checkpoint instead of re-writing.
  const stale = new Map([...groupOffsets].map(([partition, offset]) =>
    [partition, offset > 50n ? offset - 50n : 0n]));
  const second = realKafkaJsConsumer(admin, 'payments',
    { groupOffsets: stale, stopAfterRecords: 600 });
  await run(second);
  assert.ok(second.seekCalls.length > 0, 'the runner did not seek forward');

  // Traffic keeps arriving while the third pod drains everything.
  await produceAll(admin, 'payments',
    Array.from({ length: 500 }, (_, index) => payment(2_000 + index)));
  await run(realKafkaJsConsumer(admin, 'payments', { groupOffsets: stale }));
  assert.deepEqual(await lake.rows(`SELECT ${envelopeColumns}, ` +
    'COUNT(DISTINCT payment_id) FROM payments', sql),
  [[2_500n, 2_500n, 2_500n]]);
  await assertMatchesBroker(lake, 'payments', 'payments', sql);
  // A fourth start with nothing new writes nothing.
  const head = (await catalog.loadTableMetadata(id)).metadataLocation;
  await run(realKafkaJsConsumer(admin, 'payments', { groupOffsets: stale }));
  assert.equal((await catalog.loadTableMetadata(id)).metadataLocation, head);
  lake.assertNoServerErrors();
});

test('310 transactional producers through a real broker', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['txn'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const schema = bronzeSchema([
    { name: 'entry', required: true, type: 'string' },
    { name: 'outcome', required: true, type: 'string' },
  ]);
  const committed = { namespace, name: 'ledger' };
  const leaky = { namespace, name: 'ledger_uncommitted' };
  await catalog.createTable(committed, schema);
  await catalog.createTable(leaky, schema);
  await createTopic(admin, 'ledger', 2);
  const producer = await kafka.client({ transactionalId: 'ledger-writer' });
  const plain = await kafka.client({ idempotent: true });
  const expected = [];
  for (let round = 0; round < 8; round += 1) {
    const outcome = round % 3 === 2 ? 'aborted' : 'committed';
    producer.beginTransaction();
    await producer.send({
      topic: 'ledger',
      messages: Array.from({ length: 5 }, (_, index) => ({
        key: `txn-${round}`,
        value: JSON.stringify({ entry: `t${round}-${index}`, outcome }),
      })),
    });
    if (outcome === 'aborted') {
      await producer.abortTransaction();
    } else {
      await producer.commitTransaction();
      for (let index = 0; index < 5; index += 1) {
        expected.push(`t${round}-${index}`);
      }
    }
    // A non-transactional service writes into the same topic.
    await plain.send({
      topic: 'ledger',
      messages: [{ key: `plain-${round}`, value: JSON.stringify({
        entry: `p${round}`, outcome: 'plain',
      }) }],
    });
    expected.push(`p${round}`);
  }
  const map = withEnvelope((record) => JSON.parse(text(record.value)));
  const source = (name) => ({
    topic: 'ledger', groupId: `${name}-sink`, topicIdentity: 'ledger-v1',
  });

  // read_committed: markers and aborted batches leave offset gaps, and the
  // broker high watermark sits past the last data offset. No false alarms.
  await runKafkaJsSink(realKafkaJsConsumer(admin, 'ledger'),
    icebergSink(catalog, committed, source('ledger'), map).sink,
    { maxBatchWaitMs: 0, fetchOffsetBounds: brokerOffsetBounds(admin) });
  assert.deepEqual((await lake.rows(
    'SELECT entry FROM ledger ORDER BY entry', sql,
  )).map(([entry]) => entry), [...expected].sort());
  assert.equal(await scalar(lake,
    "SELECT COUNT(*) FROM ledger WHERE outcome = 'aborted'", sql), 0);
  // A restart neither rewrites nor trips the broker bounds check.
  const head = (await catalog.loadTableMetadata(committed)).metadataLocation;
  await runKafkaJsSink(realKafkaJsConsumer(admin, 'ledger'),
    icebergSink(catalog, committed, source('ledger'), map).sink,
    { maxBatchWaitMs: 0, fetchOffsetBounds: brokerOffsetBounds(admin) });
  assert.equal((await catalog.loadTableMetadata(committed)).metadataLocation,
    head);

  // The classic misconfiguration: read_uncommitted lands aborted money.
  await runKafkaJsSink(realKafkaJsConsumer(admin, 'ledger',
    { isolationLevel: 'read_uncommitted' }),
  icebergSink(catalog, leaky, source('leaky'), map).sink,
  { maxBatchWaitMs: 0 });
  assert.equal(await scalar(lake,
    "SELECT COUNT(*) FROM ledger_uncommitted WHERE outcome = 'aborted'", sql),
  10);
  lake.assertNoServerErrors();
});

test('311 retention outruns a lagging sink', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['retention'];
  const sql = { namespace };
  const id = { namespace, name: 'clicks' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'click', required: true, type: 'long' },
  ]));
  await createTopic(admin, 'clicks', 1);
  // Ten produce batches, so a small fetch returns one batch at a time.
  await produceAll(admin, 'clicks', Array.from({ length: 100 }, (_, index) =>
    ({ key: null, value: String(index) })), 10);
  const source = {
    topic: 'clicks', groupId: 'clicks-sink', topicIdentity: 'clicks-v1',
  };
  const map = withEnvelope((record) => ({ click: BigInt(text(record.value)) }));
  const groupOffsets = new Map();
  await runKafkaJsSink(realKafkaJsConsumer(admin, 'clicks',
    { groupOffsets, stopAfterRecords: 40, partitionMaxBytes: 64 }),
  icebergSink(catalog, id, source, map).sink,
  { maxBatchWaitMs: 0, fetchOffsetBounds: brokerOffsetBounds(admin) });
  const landed = await scalar(lake, 'SELECT COUNT(*) FROM clicks', sql);
  assert.ok(landed >= 40 && landed < 70);

  // Retention (here DeleteRecords) removes offsets the sink never read.
  const [deleted] = await admin.deleteRecords({
    partitions: [{ topic: 'clicks', partition: 0, offset: 70n }],
    timeoutMs: 10_000,
  });
  assert.equal(deleted.lowWatermark, 70n);
  // The sink must notice the hole instead of silently skipping it.
  const head = (await catalog.loadTableMetadata(id)).metadataLocation;
  await rejectsWithCode(runKafkaJsSink(realKafkaJsConsumer(admin, 'clicks',
    { groupOffsets }),
  icebergSink(catalog, id, source, map).sink,
  { maxBatchWaitMs: 0, fetchOffsetBounds: brokerOffsetBounds(admin) }),
  'OFFSET_RETENTION_GAP');
  assert.equal((await catalog.loadTableMetadata(id)).metadataLocation, head);

  // The owner accepts the loss with a new source identity starting at the
  // new log start, and SQL can show exactly what is missing.
  await runKafkaJsSink(realKafkaJsConsumer(admin, 'clicks', {
    groupOffsets: new Map([[0, 70n]]),
  }), icebergSink(catalog, id, { ...source, sourceId: 'clicks-after-gap' },
    map, { initialization: 'allow-existing' }).sink,
  { maxBatchWaitMs: 0, initialOffsets: new Map([[0, 70n]]),
    fetchOffsetBounds: brokerOffsetBounds(admin) });
  assert.deepEqual(await lake.rows(
    'SELECT MIN(kafka_offset), MAX(kafka_offset), COUNT(*) FROM clicks ' +
      'WHERE kafka_offset >= 70', sql,
  ), [[70n, 99n, 30n]]);
  const gaps = await lake.rows(
    'SELECT prev + 1, kafka_offset - 1 FROM (SELECT kafka_offset, ' +
      'LAG(kafka_offset) OVER (ORDER BY kafka_offset) AS prev FROM clicks) ' +
      'g WHERE kafka_offset - prev > 1', sql,
  );
  assert.deepEqual(gaps, [[BigInt(landed), 69n]]);
  lake.assertNoServerErrors();
});

test('312 the broker restarts in the middle of a stream', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['bounce'];
  const sql = { namespace };
  const id = { namespace, name: 'telemetry' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'reading', required: true, type: 'long' },
  ]));
  await createTopic(admin, 'telemetry', 3);
  const value = (index) =>
    ({ key: `sensor-${index % 11}`, value: String(index) });
  await produceAll(admin, 'telemetry',
    Array.from({ length: 600 }, (_, index) => value(index)));
  const source = {
    topic: 'telemetry', groupId: 'telemetry-sink',
    topicIdentity: 'telemetry-v1',
  };
  const map = withEnvelope((record) =>
    ({ reading: BigInt(text(record.value)) }));
  const groupOffsets = new Map();
  await runKafkaJsSink(realKafkaJsConsumer(admin, 'telemetry',
    { groupOffsets, stopAfterRecords: 250 }),
  icebergSink(catalog, id, source, map).sink, { maxBatchWaitMs: 0 });

  // The broker pod is rescheduled; its volume survives.
  const restartStarted = performance.now();
  await kafka.restart();
  t.diagnostic(`broker restart took ${
    Math.round(performance.now() - restartStarted)} ms`);
  const client = await kafka.client({ idempotent: true });
  assert.equal((await readAll(client, 'telemetry')).length, 600,
    'acknowledged records survive a broker restart');
  await produceAll(client, 'telemetry',
    Array.from({ length: 300 }, (_, index) => value(600 + index)));
  await runKafkaJsSink(realKafkaJsConsumer(client, 'telemetry',
    { groupOffsets }),
  icebergSink(catalog, id, source, map).sink,
  { maxBatchWaitMs: 0, fetchOffsetBounds: brokerOffsetBounds(client) });
  assert.deepEqual(await lake.rows(`SELECT ${envelopeColumns}, ` +
    'COUNT(DISTINCT reading) FROM telemetry', sql), [[900n, 900n, 900n]]);
  admin = client;
  await assertMatchesBroker(lake, 'telemetry', 'telemetry', sql);
  lake.assertNoServerErrors();
});

test('313 large documents over the wire', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['documents'];
  const sql = { namespace };
  const id = { namespace, name: 'contracts' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'doc_id', required: true, type: 'long' },
    { name: 'body', required: true, type: 'string' },
    { name: 'body_length', required: true, type: 'long' },
  ]));
  await createTopic(admin, 'contracts', 2);
  const body = (index) => `contract-${index}:` +
    'Lorem ipsum dolor sit amet, ünïcødé ✓ '.repeat(index % 4 === 0
      ? 15_000
      : 20);
  const messages = Array.from({ length: 24 }, (_, index) => ({
    key: `doc-${index}`,
    value: JSON.stringify({ id: index, body: body(index) }),
  }));
  await produceAll(admin, 'contracts', messages, 4);
  const map = withEnvelope((record) => {
    const parsed = JSON.parse(text(record.value));
    return {
      doc_id: BigInt(parsed.id),
      body: parsed.body,
      body_length: BigInt(parsed.body.length),
    };
  });
  await runKafkaJsSink(realKafkaJsConsumer(admin, 'contracts'),
    icebergSink(catalog, id, {
      topic: 'contracts', groupId: 'contracts-sink',
      topicIdentity: 'contracts-v1',
    }, map).sink, { maxBatchWaitMs: 0 });
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), SUM(body_length) FROM contracts', sql,
  ), [[24n, BigInt(messages.reduce((total, _, index) =>
    total + body(index).length, 0))]]);
  // Every document arrived byte for byte.
  const big = await lake.connect();
  for await (const row of big.scan(id)) {
    assert.equal(row.body, body(Number(row.doc_id)), `doc ${row.doc_id}`);
  }
  lake.assertNoServerErrors();
});

test('314 keys, values, and headers survive the real wire format',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['wire'];
    const sql = { namespace };
    const id = { namespace, name: 'raw' };
    await catalog.createNamespace(namespace);
    await catalog.createTable(id, bronzeSchema([
      { name: 'key_bytes', required: false, type: 'binary' },
      { name: 'value_bytes', required: false, type: 'binary' },
      { name: 'headers_json', required: true, type: 'string' },
    ]));
    await createTopic(admin, 'raw', 1);
    const bytes = (...values) => Uint8Array.from(values);
    const cases = [
      { key: null, value: 'plain', headers: [] },
      { key: '', value: '', headers: [] },
      { key: bytes(0xff, 0x00, 0xfe), value: null, headers: [] },
      { key: 'order-1', value: bytes(0, 0, 0, 0, 7, 0xc3),
        headers: [{ key: 'retry', value: '1' }, { key: 'retry', value: '2' }] },
      { key: 'order-2', value: '{}',
        headers: [{ key: 'empty', value: '' }, { key: 'null', value: null },
          { key: 'ünïcødé-🔑', value: '✓' },
          { key: 'bin', value: bytes(0x80, 0x00) }] },
      { key: 'k'.repeat(10_000), value: 'v', headers: [] },
    ];
    await admin.send({ topic: 'raw', messages: cases.map((message) => ({
      key: message.key, value: message.value, headers: message.headers,
    })) });
    const toBytes = (value) => {
      if (value === null) {
        return null;
      }
      return typeof value === 'string'
        ? new TextEncoder().encode(value)
        : value;
    };
    const encodeHeaders = (headers) => JSON.stringify(headers.map(
      ({ key, value }) => [key, value === null
        ? null
        : Buffer.from(toBytes(value)).toString('base64')]));

    // The raw records go through the coordinator, so duplicate header keys
    // are kept in order (KafkaJS's object shape would merge them).
    const records = (await readAll(admin, 'raw')).map((record) => ({
      ...record,
      offset: record.offset,
      timestamp: String(record.timestamp),
    }));
    assert.equal(records.length, cases.length);
    const { sink } = icebergSink(catalog, id, {
      topic: 'raw', groupId: 'raw-sink', topicIdentity: 'raw-v1',
    }, withEnvelope((record) => ({
      key_bytes: record.key,
      value_bytes: record.value,
      headers_json: encodeHeaders(record.headers),
    })));
    await sink.processBatch(records);
    const rows = [];
    for await (const row of (await lake.connect()).scan(id)) {
      rows.push(row);
    }
    rows.sort((left, right) => Number(left.kafka_offset - right.kafka_offset));
    assert.equal(rows.length, cases.length);
    rows.forEach((row, index) => {
      const expected = cases[index];
      assert.deepEqual(row.key_bytes === null ? null : [...row.key_bytes],
        expected.key === null ? null : [...toBytes(expected.key)],
        `key of case ${index}`);
      assert.deepEqual(row.value_bytes === null ? null : [...row.value_bytes],
        expected.value === null ? null : [...toBytes(expected.value)],
        `value of case ${index}`);
      assert.equal(row.headers_json, encodeHeaders(expected.headers),
        `headers of case ${index}`);
    });
    // SQL tells a NULL key from an empty one.
    assert.deepEqual(await lake.rows(
      'SELECT kafka_offset FROM raw WHERE key_bytes IS NULL', sql,
    ), [[0n]]);
    assert.deepEqual(await lake.rows(
      'SELECT kafka_offset FROM raw WHERE key_bytes = $1',
      { ...sql, parameters: [{ $type: 'binary', base64: '' }] },
    ), [[1n]]);
    lake.assertNoServerErrors();
  });

test('309-314 operational expectations of the broker', async (t) => {
  await t.test('a single-node broker starts in seconds',
    { todo: 'startup waits ~30 s on the KRaft metadata high watermark' },
    () => {
      assert.ok(kafka.startupMs < 5_000,
        `broker startup took ${Math.round(kafka.startupMs)} ms`);
    });
  await t.test('a kafka-platform group consumer polls and commits',
    { todo: 'the client sends OffsetFetch v9 with a non-flexible header' },
    async () => {
      const consumer = (await kafka.client()).consumer({
        groupId: 'probe-group', autoOffsetReset: 'earliest',
      });
      consumer.subscribe(['clicks']);
      try {
        let seen = 0;
        for (let attempt = 0; attempt < 20 && seen === 0; attempt += 1) {
          seen += (await consumer.poll()).length;
        }
        assert.ok(seen > 0);
        await consumer.commit();
      } finally {
        await consumer.close().catch(() => {});
      }
    });
  assert.ok(kafkaPlatform.KafkaClient);
});
