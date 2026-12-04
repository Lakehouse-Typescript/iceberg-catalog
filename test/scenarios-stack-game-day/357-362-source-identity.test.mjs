import assert from 'node:assert/strict';
import {
  FakeKafkaJsConsumer,
  Topic,
  head,
  mapper,
  pointer,
  rejectsWithCode,
  runKafkaJsSink,
  setup,
  test,
} from './harness.mjs';

test('357 a blue-green consumer group cutover preserves the source watermark', async (t) => {
  const s = await setup(t);
  const blue = s.bind(s.topic.source('blue'));
  await blue.sink.processBatch([s.append(10, 1)]);
  const mapped = [];
  const green = s.bind(s.topic.source('green'), (record, source) => {
    mapped.push(BigInt(record.offset));
    return mapper(
      { ...record, value: JSON.parse(record.value.toString()) },
      source,
    );
  });
  s.append(20, 1);
  const records = s.topic.log.map((record) => ({
    ...record,
    value: Buffer.from(JSON.stringify(record.value)),
  }));
  const broker = new FakeKafkaJsConsumer(
    { name: s.topic.name, partitionCount: s.topic.partitions },
    records,
  );
  await runKafkaJsSink(broker, green.sink, { maxBatchWaitMs: 0 });
  assert.deepEqual(mapped, [1n]);
  assert.deepEqual(broker.groupOffsets, [0n, 2n, 0n]);
  assert.deepEqual(
    (await green.adapter.checkpoint()).nextOffsets,
    new Map([[1, 2n]]),
  );
  assert.deepEqual(await s.rows(), [[10n], [20n]]);
});

test('358 two clusters with identically named topics keep independent checkpoints', async (t) => {
  const s = await setup(t);
  const other = new Topic(s.topic.name, 'cluster-b-events-v1');
  const east = s.bind(s.topic.source('mirror', { sourceId: 'east/events' }));
  const west = s.bind(
    other.source('mirror', { sourceId: 'west/events' }),
    mapper,
    { initialization: 'allow-existing' },
  );
  await east.sink.processBatch([s.append(10), s.append(20)]);
  await west.sink.processBatch([other.produce(0, { amount: 30 })]);
  await east.sink.processBatch(s.topic.log);
  assert.deepEqual(
    (await east.adapter.checkpoint()).nextOffsets,
    new Map([[0, 2n]]),
  );
  assert.deepEqual(
    (await west.adapter.checkpoint()).nextOffsets,
    new Map([[0, 1n]]),
  );
  assert.deepEqual(
    await s.rows('topic_identity, amount', 'topic_identity, kafka_offset'),
    [
      ['cluster-a-events-v1', 10n],
      ['cluster-a-events-v1', 20n],
      ['cluster-b-events-v1', 30n],
    ],
  );
});

test('359 a recreated topic requires approval and resets only its own partitions', async (t) => {
  const s = await setup(t);
  const source = s.topic.source('ops', {
    topicIdentity: () => s.topic.identity,
  });
  await s.bind(source).sink.processBatch([s.append(10, 0), s.append(20, 2)]);
  s.topic.recreate('cluster-a-events-v2');
  s.append(30);
  const before = await pointer(s.catalog, s.id);
  await rejectsWithCode(
    s.bind(source).sink.processBatch(s.topic.log),
    'TOPIC_RECREATED',
  );
  assert.equal(await pointer(s.catalog, s.id), before);

  const approvals = [];
  const approved = s.bind(source, mapper, {
    acceptTopicReset(oldId, newId) {
      approvals.push([oldId, newId]);
      return true;
    },
  });
  await approved.sink.processBatch(s.topic.log);
  assert.deepEqual(approvals, [['cluster-a-events-v1', 'cluster-a-events-v2']]);
  assert.deepEqual(
    (await approved.adapter.checkpoint()).nextOffsets,
    new Map([[0, 1n]]),
  );
  assert.deepEqual(await s.rows(), [[10n], [30n], [20n]]);
});

test('360 expanding a compacted topic preserves holes and existing partition progress', async (t) => {
  const s = await setup(t);
  const first = s.topic.produce(
    0,
    { amount: 11 },
    { offset: 9007199254740993n },
  );
  await s.bind().sink.processBatch([first]);
  const p0 = s.topic.produce(0, { amount: 42 }, { offset: first.offset + 81n });
  const newPartition = {
    ...first,
    partition: 79,
    offset: 0n,
    value: { amount: 99 },
  };
  const sink = s.bind();
  const result = await sink.sink.processBatch([
    newPartition,
    p0,
    first,
    newPartition,
  ]);
  assert.deepEqual(
    result.safeOffsets,
    new Map([
      [0, p0.offset + 1n],
      [79, 1n],
    ]),
  );
  assert.deepEqual(await s.rows('kafka_partition, kafka_offset, amount'), [
    [0, first.offset, 11n],
    [0, p0.offset, 42n],
    [79, 0n, 99n],
  ]);
});

test('361 an accidental cross-topic batch cannot advance a valid record on the same partition', async (t) => {
  const s = await setup(t);
  const good = s.append(12);
  const bad = { ...good, topic: 'payments', offset: 1n };
  const sink = s.bind();
  await s.unchanged(() => sink.sink.processBatch([good, bad]), {
    code: 'INVALID_ARGUMENT',
  });
  assert.deepEqual((await sink.adapter.checkpoint()).nextOffsets, new Map());
  assert.deepEqual(await s.rows(), []);
  await sink.sink.processBatch([good]);
  assert.deepEqual(await s.rows(), [[12n]]);
});

test('362 a retired epoch cannot write to a partition it never owned', async (t) => {
  const s = await setup(t);
  const old = s.bind(undefined, mapper, { writerEpoch: 15n });
  const fresh = s.bind(undefined, mapper, { writerEpoch: 16n });
  await old.sink.processBatch([s.append(1)]);
  await fresh.sink.processBatch([s.append(2, 1)]);
  const before = await head(s.catalog, s.id);
  const pending = s.append(3, 2);
  await rejectsWithCode(old.sink.processBatch([pending]), 'WRITER_FENCED');
  assert.equal(await head(s.catalog, s.id), before);
  assert.deepEqual(await s.rows(), [[1n], [2n]]);
  await fresh.sink.processBatch([pending]);
  assert.deepEqual(await s.rows(), [[1n], [2n], [3n]]);
});
