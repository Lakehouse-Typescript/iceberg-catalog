import assert from 'node:assert/strict';
import {
  FakeKafkaJsConsumer,
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  icebergSink,
  mapper,
  pointer,
  runKafkaJsSink,
  setup,
  test,
} from '../scenarios-stack-game-day/harness.mjs';

const wire = (record, value = Buffer.from(JSON.stringify(record.value))) => ({
  ...record,
  value,
});

const decode = (record, source) =>
  mapper(
    {
      ...record,
      value: JSON.parse(record.value.toString()),
    },
    source,
  );

function broker(s, records, opts = {}) {
  return new FakeKafkaJsConsumer(
    { name: s.topic.name, partitionCount: 3 },
    records,
    opts.offsets,
    { assignment: [0], ...opts },
  );
}

function run(consumer, sink, options = {}) {
  return runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0, ...options });
}

test('381 a slow archive must not mask a live checkpoint above the broker high watermark', async (t) => {
  const s = await setup(t);
  const archive = await s.create('archive');
  const source = s.topic.source();
  const live = new IcebergSinkAdapter(s.catalog, s.id, source, {
    name: 'live',
  });
  const cold = new IcebergSinkAdapter(s.catalog, archive, source, {
    name: 'archive',
  });
  const only = (adapter) =>
    new KafkaLakehouseSink(source, [{ adapter, mapRecord: mapper }]);
  const first = s.append(10);
  const remaining = s.append(20);
  const truncated = s.topic.produce(0, { amount: 90 }, { offset: 9n });
  await only(live).processBatch([first, remaining, truncated]);
  await only(cold).processBatch([first]);
  const consumer = broker(s, [wire(remaining)], { offsets: [1n] });
  const sink = new KafkaLakehouseSink(source, [
    { adapter: live, mapRecord: decode },
    { adapter: cold, mapRecord: decode },
  ]);
  const archivePointer = await pointer(s.catalog, archive);
  const outcome = await run(consumer, sink, {
    fetchOffsetBounds: async () => [{ partition: 0, low: 0n, high: 2n }],
  }).then(
    () => 'accepted',
    (error) => error.code,
  );
  assert.deepEqual(
    {
      outcome,
      groupOffset: consumer.groupOffsets[0],
      archive: await s.rows('amount', 'kafka_offset', archive.name),
    },
    { outcome: 'OFFSET_REGRESSION', groupOffset: 1n, archive: [[10n]] },
  );
  assert.deepEqual(consumer.commitCalls, []);
  assert.equal(await pointer(s.catalog, archive), archivePointer);
  assert.deepEqual(await s.rows(), [[10n], [20n], [90n]]);
});

test('382 a lost Kafka offset commit after Iceberg publication is recovered without remapping', async (t) => {
  const s = await setup(t);
  const entries = [wire(s.append(41)), wire(s.append(51))];
  const consumer = broker(s, entries, { failCommit: true });
  await assert.rejects(
    () => run(consumer, s.bind(undefined, decode).sink),
    /deterministic group offset commit failure/u,
  );
  assert.deepEqual(await s.rows(), [[41n], [51n]]);
  assert.equal(consumer.groupOffsets[0], 0n);
  const before = await pointer(s.catalog, s.id);
  const restarted = broker(s, [...entries, wire(s.append(61))]);
  const mapped = [];
  const sink = s.bind(undefined, (record, source) => {
    mapped.push(record.offset);
    return decode(record, source);
  });
  await run(restarted, sink.sink);
  assert.deepEqual(mapped, ['2']);
  assert.equal(restarted.groupOffsets[0], 3n);
  assert.notEqual(await pointer(s.catalog, s.id), before);
  assert.deepEqual(await s.rows(), [[41n], [51n], [61n]]);
});

test('383 the broker group offset at retention low cannot hide an Iceberg recovery gap', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(7)]);
  const record = s.topic.produce(0, { amount: 31 }, { offset: 8n });
  const consumer = broker(s, [wire(record)], {
    offsets: [8n],
    lowWatermarks: [8n],
  });
  await s.unchanged(
    () =>
      run(consumer, s.bind(undefined, decode).sink, {
        fetchOffsetBounds: async () => [{ partition: 0, low: 8n, high: 9n }],
      }),
    { code: 'OFFSET_RETENTION_GAP' },
  );
  assert.deepEqual(consumer.commitCalls, []);
  assert.deepEqual(await s.rows(), [[7n]]);
});

test('384 a tombstone-only delivery survives a failed broker ACK and process restart', async (t) => {
  const s = await setup(t);
  const tombstone = wire(s.append(0), null);
  const mapper = (record, source) =>
    record.value === null ? undefined : decode(record, source);
  const first = broker(s, [tombstone], { failCommit: true });
  await assert.rejects(
    () => run(first, s.bind(undefined, mapper).sink),
    /deterministic group offset commit failure/u,
  );
  assert.deepEqual(await s.rows(), []);
  assert.deepEqual(
    (await s.bind().adapter.checkpoint()).nextOffsets,
    new Map([[0, 1n]]),
  );
  const valid = wire(s.append(88));
  const replay = broker(s, [tombstone, valid]);
  const mapped = [];
  await run(
    replay,
    s.bind(undefined, (record, source) => {
      mapped.push(record.offset);
      return mapper(record, source);
    }).sink,
  );
  assert.deepEqual(mapped, ['1']);
  assert.equal(replay.groupOffsets[0], 2n);
  assert.deepEqual(await s.rows('kafka_offset, amount'), [[1n, 88n]]);
});

test('385 disagreeing MirrorMaker deliveries at the same coordinate are rejected before projection', async (t) => {
  const s = await setup(t);
  const original = s.append(12);
  const conflicting = {
    ...original,
    offset: '0',
    headers: { source: 'secondary' },
  };
  let mapped = 0;
  const sink = s.bind(undefined, (record, source) => {
    mapped++;
    return mapper(record, source);
  }).sink;
  await s.unchanged(() => sink.processBatch([original, conflicting]), {
    code: 'INVALID_ARGUMENT',
  });
  assert.equal(mapped, 0);
  await sink.processBatch([original, { ...original, offset: '0' }]);
  assert.equal(mapped, 1);
  assert.deepEqual(await s.rows('kafka_offset, amount'), [[0n, 12n]]);
});

test('386 a blank or hexadecimal offset in a replay export is never interpreted as a Kafka position', async (t) => {
  const s = await setup(t);
  const entry = s.append(42);
  const results = [];
  for (const [index, offset] of ['', '  ', '0x10'].entries()) {
    const id = await s.create(`replay_${index}`);
    const before = await pointer(s.catalog, id);
    const { sink } = icebergSink(s.catalog, id, s.topic.source(), mapper);
    const code = await sink.processBatch([{ ...entry, offset }]).then(
      () => 'accepted',
      (error) => error.code,
    );
    results.push({
      offset,
      code,
      published: (await pointer(s.catalog, id)) !== before,
    });
  }
  assert.deepEqual(
    results,
    ['', '  ', '0x10'].map((offset) => ({
      offset,
      code: 'INVALID_ARGUMENT',
      published: false,
    })),
  );
  await s.bind().sink.processBatch([entry]);
  assert.deepEqual(await s.rows('kafka_offset, amount'), [[0n, 42n]]);
});
