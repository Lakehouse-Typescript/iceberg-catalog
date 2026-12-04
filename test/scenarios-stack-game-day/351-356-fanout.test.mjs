import assert from 'node:assert/strict';
import {
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  head,
  isTableCommit,
  mapper,
  pointer,
  setup,
  startProxy,
  test,
} from './harness.mjs';

async function fanout(t, options) {
  const s = await setup(t);
  const archive = await s.create('archive');
  const proxy = await startProxy(t, s.lake.base);
  const remote = await proxy.connect({
    properties: { 'rest.client.max-retries': '0' },
  });
  const source = s.topic.source();
  const live = new IcebergSinkAdapter(s.catalog, s.id, source, {
    name: 'live',
  });
  const cold = new IcebergSinkAdapter(remote, archive, source, {
    name: 'archive',
  });
  const build = (mapRecord = mapper) =>
    new KafkaLakehouseSink(
      source,
      [
        { adapter: live, mapRecord: mapper },
        { adapter: cold, mapRecord },
      ],
      options,
    );
  const archiveRows = () =>
    s.rows('amount', 'kafka_partition, kafka_offset', 'archive');
  return { ...s, proxy, archive, archiveRows, live, cold, build };
}

test('351 archive outage after live publication recovers only the lagging table', async (t) => {
  const s = await fanout(t);
  s.append(11);
  s.append(22, 2);
  s.proxy.fault(
    (info) => isTableCommit(info, 'archive'),
    { status: 503, forward: false },
    { times: 1 },
  );
  await assert.rejects(s.build().processBatch(s.topic.log), (error) => {
    assert.equal(error.code, 'SINK_COMMIT_FAILED');
    assert.equal(error.statuses.get('live').confirmed, true);
    assert.equal(error.statuses.get('archive').confirmed, false);
    return true;
  });
  assert.deepEqual(await s.rows(), [[11n], [22n]]);
  assert.deepEqual(await s.archiveRows(), []);
  const liveHead = await head(s.catalog, s.id);
  s.proxy.clear();
  const recovered = await s.build().processBatch(s.topic.log);
  assert.deepEqual(
    recovered.safeOffsets,
    new Map([
      [0, 1n],
      [2, 1n],
    ]),
  );
  assert.deepEqual(await s.archiveRows(), await s.rows());
  assert.equal(await head(s.catalog, s.id), liveHead);
});

test('352 malformed archive projection cannot publish half a batch', async (t) => {
  const s = await fanout(t);
  s.append(45);
  const fail = () =>
    s
      .build(() => {
        throw new Error('registry schema missing');
      })
      .processBatch(s.topic.log);
  const before = await pointer(s.catalog, s.archive);
  await s.unchanged(fail, { code: 'SINK_COMMIT_FAILED' });
  assert.equal(await pointer(s.catalog, s.archive), before);
  assert.deepEqual(
    (await s.build().processBatch(s.topic.log)).safeOffsets,
    new Map([[0, 1n]]),
  );
  assert.deepEqual(await s.rows(), [[45n]]);
  assert.deepEqual(await s.archiveRows(), [[45n]]);
});

test('353 persist the entire poison batch before advancing either destination', async (t) => {
  const failures = [];
  const s = await fanout(t, {
    async onPoisonBatch(failure) {
      failures.push(...failure.failures);
      await quarantine.processBatch(failure.records);
      return 'skip';
    },
  });
  const quarantineTable = await s.create('quarantine');
  const source = s.topic.source();
  const quarantine = new KafkaLakehouseSink(source, [
    {
      adapter: new IcebergSinkAdapter(s.catalog, quarantineTable, source),
      mapRecord: mapper,
    },
  ]);
  s.append(19);
  s.append(71);
  const sink = s.build((record, source) => {
    if (record.value.amount === 71) {
      throw new Error('invalid archival record');
    }
    return mapper(record, source);
  });
  assert.deepEqual(
    (await sink.processBatch(s.topic.log)).safeOffsets,
    new Map([[0, 2n]]),
  );
  assert.deepEqual(
    failures.map(({ sink, record }) => [sink, record.offset]),
    [['archive', 1n]],
  );
  assert.deepEqual(await s.rows(), []);
  assert.deepEqual(await s.archiveRows(), []);
  assert.deepEqual(await s.rows('amount', 'kafka_offset', 'quarantine'), [
    [19n],
    [71n],
  ]);
  const before = await pointer(s.catalog, s.archive);
  await s.build().processBatch(s.topic.log);
  assert.deepEqual(await s.rows(), [], 'replay published quarantined rows');
  assert.deepEqual(
    await s.archiveRows(), [], 'archive replay published quarantined rows',
  );
  assert.equal(await pointer(s.catalog, s.archive), before);
  await s.build().processBatch([s.append(82)]);
  assert.deepEqual(await s.rows(), [[82n]]);
  assert.deepEqual(await s.archiveRows(), [[82n]]);
});

test('354 an archive checkpoint read outage stops both destinations before mapping', async (t) => {
  const s = await fanout(t);
  s.append(8);
  let mapped = 0;
  s.proxy.fault(
    (info) =>
      info.method === 'GET' && info.pathname.endsWith('/tables/archive'),
    { status: 503, forward: false },
    { times: 1 },
  );
  await s.unchanged(
    () =>
      s
        .build((...args) => {
          mapped++;
          return mapper(...args);
        })
        .processBatch(s.topic.log),
    { code: 'SINK_COMMIT_FAILED' },
  );
  assert.equal(mapped, 0);
  assert.deepEqual(await s.rows(), []);
  s.proxy.clear();
  await s.build().processBatch(s.topic.log);
  assert.deepEqual(await s.archiveRows(), [[8n]]);
});

test('355 safe offsets are computed per partition when destinations are ahead on opposite sides', async (t) => {
  const s = await fanout(t);
  const p0 = s.append(80, 0);
  const p2 = s.append(90, 2);
  const upload = (adapter, record) =>
    new KafkaLakehouseSink(s.topic.source(), [
      { adapter, mapRecord: mapper },
    ]).processBatch([record]);
  await upload(s.live, p0);
  await upload(s.cold, p2);
  const outcome = await s.build().processBatch([p2, p0, p2]);
  assert.deepEqual(
    outcome.safeOffsets,
    new Map([
      [0, 1n],
      [2, 1n],
    ]),
  );
  for (const status of outcome.statuses.values()) {
    assert.equal(status.insertedRows, 1);
  }
  assert.deepEqual(await s.archiveRows(), [[80n], [90n]]);
  assert.deepEqual(await s.rows(), [[80n], [90n]]);
});

test('356 a lost archive ACK does not duplicate either destination on redelivery', async (t) => {
  const s = await fanout(t);
  const gate = s.proxy.hold((info) => isTableCommit(info, 'archive'));
  s.append(999);
  const pending = s.build().processBatch(s.topic.log);
  const arrival = await Promise.race([gate.arrived, pending]);
  assert.equal(arrival.method, 'POST');
  assert.equal((await gate.release('lose-response')).status, 200);
  await pending;
  const archiveHead = await head(s.catalog, s.archive);
  const liveHead = await head(s.catalog, s.id);
  const replay = await s.build().processBatch(s.topic.log);
  assert.deepEqual(replay.safeOffsets, new Map([[0, 1n]]));
  assert.equal(await head(s.catalog, s.archive), archiveHead);
  assert.equal(await head(s.catalog, s.id), liveHead);
  assert.deepEqual(await s.archiveRows(), [[999n]]);
  assert.deepEqual(await s.rows(), [[999n]]);
});
