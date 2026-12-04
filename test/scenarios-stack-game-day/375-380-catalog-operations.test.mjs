import assert from 'node:assert/strict';
import {
  head,
  icebergSink,
  mapper,
  metadataOf,
  pointer,
  rejectsWithCode,
  setup,
  startRestartableLakehouse,
  test,
} from './harness.mjs';

test('375 two catalog restarts preserve both a SQL view and independently advancing offsets', async (t) => {
  const { lake, restart } = await startRestartableLakehouse(t);
  const s = await setup(t, lake);
  await s.bind().sink.processBatch([s.append(7)]);
  await s.execute(
    'CREATE VIEW game_day.dashboard AS SELECT SUM(amount) AS cents FROM events',
  );
  const before = await pointer(s.catalog, s.id);
  await restart();
  assert.equal(await pointer(await lake.connect(), s.id), before);
  await s.bind().sink.processBatch([...s.topic.log, s.append(9, 2)]);
  await restart();
  assert.deepEqual(await s.rows('cents', 'cents', 'dashboard'), [[16n]]);
  assert.deepEqual(
    (await s.bind().adapter.checkpoint()).nextOffsets,
    new Map([
      [0, 1n],
      [2, 1n],
    ]),
  );
});

test('376 rename moves the table checkpoint with its UUID and leaves the old name empty', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(11)]);
  const uuid = (await metadataOf(s.catalog, s.id))['table-uuid'];
  const renamed = { ...s.id, name: 'regional_events' };
  await s.catalog.renameTable(s.id, renamed);
  assert.equal(await s.catalog.tableExists(s.id), false);
  assert.equal((await metadataOf(s.catalog, renamed))['table-uuid'], uuid);
  const moved = icebergSink(s.catalog, renamed, s.topic.source(), mapper);
  await moved.sink.processBatch([...s.topic.log, s.append(12)]);
  assert.deepEqual(await s.rows('amount', 'kafka_offset', renamed.name), [
    [11n],
    [12n],
  ]);
  assert.deepEqual(
    (await moved.adapter.checkpoint()).nextOffsets,
    new Map([[0, 2n]]),
  );
});

test('377 a cached writer rejects an empty replacement table at the old name', async (t) => {
  const s = await setup(t);
  const pinned = s.bind();
  const first = s.append(18);
  await pinned.sink.processBatch([first]);
  const renamed = { ...s.id, name: 'events_backup' };
  await s.catalog.renameTable(s.id, renamed);
  await s.create();
  const empty = await pointer(s.catalog, s.id);
  await rejectsWithCode(
    pinned.sink.processBatch([s.append(19)]),
    'TABLE_REPLACED',
  );
  assert.equal(await pointer(s.catalog, s.id), empty);
  assert.deepEqual(await s.rows(), []);
  await s.bind().sink.processBatch(s.topic.log);
  assert.deepEqual(await s.rows(), [[18n], [19n]]);
  assert.deepEqual(await s.rows('amount', 'amount', renamed.name), [[18n]]);
});

test('378 a Spark replay can pin an audit tag while Kafka advances the live table', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(27)]);
  const frozen = await head(s.catalog, s.id);
  await s.catalog.createRef(s.id, 'settlement', frozen, 'tag');
  await s.bind().sink.processBatch([s.append(-2, 2)]);
  assert.deepEqual(
    await s.lake.rows(
      "SELECT SUM(amount) FROM events VERSION AS OF 'settlement'",
      s.sql,
    ),
    [[27n]],
  );
  assert.deepEqual(await s.lake.rows('SELECT SUM(amount) FROM events', s.sql), [
    [25n],
  ]);
  assert.equal(
    String((await metadataOf(s.catalog, s.id)).refs.settlement['snapshot-id']),
    String(frozen),
  );
});

test('379 a Kafka writer bound to an audit tag cannot mutate its frozen snapshot', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(60)]);
  const snapshot = await head(s.catalog, s.id);
  await s.catalog.createRef(s.id, 'audit', snapshot, 'tag');
  const ready = s.append(50);
  const tag = s.bind(undefined, mapper, { branch: 'audit' });
  await s.unchanged(() => tag.sink.processBatch([ready]), {
    code: 'SINK_COMMIT_FAILED',
  });
  assert.deepEqual(await s.rows(), [[60n]]);
  await s.bind().sink.processBatch([ready]);
  assert.deepEqual(await s.rows(), [[60n], [50n]]);
  assert.deepEqual(
    await s.lake.rows("SELECT amount FROM events VERSION AS OF 'audit'", s.sql),
    [[60n]],
  );
});

test('380 a shadow replay and a live replay keep different branch-local rows at the same offset', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(1)]);
  await s.catalog.createRef(
    s.id,
    'shadow',
    await head(s.catalog, s.id),
    'branch',
  );
  const next = s.append(2);
  const shadow = s.bind(
    undefined,
    (record, source) => ({
      ...mapper(record, source),
      amount: 200n,
    }),
    { branch: 'shadow' },
  );
  await shadow.sink.processBatch([next]);
  assert.deepEqual(
    (await s.bind().adapter.checkpoint()).nextOffsets,
    new Map([[0, 1n]]),
  );
  await s.bind().sink.processBatch([next]);
  assert.deepEqual(
    (await shadow.adapter.checkpoint()).nextOffsets,
    new Map([[0, 2n]]),
  );
  assert.deepEqual(await s.rows(), [[1n], [2n]]);
  assert.deepEqual(
    await s.lake.rows(
      "SELECT amount FROM events VERSION AS OF 'shadow' ORDER BY kafka_offset",
      s.sql,
    ),
    [[1n], [200n]],
  );
});
