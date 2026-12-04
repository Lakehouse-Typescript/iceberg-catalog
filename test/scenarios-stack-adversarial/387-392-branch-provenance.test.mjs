import assert from 'node:assert/strict';
import {
  head,
  mapper,
  metadataOf,
  pointer,
  setup,
  test,
} from '../scenarios-stack-game-day/harness.mjs';

function branch(s, name) {
  return s.bind(undefined, mapper, { branch: name });
}

async function branchHead(s, name) {
  return (await metadataOf(s.catalog, s.id)).refs[name]['snapshot-id'];
}

async function fork(s, name) {
  await s.catalog.createRef(s.id, name, await head(s.catalog, s.id), 'branch');
}

const offsets = (s) =>
  s
    .bind()
    .adapter.checkpoint()
    .then(({ nextOffsets }) => nextOffsets);

test('387 cherry-picking only the tail of a stream must not certify its missing prefix', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(1)]);
  await fork(s, 'canary');
  const missing = s.append(2);
  const tail = s.append(3);
  await branch(s, 'canary').sink.processBatch([missing]);
  await branch(s, 'canary').sink.processBatch([tail]);
  const selected = await branchHead(s, 'canary');
  await s.execute("INSERT INTO events VALUES ('operator', 0, 0, 99, 'manual')");
  // The catalog can reject the partial promotion. If it accepts it,
  // the Kafka sink still has to recover the omitted record.
  try {
    await s.catalog.cherryPick(s.id, selected);
  } catch (error) {
    assert.match(error.message, /cherry.pick|ancestor|append/u);
    assert.deepEqual(await s.rows('amount', 'amount'), [[1n], [99n]]);
    return;
  }
  await s.bind().sink.processBatch(s.topic.log);
  assert.deepEqual(await s.rows('amount', 'amount'), [[1n], [2n], [3n], [99n]]);
});

test('388 promoting the first branch append permits exactly the next source offset', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(2)]);
  await fork(s, 'preview');
  await branch(s, 'preview').sink.processBatch([s.append(3)]);
  const selected = await branchHead(s, 'preview');
  await s.execute("INSERT INTO events VALUES ('operator', 0, 0, 77, 'manual')");
  await s.catalog.cherryPick(s.id, selected);
  const afterPromotion = await offsets(s);
  await s.bind().sink.processBatch([...s.topic.log, s.append(4)]);
  assert.deepEqual(
    {
      nextOffsets: afterPromotion,
      rows: await s.rows('amount', 'amount'),
    },
    { nextOffsets: new Map([[0, 2n]]), rows: [[2n], [3n], [4n], [77n]] },
  );
});

test('389 topic reset and rollback recover the earlier topic incarnation independently', async (t) => {
  const s = await setup(t);
  const source = s.topic.source('migrator', {
    topicIdentity: () => s.topic.identity,
  });
  await s.bind(source).sink.processBatch([s.append(10), s.append(11)]);
  const oldHead = await head(s.catalog, s.id);
  const prior = [...s.topic.log];
  s.topic.recreate('new-events-v2');
  await s
    .bind(source, mapper, { acceptTopicReset: () => true })
    .sink.processBatch([s.append(20)]);
  await s.catalog.setCurrentSnapshot(s.id, oldHead);
  s.topic.recreate('cluster-a-events-v1');
  const previous = s.bind(source);
  assert.deepEqual(
    (await previous.adapter.checkpoint()).nextOffsets,
    new Map([[0, 2n]]),
  );
  await previous.sink.processBatch([
    ...prior,
    s.topic.produce(0, { amount: 12 }, { offset: 2n }),
  ]);
  assert.deepEqual(await s.rows(), [[10n], [11n], [12n]]);
});

test('390 an expired source snapshot survives a non-Kafka append through its persisted checkpoint', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(10)]);
  const expired = await head(s.catalog, s.id);
  await s.execute("INSERT INTO events VALUES ('operator', 0, 0, 90, 'manual')");
  await s.catalog.expireSnapshots(s.id, {
    olderThan: Date.now() + 60_000,
    retainLast: 1,
  });
  const metadata = await metadataOf(s.catalog, s.id);
  assert.ok(
    !metadata.snapshots.some(
      (item) => String(item['snapshot-id']) === String(expired),
    ),
  );
  const before = await pointer(s.catalog, s.id);
  await s.bind().sink.processBatch(s.topic.log);
  assert.equal(await pointer(s.catalog, s.id), before);
  assert.deepEqual(await offsets(s), new Map([[0, 1n]]));
  assert.deepEqual(await s.rows('amount', 'amount'), [[10n], [90n]]);
});

test('391 a reused branch name starts from its new ancestry, including after old-head expiry', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(1)]);
  await fork(s, 'deploy');
  const candidate = s.append(2);
  await branch(s, 'deploy').sink.processBatch([candidate]);
  const discarded = await branchHead(s, 'deploy');
  await s.catalog.removeRef(s.id, 'deploy');
  await fork(s, 'deploy');
  await s.catalog.expireSnapshots(s.id, {
    olderThan: Date.now() + 60_000,
    retainLast: 1,
  });
  const metadata = await metadataOf(s.catalog, s.id);
  assert.ok(
    !metadata.snapshots.some(
      (item) => String(item['snapshot-id']) === String(discarded),
    ),
  );
  assert.deepEqual(
    (await branch(s, 'deploy').adapter.checkpoint()).nextOffsets,
    new Map([[0, 1n]]),
  );
  await branch(s, 'deploy').sink.processBatch([candidate]);
  assert.deepEqual(
    await s.lake.rows(
      "SELECT amount FROM events VERSION AS OF 'deploy' ORDER BY amount",
      s.sql,
    ),
    [[1n], [2n]],
  );
  assert.deepEqual(await s.rows(), [[1n]]);
});

test('392 a checkpoint-only snapshot disappears with rollback, even though table properties survive', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(5)]);
  const good = await head(s.catalog, s.id);
  const filtered = s.append(6);
  await s.bind(undefined, () => undefined).sink.processBatch([filtered]);
  assert.notEqual(await head(s.catalog, s.id), good);
  assert.deepEqual(await offsets(s), new Map([[0, 2n]]));
  await s.catalog.setCurrentSnapshot(s.id, good);
  assert.deepEqual(await offsets(s), new Map([[0, 1n]]));
  await s.bind().sink.processBatch(s.topic.log);
  assert.deepEqual(await s.rows(), [[5n], [6n]]);
});
