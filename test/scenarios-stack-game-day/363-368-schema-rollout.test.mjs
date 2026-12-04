import assert from 'node:assert/strict';
import {
  head,
  mapper,
  metadataOf,
  pointer,
  setup,
  withEnvelope,
  test,
} from './harness.mjs';

test('363 a renamed business column still reads values from files written under the old name', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(31)]);
  const first = await head(s.catalog, s.id);
  await s.execute('ALTER TABLE events RENAME COLUMN amount TO amount_cents');
  const v2 = withEnvelope(({ value }) => ({
    amount_cents: BigInt(value.amount),
  }));
  await s.bind(undefined, v2).sink.processBatch([s.append(42)]);
  assert.deepEqual(await s.rows('amount_cents'), [[31n], [42n]]);
  assert.deepEqual(
    await s.lake.rows(
      `SELECT amount FROM events VERSION AS OF ${first}`,
      s.sql,
    ),
    [[31n]],
  );
});

test('364 a dropped and re-added column never resurrects sensitive old values', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(15, 0, 'old-customer-id')]);
  const before = await metadataOf(s.catalog, s.id);
  await s.execute('ALTER TABLE events DROP COLUMN region');
  await s.execute('ALTER TABLE events ADD COLUMN region STRING');
  await s.bind().sink.processBatch([s.append(16, 0, 'eu')]);
  const after = await metadataOf(s.catalog, s.id);
  const fieldId = (metadata) =>
    metadata.schemas
      .find((schema) => schema['schema-id'] === metadata['current-schema-id'])
      .fields.find(({ name }) => name === 'region').id;
  assert.notEqual(fieldId(before), fieldId(after));
  assert.deepEqual(await s.rows('amount, region'), [
    [15n, null],
    [16n, 'eu'],
  ]);
});

test('365 old and new producers coexist after an optional column rolls out', async (t) => {
  const s = await setup(t);
  const old = s.bind();
  await old.sink.processBatch([s.append(1)]);
  await s.execute('ALTER TABLE events ADD COLUMN campaign STRING');
  const upgraded = s.bind(undefined, (record, source) => ({
    ...mapper(record, source),
    campaign: record.value.campaign,
  }));
  await upgraded.sink.processBatch([
    s.topic.produce(1, { amount: 2, campaign: 'winter' }),
  ]);
  await old.sink.processBatch([s.append(3, 2)]);
  assert.deepEqual(await s.rows('amount, campaign'), [
    [1n, null],
    [2n, 'winter'],
    [3n, null],
  ]);
});

test('366 a bad required-field mapping leaves both rows and checkpoint unchanged', async (t) => {
  const s = await setup(t);
  const good = s.bind();
  await good.sink.processBatch([s.append(5)]);
  const bad = s.bind(
    undefined,
    withEnvelope(() => ({ region: 'eu' })),
  );
  const next = s.append(6);
  await s.unchanged(() => bad.sink.processBatch([next]), {
    code: 'SINK_COMMIT_FAILED',
  });
  assert.deepEqual(
    (await good.adapter.checkpoint()).nextOffsets,
    new Map([[0, 1n]]),
  );
  assert.deepEqual(await s.rows(), [[5n]]);
  await good.sink.processBatch([next]);
  assert.deepEqual(await s.rows(), [[5n], [6n]]);
});

test('367 partition evolution keeps old files queryable alongside newly bucketed files', async (t) => {
  const s = await setup(t);
  const writer = s.bind();
  await writer.sink.processBatch([s.append(12, 0, 'eu')]);
  await s.execute('ALTER TABLE events ADD PARTITION FIELD bucket(8, amount)');
  await writer.sink.processBatch([
    s.append(12, 1, 'us'),
    s.append(13, 1, 'eu'),
  ]);
  const metadata = await metadataOf(s.catalog, s.id);
  assert.equal(metadata['partition-specs'].length, 2);
  assert.deepEqual(
    await s.lake.rows(
      'SELECT region FROM events WHERE amount = 12 ORDER BY region',
      s.sql,
    ),
    [['eu'], ['us']],
  );
  assert.deepEqual(
    (await writer.adapter.checkpoint()).nextOffsets,
    new Map([
      [0, 1n],
      [1, 2n],
    ]),
  );
});

test('368 a failed narrowing leaves the active writer and old schema available', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(2147483648n)]);
  const before = await pointer(s.catalog, s.id);
  const failure = await s.lake.sqlFailure(
    'ALTER TABLE events ALTER COLUMN amount TYPE INT',
    { ...s.sql, mode: 'execute' },
  );
  assert.ok(failure.status >= 400 && failure.status < 500);
  assert.equal(await pointer(s.catalog, s.id), before);
  await s.bind().sink.processBatch([s.append(2147483649n)]);
  assert.deepEqual(await s.rows(), [[2147483648n], [2147483649n]]);
});
