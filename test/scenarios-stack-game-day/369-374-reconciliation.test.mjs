import assert from 'node:assert/strict';
import { head, pointer, setup, test } from './harness.mjs';

test('369 warehouse reject buckets reconcile NULL and empty producer regions separately', async (t) => {
  const s = await setup(t);
  await s
    .bind()
    .sink.processBatch([
      s.append(30, 0, null),
      s.append(-10, 1, ''),
      s.append(20, 1, 'eu'),
      s.append(0, 2, 'eu'),
    ]);
  const query =
    'SELECT region, COUNT(*), COUNT(region), SUM(amount) FROM events ' +
    'GROUP BY region ORDER BY region NULLS LAST';
  assert.deepEqual(await s.lake.rows(query, s.sql), [
    ['', 1n, 1n, -10n],
    ['eu', 2n, 2n, 20n],
    [null, 1n, 0n, 30n],
  ]);
});

test('370 a refund ledger balances cents above JavaScript integer precision', async (t) => {
  const s = await setup(t);
  const amount = 9007199254740993n;
  await s
    .bind()
    .sink.processBatch([s.append(amount, 0), s.append(-amount + 1n, 1)]);
  const query =
    'SELECT SUM(amount), MIN(amount), MAX(amount), COUNT(*) FROM events';
  assert.deepEqual(await s.lake.rows(query, s.sql), [
    [1n, -amount + 1n, amount, 2n],
  ]);
  assert.deepEqual(
    (await s.lake.clientSql(s.catalog, s.namespace).query(query)).rows,
    [[1n, -amount + 1n, amount, 2n]],
  );
});

test('371 per-partition latest records survive ties in business amounts and sparse offsets', async (t) => {
  const s = await setup(t);
  const sparse = s.topic.produce(
    0,
    { amount: 25, region: 'new' },
    { offset: 12n },
  );
  const earlier = {
    ...sparse,
    offset: 2n,
    value: { amount: 25, region: 'old' },
  };
  await s.bind().sink.processBatch([sparse, s.append(30, 2, 'only'), earlier]);
  const query =
    'SELECT kafka_partition, region FROM (' +
    'SELECT kafka_partition, region, ROW_NUMBER() OVER (' +
    'PARTITION BY kafka_partition ORDER BY kafka_offset DESC) AS rank ' +
    'FROM events' +
    ') ranked WHERE rank = 1 ORDER BY kafka_partition';
  assert.deepEqual(await s.lake.rows(query, s.sql), [
    [0, 'new'],
    [2, 'only'],
  ]);
  assert.deepEqual(await s.rows('kafka_offset'), [[2n], [12n], [0n]]);
});

test('372 a compliance backfill can delete historical rows without Kafka redelivery reviving them', async (t) => {
  const s = await setup(t);
  await s
    .bind()
    .sink.processBatch([s.append(100, 0, 'erase'), s.append(12, 1, 'keep')]);
  const before = await head(s.catalog, s.id);
  await s.execute("DELETE FROM events WHERE region = 'erase'");
  const after = await pointer(s.catalog, s.id);
  const replay = await s.bind().sink.processBatch(s.topic.log);
  assert.deepEqual(
    replay.safeOffsets,
    new Map([
      [0, 1n],
      [1, 1n],
    ]),
  );
  assert.equal(await pointer(s.catalog, s.id), after);
  assert.deepEqual(await s.rows(), [[12n]]);
  assert.deepEqual(
    await s.lake.rows(
      `SELECT amount FROM events VERSION AS OF ${before} ORDER BY amount`,
      s.sql,
    ),
    [[12n], [100n]],
  );
});

test('373 an invoice view retains its SQL filter as later Kafka batches land', async (t) => {
  const s = await setup(t);
  await s
    .bind()
    .sink.processBatch([s.append(20, 0, 'eu'), s.append(8, 1, 'us')]);
  await s.execute(
    "CREATE VIEW game_day.eu_invoices AS " +
      "SELECT amount FROM events WHERE region = 'eu'",
  );
  assert.deepEqual(await s.rows('amount', 'amount', 'eu_invoices'), [[20n]]);
  await s
    .bind()
    .sink.processBatch([s.append(25, 1, 'eu'), s.append(40, 2, null)]);
  assert.deepEqual(await s.rows('amount', 'amount', 'eu_invoices'), [
    [20n],
    [25n],
  ]);
  assert.deepEqual(await s.lake.rows('SELECT SUM(amount) FROM events', s.sql), [
    [93n],
  ]);
});

test('374 an idempotent silver MERGE consumes a bronze Kafka batch across driver retries', async (t) => {
  const s = await setup(t);
  await s.execute('CREATE TABLE totals (region STRING, amount BIGINT)');
  const merge =
    'MERGE INTO totals t USING (' +
    'SELECT region, SUM(amount) AS amount FROM events GROUP BY region' +
    ') u ON t.region = u.region ' +
    'WHEN MATCHED THEN UPDATE SET amount = u.amount ' +
    'WHEN NOT MATCHED THEN INSERT (region, amount) VALUES (u.region, u.amount)';
  await s.bind().sink.processBatch([s.append(10), s.append(20, 1, 'us')]);
  await s.execute(merge);
  await s.bind().sink.processBatch([...s.topic.log, s.append(-3)]);
  await s.execute(merge);
  await s.lake.clientSql(s.catalog, s.namespace).execute(merge);
  assert.deepEqual(await s.rows('region, amount', 'region', 'totals'), [
    ['eu', 7n],
    ['us', 20n],
  ]);
  assert.deepEqual(await s.rows(), [[10n], [-3n], [20n]]);
});
