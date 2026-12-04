import assert from 'node:assert/strict';
import { setup, test } from '../scenarios-stack-game-day/harness.mjs';

test('399 a bound next to 2^53 picks one physical file, even with reversed comparisons', async (t) => {
  const s = await setup(t);
  const middle = 9007199254740993n;
  for (const amount of [middle - 1n, middle, middle + 1n]) {
    await s.bind().sink.processBatch([s.append(amount)]);
  }
  const projection = 'SELECT kafka_offset, amount FROM events WHERE ';
  for (const condition of [
    `amount = ${middle}`,
    `${middle - 1n} < amount AND ${middle + 1n} > amount`,
    `amount BETWEEN ${middle} AND ${middle}`,
  ]) {
    assert.deepEqual(
      await s.lake.rows(projection + condition, s.sql),
      [[1n, middle]],
      condition,
    );
  }
});

test('400 a signed BIGINT cancellation stays exact across partition and file scan order', async (t) => {
  const s = await setup(t);
  const end = 9223372036854775807n;
  for (const [partition, amount] of [
    [1, end],
    [1, 1n],
    [0, -end],
    [0, 2n],
  ]) {
    await s.bind().sink.processBatch([s.append(amount, partition)]);
  }
  // DECIMAL widening makes the result independent of intermediate overflow.
  const query =
    'SELECT CAST(SUM(CAST(amount AS DECIMAL(38,0))) AS STRING) FROM events';
  assert.deepEqual(await s.lake.rows(query, s.sql), [['3']]);
  const reordered =
    'SELECT CAST(SUM(CAST(amount AS DECIMAL(38,0))) AS STRING) ' +
    'FROM (SELECT amount FROM events ORDER BY amount DESC) ordered';
  assert.deepEqual(await s.lake.rows(reordered, s.sql), [['3']]);
});

test('401 a NULL in an exclusion table poisons NOT IN but a null-safe anti join still works', async (t) => {
  const s = await setup(t);
  await s
    .bind()
    .sink.processBatch([
      s.append(9, 0, null),
      s.append(10, 1, 'eu'),
      s.append(11, 2, ''),
      s.append(12, 0, 'au'),
    ]);
  await s.execute('CREATE TABLE blocked (region STRING)');
  await s.execute("INSERT INTO blocked VALUES (NULL), ('')");
  assert.deepEqual(
    await s.lake.rows(
      'SELECT amount FROM events WHERE region NOT IN ' +
        '(SELECT region FROM blocked)',
      s.sql,
    ),
    [],
  );
  assert.deepEqual(
    await s.lake.rows(
      'SELECT amount FROM events e WHERE NOT EXISTS (SELECT 1 FROM blocked b ' +
        'WHERE e.region IS NOT DISTINCT FROM b.region) ORDER BY amount',
      s.sql,
    ),
    [[10n], [12n]],
  );
});

test('402 a multiset reconciliation preserves NULL multiplicity when a cancel feed has duplicates', async (t) => {
  const s = await setup(t);
  await s
    .bind()
    .sink.processBatch([
      s.append(1, 0, null),
      s.append(1, 1, null),
      s.append(3, 2, ''),
      s.append(3, 0, ''),
      s.append(3, 1, ''),
    ]);
  await s.execute('CREATE TABLE cancels (amount BIGINT, region STRING)');
  await s.execute(
    "INSERT INTO cancels VALUES (1, NULL), (3, ''), (3, ''), (99, NULL)",
  );
  const query =
    'SELECT amount, region FROM events EXCEPT ALL ' +
    'SELECT amount, region FROM cancels ORDER BY amount, region';
  assert.deepEqual(await s.lake.rows(query, s.sql), [
    [1n, null],
    [3n, ''],
  ]);
});

test('403 two identical ordering keys are peers for RANGE but separate records for ROWS', async (t) => {
  const s = await setup(t);
  await s
    .bind()
    .sink.processBatch([
      s.append(10),
      s.append(10),
      s.append(20),
      s.append(20),
    ]);
  const query =
    'SELECT kafka_offset, ' +
    'SUM(amount) OVER (ORDER BY amount RANGE ' +
    'BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), ' +
    'SUM(amount) OVER (ORDER BY amount, kafka_offset ROWS ' +
    'BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ' +
    'FROM events ORDER BY kafka_offset';
  assert.deepEqual(await s.lake.rows(query, s.sql), [
    [0n, 20n, 10n],
    [1n, 20n, 20n],
    [2n, 60n, 40n],
    [3n, 60n, 60n],
  ]);
});

test('404 a null-safe gold MERGE is idempotent when the Kafka business key is NULL', async (t) => {
  const s = await setup(t);
  await s
    .bind()
    .sink.processBatch([s.append(1, 0, null), s.append(5, 1, 'eu')]);
  await s.execute('CREATE TABLE gold (region STRING, total BIGINT)');
  const merge =
    'MERGE INTO gold g USING ' +
    '(SELECT region, SUM(amount) AS total FROM events GROUP BY region) b ' +
    'ON g.region IS NOT DISTINCT FROM b.region ' +
    'WHEN MATCHED THEN UPDATE SET total = b.total ' +
    'WHEN NOT MATCHED THEN INSERT (region,total) VALUES (b.region,b.total)';
  await s.execute(merge);
  await s.bind().sink.processBatch([s.append(3, 2, null)]);
  await s.execute(merge);
  await s.execute(merge);
  assert.deepEqual(
    await s.rows('region, total', 'region NULLS FIRST', 'gold'),
    [
      [null, 4n],
      ['eu', 5n],
    ],
  );
});
