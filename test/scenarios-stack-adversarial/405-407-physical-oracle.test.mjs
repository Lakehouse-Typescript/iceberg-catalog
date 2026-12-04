import assert from 'node:assert/strict';
import {
  head,
  metadataOf,
  seededRandom,
  setup,
  test,
} from '../scenarios-stack-game-day/harness.mjs';

test('405 seeded coordinate oracle survives partition evolution, deletes, and compaction', async (t) => {
  const s = await setup(t);
  const seed = 4052026;
  const random = seededRandom(seed);
  const regions = [null, '', 'NULL', 'a/b', 'a%2Fb', 'eu'];
  const expected = [];
  const rows = () => s.rows('kafka_partition, kafka_offset, amount, region');
  for (let era = 0; era < 3; era++) {
    if (era === 1) {
      await s.execute('ALTER TABLE events ADD PARTITION FIELD region');
    }
    if (era === 2) {
      await s.execute('ALTER TABLE events DROP PARTITION FIELD region');
    }
    for (let batch = 0; batch < 2; batch++) {
      const entries = Array.from({ length: 6 }, () => {
        const partition = random.integer(0, 2);
        const amount = random.integer(-5, 5);
        const region = regions[random.integer(0, regions.length - 1)];
        const entry = s.append(amount, partition, region);
        expected.push([partition, entry.offset, BigInt(amount), region]);
        return entry;
      });
      await s.bind().sink.processBatch(entries.toReversed());
    }
  }
  expected.sort(
    ([p, offset], [q, other]) => p - q || (offset < other ? -1 : 1),
  );
  assert.deepEqual(await rows(), expected, `seed ${seed}, before DELETE`);
  await s.execute(
    "DELETE FROM events WHERE amount < 0 " +
      "AND (region IS NULL OR region = 'a/b')",
  );
  const survivors = expected.filter(
    ([, , amount, region]) =>
      !(amount < 0n && (region === null || region === 'a/b')),
  );
  assert.deepEqual(await rows(), survivors, `seed ${seed}, after DELETE`);
  await s.execute("CALL system.rewrite_data_files(table => 'game_day.events')");
  assert.deepEqual(await rows(), survivors, `seed ${seed}, after rewrite`);
  await s.bind().sink.processBatch(s.topic.log);
  assert.deepEqual(await rows(), survivors, `seed ${seed}, after Kafka replay`);
});

test('406 a v3 deletion vector removes positions from the old file without masking later equal values', async (t) => {
  const s = await setup(t);
  await s.execute("CALL system.upgrade_table('game_day.events', 3)");
  await s.execute(
    "ALTER TABLE events SET TBLPROPERTIES " +
      "('write.delete.mode'='merge-on-read')",
  );
  await s.bind().sink.processBatch([s.append(10), s.append(20), s.append(10)]);
  const old = await head(s.catalog, s.id);
  await s.execute('DELETE FROM events WHERE kafka_offset = 0');
  const deletion = (await metadataOf(s.catalog, s.id)).snapshots.at(-1);
  assert.equal(deletion.summary.operation, 'delete');
  assert.deepEqual(
    await s.lake.rows('SELECT file_format FROM events.delete_files', s.sql),
    [['PUFFIN']],
  );
  await s.bind().sink.processBatch([s.append(10)]);
  assert.deepEqual(await s.rows('kafka_offset, amount'), [
    [1n, 20n],
    [2n, 10n],
    [3n, 10n],
  ]);
  assert.deepEqual(
    await s.lake.rows(
      `SELECT kafka_offset FROM events VERSION AS OF ${old} ` +
        'ORDER BY kafka_offset',
      s.sql,
    ),
    [[0n], [1n], [2n]],
  );
  const query = 'SELECT COUNT(*), SUM(amount) FROM events WHERE amount = 10';
  assert.deepEqual(await s.lake.rows(query, s.sql), [[2n, 20n]]);
});

test('407 Unicode range pruning agrees with the binary UTF-8 order used by Iceberg bounds', async (t) => {
  const s = await setup(t);
  const low = '\uE000';
  const high = '\u{10000}';
  const labels = [high, 'z', '\uFFFD', low, '\u{10001}'];
  for (const [offset, label] of labels.entries()) {
    await s.bind().sink.processBatch([s.append(offset, 0, label)]);
  }
  const compare = (left, right) =>
    Buffer.compare(Buffer.from(left), Buffer.from(right));
  const expected = labels
    .map((label, offset) => [BigInt(offset), label])
    .filter(
      ([, label]) => compare(label, low) >= 0 && compare(label, high) < 0,
    );
  assert.deepEqual(
    expected.map(([offset]) => offset),
    [2n, 3n],
  );
  const query =
    `SELECT kafka_offset, region FROM events WHERE region >= '${low}' ` +
    `AND region < '${high}' ORDER BY kafka_offset`;
  assert.deepEqual(await s.lake.rows(query, s.sql), expected);
  assert.deepEqual(
    (await s.lake.clientSql(s.catalog, s.namespace).query(query)).rows,
    expected,
  );
});
