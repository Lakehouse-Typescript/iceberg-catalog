import assert from 'node:assert/strict';
import { access } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  icebergSink,
  kafkaCheckpoint,
  offsetPairs,
  rejectsWithCode,
  snapshotSummaries,
  startLakehouse,
  withEnvelope,
} from './pipeline.mjs';

const commitIdKey = 'kafka.lakehouse-ts.commit-id';
// Iceberg keeps snapshots younger than five days unless told otherwise.
const everything = "TIMESTAMP '2999-01-01 00:00:00'";
// lakehouse-kafka-ts (uncommitted legacy-checkpoint merge in
// src/iceberg-sink.ts) walks the whole ancestry for the legacy key even after
// the current key is found on the head, so any expired parent throws
// CHECKPOINT_EXPIRED and wedges a healthy stream.
const legacyWalkBug =
  'sink legacy checkpoint lookup fails on expired ancestry ' +
  '(lakehouse-kafka-ts)';

async function exists(location) {
  try {
    await access(fileURLToPath(location));
    return true;
  } catch {
    return false;
  }
}

async function head(catalog, id) {
  return (await catalog.loadTableMetadata(id)).metadata['current-snapshot-id'];
}

test(
  '67-72 a streaming sink coexists with SQL batch and maintenance jobs',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['pipelines'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace, { owner: 'data-platform' });

    await t.test(
      '67 GDPR erasure survives consumer replay, compaction, and expiry',
      async () => {
        const id = table('profile_events');
        await catalog.createTable(id, bronzeSchema([
          { name: 'user_id', required: true, type: 'string' },
          { name: 'email', required: false, type: 'string' },
        ]), { formatVersion: 2 });
        const users = ['u-keep-a', 'u-erased', 'u-keep-b'];
        const topic = new Topic('profiles', 'profiles-1', 3);
        const map = withEnvelope((record) => ({
          user_id: record.value,
          email: `${record.value}+${record.offset}@example.test`,
        }));
        const { sink } = icebergSink(catalog, id, topic.source(), map);
        // Keyed by user, so every event of the erased user is on partition 1.
        await sink.processBatch(topic.burst(9, (index) => users[index % 3]));
        const beforeErasure = await head(catalog, id);
        const originalFiles = (await lake.rows(
          'SELECT file_path FROM profile_events.data_files', sql,
        )).map(([path]) => path);
        assert.equal(originalFiles.length, 1);

        await lake.execute(
          "DELETE FROM profile_events WHERE user_id = 'u-erased'", sql,
        );
        // The consumer crashed before its group commit and replays it all.
        topic.burst(3, (index) => ['u-keep-a', 'u-new', 'u-keep-b'][index]);
        const replay = await sink.processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 3);
        assert.deepEqual(
          await lake.rows(
            "SELECT COUNT(*), COUNT_IF(user_id = 'u-erased') " +
              'FROM profile_events',
            sql,
          ),
          [[9n, 0n]],
        );
        // Deletes are logical until files are rewritten and history expires.
        assert.deepEqual(
          await lake.rows(
            "SELECT COUNT(*) FROM profile_events VERSION AS OF $1 " +
              "WHERE user_id = 'u-erased'",
            { ...sql, parameters: [beforeErasure] },
          ),
          [[3n]],
        );
        await lake.execute(
          'CALL system.rewrite_data_files(' +
            "table => 'pipelines.profile_events', rewrite_all => TRUE)",
          sql,
        );
        // Expire only once a streaming commit carries the checkpoint again;
        // expiring right after the rewrite would orphan the checkpoint.
        await sink.processBatch([topic.produce(0, 'u-keep-a')]);
        const finalReplay = await sink.processBatch(topic.log);
        assert.equal(finalReplay.statuses.get('iceberg').insertedRows, 0);
        await lake.execute(
          'CALL system.expire_snapshots(' +
            "table => 'pipelines.profile_events', retain_last => 1, " +
            `older_than => ${everything})`,
          sql,
        );
        const stale = await lake.sqlFailure(
          'SELECT COUNT(*) FROM profile_events VERSION AS OF $1',
          { ...sql, parameters: [beforeErasure] },
        );
        assert.ok(stale.status >= 400 && stale.status < 500);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*) FROM profile_events.all_delete_files', sql,
          ),
          [[0n]],
        );
        const liveFiles = (await lake.rows(
          'SELECT file_path FROM profile_events.all_data_files', sql,
        )).map(([path]) => path);
        assert.equal(liveFiles.some((path) => originalFiles.includes(path)),
          false);
        // Expiry only unlinks metadata; the erased bytes are still on disk
        // until an authorized orphan sweep removes them. A sweep without
        // `dryRun: false` only reports what it would delete.
        assert.equal(await exists(originalFiles[0]), true);
        const { metadata } = await catalog.loadTableMetadata(id);
        const preview = await catalog.removeOrphanFiles(id,
          { olderThan: new Date() });
        assert.ok(preview.candidates.includes(originalFiles[0]));
        assert.deepEqual(preview.deleted, []);
        assert.equal(await exists(originalFiles[0]), true);
        const sweep = await catalog.removeOrphanFiles(id, {
          olderThan: new Date(),
          dryRun: false,
          trustedLocation: metadata.location,
        });
        assert.ok(sweep.deleted.includes(originalFiles[0]));
        assert.equal(await exists(originalFiles[0]), false);
        assert.deepEqual(
          await lake.rows(
            "SELECT COUNT(*), COUNT_IF(user_id = 'u-erased') " +
              'FROM profile_events',
            sql,
          ),
          [[10n, 0n]],
        );
      },
    );

    await t.test(
      '68 over-eager retention wedges the stream until ops re-seed ' +
        'the checkpoint',
      { todo: legacyWalkBug },
      async () => {
        const id = table('meter_bronze');
        await catalog.createTable(id, bronzeSchema([
          { name: 'meter_id', required: true, type: 'string' },
          { name: 'watts', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('meters', 'meters-1', 2);
        const map = withEnvelope((record) => ({
          meter_id: record.value.meter, watts: BigInt(record.value.watts),
        }));
        const value = (index) => ({
          meter: `m-${index % 4}`, watts: index * 10,
        });
        const { adapter, sink } = icebergSink(catalog, id, topic.source(), map);
        await sink.processBatch(topic.burst(4, value));
        await sink.processBatch(topic.burst(4, (index) => value(index + 4)));
        // A batch job backfills a legacy meter, then retention keeps one
        // snapshot: the backfill, whose parent held the stream checkpoint.
        await lake.execute(
          "INSERT INTO meter_bronze VALUES ('legacy-csv', 0, 0, 'm-legacy', 1)",
          sql,
        );
        await lake.execute(
          'CALL system.expire_snapshots(' +
            "table => 'pipelines.meter_bronze', retain_last => 1, " +
            `older_than => ${everything})`,
          sql,
        );
        const wedgedHead = await head(catalog, id);
        const pending = topic.burst(4, (index) => value(index + 8));
        await rejectsWithCode(
          sink.processBatch(topic.log), 'CHECKPOINT_EXPIRED',
        );
        assert.equal(await head(catalog, id), wedgedHead);

        // Recovery: rebuild the offsets from the data itself and commit the
        // next records together with a hand-written checkpoint.
        const recovered = new Map((await lake.rows(
          'SELECT kafka_partition, MAX(kafka_offset) + 1 FROM meter_bronze ' +
            'WHERE topic_identity = $1 GROUP BY kafka_partition',
          { ...sql, parameters: [topic.identity] },
        )).map(([partition, next]) => [partition, next]));
        assert.deepEqual(offsetPairs(recovered), [[0, 4n], [1, 4n]]);
        const resolved = await adapter.resolvedSource();
        const reseed = pending.filter((record) =>
          record.offset >= recovered.get(record.partition));
        const nextOffsets = kafkaCheckpoint.mergeNextOffsets(recovered, reseed);
        await catalog.append(
          id,
          await Promise.all(reseed.map((record) => map(record, resolved))),
          {
            snapshotSummary: {
              [kafkaCheckpoint.icebergCheckpointKey(resolved)]: JSON.stringify({
                topicIdentity: resolved.topicIdentity,
                nextOffsets: kafkaCheckpoint.sortedOffsetObject(nextOffsets),
                writerEpoch: '0',
                commitId: 'manual-reseed-after-retention-incident',
              }),
            },
          },
        );
        const resumed = await sink.processBatch([
          ...topic.log, ...topic.burst(2, (index) => value(index + 12)),
        ]);
        assert.equal(resumed.statuses.get('iceberg').insertedRows, 2);
        assert.deepEqual(offsetPairs(resumed.safeOffsets), [[0, 7n], [1, 7n]]);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset), ' +
              'SUM(watts) FROM meter_bronze WHERE topic_identity = $1',
            { ...sql, parameters: [topic.identity] },
          ),
          [[14n, 14n, BigInt(
            Array.from({ length: 14 }, (_, index) => index * 10)
              .reduce((left, right) => left + right, 0),
          )]],
        );
      },
    );

    await t.test(
      '69 Debezium-style CDC upserts into silver with MERGE and stays ' +
        'idempotent',
      async () => {
        const bronze = table('customers_cdc');
        await catalog.createTable(bronze, bronzeSchema([
          { name: 'customer_id', required: true, type: 'long' },
          { name: 'op', required: true, type: 'string' },
          { name: 'email', required: false, type: 'string' },
          { name: 'tier', required: false, type: 'string' },
        ]), { formatVersion: 2 });
        await lake.execute(
          'CREATE TABLE customers (customer_id BIGINT, email STRING, ' +
            "tier STRING, source_offset BIGINT) TBLPROPERTIES " +
            "('format-version' = '2')",
          sql,
        );
        const topic = new Topic('dbserver.crm.customers', 'crm-1', 2);
        const event = (customer, op, email = null, tier = null) =>
          topic.produce(customer % 2, { customer, op, email, tier });
        const map = withEnvelope((record) => ({
          customer_id: BigInt(record.value.customer),
          op: record.value.op,
          email: record.value.email,
          tier: record.value.tier,
        }));
        const { sink } = icebergSink(catalog, bronze, topic.source(), map);
        const firstBatch = [
          event(1, 'c', 'a@x.test', 'gold'),
          event(2, 'c', 'b@x.test', 'silver'),
          event(3, 'c', 'c@x.test', 'bronze'),
          event(1, 'u', 'a2@x.test', 'gold'),
          event(4, 'u', 'd@x.test', 'gold'),
          event(2, 'd'),
          event(5, 'd'),
        ];
        await sink.processBatch(firstBatch);
        const first = await head(catalog, bronze);
        const latestPerKey = (from) =>
          'SELECT customer_id, op, email, tier, kafka_offset FROM (' +
          'SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ' +
          `ORDER BY kafka_offset DESC) AS rn FROM ${from}) latest WHERE rn = 1`;
        const merge = (from) =>
          `MERGE INTO customers t USING (${latestPerKey(from)}) s ` +
          'ON t.customer_id = s.customer_id ' +
          "WHEN MATCHED AND s.op = 'd' THEN DELETE " +
          'WHEN MATCHED THEN UPDATE SET email = s.email, tier = s.tier, ' +
          'source_offset = s.kafka_offset ' +
          "WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT " +
          '(customer_id, email, tier, source_offset) ' +
          'VALUES (s.customer_id, s.email, s.tier, s.kafka_offset)';
        await lake.execute(merge('customers_cdc VERSION AS OF $1'),
          { ...sql, parameters: [first] });
        assert.deepEqual(
          await lake.rows(
            'SELECT customer_id, email, tier FROM customers ' +
              'ORDER BY customer_id',
            sql,
          ),
          [[1n, 'a2@x.test', 'gold'], [3n, 'c@x.test', 'bronze'],
            [4n, 'd@x.test', 'gold']],
        );
        await sink.processBatch([
          event(1, 'd'),
          event(3, 'u', 'c2@x.test', null),
          event(1, 'c', 'a3@x.test', 'platinum'),
          event(4, 'd'),
          event(2, 'c', 'b2@x.test', 'silver'),
        ]);
        const second = await head(catalog, bronze);
        const window = 'TABLE_APPENDS(customers_cdc, $1, $2)';
        await lake.execute(
          merge(window), { ...sql, parameters: [first, second] },
        );
        const expected = [
          [1n, 'a3@x.test', 'platinum'],
          [2n, 'b2@x.test', 'silver'],
          [3n, 'c2@x.test', null],
        ];
        const silver = () => lake.rows(
          'SELECT customer_id, email, tier FROM customers ORDER BY customer_id',
          sql,
        );
        assert.deepEqual(await silver(), expected);
        // The driver crashed after MERGE but before saving its watermark.
        await lake.execute(
          merge(window), { ...sql, parameters: [first, second] },
        );
        assert.deepEqual(await silver(), expected);
      },
    );

    await t.test(
      '70 an appends-only incremental job misses deletes that ' +
        'TABLE_CHANGES sees',
      async () => {
        const id = table('energy_readings');
        await catalog.createTable(id, bronzeSchema([
          { name: 'meter_id', required: true, type: 'string' },
          { name: 'kwh', required: true, type: 'decimal(12,3)' },
        ]), { formatVersion: 2 });
        const topic = new Topic('energy', 'energy-1', 2);
        const readings = [
          '1.250', '-9.999', '0.001', '2.500', '-0.500', '3.333', '4.000',
          '0.250', '-1.000', '7.125', '0.000', '5.875',
        ];
        let cursor = 0;
        const next = (count) => topic.burst(count, () => readings[cursor++]);
        const map = withEnvelope((record) => ({
          meter_id: `meter-${record.partition}`, kwh: record.value,
        }));
        const { sink } = icebergSink(catalog, id, topic.source(), map);
        await sink.processBatch(next(4));
        const start = await head(catalog, id);
        await sink.processBatch(next(4));
        // Data quality job removes negative readings that were already
        // published, including some from before the incremental window.
        await lake.execute('DELETE FROM energy_readings WHERE kwh < 0', sql);
        await sink.processBatch(next(4));
        const snapshotsBefore = (await snapshotSummaries(catalog, id)).length;
        await sink.processBatch(topic.log);
        assert.equal(
          (await snapshotSummaries(catalog, id)).length, snapshotsBefore,
        );
        const end = await head(catalog, id);
        const total = async (version) => (await lake.rows(
          'SELECT SUM(kwh) FROM energy_readings VERSION AS OF $1',
          { ...sql, parameters: [version] },
        ))[0][0];
        const [[appendsOnly]] = await lake.rows(
          'SELECT SUM(kwh) FROM TABLE_APPENDS(energy_readings, $1, $2)',
          { ...sql, parameters: [start, end] },
        );
        const [[netChange]] = await lake.rows(
            'SELECT SUM(CASE WHEN _change_type = \'DELETE\' THEN -kwh ' +
              'ELSE kwh END) ' +
            'FROM TABLE_CHANGES(energy_readings, $1, $2)',
          { ...sql, parameters: [start, end] },
        );
        assert.equal(await total(start), '-6.248');
        assert.equal(await total(end), '23.334');
        // Appended rows as written, including a row deleted later.
        assert.equal(appendsOnly, '19.083');
        assert.equal(netChange, '29.582');
        assert.notEqual(appendsOnly, netChange);
      },
    );

    await t.test(
      '71 a SQL backfill racing the streaming sink loses no rows or offsets',
      async () => {
        const id = table('trades_race');
        await catalog.createTable(id, bronzeSchema([
          { name: 'trade_id', required: true, type: 'long' },
          { name: 'origin', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        const topic = new Topic('trades', 'trades-1', 4);
        const map = withEnvelope((record) => ({
          trade_id: BigInt(record.value), origin: 'stream',
        }));
        // The backfill may commit first, so the stream joins a populated table.
        const { adapter, sink } = icebergSink(catalog, id, topic.source(), map,
          { conflictRetries: 20, initialization: 'allow-existing' });
        const backfill = async (round) => {
          for (let attempt = 0; ; attempt += 1) {
            const response = await lake.sqlRequest(
              'INSERT INTO trades_race VALUES ' +
                Array.from({ length: 5 }, (_, index) =>
                  `('backfill', 0, 0, ${-(round * 5 + index + 1)}, 'backfill')`)
                  .join(', '),
              { ...sql, mode: 'execute' },
            );
            const body = await response.json();
            if (response.status === 200) {
              return attempt;
            }
            assert.equal(response.status, 409, JSON.stringify(body));
            assert.ok(attempt < 20, 'backfill never committed');
          }
        };
        const rounds = 8;
        for (let round = 0; round < rounds; round += 1) {
          const batch = topic.burst(16, (index) => round * 16 + index);
          await Promise.all([sink.processBatch(batch), backfill(round)]);
        }
        const checkpoint = await adapter.checkpoint();
        assert.deepEqual(
          offsetPairs(checkpoint.nextOffsets),
          [[0, 32n], [1, 32n], [2, 32n], [3, 32n]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT origin, COUNT(*), COUNT(DISTINCT trade_id), ' +
              'MIN(trade_id), ' +
              'MAX(trade_id) FROM trades_race GROUP BY origin ORDER BY origin',
            sql,
          ),
          [['backfill', 40n, 40n, -40n, -1n], ['stream', 128n, 128n, 0n, 127n]],
        );
        // Every streaming commit still sits on main's linear history.
        const snapshots = await snapshotSummaries(catalog, id);
        assert.equal(snapshots.length, rounds * 2);
        assert.equal(
          snapshots.filter(({ summary }) => summary[commitIdKey]).length,
          rounds,
        );
        const ids = new Set(snapshots.map((snapshot) => snapshot.id));
        assert.ok(snapshots.slice(1).every(({ parent }) => ids.has(parent)));
      },
    );

    await t.test(
      '72 a failed write-audit-publish rewinds the branch and re-ingests ' +
        'cleanly',
      async () => {
        const id = table('orders_wap');
        await catalog.createTable(id, bronzeSchema([
          { name: 'order_id', required: true, type: 'long' },
          { name: 'qty', required: true, type: 'int' },
          { name: 'price', required: true, type: 'decimal(10,2)' },
        ]), { formatVersion: 2 });
        await lake.execute(
          "INSERT INTO orders_wap VALUES ('legacy', 0, 0, 1, 1, 10.00)", sql,
        );
        await lake.execute('ALTER TABLE orders_wap CREATE BRANCH audit', sql);
        const mainHead = await head(catalog, id);
        const topic = new Topic('orders', 'orders-1', 2);
        topic.burst(6, (index) => ({
          order: 100 + index,
          qty: index === 3 ? 'RETURN:2' : String(index + 1),
          price: `${index}9.99`,
        }));
        // v1 of the mapper turns returns into negative quantities.
        const buggy = withEnvelope((record) => ({
          order_id: BigInt(record.value.order),
          qty: record.value.qty.startsWith('RETURN:')
            ? -Number(record.value.qty.slice(7))
            : Number(record.value.qty),
          price: record.value.price,
        }));
        const options = { branch: 'audit', initialization: 'allow-existing' };
        await icebergSink(catalog, id, topic.source(), buggy, options).sink
          .processBatch(topic.log);
        const rejectedHead = (await catalog.loadTableMetadata(id))
          .metadata.refs.audit['snapshot-id'];
        const audit = (version) => lake.rows(
            'SELECT COUNT(*), COUNT_IF(qty <= 0) ' +
              'FROM orders_wap VERSION AS OF $1',
          { ...sql, parameters: [version] },
        );
        assert.deepEqual(await audit('audit'), [[7n, 1n]]);
        assert.deepEqual(await audit(mainHead), [[1n, 0n]]);

        // Reject: rewind the branch. Its checkpoint rewinds with it.
        await catalog.setRef(id, 'audit', mainHead, 'branch');
        const fixed = withEnvelope((record) => ({
          order_id: BigInt(record.value.order),
          qty: Number(record.value.qty.replace(/^RETURN:/u, '')),
          price: record.value.price,
        }));
        const { sink } = icebergSink(
          catalog, id, topic.source(), fixed, options,
        );
        const reingest = await sink.processBatch(topic.log);
        assert.equal(reingest.statuses.get('iceberg').insertedRows, 6);
        assert.deepEqual(await audit('audit'), [[7n, 0n]]);
        await lake.execute(
          "CALL system.fast_forward(table => 'pipelines.orders_wap', " +
            "branch => 'main', to => 'audit')",
          sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT order_id, qty, price FROM orders_wap ORDER BY order_id',
            sql,
          ),
          [
            [1n, 1, '10.00'], [100n, 1, '9.99'], [101n, 2, '19.99'],
            [102n, 3, '29.99'], [103n, 2, '39.99'], [104n, 5, '49.99'],
            [105n, 6, '59.99'],
          ],
        );
        const history = (await lake.rows(
          'SELECT snapshot_id FROM orders_wap.history', sql,
        )).map(([snapshot]) => snapshot);
        assert.equal(history.includes(rejectedHead), false);
        const mainSink = icebergSink(catalog, id, topic.source(), fixed);
        const checkpoint = await mainSink.adapter.checkpoint();
        assert.deepEqual(
          offsetPairs(checkpoint.nextOffsets), [[0, 3n], [1, 3n]],
        );
      },
    );

    lake.assertNoServerErrors();
  },
);
