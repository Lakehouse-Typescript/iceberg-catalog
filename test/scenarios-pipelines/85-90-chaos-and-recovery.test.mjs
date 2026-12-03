import assert from 'node:assert/strict';
import test from 'node:test';
import {
  DeterministicTopic,
  FakeKafkaJsConsumer,
} from '../../../lakehouse-kafka-ts/test/support/fake-kafka.mjs';
import {
  Topic,
  bronzeSchema,
  icebergSink,
  offsetPairs,
  rejectsWithCode,
  retryDroppedConnection,
  runKafkaJsSink,
  snapshotSummaries,
  startLakehouse,
  startRestartableLakehouse,
  withEnvelope,
} from './pipeline.mjs';

const everything = "TIMESTAMP '2999-01-01 00:00:00'";
const orderFields = [
  { name: 'order_id', required: true, type: 'long' },
  { name: 'cents', required: true, type: 'long' },
];
const mapOrder = withEnvelope((record) => ({
  order_id: BigInt(record.value.order),
  cents: BigInt(record.value.cents),
}));

/** Maps the JSON bytes that the KafkaJS fixture topic produces. */
const mapKafkaJs = withEnvelope((record) => {
  const value = JSON.parse(Buffer.from(record.value).toString('utf8'));
  return { order_id: BigInt(value.orderId), cents: BigInt(value.cents) };
});

function orders(topic, count, start = 0) {
  return topic.burst(count, (index) => ({
    order: start + index, cents: (start + index) * 101,
  }));
}

test(
  '85-90 chaos: lost acks, restarts, split brain, rebuilds, poison pills',
  async (t) => {
    await t.test(
      '85 a commit acknowledgement lost after durability is not re-applied',
      async (t) => {
        const lake = await startLakehouse(t);
        const catalog = await lake.connect();
        const namespace = ['chaos'];
        const id = { namespace, name: 'payments_ack' };
        await catalog.createNamespace(namespace);
        await catalog.createTable(id, bronzeSchema(orderFields),
          { formatVersion: 2 });
        const path = '/v1/namespaces/chaos/tables/payments_ack';
        let dropped = 0;
        const flaky = await lake.connect({
          fetch: async (input, init) => {
            const response = await fetch(input, init);
            if (dropped === 0 && init?.method === 'POST' &&
              new URL(input).pathname === path && response.ok) {
              dropped += 1;
              await response.arrayBuffer();
              throw new TypeError('socket hang up after the commit landed');
            }
            return response;
          },
        });
        const topic = new Topic('payments', 'payments-1', 2);
        const batch = orders(topic, 6);
        const { sink } = icebergSink(flaky, id, topic.source(), mapOrder);
        // Either the sink proves the commit landed, or it reports failure;
        // it must never write the batch a second time.
        await sink.processBatch(batch).catch(() => undefined);
        assert.equal(dropped, 1);
        const restarted = icebergSink(await lake.connect(), id, topic.source(),
          mapOrder).sink;
        const replay = await restarted.processBatch(batch);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        assert.deepEqual(offsetPairs(replay.safeOffsets), [[0, 3n], [1, 3n]]);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset), ' +
              'SUM(cents) FROM payments_ack',
            { namespace },
          ),
          [[6n, 6n, 1_515n]],
        );
        assert.equal((await snapshotSummaries(catalog, id)).length, 1);
      },
    );

    await t.test(
      '86 the catalog restarts mid-stream and the sink resumes exactly once',
      async (t) => {
        const { lake, restart, stop } = await startRestartableLakehouse(t);
        const catalog = await lake.connect();
        const namespace = ['chaos'];
        const sql = { namespace };
        const id = { namespace, name: 'orders_restart' };
        await catalog.createNamespace(namespace);
        await catalog.createTable(id, bronzeSchema(orderFields),
          { formatVersion: 2 });
        const topic = new Topic('orders', 'orders-1', 3);
        const { sink } = icebergSink(catalog, id, topic.source(), mapOrder);
        await sink.processBatch(orders(topic, 9));
        const before = await catalog.loadTableMetadata(id);

        // A deploy rolls the catalog; the consumer keeps polling meanwhile.
        await stop();
        const during = orders(topic, 6, 9);
        await assert.rejects(sink.processBatch(during));
        await restart();
        const after = await catalog.loadTableMetadata(id);
        assert.equal(after.metadataLocation, before.metadataLocation);
        const resumed = await sink.processBatch(topic.log);
        assert.equal(resumed.statuses.get('iceberg').insertedRows, 6);
        assert.deepEqual(
          offsetPairs(resumed.safeOffsets), [[0, 5n], [1, 5n], [2, 5n]],
        );
        await restart();
        assert.deepEqual(
          await retryDroppedConnection(() => lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT order_id), MAX(order_id) ' +
              'FROM orders_restart',
            sql,
          )),
          [[15n, 15n, 14n]],
        );
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM orders_restart.snapshots', sql),
          [[2n]],
        );
      },
    );

    await t.test(
      '87 split-brain consumers sharing one epoch never duplicate or skip',
      async (t) => {
        const lake = await startLakehouse(t);
        const namespace = ['chaos'];
        const id = { namespace, name: 'quotes' };
        const admin = await lake.connect();
        await admin.createNamespace(namespace);
        await admin.createTable(id, bronzeSchema(orderFields),
          { formatVersion: 2 });
        const topic = new Topic('quotes', 'quotes-1', 3);
        orders(topic, 120);
        const pods = await Promise.all(['a', 'b'].map(async (name, index) => ({
          name,
          fetchSize: [17, 29][index],
          ...icebergSink(await lake.connect(), id, topic.source(), mapOrder,
            { writerEpoch: 3n, conflictRetries: 0 }),
        })));
        // Each pod polls from the durable checkpoint, as a real consumer
        // seeks to it after a rebalance, then both commit concurrently.
        const poll = async (pod) => {
          const checkpoint = await pod.adapter.checkpoint();
          const fetched = topic.log.filter((record) => record.offset >=
            (checkpoint.nextOffsets.get(record.partition) ?? 0n))
            .slice(0, pod.fetchSize);
          if (fetched.length === 0) {
            return { done: true, conflicts: 0 };
          }
          try {
            await pod.sink.processBatch(fetched);
            return { done: false, conflicts: 0 };
          } catch {
            return { done: false, conflicts: 1 };
          }
        };
        let conflicts = 0;
        for (let round = 0; round < 60; round += 1) {
          const results = await Promise.all(pods.map(poll));
          conflicts += results.reduce((sum, item) => sum + item.conflicts, 0);
          if (results.every(({ done }) => done)) {
            break;
          }
        }
        assert.ok(conflicts > 0, 'the pods never actually raced');
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset), ' +
              'MIN(order_id), MAX(order_id), SUM(cents) FROM quotes',
            { namespace },
          ),
          [[120n, 120n, 0n, 119n, BigInt(101 * 119 * 120 / 2)]],
        );
        const checkpoint = await pods[0].adapter.checkpoint();
        assert.deepEqual(
          offsetPairs(checkpoint.nextOffsets), [[0, 40n], [1, 40n], [2, 40n]],
        );
      },
    );

    await t.test(
      '88 a purged bronze table is rebuilt from Kafka until retention bites',
      async (t) => {
        const lake = await startLakehouse(t);
        const catalog = await lake.connect();
        const namespace = ['chaos'];
        const id = { namespace, name: 'orders_rebuild' };
        await catalog.createNamespace(namespace);
        const create = () => catalog.createTable(id, bronzeSchema(orderFields),
          { formatVersion: 2 });
        await create();
        const topic = new DeterministicTopic('orders', 'orders-7', 2);
        topic.produce(10);
        const source = {
          topic: topic.name,
          groupId: 'orders-bronze',
          topicIdentity: topic.identity,
        };
        const consumer = new FakeKafkaJsConsumer(topic, topic.records);
        const bounds = (low) => async () => [0, 1].map((partition) => ({
          partition, low, high: topic.nextOffsets[partition],
        }));
        const run = () => runKafkaJsSink(consumer,
          icebergSink(catalog, id, source, mapKafkaJs).sink,
          { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(0n) });
        await run();
        assert.deepEqual(consumer.groupOffsets, [5n, 5n]);
        const count = async () => (await lake.rows(
          'SELECT COUNT(*), COUNT(DISTINCT order_id) FROM orders_rebuild',
          { namespace },
        ))[0];

        // Disaster: someone purges the table. Kafka still holds everything,
        // so the runner seeks the group back to offset 0 and rebuilds.
        await catalog.dropTable(id, true);
        await create();
        consumer.seekCalls.length = 0;
        await run();
        assert.deepEqual(
          consumer.seekCalls.map(({ partition, offset }) => [
            partition, offset,
          ]),
          [[0, '0'], [1, '0']],
        );
        assert.deepEqual(await count(), [10n, 10n]);
        assert.deepEqual(consumer.groupOffsets, [5n, 5n]);

        // The sink then sits idle longer than retention: offsets 5-6 of
        // each partition were deleted before it came back.
        topic.produce(6);
        consumer.records = topic.records;
        const commitsBefore = consumer.commitCalls.length;
        await rejectsWithCode(
          runKafkaJsSink(consumer,
            icebergSink(catalog, id, source, mapKafkaJs).sink,
            { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(7n) }),
          'OFFSET_RETENTION_GAP',
        );
        assert.equal(consumer.commitCalls.length, commitsBefore);
        assert.deepEqual(await count(), [10n, 10n]);
      },
    );

    await t.test(
      '89 a poison pill stops its partition until a dead-letter mapper ships',
      async (t) => {
        const lake = await startLakehouse(t);
        const catalog = await lake.connect();
        const namespace = ['chaos'];
        const sql = { namespace };
        const id = { namespace, name: 'orders_dlq' };
        await catalog.createNamespace(namespace);
        await catalog.createTable(id, bronzeSchema([
          ...orderFields.map((field) => ({ ...field, required: false })),
          { name: 'dead_letter', required: false, type: 'string' },
        ]), { formatVersion: 2 });
        const topic = new DeterministicTopic('orders', 'orders-9', 2);
        topic.produce(8);
        // Partition 1, offset 2 carries a truncated payload.
        const poison = topic.records.find((record) =>
          record.partition === 1 && record.offset === 2n);
        poison.value = Buffer.from('{"orderId":"6","cents":');
        const source = {
          topic: topic.name,
          groupId: 'orders-dlq',
          topicIdentity: topic.identity,
        };
        const consumer = new FakeKafkaJsConsumer(topic, topic.records);
        const strict = withEnvelope((record) => {
          const value = JSON.parse(Buffer.from(record.value).toString('utf8'));
          return {
            order_id: BigInt(value.orderId), cents: BigInt(value.cents),
            dead_letter: null,
          };
        });
        await assert.rejects(runKafkaJsSink(consumer,
          icebergSink(catalog, id, source, strict).sink,
          { maxBatchWaitMs: 0 }));
        const landed = await lake.rows(
          'SELECT kafka_partition, MAX(kafka_offset) + 1 FROM orders_dlq ' +
            'GROUP BY kafka_partition ORDER BY kafka_partition',
          sql,
        );
        // Nothing from the poisoned partition landed, and no group offset
        // moved past what the table holds.
        assert.equal(landed.some(([partition]) => partition === 1), false);
        const durable = new Map(landed);
        consumer.groupOffsets.forEach((offset, partition) => {
          assert.ok(offset <= (durable.get(partition) ?? 0n));
        });

        const deadLettering = withEnvelope((record) => {
          const text = Buffer.from(record.value).toString('utf8');
          try {
            const value = JSON.parse(text);
            return {
              order_id: BigInt(value.orderId), cents: BigInt(value.cents),
              dead_letter: null,
            };
          } catch (error) {
            return { order_id: null, cents: null, dead_letter: error.name };
          }
        });
        await runKafkaJsSink(consumer,
          icebergSink(catalog, id, source, deadLettering).sink,
          { maxBatchWaitMs: 0 });
        assert.deepEqual(consumer.groupOffsets, [4n, 4n]);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset), ' +
              'COUNT(order_id), COUNT(dead_letter) FROM orders_dlq',
            sql,
          ),
          [[8n, 8n, 7n, 1n]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_partition, kafka_offset, dead_letter ' +
              'FROM orders_dlq ' +
              'WHERE dead_letter IS NOT NULL',
            sql,
          ),
          [[1, 2n, 'SyntaxError']],
        );
      },
    );

    await t.test(
      '90 routine snapshot expiry on a healthy stream keeps the sink running',
      {
        todo: 'sink legacy checkpoint lookup fails on expired ancestry ' +
          '(lakehouse-kafka-ts)',
      },
      async (t) => {
        const lake = await startLakehouse(t);
        const catalog = await lake.connect();
        const namespace = ['chaos'];
        const id = { namespace, name: 'orders_retained' };
        await catalog.createNamespace(namespace);
        await catalog.createTable(id, bronzeSchema(orderFields),
          { formatVersion: 2 });
        const topic = new Topic('orders', 'orders-1', 2);
        const { sink } = icebergSink(catalog, id, topic.source(), mapOrder);
        for (let batch = 0; batch < 5; batch += 1) {
          await sink.processBatch(orders(topic, 4, batch * 4));
        }
        // Nightly maintenance keeps the two newest snapshots; both carry the
        // stream checkpoint, so nothing about the stream was lost.
        await lake.execute(
          "CALL system.expire_snapshots(table => 'chaos.orders_retained', " +
            `retain_last => 2, older_than => ${everything})`,
          { namespace },
        );
        assert.equal((await snapshotSummaries(catalog, id)).length, 2);
        const next = await sink.processBatch([
          ...topic.log, ...orders(topic, 4, 20),
        ]);
        assert.equal(next.statuses.get('iceberg').insertedRows, 4);
        assert.deepEqual(offsetPairs(next.safeOffsets), [[0, 12n], [1, 12n]]);
      },
    );
  },
);
