import assert from 'node:assert/strict';
import test from 'node:test';
import {
  DeterministicTopic,
  FakeKafkaJsConsumer,
  icebergSink,
  rejectsWithCode,
  runKafkaJsSink,
  startLakehouse,
} from './migration.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'kafka_partition', required: true, type: 'int' },
    { id: 2, name: 'kafka_offset', required: true, type: 'long' },
    { id: 3, name: 'payload', required: false, type: 'string' },
  ],
};

const map = (record) => ({
  kafka_partition: record.partition,
  kafka_offset: BigInt(record.offset),
  payload: Buffer.from(record.value).toString(),
});

/** Broker watermarks as kafkaJsOffsetBounds would report them. */
function bounds(topic, { low = 0n, high } = {}) {
  return async () => Array.from({ length: topic.partitionCount },
    (_, partition) => ({
      partition,
      low,
      high: high?.[partition] ?? topic.nextOffsets[partition],
    }));
}

test(
  '193-198 Kafka failure modes an on-call engineer has seen before',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['oncall'];
    const sql = { namespace };
    await catalog.createNamespace(namespace);
    const create = async (name) => {
      const id = { namespace, name };
      await catalog.createTable(id, schema, { formatVersion: 2 });
      return id;
    };
    const source = (topic, extra = {}) => ({
      topic: topic.name, groupId: `${topic.name}-sink`,
      topicIdentity: topic.identity, ...extra,
    });
    const exact = async (name) => (await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT payload) FROM ' + name, sql,
    ))[0];

    await t.test(
      '193 a recreated topic with an unchanged identity fails closed',
      async () => {
        const id = await create('orders_recreated');
        const topic = new DeterministicTopic('orders', 'orders-v1', 2);
        topic.produce(10);
        const consumer = new FakeKafkaJsConsumer(topic, topic.records);
        await runKafkaJsSink(consumer,
          icebergSink(catalog, id, source(topic), map).sink,
          { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(topic) });
        // An operator deletes and recreates the topic but keeps the old
        // identity in the deployment config.
        const forgotten = topic.identity;
        topic.recreate('orders-v2');
        topic.produce(4);
        const stale = new FakeKafkaJsConsumer(topic, topic.records);
        await rejectsWithCode(
          runKafkaJsSink(stale, icebergSink(catalog, id,
            source(topic, { topicIdentity: forgotten }), map).sink,
          { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(topic) }),
          'OFFSET_REGRESSION',
        );
        assert.deepEqual(stale.commitCalls, []);
        assert.deepEqual(await exact('orders_recreated'), [10n, 10n]);
        // The fix: a new identity and an explicit approval.
        const approved = [];
        const fixed = new FakeKafkaJsConsumer(topic, topic.records);
        await runKafkaJsSink(fixed, icebergSink(catalog, id, source(topic),
          map, {
            acceptTopicReset: (previous, current) => {
              approved.push([previous, current]);
              return true;
            },
          }).sink,
        { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(topic) });
        assert.deepEqual(approved, [['orders-v1', 'orders-v2']]);
        assert.deepEqual(await exact('orders_recreated'), [14n, 14n]);
      },
    );

    await t.test(
      '194 the group offset commit fails after Iceberg committed',
      async (t) => {
        const id = await create('payments_commit');
        const topic = new DeterministicTopic('payments', 'payments-v1', 2);
        topic.produce(12);
        const broken = new FakeKafkaJsConsumer(topic, topic.records, [],
          { failCommit: true });
        await assert.rejects(
          runKafkaJsSink(broken,
            icebergSink(catalog, id, source(topic), map).sink,
            { maxBatchWaitMs: 0 }),
          /group offset commit failure/u,
        );
        assert.deepEqual(broken.groupOffsets, [0n, 0n]);
        const landed = (await exact('payments_commit'))[0];
        assert.ok(landed > 0n, 'Iceberg should hold the first batch');
        // The pod restarts with a healthy broker connection.
        const healthy = new FakeKafkaJsConsumer(topic, topic.records,
          [0, 0]);
        await runKafkaJsSink(healthy,
          icebergSink(catalog, id, source(topic), map).sink,
          { maxBatchWaitMs: 0 });
        assert.deepEqual(await exact('payments_commit'), [12n, 12n]);
        // The runner seeks every partition to the Iceberg checkpoint.
        assert.deepEqual(
          healthy.seekCalls.map(({ partition, offset }) =>
            [partition, offset]),
          [[0, '6'], [1, '0']],
        );
        assert.equal(healthy.groupOffsets[1], 6n);

        await t.test(
          '194b group offsets catch up for partitions already durable',
          {
            todo: 'a partition whose records were all durable before the ' +
              'restart is sought to the checkpoint but its group offset ' +
              'is never committed, so consumer lag stays at 6 forever and ' +
              'any other consumer of the group re-reads from offset 0',
          },
          async () => {
            const again = new FakeKafkaJsConsumer(topic, topic.records,
              healthy.groupOffsets.map(Number));
            await runKafkaJsSink(again,
              icebergSink(catalog, id, source(topic), map).sink,
              { maxBatchWaitMs: 0 });
            assert.deepEqual(again.groupOffsets, [6n, 6n]);
          },
        );
      },
    );

    await t.test(
      '195 a consumer that ignores seeks redelivers, and nothing doubles',
      async () => {
        const id = await create('clicks_redelivered');
        const topic = new DeterministicTopic('clicks', 'clicks-v1', 3);
        topic.produce(15);
        await runKafkaJsSink(new FakeKafkaJsConsumer(topic, topic.records),
          icebergSink(catalog, id, source(topic), map).sink,
          { maxBatchWaitMs: 0 });
        topic.produce(6);
        // A client library bug: the group restarts at zero and the seek to
        // the Iceberg checkpoint is ignored.
        const replaying = new FakeKafkaJsConsumer(topic, topic.records,
          [0, 0, 0], { ignoreSeek: true });
        await runKafkaJsSink(replaying,
          icebergSink(catalog, id, source(topic), map).sink,
          { maxBatchWaitMs: 0 });
        assert.deepEqual(await exact('clicks_redelivered'), [21n, 21n]);
        assert.deepEqual(replaying.groupOffsets, [7n, 7n, 7n]);
      },
    );

    await t.test(
      '196 starting a new source at latest needs broker watermarks',
      async () => {
        const id = await create('audit_latest');
        const topic = new DeterministicTopic('audit', 'audit-v1', 2);
        topic.produce(6);
        const watermarkAtStart = [...topic.nextOffsets];
        // Records that arrive after the pipeline starts.
        topic.produce(4);
        const options = (extra) => ({ maxBatchWaitMs: 0,
          initialOffset: 'latest', ...extra });
        await rejectsWithCode(
          runKafkaJsSink(new FakeKafkaJsConsumer(topic, topic.records),
            icebergSink(catalog, id, source(topic), map).sink, options({})),
          'INVALID_ARGUMENT',
        );
        // A client that ignores the seek must either fail closed or still
        // land nothing older than the starting watermark.
        const stubborn = new FakeKafkaJsConsumer(topic, topic.records, [],
          { ignoreSeek: true });
        try {
          await runKafkaJsSink(stubborn,
            icebergSink(catalog, id, source(topic), map).sink,
            options({ fetchOffsetBounds: bounds(topic,
              { high: watermarkAtStart }) }));
        } catch (error) {
          assert.equal(error.code, 'BROKER_OFFSET_BEHIND');
          assert.deepEqual(await exact('audit_latest'), [0n, 0n]);
          const consumer = new FakeKafkaJsConsumer(topic, topic.records);
          await runKafkaJsSink(consumer,
            icebergSink(catalog, id, source(topic), map).sink,
            options({ fetchOffsetBounds: bounds(topic,
              { high: watermarkAtStart }) }));
        }
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_partition, MIN(kafka_offset), COUNT(*) FROM ' +
              'audit_latest GROUP BY kafka_partition ORDER BY 1',
            sql,
          ),
          [[0, 3n, 2n], [1, 3n, 2n]],
        );
      },
    );

    await t.test(
      '197 a SIGTERM during a deploy stops cleanly and resumes exactly',
      async () => {
        const id = await create('events_deploy');
        const topic = new DeterministicTopic('events', 'events-v1', 2);
        topic.produce(20);
        const stop = new AbortController();
        const consumer = new FakeKafkaJsConsumer(topic, topic.records);
        let progress = 0;
        await runKafkaJsSink(consumer,
          icebergSink(catalog, id, source(topic), map).sink, {
            maxBatchWaitMs: 0,
            signal: stop.signal,
            onProgress: () => {
              progress += 1;
              stop.abort();
            },
          });
        assert.ok(progress >= 1);
        assert.equal(consumer.disconnectCalls, 1);
        const landed = await lake.rows(
          'SELECT kafka_partition, MAX(kafka_offset) + 1 FROM events_deploy ' +
            'GROUP BY kafka_partition',
          sql,
        );
        // Kafka never gets ahead of what Iceberg holds.
        for (const [partition, next] of landed) {
          assert.ok(consumer.groupOffsets[partition] <= next);
        }
        const early = new AbortController();
        early.abort();
        const idle = new FakeKafkaJsConsumer(topic, topic.records);
        await runKafkaJsSink(idle,
          icebergSink(catalog, id, source(topic), map).sink,
          { signal: early.signal });
        assert.deepEqual(idle.commitCalls, []);
        const restarted = new FakeKafkaJsConsumer(topic, topic.records,
          consumer.groupOffsets.map(Number));
        await runKafkaJsSink(restarted,
          icebergSink(catalog, id, source(topic), map).sink,
          { maxBatchWaitMs: 0 });
        assert.deepEqual(await exact('events_deploy'), [20n, 20n]);
      },
    );

    await t.test(
      '198 an operator resets the group to latest: the sink seeks back',
      async () => {
        const id = await create('ledger_reset');
        const topic = new DeterministicTopic('ledger', 'ledger-v1', 2);
        topic.produce(8);
        await runKafkaJsSink(new FakeKafkaJsConsumer(topic, topic.records),
          icebergSink(catalog, id, source(topic), map).sink,
          { maxBatchWaitMs: 0 });
        topic.produce(6);
        // kafka-consumer-groups --reset-offsets --to-latest skips offsets
        // 4-6 of each partition; then new records arrive.
        const resetTo = topic.nextOffsets.map(Number);
        topic.produce(2);
        // A consumer that cannot seek back must fail closed without
        // committing, or recover every skipped offset exactly once.
        const unseekable = new FakeKafkaJsConsumer(topic, topic.records,
          resetTo, { ignoreSeek: true });
        try {
          await runKafkaJsSink(unseekable,
            icebergSink(catalog, id, source(topic), map).sink,
            { maxBatchWaitMs: 0 });
          assert.deepEqual(await exact('ledger_reset'), [16n, 16n]);
          return;
        } catch (error) {
          assert.equal(error.code, 'BROKER_OFFSET_AHEAD');
          assert.deepEqual(unseekable.commitCalls, []);
        }
        const consumer = new FakeKafkaJsConsumer(topic, topic.records,
          resetTo);
        await runKafkaJsSink(consumer,
          icebergSink(catalog, id, source(topic), map).sink,
          { maxBatchWaitMs: 0 });
        assert.deepEqual(
          consumer.seekCalls.map(({ partition, offset }) =>
            [partition, offset]),
          [[0, '4'], [1, '4']],
        );
        assert.deepEqual(await exact('ledger_reset'), [16n, 16n]);
      },
    );
  },
);
