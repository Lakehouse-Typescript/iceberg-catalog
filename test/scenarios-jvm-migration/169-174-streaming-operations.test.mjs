import assert from 'node:assert/strict';
import test from 'node:test';
import {
  DeterministicTopic,
  FakeKafkaJsConsumer,
  Topic,
  bronzeSchema,
  farFuture,
  head,
  icebergSink,
  rejectsWithCode,
  runKafkaJsSink,
  snapshotSummaries,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

const checkpointPrefix = 'kafka.lakehouse-ts.v1.';

function checkpointKeys(summaries) {
  return Object.keys(summaries.at(-1).summary)
    .filter((key) => key.startsWith(checkpointPrefix));
}

test(
  '169-174 operating lakehouse-kafka like a Kafka Connect cluster',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['ops_stream'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const valueRow = withEnvelope((record) => ({ value: record.value }));
    const createBronze = (name) => catalog.createTable(table(name),
      bronzeSchema([{ name: 'value', required: true, type: 'string' }]),
      { formatVersion: 2 });

    await t.test(
      '169 two topics given one sourceId are caught, not merged',
      async () => {
        await createBronze('orders_all');
        const id = table('orders_all');
        const eu = new Topic('orders-eu', 'orders-eu-v1', 2);
        const us = new Topic('orders-us', 'orders-us-v1', 2);
        // A copy-pasted connector config reuses the same sourceId.
        const shared = (topic) =>
          topic.source('orders-sink', { sourceId: 'orders' });
        await icebergSink(catalog, id, shared(eu), valueRow).sink
          .processBatch(eu.burst(4, (index) => `eu-${index}`));
        const before = await head(catalog, id);
        // Offsets 0-3 of orders-us would be skipped as already written.
        await rejectsWithCode(
          icebergSink(catalog, id, shared(us), valueRow).sink
            .processBatch(us.burst(4, (index) => `us-${index}`)),
          'TOPIC_RECREATED',
        );
        assert.equal(await head(catalog, id), before);
        // Separate sourceIds keep separate checkpoints in one table.
        await icebergSink(catalog, id,
          us.source('orders-sink', { sourceId: 'orders-us' }), valueRow, {
            initialization: 'allow-existing',
          }).sink.processBatch(us.log);
        assert.deepEqual(
          await lake.rows(
            'SELECT topic_identity, COUNT(*) FROM orders_all ' +
              'GROUP BY topic_identity ORDER BY topic_identity',
            sql,
          ),
          [['orders-eu-v1', 4n], ['orders-us-v1', 4n]],
        );
        assert.deepEqual(
          checkpointKeys(await snapshotSummaries(catalog, id)),
          [`${checkpointPrefix}orders-us`],
        );
      },
    );

    await t.test(
      '170 renaming the consumer group keeps the checkpoint',
      async () => {
        await createBronze('clicks');
        const id = table('clicks');
        const topic = new Topic('clicks', 'clicks-v1', 2);
        await icebergSink(catalog, id, topic.source('connect-clicks-v1'),
          valueRow).sink.processBatch(topic.burst(6, (index) => `c${index}`));
        // A Kafka Connect rename means a new group; here the checkpoint is
        // keyed by sourceId, which defaults to the topic.
        const renamed = await icebergSink(catalog, id,
          topic.source('clicks-sink-v2'), valueRow).sink
          .processBatch([...topic.log, ...topic.burst(2, (index) =>
            `d${index}`)]);
        assert.equal(renamed.statuses.get('iceberg').insertedRows, 2);
        assert.deepEqual(
          checkpointKeys(await snapshotSummaries(catalog, id)),
          [`${checkpointPrefix}clicks`],
        );
        // A new sourceId on a table with history must be an explicit choice.
        await rejectsWithCode(
          icebergSink(catalog, id,
            topic.source('clicks-sink-v2', { sourceId: 'clicks-v2' }),
            valueRow).sink.processBatch(topic.log),
          'UNINITIALIZED_TABLE',
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT value) FROM clicks', sql,
          ),
          [[8n, 8n]],
        );
      },
    );

    await t.test(
      '171 the KafkaJS runner consumes four partitions concurrently',
      async () => {
        const id = table('runner_events');
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'kafka_partition', required: true, type: 'int' },
            { id: 2, name: 'kafka_offset', required: true, type: 'long' },
            { id: 3, name: 'payload', required: false, type: 'string' },
          ],
        }, { formatVersion: 2 });
        const topic = new DeterministicTopic('runner', 'runner-v1', 4);
        topic.produce(40);
        const consumer = new FakeKafkaJsConsumer(topic, topic.records);
        const map = (record) => ({
          kafka_partition: record.partition,
          kafka_offset: BigInt(record.offset),
          payload: Buffer.from(record.value).toString(),
        });
        const source = {
          topic: 'runner', groupId: 'runner-sink', topicIdentity: 'runner-v1',
        };
        const progress = [];
        const run = () => runKafkaJsSink(consumer,
          icebergSink(catalog, id, source, map).sink, {
            maxBatchWaitMs: 0,
            maxBufferedRecords: 3,
            partitionsConsumedConcurrently: 4,
            onProgress: (result) => progress.push(result),
          });
        await run();
        assert.deepEqual(consumer.groupOffsets, [10n, 10n, 10n, 10n]);
        assert.ok(progress.length >= 4);
        for (const result of progress) {
          for (const [partition, safe] of result.safeOffsets) {
            assert.ok(safe <= consumer.groupOffsets[partition]);
          }
        }
        const exact = async () => (await lake.rows(
          'SELECT COUNT(*), COUNT(DISTINCT kafka_partition * 1000 + ' +
            'kafka_offset) FROM runner_events',
          sql,
        ))[0];
        assert.deepEqual(await exact(), [40n, 40n]);
        // A crash-restart with the group rewound replays nothing.
        consumer.groupOffsets = [0n, 0n, 0n, 0n];
        await run();
        assert.deepEqual(await exact(), [40n, 40n]);
      },
    );

    await t.test(
      '172 adding Kafka partitions mid-stream starts them at offset zero',
      async () => {
        await createBronze('payments');
        const id = table('payments');
        const topic = new Topic('payments', 'payments-v1', 2);
        const sink = () => icebergSink(catalog, id, topic.source(), valueRow)
          .sink;
        await sink().processBatch(topic.burst(6, (index) => `p${index}`));
        // kafka-topics --alter --partitions 4
        topic.partitions = 4;
        topic.next.push(0n, 0n);
        const expanded = await sink().processBatch(
          topic.burst(8, (index) => `q${index}`),
        );
        assert.equal(expanded.statuses.get('iceberg').insertedRows, 8);
        assert.deepEqual(
          [...expanded.safeOffsets].sort(([left], [right]) => left - right),
          [[0, 5n], [1, 5n], [2, 2n], [3, 2n]],
        );
        const replay = await sink().processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_partition, COUNT(*) FROM payments ' +
              'GROUP BY kafka_partition ORDER BY kafka_partition',
            sql,
          ),
          [[0, 5n], [1, 5n], [2, 2n], [3, 2n]],
        );
      },
    );

    await t.test(
      '173 a partitioned stream stays compact and prunes correctly',
      async () => {
        await lake.execute(
          'CREATE TABLE ops_stream.ledger (topic_identity STRING NOT NULL, ' +
            'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
            'account STRING, event_ts TIMESTAMP_LTZ, cents BIGINT) ' +
            'PARTITIONED BY (days(event_ts), bucket(4, account))',
          sql,
        );
        const id = table('ledger');
        const topic = new Topic('ledger', 'ledger-v1', 3);
        const accounts = ['acc-1', 'acc-2', 'acc-3', 'acc-4', 'acc-5'];
        const map = withEnvelope((record) => ({
          account: record.value.account,
          event_ts: record.value.at,
          cents: BigInt(record.value.cents),
        }));
        const model = [];
        const value = (index) => {
          const event = {
            account: accounts[index % accounts.length],
            at: `2026-12-0${1 + (index % 2)}T${String(index % 24)
              .padStart(2, '0')}:00:00Z`,
            cents: index * 7,
          };
          model.push(event);
          return event;
        };
        const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
        for (let batch = 0; batch < 5; batch += 1) {
          await sink().processBatch(topic.burst(12, (index) =>
            value(batch * 12 + index)));
        }
        const files = async () => (await lake.rows(
          'SELECT COUNT(*) FROM ledger.data_files', sql,
        ))[0][0];
        const partitions = (await lake.rows(
          'SELECT COUNT(*) FROM ledger.partitions', sql,
        ))[0][0];
        assert.ok(await files() > partitions, 'expected small files');
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'ops_stream.ledger', " +
            'rewrite_all => TRUE)',
          sql,
        );
        assert.equal(await files(), partitions);
        await sink().processBatch(topic.burst(3, (index) =>
          value(60 + index)));
        await lake.execute(
          "CALL system.expire_snapshots(table => 'ops_stream.ledger', " +
            `older_than => ${farFuture}, retain_last => 2)`,
          sql,
        );
        const replay = await sink().processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        const day = (text) => model
          .filter((event) => event.at.startsWith(text) &&
            event.account === 'acc-2')
          .reduce((sum, event) => sum + BigInt(event.cents), 0n);
        assert.deepEqual(
          await lake.rows(
            'SELECT SUM(cents) FROM ledger WHERE account = $1 AND ' +
              "event_ts >= TIMESTAMP '2026-12-02T00:00:00Z' AND " +
              "event_ts < TIMESTAMP '2026-12-03T00:00:00Z'",
            { ...sql, parameters: ['acc-2'] },
          ),
          [[day('2026-12-02')]],
        );
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM ledger', sql), [[63n]],
        );
      },
    );

    await t.test(
      '174 Java RESTMetricsReporter reports are accepted or refused clearly',
      async (t) => {
        await createBronze('metered');
        const endpoint = 'POST /v1/{prefix}/namespaces/{namespace}/tables/' +
          '{table}/metrics';
        const plain = await lake.rest('GET', '/v1/config');
        assert.equal(plain.body.endpoints.includes(endpoint), false);
        const report = {
          'report-type': 'scan-report',
          'table-name': 'iceberg.ops_stream.metered',
          'snapshot-id': 1,
          filter: { type: 'eq', term: 'value', value: 'x' },
          'schema-id': 0,
          'projected-field-ids': [1, 4],
          'projected-field-names': ['topic_identity', 'value'],
          metrics: {
            'total-planning-duration': {
              count: 1, 'time-unit': 'nanoseconds',
              'total-duration': 2_644_235,
            },
            'result-data-files': { unit: 'count', value: 1 },
            'total-file-size-in-bytes': { unit: 'bytes', value: 1024 },
          },
          metadata: { 'engine-name': 'spark', 'engine-version': '4.1.4' },
        };
        const path = '/v1/namespaces/ops_stream/tables/metered/metrics';
        const disabled = await lake.rest('POST', path, report);
        assert.equal(disabled.status, 406);

        const received = [];
        const metered = await startLakehouse(t, {
          reportMetrics: async (entry) => {
            received.push(entry);
          },
        });
        const meteredCatalog = await metered.connect();
        await meteredCatalog.createNamespace(namespace);
        await meteredCatalog.createTable(table('metered'), bronzeSchema([
          { name: 'value', required: true, type: 'string' },
        ]));
        const enabled = await metered.rest('GET', '/v1/config');
        assert.ok(enabled.body.endpoints.includes(endpoint));
        assert.equal((await metered.rest('POST', path, report)).status, 204);
        assert.equal((await metered.rest('POST', path, {
          'report-type': 'commit-report',
          'table-name': 'iceberg.ops_stream.metered',
          'snapshot-id': 2,
          'sequence-number': 1,
          operation: 'append',
          metrics: {
            'total-duration': {
              count: 1, 'time-unit': 'nanoseconds', 'total-duration': 9,
            },
            attempts: { unit: 'count', value: 1 },
          },
        })).status, 204);
        assert.deepEqual(
          received.map(({ identifier, report: entry }) => [
            identifier.name, entry['report-type'],
          ]),
          [['metered', 'scan-report'], ['metered', 'commit-report']],
        );
        assert.equal(
          BigInt(received[0].report.metrics['result-data-files'].value), 1n,
        );
        for (const [body, status] of [
          [{ ...report, metrics: { broken: 1 } }, 400],
          [{ ...report, 'projected-field-ids': 'all' }, 400],
          [{ ...report, 'report-type': 'delete-report' }, 406],
        ]) {
          assert.equal((await metered.rest('POST', path, body)).status,
            status);
        }
        const missing = await metered.rest('POST',
          '/v1/namespaces/ops_stream/tables/nope/metrics', report);
        assert.equal(missing.status, 404);
        assert.equal(received.length, 2);
        metered.assertNoServerErrors();
      },
    );
  },
);
