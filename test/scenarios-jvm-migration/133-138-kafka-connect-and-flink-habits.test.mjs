import assert from 'node:assert/strict';
import test from 'node:test';
import {
  DeterministicTopic,
  FakeKafkaJsConsumer,
  Topic,
  bronzeSchema,
  collect,
  head,
  icebergSink,
  metadataOf,
  money,
  rejectsWithCode,
  runKafkaJsSink,
  sinkErrors,
  snapshotSummaries,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

const checkpointPrefix = 'kafka.lakehouse-ts.v1.';

function decode(value) {
  return typeof value === 'string' ? value : Buffer.from(value).toString();
}

test(
  '133-138 Kafka Connect and Flink habits with lakehouse-kafka',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['streams'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace, { owner: 'streaming' });

    await t.test(
      '133 cut over from the Kafka Connect Iceberg sink without duplicates',
      async () => {
        const id = table('orders_connect');
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'kafka_partition', required: true, type: 'int' },
            { id: 2, name: 'kafka_offset', required: true, type: 'long' },
            { id: 3, name: 'payload', required: false, type: 'string' },
          ],
        }, { formatVersion: 2 });
        const topic = new DeterministicTopic('orders', 'orders-prod-1', 2);
        topic.produce(10);
        const row = (record) => ({
          kafka_partition: record.partition,
          kafka_offset: BigInt(record.offset),
          payload: decode(record.value),
        });
        // Kafka Connect committed offsets 0-2 of both partitions in two
        // commits; its consumer group sits at 3/3.
        for (const [commit, from, to] of [['c-1', 0n, 2n], ['c-2', 2n, 3n]]) {
          const rows = topic.records.filter((record) =>
            record.offset >= from && record.offset < to).map(row);
          await catalog.transaction(id, (transaction) =>
            transaction.append(rows, {
              snapshotSummary: {
                'kafka.connect.commit-id': commit,
                'kafka.connect.vtts': '1700000000000',
              },
            }));
        }
        assert.deepEqual(
          await lake.rows(
            "SELECT summary['kafka.connect.commit-id'] " +
              'FROM orders_connect.snapshots ORDER BY committed_at',
            sql,
          ),
          [['c-1'], ['c-2']],
        );
        assert.deepEqual(await lake.rows(
          'SELECT COUNT(*) FROM orders_connect', sql,
        ), [[6n]]);

        const source = {
          topic: 'orders', groupId: 'connect-iceberg-orders',
          topicIdentity: topic.identity,
        };
        // The new sink refuses to guess where Connect stopped.
        const before = await head(catalog, id);
        await rejectsWithCode(
          icebergSink(catalog, id, source, row).sink
            .processBatch(topic.records),
          'UNINITIALIZED_TABLE',
        );
        assert.equal(await head(catalog, id), before);

        // Start exactly at the Connect consumer group's committed offsets.
        const groupOffsets = [3, 3];
        const consumer = new FakeKafkaJsConsumer(
          topic, topic.records, groupOffsets,
        );
        const run = () => runKafkaJsSink(consumer, icebergSink(
          catalog, id, source, row, { initialization: 'allow-existing' },
        ).sink, {
          maxBatchWaitMs: 0,
          initialOffsets: new Map(groupOffsets.map((offset, partition) =>
            [partition, BigInt(offset)])),
        });
        await run();
        assert.deepEqual(
          consumer.seekCalls.map(({ partition, offset }) =>
            [partition, offset]),
          [[0, '3'], [1, '3']],
        );
        const exact = async () => (await lake.rows(
          'SELECT COUNT(*), COUNT(DISTINCT kafka_partition * 100 + ' +
            'kafka_offset) FROM orders_connect',
          sql,
        ))[0];
        assert.deepEqual(await exact(), [10n, 10n]);
        const last = (await snapshotSummaries(catalog, id)).at(-1).summary;
        const key = Object.keys(last)
          .find((name) => name.startsWith(checkpointPrefix));
        assert.deepEqual(JSON.parse(last[key]).nextOffsets,
          { 0: '5', 1: '5' });
        // A restart resumes from the Iceberg checkpoint, not from Connect.
        consumer.seekCalls.length = 0;
        await run();
        assert.deepEqual(
          consumer.seekCalls.map(({ offset }) => offset), ['5', '5'],
        );
        assert.deepEqual(await exact(), [10n, 10n]);
      },
    );

    await t.test(
      '134 route one mixed topic to typed tables like Connect route-field',
      async () => {
        const bronze = table('events_bronze');
        await catalog.createTable(bronze, bronzeSchema([
          { name: 'event_type', required: true, type: 'string' },
          { name: 'order_id', required: true, type: 'string' },
          { name: 'amount', required: false, type: 'decimal(12,2)' },
        ]), { formatVersion: 2 });
        for (const name of ['orders_routed', 'refunds_routed']) {
          await lake.execute(
            `CREATE TABLE streams.${name} (src_partition INT NOT NULL, ` +
              'src_offset BIGINT NOT NULL, order_id STRING, ' +
              'amount DECIMAL(12,2))',
            sql,
          );
        }
        await lake.execute(
          'CREATE TABLE streams.quarantine (src_partition INT NOT NULL, ' +
            'src_offset BIGINT NOT NULL, event_type STRING)',
          sql,
        );
        const topic = new Topic('commerce', 'commerce-1', 3);
        const types = ['order', 'order', 'refund', 'chargeback'];
        const value = (index) => ({
          type: types[index % types.length],
          order: `o-${Math.floor(index / 2)}`,
          amount: index % 4 === 3 ? null : `${index + 1}.25`,
        });
        const map = withEnvelope((record) => ({
          event_type: record.value.type,
          order_id: record.value.order,
          amount: record.value.amount,
        }));
        const { sink } = icebergSink(catalog, bronze, topic.source(), map);

        const route = async (from, to) => {
          const window = from === undefined
            ? 'events_bronze VERSION AS OF $2'
            : 'TABLE_APPENDS(events_bronze, $1, $2)';
          const parameters = [from ?? 0n, to];
          const merge = (target, columns, filter) =>
            lake.execute(
              `MERGE INTO ${target} t USING (SELECT kafka_partition AS p, ` +
                `kafka_offset AS o, ${columns} FROM ${window} ` +
                `WHERE ${filter}) s ` +
                'ON t.src_partition = s.p AND t.src_offset = s.o ' +
                'WHEN NOT MATCHED THEN INSERT VALUES (s.p, s.o, ' +
                `${columns.split(', ').map((c) => `s.${c}`).join(', ')})`,
              { ...sql, parameters },
            );
          await merge('orders_routed', 'order_id, amount',
            "event_type = 'order'");
          await merge('refunds_routed', 'order_id, amount',
            "event_type = 'refund'");
          await merge('quarantine', 'event_type',
            "event_type NOT IN ('order', 'refund')");
        };
        const counts = async () => (await lake.rows(
          'SELECT (SELECT COUNT(*) FROM orders_routed), ' +
            '(SELECT COUNT(*) FROM refunds_routed), ' +
            '(SELECT COUNT(*) FROM quarantine), ' +
            '(SELECT COUNT(*) FROM events_bronze)',
          sql,
        ))[0];

        await sink.processBatch(topic.burst(12, value));
        const first = await head(catalog, bronze);
        await route(undefined, first);
        assert.deepEqual(await counts(), [6n, 3n, 3n, 12n]);
        // The router crashed after routing and runs the same window again.
        await route(undefined, first);
        assert.deepEqual(await counts(), [6n, 3n, 3n, 12n]);

        // Kafka redelivers the first batch along with eight new records.
        await sink.processBatch([
          ...topic.log, ...topic.burst(8, (index) => value(index + 12)),
        ]);
        const second = await head(catalog, bronze);
        await route(first, second);
        await route(first, second);
        assert.deepEqual(await counts(), [10n, 5n, 5n, 20n]);
        const refundCents = Array.from({ length: 20 }, (_, index) => index)
          .filter((index) => types[index % types.length] === 'refund')
          .reduce((sum, index) => sum + (index + 1) * 100 + 25, 0);
        assert.deepEqual(
          await lake.rows('SELECT SUM(amount) FROM refunds_routed', sql),
          [[money(refundCents)]],
        );
      },
    );

    await t.test(
      '135 devices with dead clocks write before 1970 into hour partitions',
      async () => {
        await lake.execute(
          'CREATE TABLE streams.sensor_bronze (' +
            'topic_identity STRING NOT NULL, ' +
            'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
            'device STRING, event_ts TIMESTAMP_LTZ) ' +
            'PARTITIONED BY (hours(event_ts))',
          sql,
        );
        const id = table('sensor_bronze');
        const topic = new Topic('sensors', 'sensors-1', 1);
        const readings = [
          ['rtc-reset', '1970-01-01T00:00:00Z'],
          ['one-micro-early', '1969-12-31T23:59:59.999999Z'],
          ['ninety-minutes-early', new Date('1969-12-31T22:30:00Z')],
          ['factory-default', '1900-01-01T00:00:00Z'],
          ['healthy', '2026-03-29T01:30:00+02:00'],
        ];
        const map = withEnvelope((record) => ({
          device: record.value[0], event_ts: record.value[1],
        }));
        await icebergSink(catalog, id, topic.source(), map).sink
          .processBatch(readings.map((reading) =>
            topic.produce(0, reading)));
        // Hour ordinals floor toward negative infinity, as in Java.
        assert.deepEqual(
          await lake.rows(
            "SELECT partition, record_count FROM sensor_bronze.partitions",
            sql,
          ).then((rows) => rows.map(([partition]) =>
            JSON.parse(partition).event_ts_hour).sort((a, b) => a - b)),
          [-613_608, -2, -1, 0, 492_983],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT device, CAST(event_ts AS DATE) FROM sensor_bronze ' +
              "WHERE event_ts < TIMESTAMP '1970-01-01T00:00:00Z' " +
              'ORDER BY event_ts',
            sql,
          ),
          [
            ['factory-default', '1900-01-01'],
            ['ninety-minutes-early', '1969-12-31'],
            ['one-micro-early', '1969-12-31'],
          ],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT device FROM sensor_bronze WHERE event_ts >= ' +
              "TIMESTAMP '1969-12-31T23:00:00Z' AND event_ts < " +
              "TIMESTAMP '1970-01-01T01:00:00Z' ORDER BY event_ts",
            sql,
          ),
          [['one-micro-early'], ['rtc-reset']],
        );
        assert.deepEqual(
          await lake.rows(
            "SELECT device FROM sensor_bronze WHERE device = 'healthy' AND " +
              "event_ts = TIMESTAMP '2026-03-28T23:30:00Z'",
            sql,
          ),
          [['healthy']],
        );
        // The client scan agrees with SQL about the micro before epoch.
        const early = (await collect(catalog.scan(id)))
          .find((row) => row.device === 'one-micro-early');
        assert.equal(early.event_ts, -1n);
      },
    );

    await t.test(
      '136 v3 write defaults fill columns a stale producer never sends',
      async () => {
        await lake.execute(
          'CREATE TABLE streams.payments_v3 (topic_identity STRING NOT NULL, ' +
            'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
            "amount DECIMAL(12,2)) TBLPROPERTIES ('format-version'='3')",
          sql,
        );
        const id = table('payments_v3');
        const topic = new Topic('payments-v3', 'payments-v3-1', 1);
        const legacy = withEnvelope((record) => ({ amount: record.value }));
        const sink = icebergSink(catalog, id, topic.source(), legacy).sink;
        await sink.processBatch([topic.produce(0, '10.00')]);

        // The schema registry gained `currency`; old pods still run.
        await lake.execute(
          "ALTER TABLE payments_v3 ADD COLUMN currency STRING DEFAULT 'EUR'",
          sql,
        );
        await sink.processBatch([topic.produce(0, '20.00')]);
        await lake.execute(
          "ALTER TABLE payments_v3 ALTER COLUMN currency SET DEFAULT 'USD'",
          sql,
        );
        await sink.processBatch([topic.produce(0, '30.00')]);
        // New pods send the field; an explicit null is kept as null.
        const current = withEnvelope((record) => ({
          amount: record.value.amount, currency: record.value.currency,
        }));
        await icebergSink(catalog, id, topic.source(), current).sink
          .processBatch([
            topic.produce(0, { amount: '40.00', currency: 'VND' }),
            topic.produce(0, { amount: '50.00', currency: null }),
          ]);
        const expected = [
          [0n, '10.00', 'EUR'],
          [1n, '20.00', 'EUR'],
          [2n, '30.00', 'USD'],
          [3n, '40.00', 'VND'],
          [4n, '50.00', null],
        ];
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_offset, amount, currency FROM payments_v3 ' +
              'ORDER BY kafka_offset',
            sql,
          ),
          expected,
        );
        const field = (await metadataOf(catalog, id)).schemas.at(-1).fields
          .find(({ name }) => name === 'currency');
        assert.equal(field['initial-default'], 'EUR');
        assert.equal(field['write-default'], 'USD');
        const scanned = (await collect(catalog.scan(id)))
          .sort((left, right) => Number(left.kafka_offset - right.kafka_offset))
          .map((row) => row.currency);
        assert.deepEqual(scanned, expected.map((row) => row[2]));
      },
    );

    await t.test(
      '137 Kafka JSON values meet strict Iceberg types at the sink',
      async () => {
        const id = table('strict_bronze');
        await catalog.createTable(id, bronzeSchema([
          { name: 'qty', required: true, type: 'int' },
          { name: 'total', required: true, type: 'long' },
          { name: 'price', required: false, type: 'decimal(10,2)' },
          { name: 'event_ts', required: false, type: 'timestamptz' },
          { name: 'flag', required: false, type: 'boolean' },
        ]), { formatVersion: 2 });
        const topic = new Topic('strict', 'strict-1', 1);
        const map = withEnvelope((record) => record.value);
        const write = async (value) => {
          const record = topic.produce(0, value);
          try {
            await icebergSink(catalog, id, topic.source(), map).sink
              .processBatch([record]);
            return 'ok';
          } catch (error) {
            topic.log.pop();
            topic.next[0] -= 1n;
            return String(sinkErrors(error));
          }
        };
        const rejected = {
          'JSON float into int': [{ qty: 1.5, total: 1n }, /safe integer/u],
          'numeric string into int': [{ qty: '42', total: 1n },
            /safe integer/u],
          'int overflow': [{ qty: 2 ** 31, total: 1n }, /32-bit/u],
          'bigint into int': [{ qty: 7n, total: 1n }, /safe integer/u],
          'unsafe JSON number into long': [
            { qty: 1, total: 2 ** 53 + 2 }, /64-bit/u],
          'JSON number into decimal': [
            { qty: 1, total: 1n, price: 1.5 }, /string/u],
          'decimal scale': [{ qty: 1, total: 1n, price: '1.505' }, /scale/u],
          'decimal precision': [
            { qty: 1, total: 1n, price: '123456789.00' }, /precision/u],
          'zone-less timestamptz': [
            { qty: 1, total: 1n, event_ts: '2026-01-01 00:00:00' },
            /timestamptz/u],
          '"true" string into boolean': [
            { qty: 1, total: 1n, flag: 'true' }, /boolean/u],
          'missing required field': [{ total: 1n }, /Missing required/u],
          'null required field': [{ qty: null, total: 1n },
            /Missing required/u],
          'unknown field': [{ qty: 1, total: 1n, surprise: 'x' },
            /Unknown field/u],
        };
        const before = await head(catalog, id);
        for (const [label, [value, message]] of Object.entries(rejected)) {
          assert.match(await write(value), message, label);
        }
        assert.equal(await head(catalog, id), before);

        assert.equal(await write({
          qty: 1, total: 5, price: '1.50', flag: true,
          event_ts: new Date('2026-01-01T00:00:00Z'),
        }), 'ok');
        assert.equal(await write({
          qty: 2, total: -0, event_ts: '2026-01-01T00:00:00Z',
        }), 'ok');
        // Kafka timestamps are epoch milliseconds; a bare number means
        // microseconds here, so this lands in January 1970.
        const kafkaMillis = Date.parse('2026-01-01T00:00:00Z');
        assert.equal(await write({ qty: 3, total: 1n, event_ts: kafkaMillis }),
          'ok');
        assert.deepEqual(
          await lake.rows(
            'SELECT qty, total, price, event_ts FROM strict_bronze ' +
              'ORDER BY qty',
            sql,
          ),
          [
            [1, 5n, '1.50', '2026-01-01T00:00:00'],
            [2, 0n, null, '2026-01-01T00:00:00'],
            [3, 1n, null, '1970-01-21T10:53:45.6'],
          ],
        );
        // The freshness check every Spark team runs catches it.
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT_IF(event_ts < TIMESTAMP ' +
              "'2000-01-01T00:00:00Z') FROM strict_bronze",
            sql,
          ),
          [[1n]],
        );
      },
    );

    await t.test(
      '138 roll back a bad mapper deploy and re-ingest from Kafka',
      async (t) => {
        const id = table('clicks');
        await catalog.createTable(id, bronzeSchema([
          { name: 'url', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        const topic = new Topic('clicks', 'clicks-1', 2);
        const good = withEnvelope((record) => ({ url: record.value }));
        const buggy = withEnvelope((record) => ({
          url: record.value.toUpperCase(),
        }));
        await icebergSink(catalog, id, topic.source(), good).sink
          .processBatch(topic.burst(4, (index) => `/home/${index}`));
        const healthy = await head(catalog, id);
        await icebergSink(catalog, id, topic.source(), buggy).sink
          .processBatch(topic.burst(4, (index) => `/cart/${index}`));
        const broken = await head(catalog, id);
        assert.deepEqual(
          await lake.rows("SELECT COUNT_IF(url LIKE '/CART%') FROM clicks",
            sql),
          [[4n]],
        );

        await lake.execute(
          `CALL system.rollback_to_snapshot('streams.clicks', ${healthy})`,
          sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT snapshot_id = $1, is_current_ancestor ' +
              'FROM streams.clicks.history ORDER BY made_current_at',
            { ...sql, parameters: [broken] },
          ),
          [[false, true], [true, false], [false, true]],
        );
        // The checkpoint rewound with the data: the fixed deploy replays
        // exactly the four rolled-back records.
        const replay = await icebergSink(catalog, id, topic.source(), good)
          .sink.processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 4);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT url), ' +
              "COUNT_IF(url LIKE '/CART%') FROM clicks",
            sql,
          ),
          [[8n, 8n, 0n]],
        );
        const fixed = await head(catalog, id);

        // An incremental job that saved the broken snapshot as its
        // watermark must stop, in SQL and in the client alike.
        const { status, error } = await lake.sqlFailure(
          'SELECT COUNT(*) FROM TABLE_APPENDS(clicks, $1, $2)',
          { ...sql, parameters: [broken, fixed] },
        );
        assert.equal(status, 400);
        assert.equal(error.code, 'INVALID_OPERATION');
        await assert.rejects(
          collect(catalog.scanAppends(id, {
            fromSnapshotExclusive: broken, toSnapshot: fixed,
          })),
          /not an ancestor/u,
        );
        assert.equal(
          (await collect(catalog.scanAppends(id, {
            fromSnapshotExclusive: healthy, toSnapshot: fixed,
          }))).length,
          4,
        );

        await t.test(
          '138b Spark read options are not silently ignored by scanAppends',
          async () => {
            await assert.rejects(collect(catalog.scanAppends(id, {
              'start-snapshot-id': healthy,
            })), /Unknown scanAppends option: start-snapshot-id/u);
          },
        );
      },
    );
  },
);
