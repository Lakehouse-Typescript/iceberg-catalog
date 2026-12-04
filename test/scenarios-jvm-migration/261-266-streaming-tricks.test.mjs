import assert from 'node:assert/strict';
import test from 'node:test';
import {
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  Topic,
  bronzeSchema,
  collect,
  head,
  icebergSink,
  rejectsWithCode,
  snapshotSummaries,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

// Streaming habits from Kafka Connect and Flink shops: dead-letter queues,
// Debezium change events, schema changes under a running connector, table
// swaps, JSON numbers that JavaScript cannot hold, and the small-file
// explosion that a high-cardinality partition column causes.
test(
  '261-266 streaming tricks from Kafka Connect and Flink shops',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['stream'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);

    await t.test(
      '261 poison pills go to an Iceberg dead-letter table and replay once',
      async (t) => {
        const payments = table('payments');
        const dlq = table('payments_dlq');
        await catalog.createTable(payments, bronzeSchema([
          { name: 'amount_cents', required: true, type: 'long' },
          { name: 'currency', required: true, type: 'string' },
        ]));
        await catalog.createTable(dlq, bronzeSchema([
          { name: 'raw', required: false, type: 'string' },
          { name: 'error', required: false, type: 'string' },
        ]));
        const topic = new Topic('payments', 'payments-v1', 1);
        const values = [
          '{"amount_cents":100,"currency":"EUR"}',
          '{"amount_cents":200,"currency":"EUR"}',
          '{"amount_cents":300,"currency":"USD"}',
          '{"amount_cents":400,"currency":"EUR"}',
          // A producer that started sending amounts as strings.
          '{"amount_cents":"500","currency":"EUR"}',
          '{"amount_cents":600,"currency":"EUR"}',
          '{"amount_cents":700,"currency":"EUR"}',
          'not json',
          '{"amount_cents":900,"currency":"USD"}',
          '{"amount_cents":1000,"currency":"EUR"}',
          '{"amount_cents":1100,"currency":"EUR"}',
          '{"amount_cents":1200,"currency":"USD"}',
        ];
        const records = values.map((value) => topic.produce(0, value));
        const parse = (lenient) => withEnvelope((record) => {
          const body = JSON.parse(record.value);
          const amount = lenient && /^\d+$/u.test(body.amount_cents)
            ? Number(body.amount_cents)
            : body.amount_cents;
          if (!Number.isSafeInteger(amount)) {
            throw new Error(`amount_cents is not an integer: ${amount}`);
          }
          return { amount_cents: BigInt(amount), currency: body.currency };
        });
        // Kafka Connect's errors.deadletterqueue, as an Iceberg table.
        const quarantine = async ({ records: batch, failures }) => {
          const reasons = new Map(failures.map(({ record, error }) =>
            [String(record.offset), error.message]));
          await catalog.append(dlq, batch.map((record) => ({
            topic_identity: topic.identity,
            kafka_partition: record.partition,
            kafka_offset: BigInt(record.offset),
            raw: record.value,
            error: reasons.get(String(record.offset)) ?? null,
          })));
          return 'skip';
        };
        const sinkWith = (mapRecord) => new KafkaLakehouseSink(
          topic.source(),
          [{
            adapter: new IcebergSinkAdapter(catalog, payments, topic.source()),
            mapRecord,
          }],
          { writerEpoch: 0n, onPoisonBatch: quarantine },
        );
        const strict = sinkWith(parse(false));
        for (let start = 0; start < records.length; start += 3) {
          await strict.processBatch(records.slice(start, start + 3));
        }
        const offsets = async (name) => (await lake.rows(
          `SELECT kafka_offset FROM ${name} ORDER BY kafka_offset`, sql,
        )).map(([offset]) => Number(offset));
        // A skipped batch skips its good records too; they wait in the DLQ.
        assert.deepEqual(await offsets('payments'), [0, 1, 2, 9, 10, 11]);
        assert.deepEqual(await offsets('payments_dlq'), [3, 4, 5, 6, 7, 8]);
        assert.deepEqual(await lake.rows(
          'SELECT kafka_offset FROM payments_dlq WHERE error IS NOT NULL ' +
            'ORDER BY kafka_offset',
          sql,
        ), [[4n], [7n]]);

        // After the mapper fix, move what now parses out of the DLQ and
        // into the table in one multi-table commit.
        const lenient = parse(true);
        const replay = [];
        for (const row of await collect(catalog.scan(dlq))) {
          try {
            replay.push(lenient({
              partition: row.kafka_partition,
              offset: row.kafka_offset,
              value: row.raw,
            }, { topicIdentity: row.topic_identity }));
          } catch {
            // Still poison: it stays in the DLQ.
          }
        }
        await catalog.transaction([payments, dlq], async (transaction) => {
          await transaction.table(payments).append(replay);
          await transaction.table(dlq).deleteWhere({
            op: 'in',
            column: 'kafka_offset',
            values: replay.map(({ kafka_offset: offset }) => offset),
          });
        });
        assert.deepEqual(await offsets('payments'),
          [0, 1, 2, 3, 4, 5, 6, 8, 9, 10, 11]);
        assert.deepEqual(await offsets('payments_dlq'), [7]);

        // A restart that redelivers the whole topic adds nothing.
        const before = await head(catalog, payments);
        await sinkWith(lenient).processBatch(topic.log);
        assert.equal(await head(catalog, payments), before);
        assert.deepEqual(await lake.rows(
          'SELECT SUM(amount_cents) FROM payments', sql,
        ), [[7000n]]);
        lake.assertNoServerErrors();

        await t.test(
          '261b redelivered records below the checkpoint are not ' +
            'quarantined again',
          async () => {
            assert.deepEqual(await offsets('payments_dlq'), [7]);
          },
        );
      },
    );

    await t.test(
      '262 Debezium change events rebuild the source table in silver',
      async () => {
        const bronze = table('cdc_bronze');
        await catalog.createTable(bronze, bronzeSchema([
          { name: 'op', required: true, type: 'string' },
          { name: 'id', required: true, type: 'long' },
          { name: 'name', required: false, type: 'string' },
          { name: 'lsn', required: true, type: 'long' },
        ]));
        await lake.execute(
          'CREATE TABLE stream.customers (id BIGINT NOT NULL, name STRING, ' +
            'lsn BIGINT NOT NULL)',
          sql,
        );
        const topic = new Topic('cdc.public.customers', 'cdc-v1', 2);
        const change = (op, id, name, lsn) => topic.produce(
          id % 2,
          JSON.stringify({
            op,
            before: op === 'c' ? null : { id },
            after: op === 'd' ? null : { id, name },
            source: { lsn },
          }),
          { key: JSON.stringify({ id }) },
        );
        const { sink } = icebergSink(catalog, bronze, topic.source(),
          withEnvelope((record) => {
            const event = JSON.parse(record.value);
            const row = event.after ?? event.before;
            return {
              op: event.op,
              id: BigInt(row.id),
              name: event.after?.name ?? null,
              lsn: BigInt(event.source.lsn),
            };
          }));
        const merge = (source) => lake.execute(
          'MERGE INTO customers t USING (' +
            'SELECT id, name, op, lsn FROM (' +
            'SELECT id, name, op, lsn, ROW_NUMBER() OVER (PARTITION BY id ' +
            'ORDER BY lsn DESC, kafka_offset DESC) AS rn ' +
            `FROM ${source}) ranked WHERE rn = 1) s ON t.id = s.id ` +
            "WHEN MATCHED AND s.op = 'd' AND s.lsn > t.lsn THEN DELETE " +
            "WHEN MATCHED AND s.op <> 'd' AND s.lsn > t.lsn THEN " +
            'UPDATE SET name = s.name, lsn = s.lsn ' +
            "WHEN NOT MATCHED AND s.op <> 'd' THEN " +
            'INSERT (id, name, lsn) VALUES (s.id, s.name, s.lsn)',
          sql,
        );

        const windowOne = [
          change('c', 1, 'ann', 1), change('c', 2, 'bob', 2),
          change('c', 3, 'cy', 3), change('u', 2, 'bobby', 4),
          change('d', 3, null, 5),
          // The same key comes back.
          change('c', 3, 'cyrus', 6), change('u', 2, 'robert', 7),
        ];
        await sink.processBatch(windowOne);
        const first = await head(catalog, bronze);
        await merge(`cdc_bronze VERSION AS OF ${first}`);

        const windowTwo = [
          // A producer retry redelivers an old update at a new offset.
          change('u', 2, 'bobby', 4),
          // A primary-key change is a delete plus a create.
          change('d', 1, null, 8), change('c', 10, 'ann', 9),
          change('u', 3, 'cy-3', 10),
          // Created, updated, and deleted within one window.
          change('c', 4, 'dee', 11), change('u', 4, 'deedee', 12),
          change('d', 4, null, 13),
          change('c', 5, 'eve', 14),
        ];
        await sink.processBatch(windowTwo);
        const second = await head(catalog, bronze);
        await merge(`TABLE_APPENDS(cdc_bronze, ${first}, ${second})`);

        // The source database, replayed in commit order.
        const source = new Map();
        for (const record of [...windowOne, ...windowTwo]
          .map(({ value }) => JSON.parse(value))
          .sort((left, right) => left.source.lsn - right.source.lsn)) {
          const row = record.after ?? record.before;
          if (record.op === 'd') {
            source.delete(row.id);
          } else {
            source.set(row.id, [BigInt(row.id), row.name,
              BigInt(record.source.lsn)]);
          }
        }
        assert.deepEqual(
          await lake.rows('SELECT id, name, lsn FROM customers ORDER BY id',
            sql),
          [...source.values()].sort(([left], [right]) =>
            Number(left - right)),
        );
        assert.deepEqual(await lake.rows(
          'SELECT COUNT(*) FROM cdc_bronze WHERE lsn = 4', sql,
        ), [[2n]], 'the bronze layer keeps the redelivered event');
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '263 a column renamed under a running sink stops it, then it resumes',
      async () => {
        const orders = table('orders');
        await catalog.createTable(orders, bronzeSchema([
          { name: 'amount', required: false, type: 'int' },
        ]));
        const topic = new Topic('orders', 'orders-v1', 1);
        const amounts = (field) => withEnvelope((record) =>
          ({ [field]: Number(record.value) }));
        await icebergSink(catalog, orders, topic.source(), amounts('amount'))
          .sink.processBatch(topic.burst(3, (index) => String(10 + index)));
        const running = icebergSink(catalog, orders, topic.source(),
          amounts('amount')).sink;

        await lake.execute(
          'ALTER TABLE orders RENAME COLUMN amount TO amount_cents', sql,
        );
        const before = await head(catalog, orders);
        const pending = topic.burst(3, (index) => String(20 + index));
        await assert.rejects(running.processBatch(pending));
        assert.equal(await head(catalog, orders), before,
          'the stale mapper committed');

        // The redeployed mapper picks up exactly where the old one stopped.
        const redeployed = icebergSink(catalog, orders, topic.source(),
          amounts('amount_cents')).sink;
        await redeployed.processBatch(pending);
        // Widening the column is safe for a producer sending small ints.
        await lake.execute(
          'ALTER TABLE orders ALTER COLUMN amount_cents TYPE BIGINT', sql,
        );
        await icebergSink(catalog, orders, topic.source(),
          withEnvelope((record) => ({ amount_cents: BigInt(record.value) })))
          .sink.processBatch(topic.burst(3, (index) => String(30 + index)));
        assert.deepEqual(await lake.rows(
          'SELECT kafka_offset, amount_cents FROM orders ORDER BY kafka_offset',
          sql,
        ), [10, 11, 12, 20, 21, 22, 30, 31, 32].map((amount, offset) =>
          [BigInt(offset), BigInt(amount)]));
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '264 a blue/green swap under a running sink stops it cold',
      async () => {
        const events = table('events');
        const schema = bronzeSchema([
          { name: 'value', required: false, type: 'string' },
        ]);
        await catalog.createTable(events, schema);
        const topic = new Topic('events', 'events-v1', 1);
        const mapRecord = withEnvelope((record) => ({ value: record.value }));
        const { sink } = icebergSink(catalog, events, topic.source(),
          mapRecord);
        await sink.processBatch(topic.burst(3, (index) => `a${index}`));

        // Someone rebuilds the table and swaps it in by rename.
        await catalog.createTable(table('events_next'), schema);
        await catalog.append(table('events_next'), [{
          topic_identity: 'backfill', kafka_partition: 0, kafka_offset: 0n,
          value: 'rebuilt',
        }]);
        await catalog.renameTable(events, table('events_blue'));
        await catalog.renameTable(table('events_next'), events);

        // The sink's checkpoint stayed with blue. Green has rows and no
        // checkpoint, so the sink refuses to guess where to start.
        const pending = topic.burst(2, (index) => `b${index}`);
        await rejectsWithCode(sink.processBatch(pending),
          'UNINITIALIZED_TABLE');
        assert.deepEqual(await lake.rows('SELECT value FROM events', sql),
          [['rebuilt']]);

        // Pointed at blue's new name, the stream resumes exactly.
        await icebergSink(catalog, table('events_blue'), topic.source(),
          mapRecord).sink.processBatch(pending);
        assert.deepEqual(await lake.rows(
          'SELECT kafka_offset FROM events_blue ORDER BY kafka_offset', sql,
        ), [[0n], [1n], [2n], [3n], [4n]]);

        // Green starts a new stream only when told to accept existing rows.
        await icebergSink(catalog, events, topic.source(), mapRecord,
          { initialization: 'allow-existing' })
          .sink.processBatch(topic.burst(2, (index) => `c${index}`));
        assert.deepEqual(await lake.rows(
          'SELECT value FROM events ORDER BY value', sql,
        ), [['c0'], ['c1'], ['rebuilt']]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '265 JSON numbers past 2^53 survive only if nobody parses them as JS',
      async () => {
        const ledger = table('ledger');
        await catalog.createTable(ledger, bronzeSchema([
          { name: 'account_id', required: true, type: 'long' },
          { name: 'amount', required: true, type: 'decimal(38,18)' },
          { name: 'raw', required: true, type: 'string' },
        ]));
        const topic = new Topic('ledger', 'ledger-v1', 1);
        const big = '{"account_id":9007199254740993,' +
          '"amount":12345678901234567890.123456789012345678}';
        const odd = '{"account_id":9007199254740995,"amount":0.1}';
        const max = '{"account_id":9223372036854775807,"amount":0.1}';
        const min = '{"account_id":-9223372036854775808,' +
          '"amount":-0.000000000000000001}';
        // What most first attempts look like: JSON.parse, then BigInt.
        const naive = () => icebergSink(catalog, ledger, topic.source(),
          withEnvelope((record) => {
            const body = JSON.parse(record.value);
            return {
              account_id: BigInt(body.account_id),
              amount: String(body.amount),
              raw: record.value,
            };
          })).sink;
        // Rounded values below 2^63 land silently...
        await naive().processBatch([big, odd].map((value) =>
          topic.produce(0, value)));
        // ...while 2^63 - 1 rounds up past the long range and is refused.
        const overflow = topic.produce(0, max);
        const before = await head(catalog, ledger);
        await assert.rejects(naive().processBatch([overflow]),
          (error) => /64-bit integer/u.test(
            [...error.statuses.values()].map((status) =>
              status.error?.message).join(' '),
          ));
        assert.equal(await head(catalog, ledger), before);

        // Keeping the raw payload lets SQL find the silent damage.
        const drift = () => lake.rows(
          'SELECT kafka_offset FROM ledger WHERE account_id <> ' +
            "CAST(get_json_object(raw, '$.account_id') AS BIGINT) OR " +
            "amount <> CAST(get_json_object(raw, '$.amount') AS " +
            'DECIMAL(38,18)) ORDER BY kafka_offset',
          sql,
        );
        assert.deepEqual(await drift(), [[0n], [1n]]);
        await lake.execute(
          'UPDATE ledger SET ' +
            "account_id = CAST(get_json_object(raw, '$.account_id') AS " +
            'BIGINT), ' +
            "amount = CAST(get_json_object(raw, '$.amount') AS " +
            'DECIMAL(38,18))',
          sql,
        );
        assert.deepEqual(await drift(), []);

        // A reviver that reads the source text keeps every digit.
        const exact = (text) => JSON.parse(text, (key, value, context) => {
          if (key === 'account_id') {
            return BigInt(context.source);
          }
          return key === 'amount' ? context.source : value;
        });
        await icebergSink(catalog, ledger, topic.source(),
          withEnvelope((record) => {
            const body = exact(record.value);
            return {
              account_id: body.account_id, amount: body.amount,
              raw: record.value,
            };
          })).sink.processBatch([overflow, ...[big, odd, min].map((value) =>
          topic.produce(0, value))]);
        assert.deepEqual(await drift(), []);
        assert.deepEqual(await lake.rows(
          'SELECT kafka_offset, account_id, amount FROM ledger ' +
            'WHERE kafka_offset >= 2 ORDER BY kafka_offset',
          sql,
        ), [
          [2n, 9223372036854775807n, '0.100000000000000000'],
          [3n, 9007199254740993n, '12345678901234567890.123456789012345678'],
          [4n, 9007199254740995n, '0.100000000000000000'],
          [5n, -9223372036854775808n, '-0.000000000000000001'],
        ]);
        assert.deepEqual(await lake.rows(
          'SELECT SUM(amount) FROM ledger WHERE kafka_offset >= 2', sql,
        ), [['12345678901234567890.323456789012345677']]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '266 a high-cardinality partition column explodes, then is repaired',
      async () => {
        await lake.execute(
          'CREATE TABLE stream.readings (topic_identity STRING NOT NULL, ' +
            'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
            'device_id INT NOT NULL, reading BIGINT) ' +
            'PARTITIONED BY (device_id)',
          sql,
        );
        const readings = table('readings');
        const topic = new Topic('readings', 'readings-v1', 4);
        const { sink } = icebergSink(catalog, readings, topic.source(),
          withEnvelope((record) => {
            const body = JSON.parse(record.value);
            return { device_id: body.device, reading: BigInt(body.reading) };
          }));
        const expected = new Map();
        const batch = (round) => topic.burst(400, (index) => {
          const device = index % 200;
          const reading = round * 1000 + index;
          expected.set(device, (expected.get(device) ?? 0n) +
            BigInt(reading));
          return JSON.stringify({ device, reading });
        });
        const dataFiles = async () => (await lake.rows(
          'SELECT COUNT(*) FROM readings.files WHERE content = 0', sql,
        ))[0][0];

        for (let round = 0; round < 3; round += 1) {
          await sink.processBatch(batch(round));
          const { summary } = (await snapshotSummaries(catalog, readings))
            .at(-1);
          // One commit per batch, one file per device touched.
          assert.equal(summary['added-data-files'], '200');
          assert.equal(summary['changed-partition-count'], '200');
        }
        assert.equal(await dataFiles(), 600n);

        // The repair a Spark user would make: bucket the column instead.
        await lake.execute(
          'ALTER TABLE readings REPLACE PARTITION FIELD device_id ' +
            'WITH bucket(8, device_id)',
          sql,
        );
        await sink.processBatch(batch(3));
        const { summary } = (await snapshotSummaries(catalog, readings)).at(-1);
        assert.ok(Number(summary['added-data-files']) <= 8,
          `the bucketed batch wrote ${summary['added-data-files']} files`);
        // Compaction writes into the current spec. One pass groups old-spec
        // and new-spec files apart (at most two files per bucket); a second
        // pass merges them.
        const compact = () => lake.execute(
          "CALL system.rewrite_data_files(table => 'stream.readings', " +
            'rewrite_all => TRUE)',
          sql,
        );
        await compact();
        assert.ok(await dataFiles() <= 16n,
          `compaction left ${await dataFiles()} files`);
        await compact();
        assert.equal(await dataFiles(), 8n);
        assert.deepEqual(await lake.rows(
          'SELECT DISTINCT spec_id FROM readings.files', sql,
        ), [[1]]);
        assert.deepEqual(await lake.rows(
          'SELECT device_id, SUM(reading) FROM readings GROUP BY device_id ' +
            'ORDER BY device_id',
          sql,
        ), [...expected].sort(([left], [right]) => left - right));
        assert.deepEqual(await lake.rows(
          'SELECT COUNT(*) FROM readings WHERE device_id = 7', sql,
        ), [[8n]]);
        lake.assertNoServerErrors();
      },
    );
  },
);
