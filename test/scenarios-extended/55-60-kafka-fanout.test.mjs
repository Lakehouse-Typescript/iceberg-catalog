import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';
import {
  DeltaSinkAdapter,
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  SinkFanoutError,
} from '../../../lakehouse-kafka-ts/dist/index.js';
import { createDeltaTable, startLakehouse } from '../scenarios/lakehouse.mjs';

const source = {
  topic: 'orders',
  groupId: 'warehouse-bronze',
  topicIdentity: 'orders-incarnation-7',
};
const trainingSource = {
  topic: 'training-examples',
  groupId: 'training-bronze',
  topicIdentity: 'training-examples-incarnation-4',
};

function record(partition, offset, value, topic = source.topic) {
  return { topic, partition, offset, key: `${partition}:${offset}`, value };
}

function memoryAdapter(name, { advance = true, failCheckpoint = false } = {}) {
  let nextOffsets = new Map();
  const writes = [];
  return {
    name,
    writes,
    async checkpoint(resolved) {
      if (failCheckpoint) {
        throw new Error(`checkpoint unavailable for ${name}`);
      }
      return {
        sink: name,
        topicIdentity: resolved.topicIdentity,
        nextOffsets: new Map(nextOffsets),
        writerEpoch: 0n,
        initialized: true,
      };
    },
    async writeBatch(records, rows, writerEpoch, resolved) {
      writes.push({ records, rows, writerEpoch });
      if (advance) {
        nextOffsets = new Map(nextOffsets);
        for (const item of records) {
          const next = BigInt(item.offset) + 1n;
          if (next > (nextOffsets.get(item.partition) ?? 0n)) {
            nextOffsets.set(item.partition, next);
          }
        }
      }
      return {
        checkpoint: await this.checkpoint(resolved),
        insertedRows: rows.length,
        commitId: `${name}-${writes.length}`,
      };
    },
  };
}

const mapValue = (item) => ({ order_id: BigInt(item.value.orderId) });
const mapExample = (item) => ({ example_id: BigInt(item.value.exampleId) });

test(
  '55-60 Kafka offset safety for market-data and model-training streams',
  async (t) => {
    await t.test(
      '55 duplicate HFT order-event delivery across partitions writes one copy per offset',
      async () => {
        const sinkAdapter = memoryAdapter('iceberg');
        const sink = new KafkaLakehouseSink(source, [{
          adapter: sinkAdapter,
          mapRecord: (item) => mapValue(item),
        }], 3n);
        const input = record(0, 12n, { orderId: '9007199254740995' });
        const second = record(1, 7n, { orderId: '9007199254740996' });
        const result = await sink.processBatch([input, { ...input }, second]);
        assert.equal(sinkAdapter.writes.length, 1);
        assert.equal(sinkAdapter.writes[0].records.length, 2);
        assert.equal(sinkAdapter.writes[0].rows[0].order_id, 9007199254740995n);
        assert.equal(sinkAdapter.writes[0].rows[1].order_id, 9007199254740996n);
        assert.equal(result.safeOffsets.get(0), 13n);
        assert.equal(result.safeOffsets.get(1), 8n);
    });

    await t.test(
      '56 two model examples claiming one Kafka offset are rejected before either sink writes',
      async () => {
        const iceberg = memoryAdapter('iceberg');
        const delta = memoryAdapter('delta');
        const sink = new KafkaLakehouseSink(trainingSource, [
          { adapter: iceberg, mapRecord: (item) => mapExample(item) },
          { adapter: delta, mapRecord: (item) => mapExample(item) },
        ]);
        await assert.rejects(
          sink.processBatch([
            record(1, 8n, { exampleId: '81' }, trainingSource.topic),
            record(1, 8n, { exampleId: '82' }, trainingSource.topic),
          ]),
          /conflicting records at training-examples\/1\/8/u,
        );
        assert.equal(iceberg.writes.length, 0);
        assert.equal(delta.writes.length, 0);
    });

    await t.test(
      '57 a poison training example fails mapping before either lakehouse sink writes',
      async () => {
        const iceberg = memoryAdapter('iceberg');
        const delta = memoryAdapter('delta');
        const exampleMapper = (item) => {
          if (item.value.exampleId === 'poison') {
            throw new Error('invalid training example');
          }
          return mapExample(item);
        };
        const sink = new KafkaLakehouseSink(trainingSource, [
          { adapter: iceberg, mapRecord: exampleMapper },
          { adapter: delta, mapRecord: exampleMapper },
        ]);
        await assert.rejects(sink.processBatch([
          record(0, 1n, { exampleId: '100' }, trainingSource.topic),
          record(1, 4n, { exampleId: 'poison' }, trainingSource.topic),
        ]), (error) => {
          assert.ok(error instanceof SinkFanoutError);
          assert.equal(error.statuses.get('iceberg').confirmed, false);
          assert.equal(error.statuses.get('delta').confirmed, false);
          return true;
        });
        assert.equal(iceberg.writes.length, 0);
        assert.equal(delta.writes.length, 0);
    });

    await t.test(
      '58 one lagging HFT sink pins the safe consumer offset behind the fast sink',
      async () => {
        const fast = memoryAdapter('iceberg');
        const lagging = memoryAdapter('delta', { advance: false });
        const sink = new KafkaLakehouseSink(source, [
          { adapter: fast, mapRecord: (item) => mapValue(item) },
          { adapter: lagging, mapRecord: (item) => mapValue(item) },
        ]);
        await assert.rejects(
          sink.processBatch([record(0, 20n, { orderId: '20' })]),
          (error) => {
            assert.ok(error instanceof SinkFanoutError);
            assert.equal(error.statuses.get('iceberg').confirmed, true);
            assert.equal(error.statuses.get('delta').confirmed, false);
            assert.equal(
              error.statuses.get('delta').lagByPartition.get(0),
              21n,
            );
            return true;
          },
        );
        assert.equal(fast.writes.length, 1);
        assert.equal(lagging.writes.length, 1);
    });

    await t.test(
      '59 unsafe model-stream offsets and wrong-topic records fail before data writes',
      async () => {
        const adapter = memoryAdapter('iceberg');
        const sink = new KafkaLakehouseSink(trainingSource, [{
          adapter,
          mapRecord: (item) => mapExample(item),
        }]);
        await assert.rejects(
        sink.processBatch([
          record(
            0,
            Number.MAX_SAFE_INTEGER + 1,
            { exampleId: '1' },
            trainingSource.topic,
          ),
        ]),
          /safe integer/u,
        );
        await assert.rejects(
          sink.processBatch([record(0, 1n, { exampleId: '1' }, 'wrong-topic')]),
          /another topic/u,
        );
        assert.equal(adapter.writes.length, 0);
    });

    await t.test(
      '60 real dual sinks persist and replay a high-offset market batch exactly once',
      async (t) => {
        const lake = await startLakehouse(t);
        const namespace = ['kafka_brutal'];
        const identifier = { namespace, name: 'orders' };
        const catalog = await lake.connect();
        await catalog.createNamespace(namespace);
        await catalog.createTable(identifier, {
          type: 'struct', 'schema-id': 0,
          fields: [
            { id: 1, name: 'topic_id', required: true, type: 'string' },
            { id: 2, name: 'kafka_partition', required: true, type: 'int' },
            { id: 3, name: 'kafka_offset', required: true, type: 'long' },
            { id: 4, name: 'order_id', required: true, type: 'long' },
            { id: 5, name: 'payload', required: false, type: 'string' },
          ],
        }, { formatVersion: 2 });
        const deltaSchema = {
          type: 'struct',
          fields: [
            { name: 'topic_id', type: 'string', nullable: false, metadata: {} },
            {
              name: 'kafka_partition', type: 'integer', nullable: false,
              metadata: {},
            },
            {
              name: 'kafka_offset', type: 'long', nullable: false,
              metadata: {},
            },
            { name: 'order_id', type: 'long', nullable: false, metadata: {} },
            { name: 'payload', type: 'string', nullable: true, metadata: {} },
          ],
        };
        const deltaTable = await createDeltaTable(
          join(lake.directory, 'kafka-bronze', 'orders'), deltaSchema,
        );
        const high = 2n ** 53n + 17n;
        const records = [
          record(0, high, { orderId: '7001', payload: 'eu' }),
          record(1, high + 4n, { orderId: '7002', payload: 'apac' }),
        ];
        const map = (item, resolved) => ({
          topic_id: resolved.topicIdentity,
          kafka_partition: item.partition,
          kafka_offset: BigInt(item.offset),
          order_id: BigInt(item.value.orderId),
          payload: item.value.payload,
        });
        const fanout = new KafkaLakehouseSink(source, [
          {
            adapter: new IcebergSinkAdapter(catalog, identifier, source),
            mapRecord: map,
          },
          { adapter: new DeltaSinkAdapter(deltaTable, source), mapRecord: map },
        ], 8n);
        const result = await fanout.processBatch(records);
        assert.equal(result.safeOffsets.get(0), high + 1n);
        assert.equal(result.safeOffsets.get(1), high + 5n);
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_partition, kafka_offset, order_id FROM orders ' +
              'ORDER BY kafka_partition',
            { namespace },
          ),
          [[0, high, 7001n], [1, high + 4n, 7002n]],
        );
        const deltaRows = await Array.fromAsync(
          (await deltaTable.latest()).scan(),
        );
        assert.deepEqual(
          deltaRows.map(({
            kafka_partition: partition,
            kafka_offset: offset,
            order_id: orderId,
          }) => [partition, offset, orderId]),
          [[0, high, 7001n], [1, high + 4n, 7002n]],
        );

        const restarted = new KafkaLakehouseSink(source, [
          {
            adapter: new IcebergSinkAdapter(catalog, identifier, source),
            mapRecord: map,
          },
          { adapter: new DeltaSinkAdapter(deltaTable, source), mapRecord: map },
        ], 8n);
        const replay = await restarted.processBatch(records);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        assert.equal(replay.statuses.get('delta').insertedRows, 0);
        assert.equal(replay.safeOffsets.get(0), high + 1n);
        assert.equal(replay.safeOffsets.get(1), high + 5n);
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_partition, kafka_offset, order_id FROM orders ' +
              'ORDER BY kafka_partition',
            { namespace },
          ),
          [[0, high, 7001n], [1, high + 4n, 7002n]],
        );
        assert.deepEqual(
          (await Array.fromAsync((await deltaTable.latest()).scan()))
            .map(({
              kafka_partition: partition,
              kafka_offset: offset,
              order_id: orderId,
            }) => [partition, offset, orderId]),
          [[0, high, 7001n], [1, high + 4n, 7002n]],
        );
    });
});
