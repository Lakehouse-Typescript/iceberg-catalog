import assert from 'node:assert/strict';
import test from 'node:test';
import { parseIcebergJson } from 'iceberg-typescript';
import {
  Topic,
  bronzeSchema,
  collect,
  icebergSink,
  offsetPairs,
  rejectsWithCode,
  snapshotSummaries,
  startLakehouse,
  withEnvelope,
} from './pipeline.mjs';

const commitIdKey = 'kafka.lakehouse-ts.commit-id';

test(
  '61-66 Kafka topics land in Iceberg through the real checkpointed sink',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['bronze'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace, { owner: 'streaming-platform' });

    await t.test(
      '61 clickstream redelivered after a rebalance lands once per offset',
      async () => {
        const id = table('clicks');
        await catalog.createTable(id, bronzeSchema([
          { name: 'user_id', required: true, type: 'long' },
          { name: 'url', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        const topic = new Topic('clicks', 'clicks-incarnation-1', 2);
        for (let index = 0; index < 5; index += 1) {
          topic.produce(0, { user: 10 + index, url: `/p/${index}` });
        }
        for (let index = 0; index < 4; index += 1) {
          topic.produce(1, { user: 20 + index, url: `/q/${index}` });
        }
        topic.produce(0, { user: 15, url: '/p/5' });
        topic.produce(0, { user: 16, url: '/p/6' });
        topic.produce(0, { user: 17, url: '/p/7' });
        const map = withEnvelope((record) => ({
          user_id: BigInt(record.value.user),
          url: record.value.url,
        }));
        const at = (partition, offset) => topic.log.find((record) =>
          record.partition === partition && record.offset === offset);
        const firstBatch = [
          ...[0n, 1n, 2n, 3n, 4n].map((offset) => at(0, offset)),
          ...[0n, 1n, 2n].map((offset) => at(1, offset)),
        ];
        // The consumer restarts from an older group offset, so the second
        // fetch overlaps the first and also repeats records inside itself.
        const secondBatch = [
          ...[3n, 4n, 5n, 6n, 7n].map((offset) => at(0, offset)),
          at(1, 1n), at(1, 2n), at(1, 3n), at(1, 3n), { ...at(0, 6n) },
        ];
        const { sink } = icebergSink(catalog, id, topic.source(), map);
        const first = await sink.processBatch(firstBatch);
        assert.equal(first.statuses.get('iceberg').insertedRows, 8);
        const second = await sink.processBatch(secondBatch);
        assert.equal(second.statuses.get('iceberg').insertedRows, 4);
        assert.deepEqual(offsetPairs(second.safeOffsets), [[0, 8n], [1, 4n]]);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset), ' +
              'SUM(user_id) FROM clicks',
            sql,
          ),
          [[12n, 12n, BigInt(10 + 11 + 12 + 13 + 14 + 15 + 16 + 17 +
            20 + 21 + 22 + 23)]],
        );
        assert.deepEqual(
          await lake.rows(
            `SELECT summary['${commitIdKey}'] FROM clicks.snapshots ` +
              'ORDER BY committed_at',
            sql,
          ),
          [
            ['clicks|clicks-incarnation-1|0:0-4,1:0-2'],
            ['clicks|clicks-incarnation-1|0:5-7,1:3-3'],
          ],
        );
      },
    );

    await t.test(
      '62 compacted topic offsets up to the int64 edge checkpoint exactly',
      async () => {
        const id = table('account_state');
        await catalog.createTable(id, bronzeSchema([
          { name: 'account', required: true, type: 'string' },
          { name: 'balance_cents', required: false, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('account-state', 'compacted-1', 1);
        const unsafe = 2n ** 53n + 1n;
        const edge = 2n ** 63n - 2n;
        const offsets = [0n, 5n, 1_000n, unsafe, edge];
        const records = offsets.map((offset, index) => topic.produce(
          0, {
            account: `acct-${index}`, cents: index === 4 ? null : index * 100,
          },
          { offset },
        ));
        const map = withEnvelope((record) => ({
          account: record.value.account,
          balance_cents: record.value.cents === null
            ? null
            : BigInt(record.value.cents),
        }));
        const { adapter, sink } = icebergSink(catalog, id, topic.source(), map);
        // Deliver newest first: a compacted fetch is not ordered for us.
        const result = await sink.processBatch([...records].reverse());
        assert.deepEqual(offsetPairs(result.safeOffsets), [[0, edge + 1n]]);
        const checkpoint = await adapter.checkpoint();
        assert.equal(checkpoint.nextOffsets.get(0), 2n ** 63n - 1n);
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_offset, account, balance_cents FROM account_state ' +
              'ORDER BY kafka_offset',
            sql,
          ),
          offsets.map((offset, index) => [
            offset, `acct-${index}`, index === 4 ? null : BigInt(index * 100),
          ]),
        );
        const before = await snapshotSummaries(catalog, id);
        // Offset 999 was compacted away before the first fetch, then shows up
        // from a lagging replica. It is behind the checkpoint and is ignored.
        const straggler = {
          ...records[0], offset: 999n, key: 'k-0-999',
          value: { account: 'ghost', cents: 1 },
        };
        const replay = await sink.processBatch([straggler]);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        assert.equal(
          (await snapshotSummaries(catalog, id)).length, before.length,
        );
        assert.deepEqual(
          await lake.rows(
            "SELECT COUNT(*) FROM account_state WHERE account = 'ghost'", sql,
          ),
          [[0n]],
        );
      },
    );

    await t.test(
      '63 EU and US order topics share one table with independent checkpoints',
      async () => {
        const id = table('orders_global');
        await catalog.createTable(id, bronzeSchema([
          { name: 'region', required: true, type: 'string' },
          { name: 'order_id', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const eu = new Topic('orders-eu', 'orders-eu-1', 2);
        const us = new Topic('orders-us', 'orders-us-1', 3);
        const mapFor = (region) => withEnvelope((record) => ({
          region, order_id: BigInt(record.value),
        }));
        const euSink = icebergSink(catalog, id, eu.source('global-orders'),
          mapFor('eu')).sink;
        await euSink.processBatch(eu.burst(4, (index) => 1_000 + index));

        // Pointing a second source at a populated table without saying so is
        // an operator mistake: the sink cannot know where that source starts.
        const careless = icebergSink(catalog, id, us.source('global-orders'),
          mapFor('us')).sink;
        await rejectsWithCode(
          careless.processBatch(us.burst(3, (index) => 2_000 + index)),
          'UNINITIALIZED_TABLE',
        );
        assert.deepEqual(
          await lake.rows(
            "SELECT COUNT(*) FROM orders_global WHERE region = 'us'", sql,
          ),
          [[0n]],
        );

        const usSink = icebergSink(catalog, id, us.source('global-orders'),
          mapFor('us'), { initialization: 'allow-existing' }).sink;
        await usSink.processBatch(us.log);
        await euSink.processBatch(eu.burst(3, (index) => 1_100 + index));
        await usSink.processBatch(us.burst(5, (index) => 2_100 + index));
        await euSink.processBatch(eu.burst(1, () => 1_200));

        // Full replays of both logs: each source walks past the other's
        // snapshots to find its own checkpoint, so nothing is re-ingested.
        const euReplay = await euSink.processBatch(eu.log);
        const usReplay = await usSink.processBatch(us.log);
        assert.equal(euReplay.statuses.get('iceberg').insertedRows, 0);
        assert.equal(usReplay.statuses.get('iceberg').insertedRows, 0);
        assert.deepEqual(offsetPairs(euReplay.safeOffsets), [[0, 5n], [1, 3n]]);
        assert.deepEqual(
          offsetPairs(usReplay.safeOffsets),
          [[0, 3n], [1, 3n], [2, 2n]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT region, topic_identity, COUNT(*), ' +
              'COUNT(DISTINCT kafka_partition, kafka_offset), MIN(order_id), ' +
              'MAX(order_id) FROM orders_global GROUP BY region, ' +
              'topic_identity ' +
              'ORDER BY region',
            sql,
          ),
          [
            ['eu', 'orders-eu-1', 8n, 8n, 1_000n, 1_200n],
            ['us', 'orders-us-1', 8n, 8n, 2_000n, 2_104n],
          ],
        );
      },
    );

    await t.test(
      '64 a zombie consumer from an old generation is fenced by writer epoch',
      async () => {
        const id = table('fills');
        await catalog.createTable(id, bronzeSchema([
          { name: 'fill_id', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('fills', 'fills-1', 1);
        const map = withEnvelope((record) => ({
          fill_id: BigInt(record.value),
        }));
        const leader = icebergSink(catalog, id, topic.source(), map,
          { writerEpoch: 7n }).sink;
        await leader.processBatch(topic.burst(3, (index) => 70 + index));
        const head = (await catalog.loadTableMetadata(id))
          .metadata['current-snapshot-id'];

        // The old pod never noticed the rebalance and keeps writing new
        // records with generation 6.
        const zombie = icebergSink(catalog, id, topic.source(), map,
          { writerEpoch: 6n }).sink;
        await rejectsWithCode(
          zombie.processBatch(topic.burst(2, (index) => 60 + index)),
          'WRITER_FENCED',
        );
        assert.equal(
          (await catalog.loadTableMetadata(id)).metadata['current-snapshot-id'],
          head,
        );
        const successor = icebergSink(catalog, id, topic.source(), map,
          { writerEpoch: 8n }).sink;
        const resumed = await successor.processBatch(topic.log);
        assert.equal(resumed.statuses.get('iceberg').insertedRows, 2);
        await rejectsWithCode(
          leader.processBatch(topic.burst(1, () => 99)),
          'WRITER_FENCED',
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_offset, fill_id FROM fills ORDER BY kafka_offset',
            sql,
          ),
          [[0n, 70n], [1n, 71n], [2n, 72n], [3n, 60n], [4n, 61n]],
        );
        assert.deepEqual(
          await lake.rows(
            "SELECT summary['kafka.lakehouse-ts.writer-epoch'] FROM " +
              'fills.snapshots ORDER BY committed_at',
            sql,
          ),
          [['7'], ['8']],
        );
      },
    );

    await t.test(
      '65 a recreated payments topic needs approval and stale ' +
        'incarnations stay out',
      async () => {
        const id = table('payments');
        await catalog.createTable(id, bronzeSchema([
          { name: 'payment_id', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        const topic = new Topic('payments', 'payments-2026-11', 2);
        const map = withEnvelope((record) => ({ payment_id: record.value }));
        const firstIncarnation = topic.source('payments-bronze');
        await icebergSink(catalog, id, firstIncarnation, map).sink
          .processBatch(topic.burst(6, (index) => `old-${index}`));
        const oldLog = [...topic.log];

        topic.recreate('payments-2026-12');
        const fresh = topic.burst(4, (index) => `new-${index}`);
        const unapproved = icebergSink(
          catalog, id, topic.source('payments-bronze'), map,
        ).sink;
        await rejectsWithCode(
          unapproved.processBatch(fresh), 'TOPIC_RECREATED',
        );

        const approvals = [];
        const approved = icebergSink(
          catalog, id, topic.source('payments-bronze'), map, {
            acceptTopicReset: (previous, current) => {
              approvals.push([previous, current]);
              return previous === 'payments-2026-11' &&
                current === 'payments-2026-12';
            },
          }).sink;
        const result = await approved.processBatch(fresh);
        assert.equal(result.statuses.get('iceberg').insertedRows, 4);
        assert.deepEqual(offsetPairs(result.safeOffsets), [[0, 2n], [1, 2n]]);
        assert.deepEqual(
          approvals[0], ['payments-2026-11', 'payments-2026-12'],
        );

        // A consumer still bound to the deleted topic replays its old log.
        const stale = icebergSink(catalog, id, firstIncarnation, map).sink;
        await rejectsWithCode(stale.processBatch(oldLog), 'TOPIC_RECREATED');
        assert.deepEqual(
          await lake.rows(
            'SELECT topic_identity, COUNT(*), MIN(payment_id), ' +
              'MAX(payment_id) ' +
              'FROM payments GROUP BY topic_identity ORDER BY topic_identity',
            sql,
          ),
          [
            ['payments-2026-11', 6n, 'old-0', 'old-5'],
            ['payments-2026-12', 4n, 'new-0', 'new-3'],
          ],
        );
      },
    );

    await t.test(
      '66 raw JSON bytes with unsafe integers, tombstones, and headers ' +
        'map exactly',
      async () => {
        const id = table('ledger_events');
        await catalog.createTable(id, bronzeSchema([
          { name: 'event_id', required: true, type: 'long' },
          { name: 'amount', required: false, type: 'decimal(38,9)' },
          { name: 'tombstone', required: true, type: 'boolean' },
          {
            name: 'merchant', required: false,
            type: {
              type: 'struct',
              fields: [
                { id: 101, name: 'name', required: false, type: 'string' },
                {
                  id: 102, name: 'tags', required: false,
                  type: {
                    type: 'map', 'key-id': 103, key: 'string',
                    'value-id': 104, 'value-required': false, value: 'string',
                  },
                },
              ],
            },
          },
          { name: 'trace_id', required: false, type: 'binary' },
        ]), { formatVersion: 2 });
        const topic = new Topic('ledger', 'ledger-1', 2);
        const json = (text) => Buffer.from(text, 'utf8');
        const trace = Uint8Array.of(0, 255, 16, 0, 127);
        const records = [
          topic.produce(0, json(
            '{"id":9007199254740993,"amount":' +
              '"12345678901234567890123456789.123456789",' +
              '"merchant":{"name":"Café ☕ Zürich",' +
              '"tags":{"__proto__":"x","🏷":"ok"}}}',
          ), { headers: { 'trace-id': Buffer.from(trace) } }),
          topic.produce(1, json(
            '{"id":9223372036854775807,"amount":"-0.000000001",' +
              '"merchant":null}',
          )),
          // Tombstone: compacted-topic delete marker with a null value.
          topic.produce(0, null, { key: '9007199254740993' }),
          topic.produce(1, json(
            '{"id":2,"amount":null,"merchant":{"name":null,"tags":{}}}',
          )),
        ];
        const map = withEnvelope((record) => {
          if (record.value === null) {
            return {
              event_id: BigInt(record.key), amount: null, tombstone: true,
              merchant: null, trace_id: null,
            };
          }
          // JSON.parse would silently round 9007199254740993 to ...992.
          const value = parseIcebergJson(
            Buffer.from(record.value).toString('utf8'),
          );
          const header = record.headers?.['trace-id'];
          return {
            event_id: BigInt(value.id),
            amount: value.amount,
            tombstone: false,
            merchant: value.merchant === null ? null : {
              name: value.merchant.name,
              tags: new Map(Object.entries(value.merchant.tags)),
            },
            trace_id: header === undefined ? null : new Uint8Array(header),
          };
        });
        assert.notEqual(
          BigInt(JSON.parse('{"id":9007199254740993}').id), 9007199254740993n,
        );
        await icebergSink(catalog, id, topic.source(), map).sink
          .processBatch(records);
        assert.deepEqual(
          await lake.rows(
            'SELECT kafka_partition, kafka_offset, event_id, amount, ' +
              'tombstone, ' +
              'merchant.name, CARDINALITY(merchant.tags) FROM ledger_events ' +
              'ORDER BY kafka_partition, kafka_offset',
            sql,
          ),
          [
            [
              0, 0n, 9007199254740993n,
              '12345678901234567890123456789.123456789',
              false, 'Café ☕ Zürich', 2],
            [0, 1n, 9007199254740993n, null, true, null, null],
            [1, 0n, 9223372036854775807n, '-0.000000001', false, null, null],
            [1, 1n, 2n, null, false, null, 0],
          ],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT SUM(amount), COUNT_IF(tombstone), ' +
              "COUNT(merchant.tags['__proto__']) FROM ledger_events",
            sql,
          ),
          [['12345678901234567890123456789.123456788', 1n, 1n]],
        );
        const scanned = await collect(catalog.scan(id));
        const traced = scanned.find((row) => row.trace_id !== null);
        assert.deepEqual(traced.trace_id, trace);
        assert.deepEqual(
          [...traced.merchant.tags.keys()].sort(), ['__proto__', '🏷'],
        );
      },
    );

    lake.assertNoServerErrors();
  },
);
