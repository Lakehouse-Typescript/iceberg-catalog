import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  collect,
  icebergSink,
  normalizeSqlRows,
  startLakehouse,
  withEnvelope,
} from './pipeline.mjs';

const everything = "TIMESTAMP '2999-01-01 00:00:00'";
const hour = 3_600_000_000n;
const dayOne = BigInt(Date.UTC(2026, 11, 1)) * 1_000n;

async function head(catalog, id) {
  return (await catalog.loadTableMetadata(id)).metadata['current-snapshot-id'];
}

test(
  '79-84 the TypeScript client and catalog SQL agree on one table history',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['platform'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace, { owner: 'platform-eng' });

    await t.test(
      '79 a stale mapper after a rename fails closed and the fixed one resumes',
      async () => {
        const id = table('device_events');
        await catalog.createTable(id, bronzeSchema([
          { name: 'device_id', required: true, type: 'string' },
          { name: 'temp', required: false, type: 'int' },
        ]), { formatVersion: 2 });
        const topic = new Topic('devices', 'devices-1', 2);
        const v1 = withEnvelope((record) => ({
          device_id: record.value.device, temp: record.value.temp,
        }));
        const temps = [21, -40, 2_147_483_647, -2_147_483_648];
        await icebergSink(catalog, id, topic.source(), v1).sink.processBatch(
          topic.burst(4, (index) => ({
            device: `d${index}`, temp: temps[index],
          })),
        );
        const first = await head(catalog, id);
        await catalog.updateSchema(id, (update) => update
          .updateColumn('temp', 'long')
          .renameColumn('temp', 'temp_c')
          .addColumn('firmware', 'string'));

        // The old deployment is still running and keeps writing `temp`.
        const stale = icebergSink(catalog, id, topic.source(), v1).sink;
        const pending = topic.burst(2, (index) => ({
          device: `d${4 + index}`, temp: 2 ** 40 + index, firmware: '2.1.0',
        }));
        await assert.rejects(stale.processBatch(pending), (error) => {
          const cause = error.statuses.get('iceberg').error;
          assert.equal(cause.icebergCode, 'INVALID_ARGUMENT');
          assert.match(cause.message, /Unknown field temp/u);
          return true;
        });
        assert.equal(await head(catalog, id), first);

        const v2 = withEnvelope((record) => ({
          device_id: record.value.device,
          temp_c: BigInt(record.value.temp),
          firmware: record.value.firmware ?? null,
        }));
        const resumed = await icebergSink(catalog, id, topic.source(), v2).sink
          .processBatch(topic.log);
        assert.equal(resumed.statuses.get('iceberg').insertedRows, 2);
        const current = await lake.query(
          'SELECT device_id, temp_c, firmware FROM device_events ' +
            'ORDER BY device_id',
          sql,
        );
        assert.deepEqual(current.types, ['string', 'long', 'string']);
        assert.deepEqual(current.rows, [
          ['d0', 21n, null], ['d1', -40n, null], ['d2', 2_147_483_647n, null],
          ['d3', -2_147_483_648n, null], ['d4', 2n ** 40n, '2.1.0'],
          ['d5', 2n ** 40n + 1n, '2.1.0'],
        ]);
        // Time travel by snapshot ID reads with that snapshot's schema.
        assert.deepEqual(
          await lake.rows(
            'SELECT device_id, temp FROM device_events VERSION AS OF $1 ' +
              'ORDER BY device_id',
            { ...sql, parameters: [first] },
          ),
          temps.map((temp, index) => [`d${index}`, temp]),
        );
      },
    );

    await t.test(
      '80 partition evolution mid-stream keeps filters exact across specs',
      async () => {
        await lake.execute(
          'CREATE TABLE sensor_readings (topic_identity STRING, ' +
            'kafka_partition INT, kafka_offset BIGINT, sensor_id STRING, ' +
            'reading_ts TIMESTAMP_LTZ, reading DOUBLE) ' +
            'PARTITIONED BY (days(reading_ts)) ' +
            "TBLPROPERTIES ('format-version' = '2')",
          sql,
        );
        const id = table('sensor_readings');
        const topic = new Topic('sensors', 'sensors-1', 3);
        const map = withEnvelope((record) => ({
          sensor_id: record.value.sensor,
          reading_ts: dayOne + record.value.at,
          reading: record.value.reading,
        }));
        const model = [];
        const produce = (count, offsetHours) => topic.burst(count, (index) => {
          const value = {
            sensor: `s-${(index * 7) % 5}`,
            at: BigInt(offsetHours + index * 3) * hour + BigInt(index),
            reading: (index % 9) * 0.5 - 2,
          };
          model.push(value);
          return value;
        });
        await icebergSink(catalog, id, topic.source(), map).sink
          .processBatch(produce(24, 0));
        await lake.execute(
          'ALTER TABLE sensor_readings ADD PARTITION FIELD ' +
            'bucket(4, sensor_id)',
          sql,
        );
        await lake.execute(
          'ALTER TABLE sensor_readings REPLACE PARTITION FIELD ' +
            'days(reading_ts) WITH hours(reading_ts)',
          sql,
        );
        await icebergSink(catalog, id, topic.source(), map).sink
          .processBatch(produce(24, 60));
        await lake.execute(
          'ALTER TABLE sensor_readings DROP PARTITION FIELD ' +
            'bucket(4, sensor_id)',
          sql,
        );
        await icebergSink(catalog, id, topic.source(), map).sink
          .processBatch(produce(12, 132));
        const { metadata } = await catalog.loadTableMetadata(id);
        const specs = await lake.rows(
          'SELECT spec_id, COUNT(*) FROM sensor_readings.data_files ' +
            'GROUP BY spec_id ORDER BY spec_id',
          sql,
        );
        assert.equal(specs.length, 3);
        assert.equal(specs[0][0], 0);
        assert.equal(specs[2][0], metadata['default-spec-id']);
        const from = dayOne + 40n * hour;
        const to = dayOne + 100n * hour;
        const expected = new Map();
        for (const value of model) {
          if (value.at >= from - dayOne && value.at < to - dayOne) {
            const [count, sum] = expected.get(value.sensor) ?? [0n, 0];
            expected.set(value.sensor, [count + 1n, sum + value.reading]);
          }
        }
        assert.deepEqual(
          await lake.rows(
            'SELECT sensor_id, COUNT(*), SUM(reading) FROM sensor_readings ' +
              'WHERE reading_ts >= $1 AND reading_ts < $2 ' +
              'GROUP BY sensor_id ORDER BY sensor_id',
            {
              ...sql,
              parameters: [
                { $type: 'timestamp', value: new Date(Number(from / 1000n))
                  .toISOString(), withTimeZone: true },
                { $type: 'timestamp', value: new Date(Number(to / 1000n))
                  .toISOString(), withTimeZone: true },
              ],
            },
          ),
          [...expected].sort(([left], [right]) => left.localeCompare(right))
            .map(([sensor, [count, sum]]) => [sensor, count, sum]),
        );
        assert.deepEqual(
          await lake.rows(
            "SELECT COUNT(*) FROM sensor_readings WHERE sensor_id = 's-3'", sql,
          ),
          [[BigInt(model.filter(({ sensor }) => sensor === 's-3').length)]],
        );
      },
    );

    await t.test(
      '81 an end-of-day tag outlives restatements and retention until dropped',
      async (t) => {
        const id = table('positions');
        await catalog.createTable(id, bronzeSchema([
          { name: 'book', required: true, type: 'string' },
          { name: 'qty', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('positions', 'positions-1', 2);
        const map = withEnvelope((record) => ({
          book: record.value.book, qty: BigInt(record.value.qty),
        }));
        const { sink } = icebergSink(catalog, id, topic.source(), map);
        await sink.processBatch([
          topic.produce(0, { book: 'rates', qty: 100 }),
          topic.produce(1, { book: 'fx', qty: -50 }),
          topic.produce(0, { book: 'rates', qty: 999_999 }),
        ]);
        const tag = '`eod-2026-12-01`';
        await lake.execute(`ALTER TABLE positions CREATE TAG ${tag}`, sql);
        await sink.processBatch([
          topic.produce(1, { book: 'fx', qty: 20 }),
          topic.produce(0, { book: 'credit', qty: 7 }),
        ]);
        // Restatement: the 999,999 fat-finger trade is busted.
        await lake.execute('DELETE FROM positions WHERE qty = 999999', sql);
        const report = (version) => lake.rows(
          'SELECT book, SUM(qty) FROM positions' +
            (version ? ` VERSION AS OF ${version}` : '') +
            ' GROUP BY book ORDER BY book',
          sql,
        );
        const closed = [['fx', -50n], ['rates', 1_000_099n]];
        assert.deepEqual(await report("'eod-2026-12-01'"), closed);
        assert.deepEqual(
          await report(),
          [['credit', 7n], ['fx', -30n], ['rates', 100n]],
        );
        const expire = () => lake.execute(
          "CALL system.expire_snapshots(table => 'platform.positions', " +
            `retain_last => 1, older_than => ${everything})`,
          sql,
        );
        await expire();
        assert.deepEqual(await report("'eod-2026-12-01'"), closed);
        assert.deepEqual(
          await lake.rows(
            "SELECT type FROM positions.refs WHERE name = 'eod-2026-12-01'",
            sql,
          ),
          [['TAG']],
        );
        // Keep the REST removal as an independent retention check; 81b also
        // exercises dropping tags and branches through SQL DDL.
        await catalog.removeRef(id, 'eod-2026-12-01');
        await expire();
        const gone = await lake.sqlFailure(
          "SELECT COUNT(*) FROM positions VERSION AS OF 'eod-2026-12-01'", sql,
        );
        assert.ok(gone.status >= 400 && gone.status < 500);
        const { metadata } = await catalog.loadTableMetadata(id);
        assert.equal(metadata.snapshots.length, 1);
        assert.deepEqual(
          await report(), [['credit', 7n], ['fx', -30n], ['rates', 100n]],
        );
        await t.test(
          '81b Spark DDL drops tags and branches in SQL',
          async () => {
            await lake.execute(
              'ALTER TABLE positions CREATE TAG `eod-2026-12-02`', sql,
            );
            await lake.execute(
              'ALTER TABLE positions CREATE BRANCH `hotfix`', sql,
            );
            await lake.execute(
              'ALTER TABLE positions DROP TAG `eod-2026-12-02`', sql,
            );
            await lake.execute(
              'ALTER TABLE positions DROP BRANCH `hotfix`', sql,
            );
            await lake.execute(
              'ALTER TABLE positions DROP TAG IF EXISTS `missing-tag`', sql,
            );
            await lake.execute(
              'ALTER TABLE positions DROP BRANCH IF EXISTS `missing-branch`',
              sql,
            );
            assert.deepEqual(
              await lake.rows('SELECT name FROM positions.refs', sql),
              [['main']],
            );
          },
        );
      },
    );

    await t.test(
      '82 client-side and server-side SQL agree on IEEE and Unicode edges',
      async () => {
        const id = table('telemetry');
        await catalog.createTable(id, {
          type: 'struct', 'schema-id': 0,
          fields: [
            { id: 1, name: 'id', required: true, type: 'long' },
            { id: 2, name: 'reading', required: false, type: 'double' },
            { id: 3, name: 'label', required: false, type: 'string' },
            { id: 4, name: 'weight', required: true, type: 'decimal(9,3)' },
          ],
        }, { formatVersion: 2 });
        // Separate appends make separate files, so file pruning on min/max
        // metrics has to cope with NaN, signed zero, and infinities.
        const files = [
          [[1, NaN, 'é'], [2, 1, 'é'], [3, -0, 'Z']],
          [[4, Infinity, 'a'], [5, -Infinity, '😀'], [6, null, '']],
          [[7, 0, null], [8, 2.5, 'ß'], [9, NaN, 'SS']],
          [[10, -5e-324, 'İ'], [11, Number.MAX_VALUE, 'z'], [12, 3, 'ﬃ']],
        ];
        for (const rows of files) {
          await catalog.append(id, rows.map(([key, reading, label]) => ({
            id: BigInt(key), reading, label, weight: `${key}.125`,
          })));
        }
        const client = lake.clientSql(await lake.connect(), namespace);
        const both = async (query) => {
          const server = await lake.rows(query, sql);
          const local = normalizeSqlRows((await client.query(query)).rows);
          assert.deepEqual(local, server, `client and server differ: ${query}`);
          return server;
        };
        assert.deepEqual(
          await both('SELECT id FROM telemetry WHERE reading > 0 ORDER BY id'),
          [[1n], [2n], [4n], [8n], [9n], [11n], [12n]],
        );
        assert.deepEqual(
          await both('SELECT id FROM telemetry WHERE reading = 0 ORDER BY id'),
          [[3n], [7n]],
        );
        assert.deepEqual(
          await both(
            'SELECT id FROM telemetry WHERE reading IS NULL OR ' +
              'ISNAN(reading) ORDER BY id',
          ),
          [[1n], [6n], [9n]],
        );
        const [[minimum, maximum]] = await both(
          'SELECT MIN(reading), MAX(reading) FROM telemetry',
        );
        assert.equal(minimum, -Infinity);
        assert.ok(Number.isNaN(maximum));
        const groups = await both(
          'SELECT reading, COUNT(*) FROM telemetry GROUP BY reading ' +
            'ORDER BY reading',
        );
        assert.equal(groups.length, 10);
        assert.deepEqual(
          groups.filter(([value]) => value === 0).map(([, count]) => count),
          [2n],
        );
        assert.deepEqual(
          groups.filter(([value]) => Number.isNaN(value)).map(([, count]) =>
            count),
          [2n],
        );
        assert.deepEqual(
          await both(
            "SELECT label FROM telemetry WHERE label > 'Z' ORDER BY label",
          ),
          [
            ['a'], ['e\u0301'], ['z'], ['ß'],
            ['é'], ['İ'], ['ﬃ'], ['😀'],
          ],
        );
        assert.deepEqual(
          await both(
            'SELECT COUNT(label), COUNT(DISTINCT label), ' +
              "COUNT_IF(label = 'é'), SUM(weight), AVG(weight) FROM telemetry",
          ),
          [[11n, 11n, 1n, '79.500', '6.6250000']],
        );
      },
    );

    await t.test(
      '83 client row edits and SQL DML produce one consistent changelog',
      async () => {
        const id = table('orders_rl');
        await catalog.createTable(id, {
          type: 'struct', 'schema-id': 0, 'identifier-field-ids': [1],
          fields: [
            { id: 1, name: 'order_id', required: true, type: 'long' },
            { id: 2, name: 'status', required: true, type: 'string' },
            { id: 3, name: 'amount', required: true, type: 'decimal(10,2)' },
          ],
        }, { formatVersion: 2 });
        await catalog.append(id, Array.from({ length: 6 }, (_, index) => ({
          order_id: BigInt(index + 1), status: 'pending',
          amount: `${(index + 1) * 25}.00`,
        })));
        const start = await head(catalog, id);
        await catalog.updateWhere(
          id, { op: 'gte', column: 'order_id', value: 4n },
          { status: 'review' },
        );
        await lake.execute(
          "UPDATE orders_rl SET status = 'shipped' WHERE order_id IN (1, 2)",
          sql,
        );
        await catalog.deleteWhere(
          id, { op: 'eq', column: 'order_id', value: 5n },
        );
        await lake.execute(
          "DELETE FROM orders_rl WHERE status = 'review' AND order_id = 6", sql,
        );
        await lake.execute(
          "MERGE INTO orders_rl t USING (VALUES (3, 'cancelled', 75.00), " +
            "(7, 'pending', 1.99)) s(order_id, status, amount) " +
            'ON t.order_id = s.order_id WHEN MATCHED THEN UPDATE SET ' +
            'status = s.status WHEN NOT MATCHED THEN INSERT ' +
            '(order_id, status, amount) ' +
              'VALUES (s.order_id, s.status, s.amount)',
          sql,
        );
        const end = await head(catalog, id);
        const final = [
          [1n, 'shipped'], [2n, 'shipped'], [3n, 'cancelled'], [4n, 'review'],
          [7n, 'pending'],
        ];
        assert.deepEqual(
          await lake.rows(
            'SELECT order_id, status FROM orders_rl ORDER BY order_id', sql,
          ),
          final,
        );
        const scanned = (await collect(catalog.scan(id)))
          .map(({ order_id: order, status }) => [order, status])
          .sort(([left], [right]) => (left < right ? -1 : 1));
        assert.deepEqual(scanned, final);

        const sqlChanges = (await lake.rows(
          'SELECT _commit_snapshot_id, _change_type, order_id, status ' +
            'FROM TABLE_CHANGES(orders_rl, $1, $2, TRUE)',
          { ...sql, parameters: [start, end] },
        )).map(([snapshot, type, order, status]) =>
          `${snapshot}|${type}|${order}|${status}`).sort();
        const clientChanges = [];
        for await (const entry of catalog.scanChanges(id, {
          fromSnapshotExclusive: start,
          toSnapshot: end,
          computeUpdates: true,
          identifierColumns: ['order_id'],
        })) {
          clientChanges.push(`${entry.snapshotId}|${entry.type}|` +
            `${entry.row.order_id}|${entry.row.status}`);
        }
        assert.deepEqual(clientChanges.sort(), sqlChanges);
        const kinds = sqlChanges.map((change) => change.split('|').slice(1)
          .join('|')).sort();
        assert.deepEqual(kinds, [
          'DELETE|5|review', 'DELETE|6|review', 'INSERT|7|pending',
          'UPDATE_AFTER|1|shipped', 'UPDATE_AFTER|2|shipped',
          'UPDATE_AFTER|3|cancelled', 'UPDATE_AFTER|4|review',
          'UPDATE_AFTER|5|review', 'UPDATE_AFTER|6|review',
          'UPDATE_BEFORE|1|pending', 'UPDATE_BEFORE|2|pending',
          'UPDATE_BEFORE|3|pending', 'UPDATE_BEFORE|4|pending',
          'UPDATE_BEFORE|5|pending', 'UPDATE_BEFORE|6|pending',
        ]);
      },
    );

    await t.test(
      '84 a two-table stock move is atomic and never loses a concurrent update',
      async () => {
        await lake.execute(
          'CREATE TABLE inventory (sku STRING, on_hand BIGINT) ' +
            "TBLPROPERTIES ('format-version' = '2')",
          sql,
        );
        await lake.execute(
          'CREATE TABLE inventory_audit (sku STRING, delta BIGINT, ' +
            "reason STRING) TBLPROPERTIES ('format-version' = '2')",
          sql,
        );
        await lake.execute(
          "INSERT INTO inventory VALUES ('A', 10), ('B', 5)", sql,
        );
        const inventory = table('inventory');
        const audit = table('inventory_audit');
        const location = async (id) =>
          (await catalog.loadTableMetadata(id)).metadataLocation;
        const before = [await location(inventory), await location(audit)];
        const move = (sku, delta, reason, pause) => catalog.transaction(
          [inventory, audit],
          async (transaction) => {
            await transaction.table(audit).append([{ sku, delta, reason }]);
            await pause?.();
            await transaction.table(inventory).updateWhere(
              { op: 'eq', column: 'sku', value: sku },
              (row) => ({ on_hand: row.on_hand + delta }),
            );
            if (reason === 'abort') {
              throw new Error('pick ticket rejected by WMS');
            }
          },
        );
        await assert.rejects(move('A', -4n, 'abort'), /pick ticket rejected/u);
        assert.deepEqual(
          [await location(inventory), await location(audit)], before,
        );

        // A SQL correction lands while the move is between its two writes.
        let outcome;
        try {
          await move('A', -3n, 'pick', () => lake.execute(
            "UPDATE inventory SET on_hand = on_hand - 2 WHERE sku = 'A'", sql,
          ));
          outcome = 'committed';
        } catch {
          outcome = 'rejected';
        }
        assert.equal(outcome, 'rejected');
        const [[onHand]] = await lake.rows(
          "SELECT on_hand FROM inventory WHERE sku = 'A'", sql,
        );
        const audited = await lake.rows(
          'SELECT sku, delta, reason FROM inventory_audit', sql,
        );
        if (outcome === 'committed') {
          assert.equal(onHand, 10n - 2n - 3n, 'lost the concurrent update');
          assert.deepEqual(audited, [['A', -3n, 'pick']]);
        } else {
          assert.equal(onHand, 8n);
          assert.deepEqual(audited, []);
        }
        assert.deepEqual(
          await lake.rows("SELECT on_hand FROM inventory WHERE sku = 'B'", sql),
          [[5n]],
        );
      },
    );

    lake.assertNoServerErrors();
  },
);
