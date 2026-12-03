import assert from 'node:assert/strict';
import { copyFile, mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test from 'node:test';
import { describeDataFile } from 'iceberg-typescript/table';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  Topic,
  bronzeSchema,
  exists,
  farFuture,
  head,
  icebergSink,
  metadataOf,
  pointer,
  sinkErrors,
  snapshotSummaries,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

const pause = () => new Promise((resolve) => setTimeout(resolve, 5));

test(
  '205-210 platform operations from a JVM team runbook',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['platform'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);

    await t.test(
      '205 a forgotten audit tag keeps erased PII on disk',
      async () => {
        await lake.execute(
          'CREATE TABLE platform.customers (id INT, email STRING) ' +
            "TBLPROPERTIES ('format-version'='2')",
          sql,
        );
        await lake.execute(
          "INSERT INTO customers VALUES (1, 'keep@x.test'), " +
            "(2, 'erase-me@x.test')",
          sql,
        );
        const [[original]] = await lake.rows(
          'SELECT file_path FROM customers.data_files', sql,
        );
        await lake.execute('ALTER TABLE customers CREATE TAG q3_audit', sql);
        await lake.execute("INSERT INTO customers VALUES (3, 'new@x.test')",
          sql);
        // The erasure runbook: delete, rewrite, expire.
        await lake.execute('DELETE FROM customers WHERE id = 2', sql);
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'platform.customers', " +
            'rewrite_all => TRUE)',
          sql,
        );
        await lake.execute(
          "CALL system.expire_snapshots(table => 'platform.customers', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        const erased = "SELECT COUNT(*) FROM customers WHERE id = 2";
        assert.deepEqual(await lake.rows(erased, sql), [[0n]]);
        // The tag still pins the snapshot, so the PII survives on disk.
        assert.deepEqual(
          await lake.rows(
            "SELECT email FROM customers VERSION AS OF 'q3_audit' " +
              'WHERE id = 2',
            sql,
          ),
          [['erase-me@x.test']],
        );
        assert.equal(await exists(original), true);
        await lake.execute('ALTER TABLE customers DROP TAG q3_audit', sql);
        await lake.execute(
          "CALL system.expire_snapshots(table => 'platform.customers', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        assert.equal(await exists(original), false);
        assert.deepEqual(
          await lake.rows(
            "SELECT COUNT(*) FROM customers.all_data_files", sql,
          ),
          [[1n]],
        );
        assert.deepEqual(await lake.rows(
          'SELECT id FROM customers ORDER BY id', sql,
        ), [[1], [3]]);
      },
    );

    await t.test(
      '206 importing existing Parquet files like Iceberg add_files',
      async () => {
        await lake.execute(
          'CREATE TABLE platform.legacy_export (id BIGINT, name STRING)', sql,
        );
        await lake.execute(
          "INSERT INTO legacy_export VALUES (1, 'a'), (2, 'b'), (3, 'c')",
          sql,
        );
        const [[legacyFile]] = await lake.rows(
          'SELECT file_path FROM legacy_export.data_files', sql,
        );
        await lake.execute(
          'CREATE TABLE platform.imported (id BIGINT, name STRING)', sql,
        );
        const id = table('imported');
        const metadata = await metadataOf(catalog, id);
        // Files outside the table location are refused; copy them in.
        await assert.rejects(
          catalog.appendFiles(id, [await describeDataFile(localFileIO,
            metadata, legacyFile)]),
          /outside its table location/u,
        );
        const landing = join(fileURLToPath(metadata.location), 'data');
        await mkdir(landing, { recursive: true });
        const copied = join(landing, 'hive-part-00000.parquet');
        await copyFile(fileURLToPath(legacyFile), copied);
        const descriptor = await describeDataFile(localFileIO, metadata,
          pathToFileURL(copied).href);
        await catalog.appendFiles(id, [descriptor]);
        assert.deepEqual(
          await lake.rows('SELECT SUM(id), COUNT(*) FROM imported', sql),
          [[6n, 3n]],
        );
        const [summary] = (await snapshotSummaries(catalog, id))
          .map((snapshot) => snapshot.summary);
        assert.equal(summary['added-data-files'], '1');
        assert.equal(summary['added-records'], '3');
        // A file with the wrong column types is refused.
        await lake.execute(
          'CREATE TABLE platform.typed_wrong (id STRING, name STRING)', sql,
        );
        await lake.execute("INSERT INTO typed_wrong VALUES ('x', 'y')", sql);
        const [[wrongFile]] = await lake.rows(
          'SELECT file_path FROM typed_wrong.data_files', sql,
        );
        const wrongCopy = join(landing, 'hive-part-00001.parquet');
        await copyFile(fileURLToPath(wrongFile), wrongCopy);
        await assert.rejects(
          (async () => catalog.appendFiles(id, [await describeDataFile(
            localFileIO, await metadataOf(catalog, id),
            pathToFileURL(wrongCopy).href,
          )]))(),
          /is string/u,
        );
        // Orphan cleanup keeps the imported file; the refused one goes.
        await lake.execute(
          "CALL system.remove_orphan_files(table => 'platform.imported', " +
            'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)',
          sql,
        );
        assert.equal(await exists(copied), true);
        assert.equal(await exists(wrongCopy), false);
        assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM imported',
          sql), [[3n]]);
      },
    );

    await t.test(
      '207 renaming and moving a streamed table',
      async () => {
        await catalog.createNamespace(['archive']);
        const oldId = table('sensor_bronze');
        const renamedId = table('sensor_bronze_v1');
        await catalog.createTable(oldId, bronzeSchema([
          { name: 'reading', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('sensors', 'sensors-1', 2);
        const map = withEnvelope((record) => ({
          reading: BigInt(record.value),
        }));
        await icebergSink(catalog, oldId, topic.source(), map).sink
          .processBatch(topic.burst(6, (index) => index));
        const location = (await metadataOf(catalog, oldId)).location;
        const before = await pointer(catalog, oldId);
        // Spark: ALTER TABLE platform.t RENAME TO archive.t. Files stay
        // under their namespace here, so the move is refused cleanly.
        await assert.rejects(
          catalog.renameTable(oldId, { namespace: ['archive'],
            name: 'sensor_bronze' }),
          /across namespaces is not supported/u,
        );
        assert.equal(await pointer(catalog, oldId), before);

        await catalog.renameTable(oldId, renamedId);
        assert.equal((await metadataOf(catalog, renamedId)).location,
          location);
        // The old deployment keeps running against the old name.
        await assert.rejects(
          icebergSink(catalog, oldId, topic.source(), map).sink
            .processBatch(topic.burst(2, (index) => 100 + index)),
          (error) => sinkErrors(error).length > 0,
        );
        assert.equal(await catalog.tableExists(oldId), false);
        const resumed = await icebergSink(catalog, renamedId, topic.source(),
          map).sink.processBatch(topic.log);
        assert.equal(resumed.statuses.get('iceberg').insertedRows, 2);
        // A new table under the old name gets a fresh folder.
        await lake.execute(
          'CREATE TABLE platform.sensor_bronze (topic_identity STRING, ' +
            'kafka_partition INT, kafka_offset BIGINT, reading BIGINT)',
          sql,
        );
        assert.notEqual((await metadataOf(catalog, oldId)).location,
          location);

        // Moving by copy: CTAS takes the rows but not the checkpoint, so
        // the sink refuses to guess where to resume.
        await lake.execute(
          'CREATE TABLE archive.sensor_bronze AS SELECT * FROM ' +
            'platform.sensor_bronze_v1',
          sql,
        );
        const archived = { namespace: ['archive'], name: 'sensor_bronze' };
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM archive.sensor_bronze', sql),
          [[8n]],
        );
        await assert.rejects(
          icebergSink(catalog, archived, topic.source(), map).sink
            .processBatch(topic.log),
          (error) => {
            assert.deepEqual(sinkErrors(error), ['UNINITIALIZED_TABLE']);
            return true;
          },
        );
        await assert.rejects(
          catalog.updateLocation(renamedId, `${location}-moved`),
          /not supported/u,
        );
      },
    );

    await t.test(
      '208 restoring to a point in time after a bad MERGE',
      async () => {
        const id = table('prices_bronze');
        await catalog.createTable(id, bronzeSchema([
          { name: 'sku', required: true, type: 'string' },
          { name: 'price', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('prices', 'prices-1', 1);
        const map = withEnvelope((record) => ({
          sku: record.value[0], price: BigInt(record.value[1]),
        }));
        const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
        await sink().processBatch([
          topic.produce(0, ['a', 10]), topic.produce(0, ['b', 20]),
        ]);
        const good = (await metadataOf(catalog, id)).snapshots.at(-1);
        await pause();
        // An analyst's MERGE zeroes every price by accident.
        await lake.execute(
          'MERGE INTO prices_bronze t USING (SELECT sku FROM prices_bronze) ' +
            's ON t.sku = s.sku WHEN MATCHED THEN UPDATE SET price = 0',
          sql,
        );
        await pause();
        await sink().processBatch([topic.produce(0, ['c', 30])]);
        const failed = await lake.sqlFailure(
          "CALL system.rollback_to_timestamp('platform.prices_bronze', " +
            "TIMESTAMP '2000-01-01T00:00:00Z')",
          { ...sql, mode: 'execute' },
        );
        assert.equal(failed.status, 400);
        const restoreAt = new Date(Number(good['timestamp-ms']) + 1)
          .toISOString();
        await lake.execute(
          "CALL system.rollback_to_timestamp('platform.prices_bronze', " +
            `TIMESTAMP '${restoreAt}')`,
          sql,
        );
        assert.equal(await head(catalog, id), good['snapshot-id']);
        // The checkpoint rewound with the data; replay restores record c.
        const replay = await sink().processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 1);
        assert.deepEqual(
          await lake.rows('SELECT sku, price FROM prices_bronze ORDER BY sku',
            sql),
          [['a', 10n], ['b', 20n], ['c', 30n]],
        );
      },
    );

    await t.test(
      '209 snapshot summaries as a deploy audit trail',
      async () => {
        const id = table('shipments');
        await lake.execute(
          'CREATE TABLE platform.shipments (id BIGINT, carrier STRING)', sql,
        );
        const deploys = ['etl-2026.12.01', 'etl-2026.12.02', 'etl-2026.12.03'];
        for (const [index, deploy] of deploys.entries()) {
          // Java: table.newAppend().set("deploy-id", deploy)
          await catalog.append(id, [{
            id: BigInt(index), carrier: index === 1 ? 'BROKEN' : 'dhl',
          }], { snapshotSummary: { 'deploy-id': deploy, 'git-sha': `c0ffee${
            index}` } });
        }
        await lake.execute("INSERT INTO shipments VALUES (9, 'manual')", sql);
        assert.deepEqual(
          await lake.rows(
            "SELECT summary['deploy-id'], summary['added-records'] " +
              'FROM shipments.snapshots ORDER BY committed_at',
            sql,
          ),
          [[deploys[0], '1'], [deploys[1], '1'], [deploys[2], '1'],
            [null, '1']],
        );
        // Find which deploy wrote the bad rows: walk the history and
        // read what each snapshot appended.
        const history = await lake.rows(
          "SELECT snapshot_id, parent_id, summary['deploy-id'] " +
            'FROM shipments.snapshots ORDER BY committed_at',
          sql,
        );
        const culprits = [];
        for (const [snapshot, parent, deploy] of history) {
          const [[broken]] = parent === null
            ? await lake.rows(
              "SELECT COUNT_IF(carrier = 'BROKEN') FROM shipments " +
                'VERSION AS OF $1',
              { ...sql, parameters: [snapshot] },
            )
            : await lake.rows(
              "SELECT COUNT_IF(carrier = 'BROKEN') FROM " +
                'TABLE_APPENDS(shipments, $1, $2)',
              { ...sql, parameters: [parent, snapshot] },
            );
          if (broken > 0n) {
            culprits.push(deploy);
          }
        }
        assert.deepEqual(culprits, [deploys[1]]);
        assert.deepEqual(
          await lake.rows(
            "SELECT carrier FROM shipments WHERE carrier = 'BROKEN'", sql,
          ),
          [['BROKEN']],
        );
      },
    );

    await t.test(
      '210 a simulated production week stays exact and bounded',
      async () => {
        const id = table('orders_week_bronze');
        await lake.execute(
          'CREATE TABLE platform.orders_week_bronze (' +
            'topic_identity STRING NOT NULL, kafka_partition INT NOT NULL, ' +
            'kafka_offset BIGINT NOT NULL, store STRING, ' +
            'ordered_at TIMESTAMP_LTZ, cents BIGINT) ' +
            'PARTITIONED BY (days(ordered_at))',
          sql,
        );
        const topic = new Topic('orders-week', 'orders-week-1', 3);
        const map = withEnvelope((record) => ({
          store: record.value.store,
          ordered_at: record.value.at,
          cents: BigInt(record.value.cents),
        }));
        const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
        const model = [];
        const stores = ['lyon', 'porto', 'gent', 'turin'];
        let weekClose;
        for (let day = 1; day <= 7; day += 1) {
          for (let batch = 0; batch < 3; batch += 1) {
            await sink().processBatch(topic.burst(9, (index) => {
              const order = {
                store: stores[(day + batch + index) % stores.length],
                at: `2026-11-0${day}T${String(8 + batch * 3)
                  .padStart(2, '0')}:00:00Z`,
                cents: day * 1000 + batch * 100 + index,
              };
              model.push(order);
              return order;
            }));
          }
          // Nightly compaction, and expiry every other night.
          await lake.execute(
            'CALL system.rewrite_data_files(table => ' +
              "'platform.orders_week_bronze', rewrite_all => TRUE)",
            sql,
          );
          if (day % 2 === 0) {
            await lake.execute(
              'CALL system.expire_snapshots(table => ' +
                "'platform.orders_week_bronze', " +
                `older_than => ${farFuture}, retain_last => 3)`,
              sql,
            );
          }
          if (day === 7) {
            await lake.execute(
              'ALTER TABLE orders_week_bronze CREATE TAG week_close', sql,
            );
            weekClose = await pointer(catalog, id);
          }
        }
        await lake.execute(
          'CALL system.remove_orphan_files(table => ' +
            "'platform.orders_week_bronze', older_than => CURRENT_TIMESTAMP, " +
            'dry_run => FALSE)',
          sql,
        );
        const total = model.reduce((sum, order) => sum + BigInt(order.cents),
          0n);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT kafka_partition * 100000 + ' +
              'kafka_offset), SUM(cents) FROM orders_week_bronze',
            sql,
          ),
          [[BigInt(model.length), BigInt(model.length), total]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*) FROM orders_week_bronze.data_files', sql,
          ),
          [[7n]],
        );
        const metadata = await metadataOf(catalog, id);
        // Three retained after day 6, plus day 7's appends and rewrite.
        assert.ok(metadata.snapshots.length <= 7,
          `kept ${metadata.snapshots.length} snapshots`);
        const perStore = (rows) => Object.fromEntries(stores.map((store) => [
          store, rows.filter((order) => order.store === store)
            .reduce((sum, order) => sum + BigInt(order.cents), 0n),
        ]));
        const fromTag = Object.fromEntries(await lake.rows(
          "SELECT store, SUM(cents) FROM orders_week_bronze VERSION AS OF " +
            "'week_close' GROUP BY store",
          sql,
        ));
        assert.deepEqual(fromTag, perStore(model));
        const replay = await sink().processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        assert.equal(await pointer(catalog, id), weekClose);
        lake.assertNoServerErrors();
      },
    );
  },
);
