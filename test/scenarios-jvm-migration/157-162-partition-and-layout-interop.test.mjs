import assert from 'node:assert/strict';
import { copyFile, readFile, utimes, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test from 'node:test';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import {
  collect,
  exists,
  metadataOf,
  pointer,
  specFields,
  startLakehouse,
} from './migration.mjs';

// Iceberg spec, Appendix B: 32-bit Murmur3 hashes every engine must share
// so that Spark, Trino, and this stack prune the same bucket files.
const specHashes = {
  i: 2017239379,
  l: 2017239379,
  d: -500754589,
  dt: -653330422,
  t: -662762989,
  ts: -2047944441,
  tz: -2047944441,
  s: 1210000089,
  u: 1488055340,
  f: -188683207,
  b: -188683207,
};
const buckets = 1_000_000;

async function partitionValues(lake, sql, name) {
  return (await lake.rows(`SELECT partition FROM ${name}.partitions`, sql))
    .map(([partition]) => JSON.parse(partition));
}

test(
  '157-162 partition transforms and file layout match Iceberg Java',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['layout'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);

    await t.test(
      '157 bucket hashes match the spec vectors for every source type',
      async () => {
        const id = table('bucketed');
        const types = {
          i: 'int', l: 'long', d: 'decimal(4,2)', dt: 'date', t: 'time',
          ts: 'timestamp', tz: 'timestamptz', s: 'string', u: 'uuid',
          f: 'fixed[4]', b: 'binary',
        };
        const names = Object.keys(types);
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: names.map((name, index) => ({
            id: index + 1, name, required: false, type: types[name],
          })),
        }, {
          formatVersion: 2,
          partitionSpec: {
            'spec-id': 0,
            fields: names.map((name, index) => ({
              'source-id': index + 1,
              'field-id': 1000 + index,
              name: `${name}_bucket`,
              transform: `bucket[${buckets}]`,
            })),
          },
        });
        const bytes = new Uint8Array([0, 1, 2, 3]);
        await catalog.append(id, [{
          i: 34, l: 34n, d: '14.20', dt: '2017-11-16', t: 81_068_000_000n,
          ts: '2017-11-16T22:31:08', tz: '2017-11-16T14:31:08-08:00',
          s: 'iceberg', u: 'f79c3e09-677c-4bbd-a479-3f349cb785e7',
          f: bytes, b: bytes,
        }]);
        const [partition] = await partitionValues(lake, sql, 'bucketed');
        for (const name of names) {
          assert.equal(partition[`${name}_bucket`],
            (specHashes[name] & 0x7fffffff) % buckets, name);
        }
        // Equality predicates prune to that bucket and still find the row.
        assert.deepEqual(
          await lake.rows(
            "SELECT i FROM bucketed WHERE s = 'iceberg' AND l = 34 AND " +
              "u = 'f79c3e09-677c-4bbd-a479-3f349cb785e7' AND " +
              "dt = DATE '2017-11-16'",
            sql,
          ),
          [[34]],
        );
      },
    );

    await t.test(
      '158 truncate widths: spec vectors, and Spark tables with width 10',
      async (t) => {
        await lake.execute(
          'CREATE TABLE layout.amounts (d DECIMAL(9,2)) ' +
            'PARTITIONED BY (truncate(50, d))',
          sql,
        );
        await lake.execute(
          'INSERT INTO amounts VALUES (10.65), (-0.05), (0.49)', sql,
        );
        assert.deepEqual(
          (await partitionValues(lake, sql, 'amounts'))
            .map((value) => value.d_trunc).sort(),
          ['-0.50', '0.00', '10.50'],
        );
        await lake.execute(
          'CREATE TABLE layout.words (s STRING) ' +
            'PARTITIONED BY (truncate(3, s))',
          sql,
        );
        // Java names the fields `<column>_trunc`. Widths count code
        // points, as Java does: not bytes or graphemes.
        await lake.execute(
          "INSERT INTO words VALUES ('iceberg'), ('😀😁xyz'), " +
            "('étude'), ('ab')",
          sql,
        );
        assert.deepEqual(
          (await partitionValues(lake, sql, 'words'))
            .map((value) => value.s_trunc).sort(),
          ['ab', 'ét', 'ice', '😀😁x'],
        );
        assert.deepEqual(
          await lake.rows("SELECT s FROM words WHERE s = '😀😁xyz'", sql),
          [['😀😁xyz']],
        );

        // A table Spark created with `truncate(10, customer_id)`.
        await lake.execute(
          'CREATE TABLE layout.customers (customer_id BIGINT, name STRING)',
          sql,
        );
        await lake.execute(
          "INSERT INTO customers VALUES (11, 'ana'), (-3, 'bo')", sql,
        );
        const created = await catalog.loadTableMetadata(table('customers'));
        const metadata = parseIcebergJson(await readFile(
          fileURLToPath(created.metadataLocation), 'utf8',
        ));
        metadata['partition-specs'].push({
          'spec-id': 1,
          fields: [{ 'source-id': 1, 'field-id': 1000,
            name: 'customer_id_trunc', transform: 'truncate[10]' }],
        });
        metadata['default-spec-id'] = 1;
        metadata['last-partition-id'] = 1000;
        const sparkFile = join(dirname(fileURLToPath(created.metadataLocation)),
          '00042-spark-truncate.metadata.json');
        await writeFile(sparkFile, stringifyIcebergJson(metadata));
        await catalog.unregisterTable(table('customers'));
        await catalog.registerTable(table('customers'),
          pathToFileURL(sparkFile).href);
        assert.deepEqual(
          await lake.rows('SELECT * FROM customers ORDER BY customer_id', sql),
          [[-3n, 'bo'], [11n, 'ana']],
        );
        // The workaround: evolve to a power-of-two width; old files stay
        // readable under the old spec.
        await lake.execute(
          'ALTER TABLE customers REPLACE PARTITION FIELD customer_id_trunc ' +
            'WITH truncate(16, customer_id)',
          sql,
        );
        await lake.execute("INSERT INTO customers VALUES (25, 'cy')", sql);
        assert.deepEqual(
          await lake.rows(
            'SELECT spec_id, COUNT(*) FROM customers.data_files ' +
              'GROUP BY spec_id ORDER BY spec_id',
            sql,
          ),
          [[0, 1n], [2, 1n]],
        );
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM customers', sql), [[3n]],
        );

        await t.test(
          '158b tables partitioned by truncate(10, <long>) accept writes',
          {
            todo: 'iceberg-typescript refuses every write to a v1-v3 table ' +
              'whose integer truncate width is not a power of two ' +
              '("for Java compatibility"), so Spark-created truncate(10, id) ' +
              'tables are read-only to SQL, the client, and the Kafka sink',
          },
          async () => {
            await lake.execute(
              'CREATE TABLE layout.spark_ddl (n BIGINT, name STRING) ' +
                'PARTITIONED BY (truncate(10, n))',
              sql,
            );
            const ddl = table('spark_ddl');
            await lake.execute(
              "INSERT INTO spark_ddl VALUES (25, 'cy'), (-3, 'bo')", sql,
            );
            await catalog.append(ddl, [{ n: 7n, name: 'dee' }]);
            await lake.execute('DELETE FROM spark_ddl WHERE n = 25', sql);
            assert.deepEqual(
              await lake.rows('SELECT n FROM spark_ddl ORDER BY n', sql),
              [[-3n], [7n]],
            );
            assert.deepEqual(
              (await partitionValues(lake, sql, 'spark_ddl'))
                .map((value) => value.n_trunc).sort(),
              ['-10', '0'],
            );
          },
        );
      },
    );

    await t.test(
      '159 temporal ordinals across 1970, leap days, and year 1 to 9999',
      async () => {
        await lake.execute(
          'CREATE TABLE layout.monthly (ts TIMESTAMP_LTZ, label STRING) ' +
            'PARTITIONED BY (months(ts))',
          sql,
        );
        await lake.execute(
          "INSERT INTO monthly VALUES (TIMESTAMP '1969-12-31T23:59:59Z', " +
            "'before'), (TIMESTAMP '1970-01-01T00:00:00Z', 'epoch'), " +
            "(TIMESTAMP '2024-02-29T12:00:00Z', 'leap')",
          sql,
        );
        assert.deepEqual(
          (await partitionValues(lake, sql, 'monthly'))
            .map((value) => value.ts_month).sort((a, b) => a - b),
          [-1, 0, (2024 - 1970) * 12 + 1],
        );
        await lake.execute(
          'CREATE TABLE layout.yearly (d DATE) PARTITIONED BY (years(d))',
          sql,
        );
        await lake.execute(
          "INSERT INTO yearly VALUES (DATE '1969-01-01'), " +
            "(DATE '0001-01-01'), (DATE '9999-12-31')",
          sql,
        );
        assert.deepEqual(
          (await partitionValues(lake, sql, 'yearly'))
            .map((value) => value.d_year).sort((a, b) => a - b),
          [1 - 1970, -1, 9999 - 1970],
        );
        await lake.execute(
          'CREATE TABLE layout.daily (d DATE) PARTITIONED BY (days(d))', sql,
        );
        await lake.execute(
          "INSERT INTO daily VALUES (DATE '2024-02-29'), " +
            "(DATE '1969-12-31')",
          sql,
        );
        // Day ordinals follow the spec's int result type; Spark displays
        // the same values as dates.
        assert.deepEqual(
          (await partitionValues(lake, sql, 'daily'))
            .map((value) => value.d_day).sort((a, b) => a - b),
          [-1, Date.UTC(2024, 1, 29) / 86_400_000],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT label FROM monthly WHERE ' +
              "ts < TIMESTAMP '1970-01-01T00:00:00Z' OR " +
              "ts >= TIMESTAMP '2024-02-01T00:00:00Z' ORDER BY ts",
            sql,
          ),
          [['before'], ['leap']],
        );
      },
    );

    await t.test(
      '160 a Hive-era v1 table drops a partition field and upgrades to v3',
      async () => {
        const id = table('legacy_orders');
        await lake.execute(
          'CREATE TABLE layout.legacy_orders (id INT, region STRING) ' +
            "PARTITIONED BY (region) TBLPROPERTIES ('format-version'='1')",
          sql,
        );
        await lake.execute(
          "INSERT INTO legacy_orders VALUES (1, 'eu'), (2, 'us')", sql,
        );
        const v1Snapshot = (await metadataOf(catalog, id))
          ['current-snapshot-id'];
        // v1 cannot remove a field, so Java replaces it with `void`.
        await lake.execute(
          'ALTER TABLE legacy_orders DROP PARTITION FIELD region', sql,
        );
        let metadata = await metadataOf(catalog, id);
        assert.deepEqual(specFields(metadata), [['region', 'void']]);
        await lake.execute('DELETE FROM legacy_orders WHERE id = 1', sql);
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM legacy_orders.delete_files',
            sql),
          [[0n]],
        );
        await lake.execute(
          "INSERT INTO legacy_orders VALUES (3, 'apac')", sql,
        );
        await lake.execute(
          "CALL system.upgrade_table('layout.legacy_orders', 2)", sql,
        );
        await lake.execute(
          'ALTER TABLE legacy_orders SET TBLPROPERTIES ' +
            "('write.delete.mode'='merge-on-read')",
          sql,
        );
        await lake.execute('DELETE FROM legacy_orders WHERE id = 2', sql);
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM legacy_orders.delete_files',
            sql),
          [[1n]],
        );
        await lake.execute(
          "CALL system.upgrade_table('layout.legacy_orders', 3)", sql,
        );
        metadata = await metadataOf(catalog, id);
        assert.equal(metadata['format-version'], 3);
        assert.deepEqual(
          await lake.rows('SELECT * FROM legacy_orders ORDER BY id', sql),
          [[3, 'apac']],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT * FROM legacy_orders VERSION AS OF $1 ORDER BY id',
            { ...sql, parameters: [v1Snapshot] },
          ),
          [[1, 'eu'], [2, 'us']],
        );
      },
    );

    await t.test(
      '161 Java location providers and orphan cleanup agree on live files',
      async () => {
        await lake.execute(
          'CREATE TABLE layout.hashed (id INT) ' +
            "TBLPROPERTIES ('write.object-storage.enabled'='true')",
          sql,
        );
        await lake.execute(
          'CREATE TABLE layout.relocated (id INT) ' +
            "TBLPROPERTIES ('write.data.path'='custom-data')",
          sql,
        );
        for (const name of ['hashed', 'relocated']) {
          await lake.execute(`INSERT INTO ${name} VALUES (1), (2)`, sql);
          await lake.execute(`INSERT INTO ${name} VALUES (3)`, sql);
        }
        const [[hashedFile]] = await lake.rows(
          'SELECT file_path FROM hashed.data_files LIMIT 1', sql,
        );
        // ObjectStoreLocationProvider spreads files over hashed folders.
        assert.match(hashedFile,
          /\/data\/[01]{4}\/[01]{4}\/[01]{4}\/[01]{8}\/[^/]+\.parquet$/u);
        const relocatedFiles = (await lake.rows(
          'SELECT file_path FROM relocated.data_files', sql,
        )).map(([path]) => path);
        for (const path of relocatedFiles) {
          assert.match(path, /\/table-relocated\/custom-data\/[^/]+$/u);
        }
        const outside = await lake.sqlFailure(
          'CREATE TABLE layout.escaped (id INT) ' +
            "TBLPROPERTIES ('write.data.path'='/etc/iceberg')",
          { ...sql, mode: 'execute' },
        );
        assert.equal(outside.status, 403);

        const stray = join(dirname(fileURLToPath(relocatedFiles[0])),
          'stray-from-failed-job.parquet');
        await copyFile(fileURLToPath(relocatedFiles[0]), stray);
        const old = new Date(Date.now() - 10 * 86_400_000);
        await utimes(stray, old, old);
        for (const name of ['hashed', 'relocated']) {
          await lake.execute(
            `CALL system.remove_orphan_files(table => 'layout.${name}', ` +
              'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)',
            sql,
          );
          assert.deepEqual(
            await lake.rows(`SELECT COUNT(*), SUM(id) FROM ${name}`, sql),
            [[3n, 6n]],
          );
        }
        assert.equal(await exists(stray), false);
        for (const path of relocatedFiles) {
          assert.equal(await exists(path), true, path);
        }
        assert.equal(await exists(hashedFile), true);
      },
    );

    await t.test(
      '162 a client sort order replaces Spark WRITE ORDERED BY',
      async () => {
        const id = table('leaderboard');
        await lake.execute(
          'CREATE TABLE layout.leaderboard (score INT, player STRING)', sql,
        );
        // Spark: ALTER TABLE leaderboard WRITE ORDERED BY score DESC
        // NULLS LAST, which this dialect does not parse.
        await catalog.updateSortOrder(id, [{
          'source-id': 1, transform: 'identity', direction: 'desc',
          'null-order': 'nulls-last',
        }]);
        const metadata = await metadataOf(catalog, id);
        assert.equal(metadata['default-sort-order-id'], 1);
        assert.deepEqual(metadata['sort-orders'].at(-1).fields, [{
          'source-id': 1, transform: 'identity', direction: 'desc',
          'null-order': 'nulls-last',
        }]);
        await lake.execute(
          "INSERT INTO leaderboard VALUES (10, 'a'), (NULL, 'ghost'), " +
            "(30, 'c'), (20, 'b')",
          sql,
        );
        await lake.execute(
          "INSERT INTO leaderboard VALUES (25, 'd'), (5, 'e')", sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT DISTINCT sort_order_id FROM leaderboard.data_files', sql,
          ),
          [[1]],
        );
        const before = await pointer(catalog, id);
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'layout.leaderboard', " +
            'rewrite_all => TRUE)',
          sql,
        );
        assert.notEqual(await pointer(catalog, id), before);
        assert.deepEqual(
          (await collect(catalog.scan(id))).map(({ score }) => score),
          [30, 25, 20, 10, 5, null],
        );
        // Query results still follow ORDER BY, never the file order.
        assert.deepEqual(
          await lake.rows(
            'SELECT player FROM leaderboard ORDER BY score NULLS FIRST', sql,
          ),
          [['ghost'], ['e'], ['a'], ['b'], ['d'], ['c']],
        );
      },
    );
  },
);
