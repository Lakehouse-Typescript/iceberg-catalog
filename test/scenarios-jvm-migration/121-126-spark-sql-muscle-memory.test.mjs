import assert from 'node:assert/strict';
import test from 'node:test';
import {
  metadataOf,
  pointer,
  rejectsWithoutSideEffects,
  specFields,
  startLakehouse,
} from './migration.mjs';

test(
  '121-126 a Spark SQL user ports DDL, procedures, and time travel',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();

    await t.test(
      '121 Spark DDL ports as-is and Spark-only syntax fails loudly',
      async (t) => {
        const namespace = ['spark_ddl'];
        const sql = { namespace };
        const id = { namespace, name: 'orders' };
        await lake.execute('CREATE NAMESPACE IF NOT EXISTS spark_ddl');
        // Copied verbatim from the Spark job's bootstrap notebook.
        await lake.execute(
          'CREATE TABLE spark_ddl.orders (order_id BIGINT NOT NULL, ' +
            'sku STRING, ordered_at TIMESTAMP_LTZ, amount DECIMAL(10,2)) ' +
            'USING iceberg ' +
            'PARTITIONED BY (days(ordered_at), bucket(16, order_id)) ' +
            "TBLPROPERTIES ('format-version'='2', " +
            "'write.format.default'='parquet', " +
            "'commit.retry.num-retries'='7')",
          sql,
        );
        let metadata = await metadataOf(catalog, id);
        assert.equal(metadata['format-version'], 2);
        // Iceberg Java names partition fields `<column>_<transform>`.
        assert.deepEqual(specFields(metadata), [
          ['ordered_at_day', 'day'],
          ['order_id_bucket', 'bucket[16]'],
        ]);
        assert.equal(metadata.properties['commit.retry.num-retries'], '7');

        // The evolution steps from the Spark runbook.
        for (const statement of [
          'ALTER TABLE orders REPLACE PARTITION FIELD ordered_at_day ' +
            'WITH hours(ordered_at)',
          'ALTER TABLE orders ALTER COLUMN amount TYPE DECIMAL(12,2)',
          'ALTER TABLE orders RENAME COLUMN sku TO product_sku',
          'ALTER TABLE orders SET IDENTIFIER FIELDS order_id',
          "ALTER TABLE orders ADD COLUMN channel STRING COMMENT 'web/store'",
          "ALTER TABLE orders SET TBLPROPERTIES ('owner'='orders-team')",
        ]) {
          await lake.execute(statement, sql);
        }
        metadata = await metadataOf(catalog, id);
        const schema = metadata.schemas
          .find((candidate) =>
            candidate['schema-id'] === metadata['current-schema-id']);
        assert.deepEqual(
          schema.fields.map(({ name, type }) => [name, String(type)]),
          [
            ['order_id', 'long'],
            ['product_sku', 'string'],
            ['ordered_at', 'timestamptz'],
            ['amount', 'decimal(12, 2)'],
            ['channel', 'string'],
          ],
        );
        assert.equal(schema.fields.at(-1).doc, 'web/store');
        assert.deepEqual(schema['identifier-field-ids'], [1]);
        assert.deepEqual(specFields(metadata), [
          ['order_id_bucket', 'bucket[16]'],
          ['ordered_at_hour', 'hour'],
        ]);
        await lake.execute(
          'INSERT INTO orders VALUES ' +
            "(1, 'SKU-1', TIMESTAMP '2026-11-30T23:59:59Z', 19.99, 'web'), " +
            "(2, 'SKU-2', TIMESTAMP '2026-12-01T00:00:00Z', 5.00, NULL)",
          sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT order_id, product_sku, amount FROM orders ' +
              "WHERE ordered_at >= TIMESTAMP '2026-12-01T00:00:00Z'",
            sql,
          ),
          [[2n, 'SKU-2', '5.00']],
        );

        await lake.execute(
          'INSERT OVERWRITE TABLE orders SELECT * FROM orders', sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT order_id FROM orders ORDER BY order_id', sql),
          [[1n], [2n]],
        );

        // Spark-only statements must fail at parse time and leave the
        // table exactly as it was; none may be half-applied.
        await rejectsWithoutSideEffects(lake, catalog, id, [
          'ALTER TABLE orders WRITE ORDERED BY order_id',
          'ALTER TABLE orders WRITE DISTRIBUTED BY PARTITION',
          "ALTER TABLE orders UNSET TBLPROPERTIES ('owner')",
          'ALTER TABLE orders CREATE BRANCH audit RETAIN 7 DAYS',
          'ALTER TABLE orders CREATE OR REPLACE BRANCH audit',
          'ALTER TABLE orders ALTER COLUMN channel AFTER order_id',
          'CREATE OR REPLACE VIEW recent AS SELECT * FROM orders',
          'INSERT INTO orders BY NAME SELECT * FROM orders',
          'DESCRIBE TABLE orders',
          'SHOW CREATE TABLE orders',
        ], {
          status: 400,
          code: 'SYNTAX_ERROR',
          message: /^SQL syntax error at line 1, column \d+$/u,
        }, sql);
        for (const query of [
          'SELECT order_id FROM orders QUALIFY ROW_NUMBER() ' +
            'OVER (ORDER BY order_id) = 1',
          'SELECT channel, COUNT(*) FROM orders GROUP BY ALL',
          'SELECT order_id, tag FROM orders ' +
            "LATERAL VIEW explode(array('a')) t AS tag",
          'SELECT * FROM (SELECT channel, amount FROM orders) ' +
            "PIVOT (SUM(amount) FOR channel IN ('web', 'store'))",
        ]) {
          const { status, error } = await lake.sqlFailure(query, sql);
          assert.equal(status, 400, query);
          assert.equal(error.sqlCode, 'SYNTAX_ERROR', query);
        }

        await t.test(
          '121b truncate partition fields keep the Iceberg Java name',
          async () => {
            await lake.execute(
              'CREATE TABLE spark_ddl.skus (sku STRING) ' +
                'PARTITIONED BY (truncate(4, sku))',
              sql,
            );
            const skus = await metadataOf(catalog, { namespace, name: 'skus' });
            assert.deepEqual(specFields(skus), [['sku_trunc', 'truncate[4]']]);
          },
        );
      },
    );

    await t.test(
      '122 a bank table called branch_locations stays reachable by its ' +
        'qualified name',
      async (t) => {
        const namespace = ['retail_bank'];
        const sql = { namespace };
        await lake.execute('CREATE NAMESPACE retail_bank');
        await lake.execute(
          'CREATE TABLE retail_bank.branch_locations ' +
            '(branch_id INT NOT NULL, city STRING)',
          sql,
        );
        await lake.execute(
          'CREATE TABLE retail_bank.accounts ' +
            '(account_id BIGINT NOT NULL, branch_id INT, balance ' +
            'DECIMAL(18,2))',
          sql,
        );
        // Unqualified names in the session namespace work today.
        await lake.execute(
          "INSERT INTO branch_locations VALUES (1, 'Lyon'), (2, 'Porto')",
          sql,
        );
        await lake.execute('INSERT INTO accounts VALUES (10, 1, 100.00)', sql);

        // Real Iceberg branches keep Spark's `branch_<name>` suffix.
        await lake.execute('ALTER TABLE accounts CREATE BRANCH audit', sql);
        await lake.execute(
          'INSERT INTO retail_bank.accounts.branch_audit ' +
            'VALUES (11, 2, 50.00)',
          sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM accounts', sql), [[1n]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*) FROM retail_bank.accounts.branch_audit', sql,
          ),
          [[2n]],
        );

        await t.test(
          '122b qualified retail_bank.branch_locations resolves to the table',
          async () => {
            await lake.execute(
              "INSERT INTO retail_bank.branch_locations VALUES (3, 'Gent')",
              sql,
            );
            await lake.execute(
              "UPDATE retail_bank.branch_locations SET city = 'Lisboa' " +
                'WHERE branch_id = 2',
              sql,
            );
            assert.deepEqual(
              await lake.rows(
                'SELECT b.city, SUM(a.balance) FROM retail_bank.accounts a ' +
                  'JOIN retail_bank.`branch_locations` b ' +
                  'ON a.branch_id = b.branch_id GROUP BY b.city',
                sql,
              ),
              [['Lyon', '100.00']],
            );
          },
        );
      },
    );

    await t.test(
      '123 Spark procedures run, and the missing ones refuse cleanly',
      async () => {
        const namespace = ['proc'];
        const sql = { namespace };
        const id = { namespace, name: 'ledger' };
        await lake.execute('CREATE NAMESPACE proc');
        await lake.execute(
          'CREATE TABLE proc.ledger (entry_id BIGINT NOT NULL, ' +
            'amount DECIMAL(12,2))',
          sql,
        );
        const snapshots = [];
        for (let batch = 1; batch <= 3; batch += 1) {
          await lake.execute(
            `INSERT INTO ledger VALUES (${batch}, ${batch}0.00)`, sql,
          );
          snapshots.push(
            (await metadataOf(catalog, id))['current-snapshot-id'],
          );
        }
        // Positional and catalog-qualified calls, as in the Spark docs.
        await lake.execute(
          `CALL system.rollback_to_snapshot('proc.ledger', ${snapshots[1]})`,
          sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT SUM(amount) FROM ledger', sql),
          [['30.00']],
        );
        await lake.execute(
          "CALL iceberg.system.rewrite_manifests(table => 'proc.ledger')",
          sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT SUM(amount) FROM ledger', sql),
          [['30.00']],
        );

        // Muscle memory: the Spark session catalog name does not exist here.
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "CALL spark_catalog.system.rewrite_manifests('proc.ledger')",
        ], { status: 404, code: 'CATALOG_NOT_FOUND' }, sql);
        // Procedures the TypeScript dialect does not ship.
        await rejectsWithoutSideEffects(lake, catalog, id, [
          `CALL system.cherrypick_snapshot('proc.ledger', ${snapshots[2]})`,
          `CALL system.set_current_snapshot('proc.ledger', ${snapshots[2]})`,
          "CALL system.create_changelog_view(table => 'proc.ledger')",
          "CALL system.ancestors_of('proc.ledger')",
          "CALL system.rewrite_position_delete_files('proc.ledger')",
          "CALL system.migrate('proc.ledger')",
        ], { status: 501, code: 'UNSUPPORTED_FEATURE' }, sql);
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "CALL system.register_table('proc.copy', '/tmp/v1.metadata.json')",
        ], { status: 403, code: 'ACCESS_DENIED' }, sql);
        // Spark-only arguments and mixed argument styles.
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "CALL system.rewrite_data_files(table => 'proc.ledger', " +
            "strategy => 'sort', sort_order => 'entry_id DESC')",
          "CALL system.expire_snapshots('proc.ledger', retain_last => 1)",
          "CALL system.expire_snapshots(table => 'proc.ledger', " +
            'retain_last => 0)',
          "CALL system.fast_forward('proc.ledger', 'main')",
        ], { status: 400, code: 'INVALID_ARGUMENT' }, sql);

        // The Java ManageSnapshots API covers what SQL lacks.
        await catalog.setCurrentSnapshot(id, snapshots[2]);
        assert.deepEqual(
          await lake.rows('SELECT SUM(amount) FROM ledger', sql),
          [['60.00']],
        );
        await lake.execute('ALTER TABLE ledger CREATE BRANCH hotfix', sql);
        await lake.execute(
          'INSERT INTO proc.ledger.branch_hotfix VALUES (99, -5.00)', sql,
        );
        await lake.execute('INSERT INTO ledger VALUES (4, 40.00)', sql);
        const hotfix = (await metadataOf(catalog, id))
          .refs.hotfix['snapshot-id'];
        await catalog.cherryPick(id, hotfix);
        assert.deepEqual(
          await lake.rows(
            'SELECT entry_id, amount FROM ledger ORDER BY entry_id', sql,
          ),
          [[1n, '10.00'], [2n, '20.00'], [3n, '30.00'], [4n, '40.00'],
            [99n, '-5.00']],
        );
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '124 time travel accepts Spark syntax but not Spark epoch seconds',
      async () => {
        const namespace = ['travel'];
        const sql = { namespace };
        const id = { namespace, name: 'prices' };
        await lake.execute('CREATE NAMESPACE travel');
        await lake.execute(
          'CREATE TABLE travel.prices (sku STRING, price DECIMAL(8,2))', sql,
        );
        await lake.execute("INSERT INTO prices VALUES ('a', 1.00)", sql);
        const first = await metadataOf(catalog, id);
        const firstId = first['current-snapshot-id'];
        const firstMs = Number(first.snapshots[0]['timestamp-ms']);
        await new Promise((resolve) => setTimeout(resolve, 5));
        await lake.execute("UPDATE prices SET price = 2.00", sql);
        await lake.execute('ALTER TABLE prices CREATE TAG `release-2026` ' +
          `AS OF VERSION ${firstId}`, sql);
        await lake.execute('ALTER TABLE prices CREATE TAG `2026` ' +
          `AS OF VERSION ${firstId}`, sql);
        const before = await pointer(catalog, id);
        const price = (clause) => lake.rows(
          `SELECT price FROM prices ${clause}`, sql,
        );

        assert.deepEqual(await price(`VERSION AS OF ${firstId}`), [['1.00']]);
        assert.deepEqual(
          await price(`FOR SYSTEM_VERSION AS OF ${firstId}`), [['1.00']],
        );
        assert.deepEqual(
          await price("VERSION AS OF 'release-2026'"), [['1.00']],
        );
        assert.deepEqual(await price("VERSION AS OF '2026'"), [['1.00']]);
        assert.deepEqual(
          await price(`TIMESTAMP AS OF ${firstMs + 1}`), [['1.00']],
        );
        assert.deepEqual(
          await price(
            "FOR SYSTEM_TIME AS OF TIMESTAMP '2999-01-01T00:00:00Z'",
          ),
          [['2.00']],
        );
        // Spark Iceberg reads integers as epoch *seconds*; here they are
        // milliseconds. The ported query must fail, not return 1970 data.
        const seconds = Math.floor(Date.now() / 1000);
        for (const clause of [
          `TIMESTAMP AS OF ${seconds}`,
          "TIMESTAMP AS OF '1999-01-01T00:00:00Z'",
          'VERSION AS OF 42',
        ]) {
          const { status, error } = await lake.sqlFailure(
            `SELECT price FROM prices ${clause}`, sql,
          );
          assert.equal(status, 404, clause);
          assert.equal(error.sqlCode, 'SNAPSHOT_NOT_FOUND', clause);
        }
        // Spark's `tag_<name>` read suffix is not part of this dialect.
        const suffix = await lake.sqlFailure(
          'SELECT price FROM travel.prices.tag_release', sql,
        );
        assert.equal(suffix.status, 404);
        assert.equal(await pointer(catalog, id), before);
      },
    );

    await t.test(
      '125 metadata tables agree with the REST metadata a Java client sees',
      async () => {
        const namespace = ['meta'];
        const sql = { namespace };
        const id = { namespace, name: 'shipments' };
        await lake.execute('CREATE NAMESPACE meta');
        await lake.execute(
          'CREATE TABLE meta.shipments (shipment_id BIGINT NOT NULL, ' +
            'region STRING, kg DOUBLE) PARTITIONED BY (region) ' +
            "TBLPROPERTIES ('format-version'='2', " +
            "'write.delete.mode'='merge-on-read')",
          sql,
        );
        const regions = ['eu', 'us', 'apac'];
        let inserted = 0;
        for (let batch = 0; batch < 3; batch += 1) {
          const values = Array.from({ length: 5 }, (_, index) => {
            const key = batch * 5 + index;
            return `(${key}, '${regions[key % 3]}', ${key}.5)`;
          });
          inserted += values.length;
          await lake.execute(
            `INSERT INTO shipments VALUES ${values.join(', ')}`, sql,
          );
        }
        await lake.execute(
          'DELETE FROM shipments WHERE shipment_id IN (1, 2, 3)', sql,
        );
        await lake.execute("ALTER TABLE shipments CREATE TAG q4", sql);
        const metadata = await metadataOf(catalog, id);
        const one = async (query) => (await lake.rows(query, sql))[0];

        assert.deepEqual(
          await one('SELECT COUNT(*) FROM shipments.snapshots'),
          [BigInt(metadata.snapshots.length)],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT snapshot_id FROM shipments.history ' +
              'ORDER BY made_current_at',
            sql,
          ),
          metadata['snapshot-log'].map((entry) => [entry['snapshot-id']]),
        );
        assert.deepEqual(
          (await lake.rows('SELECT name, type FROM shipments.refs', sql))
            .sort(),
          [['main', 'BRANCH'], ['q4', 'TAG']],
        );
        assert.deepEqual(
          await one('SELECT COUNT(*) FROM shipments.metadata_log_entries'),
          [BigInt(metadata['metadata-log'].length + 1)],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT key, value FROM shipments.properties ORDER BY key', sql,
          ),
          Object.entries(metadata.properties)
            .sort(([left], [right]) => (left < right ? -1 : 1)),
        );
        // Spark's summary map, read the Spark way.
        assert.deepEqual(
          await one(
            "SELECT SUM(CAST(summary['added-records'] AS BIGINT)) " +
              "FROM shipments.snapshots WHERE operation = 'append'",
          ),
          [BigInt(inserted)],
        );
        const [files, data, deletes] = await one(
          'SELECT (SELECT COUNT(*) FROM shipments.files), ' +
            '(SELECT COUNT(*) FROM shipments.data_files), ' +
            '(SELECT COUNT(*) FROM shipments.delete_files)',
        );
        assert.equal(files, data + deletes);
        const [live] = await one('SELECT COUNT(*) FROM shipments');
        assert.equal(live, BigInt(inserted - 3));
        const [stored, positionDeletes, equalityDeletes] = await one(
          'SELECT SUM(record_count), SUM(position_delete_record_count), ' +
            'SUM(equality_delete_record_count) FROM shipments.partitions',
        );
        assert.equal(stored - positionDeletes - equalityDeletes, live);
        assert.equal(
          (await lake.rows('SELECT partition FROM shipments.partitions', sql))
            .length,
          regions.length,
        );
      },
    );

    await t.test(
      '126 quoting and case rules match Spark, not Trino or PostgreSQL',
      async () => {
        const namespace = ['quoting'];
        const sql = { namespace };
        await lake.execute('CREATE NAMESPACE quoting');
        await lake.execute(
          'CREATE TABLE quoting.events (`order` BIGINT, `date` DATE, ' +
            '`user` STRING, `Größe` INT, region STRING)',
          sql,
        );
        await lake.execute(
          "INSERT INTO events VALUES (1, DATE '2026-12-01', 'ana', 38, " +
            "'eu'), (2, DATE '2026-12-02', 'bo', 42, 'us')",
          sql,
        );
        // Spark (non-ANSI) and this dialect read "region" as text. A Trino
        // or PostgreSQL habit silently returns the literal, so pin it.
        assert.deepEqual(
          await lake.rows(
            'SELECT "region", region FROM events ORDER BY `order`', sql,
          ),
          [['region', 'eu'], ['region', 'us']],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT `ORDER`, `DATE`, USER_NAME FROM (SELECT `order`, ' +
              '`date`, `user` AS user_name, `Größe` FROM events) ' +
              'WHERE `größe` > 40',
            sql,
          ),
          [[2n, '2026-12-02', 'bo']],
        );
        // Iceberg allows names that differ only by case; Spark's
        // case-insensitive lookup must refuse to guess between them.
        const cased = { namespace, name: 'cased' };
        await catalog.createTable(cased, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'Id', required: false, type: 'int' },
            { id: 2, name: 'id', required: false, type: 'int' },
          ],
        }, { formatVersion: 2 });
        await catalog.append(cased, [{ Id: 1, id: 2 }]);
        for (const query of [
          'SELECT id FROM cased',
          'SELECT `Id` FROM cased',
          'SELECT * FROM cased WHERE ID = 1',
        ]) {
          const { status, error } = await lake.sqlFailure(query, sql);
          assert.equal(status, 400, query);
          assert.equal(error.sqlCode, 'AMBIGUOUS_COLUMN', query);
        }
        assert.deepEqual(await lake.rows('SELECT * FROM cased', sql),
          [[1, 2]]);
        const scanned = [];
        for await (const row of catalog.scan(cased)) {
          scanned.push(row);
        }
        assert.deepEqual(scanned, [{ Id: 1, id: 2 }]);
      },
    );
  },
);
