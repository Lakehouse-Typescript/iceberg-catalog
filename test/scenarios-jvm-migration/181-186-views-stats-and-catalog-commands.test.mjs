import assert from 'node:assert/strict';
import test from 'node:test';
import {
  exists,
  farFuture,
  metadataOf,
  pointer,
  startLakehouse,
} from './migration.mjs';

const intSchema = (names) => ({
  type: 'struct',
  'schema-id': 0,
  fields: names.map((name, index) => ({
    id: index + 1, name, required: false, type: 'int',
  })),
});

test(
  '181-186 views, statistics, and catalog commands from Spark habits',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['semantic2'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const columns = async (query, options = sql) =>
      (await lake.query(query, options)).columns;

    await t.test(
      '181 tags read the snapshot schema, branches read the current one',
      async () => {
        await lake.execute(
          'CREATE TABLE semantic2.products (id INT, label STRING)', sql,
        );
        await lake.execute("INSERT INTO products VALUES (1, 'kettle')", sql);
        const first = (await metadataOf(catalog, table('products')))
          ['current-snapshot-id'];
        await lake.execute('ALTER TABLE products CREATE TAG launch', sql);
        await lake.execute('ALTER TABLE products CREATE BRANCH dev', sql);
        await lake.execute('ALTER TABLE products ADD COLUMN color STRING',
          sql);
        await lake.execute(
          'ALTER TABLE products RENAME COLUMN label TO title', sql,
        );
        // Spark: snapshot and tag reads use the snapshot's schema; a branch
        // uses the table schema, with NULL for columns added since.
        const cases = [
          ["VERSION AS OF 'launch'", ['id', 'label'], [[1, 'kettle']]],
          [`VERSION AS OF ${first}`, ['id', 'label'], [[1, 'kettle']]],
          ["VERSION AS OF 'dev'", ['id', 'title', 'color'],
            [[1, 'kettle', null]]],
          ['', ['id', 'title', 'color'], [[1, 'kettle', null]]],
        ];
        for (const [clause, names, rows] of cases) {
          const result = await lake.query(
            `SELECT * FROM products ${clause}`, sql,
          );
          assert.deepEqual(result.columns, names, clause);
          assert.deepEqual(result.rows, rows, clause);
        }
        assert.deepEqual(
          await columns('SELECT * FROM semantic2.products.branch_dev'),
          ['id', 'title', 'color'],
        );
        const stale = await lake.sqlFailure(
          "SELECT title FROM products VERSION AS OF 'launch'", sql,
        );
        assert.equal(stale.error.code, 'COLUMN_NOT_FOUND');
      },
    );

    await t.test(
      '182 views over a base table that keeps evolving',
      async (t) => {
        await lake.execute(
          'CREATE TABLE semantic2.base_orders (id INT, region STRING)', sql,
        );
        await lake.execute("INSERT INTO base_orders VALUES (1, 'eu')", sql);
        await lake.execute(
          'CREATE VIEW semantic2.orders_v AS SELECT * FROM base_orders', sql,
        );
        await lake.execute(
          'CREATE VIEW semantic2.order_ids AS SELECT id FROM orders_v', sql,
        );
        assert.deepEqual(await lake.rows('SELECT * FROM order_ids', sql),
          [[1]]);
        // Dropping the base table breaks the view with a clean 404, and a
        // recreated table brings it back.
        await catalog.dropTable(table('base_orders'));
        const dropped = await lake.sqlFailure('SELECT * FROM orders_v', sql);
        assert.equal(dropped.status, 404);
        await lake.execute(
          'CREATE TABLE semantic2.base_orders (id INT, region STRING)', sql,
        );
        await lake.execute("INSERT INTO base_orders VALUES (2, 'us')", sql);
        assert.deepEqual(await lake.rows('SELECT * FROM order_ids', sql),
          [[2]]);

        await t.test(
          '182b a view over an evolved base answers or fails with 4xx',
          {
            todo: 'after ALTER TABLE base ADD COLUMN, SELECT * FROM a ' +
              '`SELECT *` view returns 500 INVALID_RESPONSE ("view schema ' +
              'column count differs"); Spark keeps the stored columns, and ' +
              'a renamed column should be a 4xx',
          },
          async () => {
            await lake.execute(
              'ALTER TABLE base_orders ADD COLUMN channel STRING', sql,
            );
            const added = await lake.sqlRequest('SELECT * FROM orders_v', sql);
            const body = await added.json();
            assert.equal(added.status, 200, JSON.stringify(body));
            assert.deepEqual(body.columns.map(({ name }) => name),
              ['id', 'region']);
            await lake.execute(
              'ALTER TABLE base_orders RENAME COLUMN region TO market', sql,
            );
            const renamed = await lake.sqlRequest('SELECT * FROM orders_v',
              sql);
            await renamed.text();
            assert.ok(renamed.status >= 400 && renamed.status < 500,
              `renamed column answered ${renamed.status}`);
            lake.takeServerErrors();
          },
        );
      },
    );

    await t.test(
      '183 a view resolves names in its own default namespace',
      async () => {
        await lake.execute('CREATE NAMESPACE finance2');
        await lake.execute('CREATE NAMESPACE marketing2');
        for (const [space, value] of [['finance2', 100], ['marketing2', 7]]) {
          await lake.execute(
            `CREATE TABLE ${space}.budget (amount INT)`, { namespace: [space] },
          );
          await lake.execute(`INSERT INTO ${space}.budget VALUES (${value})`,
            { namespace: [space] });
        }
        // Saved by Spark while `USE finance2` was active.
        const created = await lake.rest(
          'POST', '/v1/namespaces/marketing2/views', {
            name: 'finance_budget',
            schema: intSchema(['amount']),
            'view-version': {
              'version-id': 1,
              'schema-id': 0,
              'timestamp-ms': Date.now(),
              summary: { 'engine-name': 'spark' },
              'default-namespace': ['finance2'],
              representations: [{
                type: 'sql', dialect: 'spark', sql: 'SELECT amount FROM budget',
              }],
            },
            properties: {},
          },
        );
        assert.equal(created.status, 200);
        // The session sits in marketing2, which has its own `budget`.
        assert.deepEqual(
          await lake.rows('SELECT * FROM finance_budget',
            { namespace: ['marketing2'] }),
          [[100]],
        );
        assert.deepEqual(
          await lake.rows('SELECT * FROM marketing2.finance_budget',
            { namespace: ['default'] }),
          [[100]],
        );
      },
    );

    await t.test(
      '184 view versions: dialect-loss guard, replace, and rollback',
      async () => {
        const id = table('regions_v');
        await lake.execute('CREATE TABLE semantic2.regions (code INT)', sql);
        await lake.execute('INSERT INTO regions VALUES (1), (2)', sql);
        await lake.execute(
          'CREATE VIEW semantic2.regions_v AS SELECT code FROM regions', sql,
        );
        const schema = intSchema(['code']);
        const sparkOnly = [{
          type: 'sql', dialect: 'spark',
          sql: 'SELECT code * 10 AS code FROM regions',
        }];
        // Java's ViewReplace refuses to drop a dialect other engines use.
        await assert.rejects(
          catalog.replaceView(id, {
            schema, representations: sparkOnly, defaultNamespace: namespace,
          }),
          /loss of SQL dialects: iceberg-sql/u,
        );
        await catalog.replaceView(id, {
          schema,
          defaultNamespace: namespace,
          representations: [
            ...sparkOnly,
            { type: 'sql', dialect: 'iceberg-sql',
              sql: 'SELECT code * 10 AS code FROM regions' },
          ],
        });
        assert.deepEqual(
          await lake.rows('SELECT * FROM regions_v ORDER BY code', sql),
          [[10], [20]],
        );
        const loaded = await lake.rest(
          'GET', '/v1/namespaces/semantic2/views/regions_v',
        );
        const versions = loaded.body.metadata.versions;
        assert.equal(versions.length, 2);
        assert.deepEqual(
          versions.at(-1).representations.map(({ dialect }) => dialect).sort(),
          ['iceberg-sql', 'spark'],
        );
        // Rolling back to the iceberg-sql-only version also drops `spark`;
        // Java requires replace.drop-dialect.allowed for that.
        await assert.rejects(
          catalog.rollbackView(id, versions[0]['version-id']),
          /loss of SQL dialects: spark/u,
        );
        const allowed = await lake.rest(
          'POST', '/v1/namespaces/semantic2/views/regions_v', {
            requirements: [],
            updates: [{
              action: 'set-properties',
              updates: { 'replace.drop-dialect.allowed': 'true' },
            }],
          },
        );
        assert.equal(allowed.status, 200);
        await catalog.rollbackView(id, versions[0]['version-id']);
        assert.deepEqual(
          await lake.rows('SELECT * FROM regions_v ORDER BY code', sql),
          [[1], [2]],
        );
      },
    );

    await t.test(
      '185 Puffin NDV sketches and partition stats follow snapshot expiry',
      async () => {
        const id = table('visits');
        await lake.execute(
          'CREATE TABLE semantic2.visits (user_id INT, page STRING) ' +
            'PARTITIONED BY (page)',
          sql,
        );
        await lake.execute(
          "INSERT INTO visits VALUES (1, 'home'), (2, 'home'), (2, 'cart'), " +
            "(3, 'cart'), (3, 'cart')",
          sql,
        );
        // Spark: CALL system.compute_table_stats(...) or ANALYZE TABLE.
        for (const statement of [
          "CALL system.compute_table_stats(table => 'semantic2.visits')",
          'ANALYZE TABLE visits COMPUTE STATISTICS FOR ALL COLUMNS',
        ]) {
          const { status } = await lake.sqlFailure(statement, {
            ...sql, mode: 'execute',
          });
          assert.ok(status === 400 || status === 501, statement);
        }
        await catalog.writeDistinctValueStatistics(id, [1]);
        await catalog.writePartitionStatistics(id);
        let metadata = await metadataOf(catalog, id);
        const [statistics] = metadata.statistics;
        const [blob] = statistics['blob-metadata'];
        assert.equal(blob.type, 'apache-datasketches-theta-v1');
        assert.deepEqual(blob.fields, [1]);
        assert.equal(blob.properties.ndv, '3');
        assert.equal(statistics['snapshot-id'],
          metadata['current-snapshot-id']);
        assert.equal(metadata['partition-statistics'].length, 1);
        const files = [
          statistics['statistics-path'],
          metadata['partition-statistics'][0]['statistics-path'],
        ];
        for (const file of files) {
          assert.equal(await exists(file), true, file);
        }
        // Newer snapshots, then expiry of the one the stats describe.
        await lake.execute("INSERT INTO visits VALUES (4, 'home')", sql);
        await lake.execute(
          "CALL system.expire_snapshots(table => 'semantic2.visits', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        metadata = await metadataOf(catalog, id);
        assert.deepEqual(metadata.statistics ?? [], []);
        assert.deepEqual(metadata['partition-statistics'] ?? [], []);
        for (const file of files) {
          assert.equal(await exists(file), false, file);
        }
      },
    );

    await t.test(
      '186 Spark catalog commands and their REST or SQL equivalents',
      async () => {
        await lake.execute(
          'CREATE TABLE semantic2.ledger (id INT, kind STRING) ' +
            "PARTITIONED BY (kind) TBLPROPERTIES ('owner'='finance')",
          sql,
        );
        await lake.execute("INSERT INTO ledger VALUES (1, 'a'), (2, 'b')",
          sql);
        await lake.execute(
          'CREATE VIEW semantic2.ledger_v AS SELECT id FROM ledger', sql,
        );
        const id = table('ledger');
        const before = await pointer(catalog, id);
        for (const statement of [
          'DESCRIBE TABLE ledger', 'SHOW TBLPROPERTIES ledger',
          'SHOW PARTITIONS ledger', 'SHOW COLUMNS IN ledger', 'SHOW VIEWS',
          'USE semantic2', 'ALTER TABLE ledger RENAME TO ledger_old',
          'TRUNCATE TABLE ledger', 'DROP VIEW ledger_v',
          "ALTER TABLE ledger SET LOCATION '/tmp/elsewhere'",
          'DROP NAMESPACE semantic2 CASCADE', 'REFRESH TABLE ledger',
          'CACHE TABLE ledger', 'MSCK REPAIR TABLE ledger',
          "COMMENT ON TABLE ledger IS 'gl'",
        ]) {
          const response = await lake.sqlRequest(statement,
            { ...sql, mode: 'execute' });
          const body = await response.json();
          assert.equal(response.status, 400, statement);
          assert.equal(body.error.code, 'SYNTAX_ERROR', statement);
        }
        assert.equal(await pointer(catalog, id), before);

        // The equivalents a ported runbook uses instead.
        assert.deepEqual(await columns('SELECT * FROM ledger LIMIT 0'),
          ['id', 'kind']);
        assert.deepEqual(
          await lake.rows(
            "SELECT value FROM ledger.properties WHERE key = 'owner'", sql,
          ),
          [['finance']],
        );
        assert.equal(
          (await lake.rows('SELECT partition FROM ledger.partitions', sql))
            .length,
          2,
        );
        assert.deepEqual(await lake.rows('SHOW TABLES IN semantic2', sql)
          .then((rows) => rows.some(([, name]) => name === 'ledger')), true);
        assert.deepEqual(
          (await catalog.listViews(namespace)).map(({ name }) => name)
            .includes('ledger_v'),
          true,
        );
        await catalog.renameTable(id, table('ledger_old'));
        await lake.execute('DELETE FROM ledger_old', sql);
        assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM ledger_old',
          sql), [[0n]]);
        const dropView = await lake.rest(
          'DELETE', '/v1/namespaces/semantic2/views/ledger_v',
        );
        assert.equal(dropView.status, 204);
        await assert.rejects(catalog.updateLocation(table('ledger_old'),
          'file:///tmp/elsewhere'), /not supported/u);
      },
    );
  },
);
