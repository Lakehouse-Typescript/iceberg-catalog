import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  metadataOf,
  pointer,
  startLakehouse,
} from './migration.mjs';

test(
  '151-156 row-level operations and commits a Java engineer relies on',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['rowops'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const one = async (query, options = sql) =>
      (await lake.rows(query, options))[0];

    await t.test(
      '151 copy-on-write and merge-on-read modes are honored, same answers',
      async () => {
        const results = {};
        for (const [name, mode] of [
          ['orders_cow', 'copy-on-write'], ['orders_mor', 'merge-on-read'],
        ]) {
          await lake.execute(
            `CREATE TABLE rowops.${name} (id INT, status STRING) ` +
              "TBLPROPERTIES ('format-version'='2', " +
              `'write.delete.mode'='${mode}', ` +
              `'write.update.mode'='${mode}', ` +
              `'write.merge.mode'='${mode}')`,
            sql,
          );
          await lake.execute(
            `INSERT INTO ${name} VALUES (1, 'new'), (2, 'new'), (3, 'new')`,
            sql,
          );
          await lake.execute(`DELETE FROM ${name} WHERE id = 1`, sql);
          await lake.execute(
            `UPDATE ${name} SET status = 'paid' WHERE id = 2`, sql,
          );
          await lake.execute(
            `MERGE INTO ${name} t USING (SELECT 3 AS id, 'shipped' AS ` +
              'status) s ON t.id = s.id ' +
              'WHEN MATCHED THEN UPDATE SET status = s.status',
            sql,
          );
          results[mode] = {
            rows: await lake.rows(`SELECT * FROM ${name} ORDER BY id`, sql),
            deletes: (await one(
              `SELECT COUNT(*) FROM ${name}.delete_files`,
            ))[0],
            operations: (await lake.rows(
              `SELECT operation FROM ${name}.snapshots ` +
                'ORDER BY committed_at',
              sql,
            )).map(([operation]) => operation),
            scanned: (await collect(catalog.scan(table(name))))
              .sort((left, right) => left.id - right.id)
              .map(({ id, status }) => [id, status]),
          };
        }
        const expected = [[2, 'paid'], [3, 'shipped']];
        for (const mode of ['copy-on-write', 'merge-on-read']) {
          assert.deepEqual(results[mode].rows, expected, mode);
          assert.deepEqual(results[mode].scanned, expected, mode);
        }
        // Copy-on-write rewrites data files; merge-on-read writes deletes.
        assert.equal(results['copy-on-write'].deletes, 0n);
        assert.deepEqual(results['copy-on-write'].operations,
          ['append', 'overwrite', 'overwrite', 'overwrite']);
        assert.equal(results['merge-on-read'].deletes, 3n);
        assert.deepEqual(results['merge-on-read'].operations,
          ['append', 'delete', 'overwrite', 'overwrite']);
      },
    );

    await t.test(
      '152 a racing UPDATE and DELETE serialize; the loser leaves no trace',
      async () => {
        await lake.execute(
          'CREATE TABLE rowops.accounts (id INT, balance INT) ' +
            "TBLPROPERTIES ('format-version'='2')",
          sql,
        );
        const id = table('accounts');
        const update = 'UPDATE accounts SET balance = balance + 10 ' +
          'WHERE id <= 2';
        const remove = 'DELETE FROM accounts WHERE id >= 2';
        for (let round = 0; round < 3; round += 1) {
          await lake.execute('DELETE FROM accounts WHERE id > 0', sql);
          await lake.execute(
            'INSERT INTO accounts VALUES (1, 100), (2, 100), (3, 100)', sql,
          );
          const before = await pointer(catalog, id);
          const responses = await Promise.all([update, remove].map(
            (statement) => lake.sqlRequest(statement,
              { ...sql, mode: 'execute' }),
          ));
          const statuses = responses.map(({ status }) => status);
          await Promise.all(responses.map((response) => response.text()));
          assert.ok(statuses.includes(200), String(statuses));
          for (const status of statuses) {
            assert.ok(status === 200 || status === 409, String(statuses));
          }
          assert.notEqual(await pointer(catalog, id), before);
          // Retry whatever lost, as a Spark job's retry would.
          for (const [index, status] of statuses.entries()) {
            if (status === 409) {
              await lake.execute([update, remove][index], sql);
            }
          }
          const rows = await lake.rows(
            'SELECT * FROM accounts ORDER BY id', sql,
          );
          // Both serial orders leave only account 1 at 110: no lost update
          // and no resurrected row.
          assert.deepEqual(rows, [[1, 110]]);
        }
      },
    );

    await t.test(
      '153 Flink-style equality deletes read correctly and convert on v3',
      async () => {
        await lake.execute(
          'CREATE TABLE rowops.customers (customer_id BIGINT NOT NULL, ' +
            "tier STRING) TBLPROPERTIES ('format-version'='2')",
          sql,
        );
        const id = table('customers');
        await lake.execute(
          "INSERT INTO customers VALUES (1, 'gold'), (2, 'silver'), " +
            "(3, 'bronze'), (4, 'gold')",
          sql,
        );
        // A Flink upsert job deletes by key with equality delete files.
        await catalog.deleteEqual(id, ['customer_id'],
          [{ customer_id: 2n }, { customer_id: 4n }]);
        await lake.execute("INSERT INTO customers VALUES (4, 'platinum')",
          sql);
        const expected = [[1n, 'gold'], [3n, 'bronze'], [4n, 'platinum']];
        const read = () => lake.rows(
          'SELECT * FROM customers ORDER BY customer_id', sql,
        );
        assert.deepEqual(await read(), expected);
        assert.deepEqual(
          await lake.rows(
            'SELECT content, equality_ids FROM customers.delete_files', sql,
          ),
          [[2, '[1]']],
        );
        assert.deepEqual(
          await one(
            'SELECT SUM(equality_delete_record_count), ' +
              'SUM(equality_delete_file_count) FROM customers.partitions',
          ),
          [2n, 1n],
        );
        assert.deepEqual(
          (await collect(catalog.scan(id)))
            .sort((left, right) => Number(left.customer_id -
              right.customer_id))
            .map(({ customer_id: key, tier }) => [key, tier]),
          expected,
        );
        await assert.rejects(catalog.convertEqualityDeletes(id),
          /requires Iceberg v3/u);
        await lake.execute("CALL system.upgrade_table('rowops.customers', 3)",
          sql);
        await catalog.convertEqualityDeletes(id);
        assert.deepEqual(await read(), expected);
        assert.deepEqual(
          await lake.rows(
            'SELECT DISTINCT content FROM customers.delete_files', sql,
          ),
          [[1]],
        );
      },
    );

    await t.test(
      '154 position-delete hygiene: consolidate, compact, drop dangling',
      async () => {
        await lake.execute(
          'CREATE TABLE rowops.events (id INT) TBLPROPERTIES (' +
            "'format-version'='2', 'write.delete.mode'='merge-on-read')",
          sql,
        );
        const id = table('events');
        await lake.execute(
          'INSERT INTO events VALUES (1), (2), (3), (4), (5), (6)', sql,
        );
        for (const key of [1, 2, 3]) {
          await lake.execute(`DELETE FROM events WHERE id = ${key}`, sql);
        }
        const state = async () => [
          ...(await one('SELECT COUNT(*), SUM(id) FROM events')),
          ...(await one(
            'SELECT COUNT(*), SUM(record_count) FROM events.delete_files',
          )),
        ];
        assert.deepEqual(await state(), [3n, 15n, 3n, 3n]);
        // Java's rewrite_position_delete_files with rewrite-all.
        await catalog.rewritePositionDeleteFiles(id,
          { selection: { rewriteAll: true } });
        assert.deepEqual(await state(), [3n, 15n, 1n, 3n]);
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'rowops.events', " +
            'rewrite_all => TRUE)',
          sql,
        );
        await catalog.removeDanglingDeletes(id);
        const [rows, sum, deleteFiles] = await state();
        assert.deepEqual([rows, sum, deleteFiles], [3n, 15n, 0n]);
        assert.deepEqual(await one('SELECT COUNT(*) FROM events.data_files'),
          [1n]);
      },
    );

    await t.test(
      '155 dbt-style CREATE OR REPLACE TABLE AS SELECT keeps history',
      async (t) => {
        await lake.execute(
          'CREATE TABLE rowops.gold_revenue (region STRING, revenue INT)',
          sql,
        );
        await lake.execute(
          "INSERT INTO gold_revenue VALUES ('eu', 10), ('us', 20)", sql,
        );
        const id = table('gold_revenue');
        const before = await metadataOf(catalog, id);
        // The in-process session over REST runs the statement dbt emits.
        const session = lake.clientSql(catalog, namespace);
        await session.execute(
          'CREATE OR REPLACE TABLE rowops.gold_revenue ' +
            'PARTITIONED BY (region) AS SELECT region, ' +
            'CAST(revenue AS BIGINT) AS revenue, ' +
            "'v2' AS model_version FROM rowops.gold_revenue",
        );
        const after = await metadataOf(catalog, id);
        assert.equal(after['table-uuid'], before['table-uuid']);
        assert.equal(after.snapshots.length, 2);
        const fields = after.schemas.at(-1).fields
          .map(({ id: fieldId, name, type }) => [fieldId, name, type]);
        // Columns kept by name keep their IDs, as Java's replace does.
        assert.deepEqual(fields, [
          [1, 'region', 'string'], [2, 'revenue', 'long'],
          [3, 'model_version', 'string'],
        ]);
        assert.deepEqual(
          await lake.rows(
            'SELECT * FROM gold_revenue VERSION AS OF $1 ORDER BY region',
            { ...sql, parameters: [before['current-snapshot-id']] },
          ),
          [['eu', 10], ['us', 20]],
        );
        assert.deepEqual(
          await lake.rows('SELECT * FROM gold_revenue ORDER BY region', sql),
          [['eu', 10n, 'v2'], ['us', 20n, 'v2']],
        );
        const skipped = await lake.execute(
          'CREATE TABLE IF NOT EXISTS rowops.gold_revenue AS SELECT 1 AS x',
          sql,
        );
        assert.equal(skipped.status, 'skipped');

        await t.test(
          '155b POST /v1/sql runs CREATE OR REPLACE TABLE AS SELECT too',
          {
            todo: 'the server SQL endpoint answers 501 for the replace ' +
              'form that the in-process session over the same REST ' +
              'catalog runs; dbt-spark emits it for every table model',
          },
          async () => {
            await lake.execute(
              'CREATE OR REPLACE TABLE rowops.gold_revenue AS ' +
                'SELECT region, revenue FROM rowops.gold_revenue',
              sql,
            );
          },
        );
      },
    );

    await t.test(
      '156 a Java-style multi-operation Transaction commits once or never',
      async () => {
        await lake.execute(
          'CREATE TABLE rowops.shipments (id BIGINT, carrier STRING)', sql,
        );
        const id = table('shipments');
        await lake.execute("INSERT INTO shipments VALUES (1, 'dhl')", sql);
        const before = await catalog.loadTableMetadata(id);
        // Schema change, property, and data in one atomic commit.
        await catalog.transaction(id, async (transaction) => {
          await transaction.updateSchema((update) =>
            update.addColumn('weight_kg', 'decimal(8,3)'));
          await transaction.updateProperties({ owner: 'logistics' });
          await transaction.append([
            { id: 2n, carrier: 'ups', weight_kg: '1.250' },
          ]);
        });
        const after = await catalog.loadTableMetadata(id);
        assert.equal(after.metadata['metadata-log'].length,
          before.metadata['metadata-log'].length + 1);
        assert.equal(after.metadata.snapshots.length, 2);
        assert.equal(after.metadata.properties.owner, 'logistics');
        assert.deepEqual(
          await lake.rows('SELECT * FROM shipments ORDER BY id', sql),
          [[1n, 'dhl', null], [2n, 'ups', '1.250']],
        );

        // A failure after staged changes publishes nothing.
        await assert.rejects(
          catalog.transaction(id, async (transaction) => {
            await transaction.updateSchema((update) =>
              update.deleteColumn('carrier'));
            await transaction.append([{ id: 3n, weight_kg: '9.000' }]);
            throw new Error('validation failed after staging');
          }),
          /validation failed after staging/u,
        );
        assert.equal(await pointer(catalog, id), after.metadataLocation);
        // A type error inside the transaction also aborts the schema change.
        await assert.rejects(catalog.transaction(id, async (transaction) => {
          await transaction.updateProperties({ owner: 'nobody' });
          await transaction.append([{ id: 'not-a-long' }]);
        }));
        assert.equal(await pointer(catalog, id), after.metadataLocation);
        assert.equal((await metadataOf(catalog, id)).properties.owner,
          'logistics');
      },
    );
  },
);
