import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  exists,
  farFuture,
  metadataOf,
  startLakehouse,
} from './migration.mjs';

const sortRows = (rows) => [...rows].sort((left, right) =>
  JSON.stringify(left) < JSON.stringify(right) ? -1 : 1);

test(
  '217-222 delete and change-feed semantics the spec pins down',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['deletes'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const files = async (name, column = 'file_path') =>
      (await lake.rows(`SELECT ${column} FROM ${name}.data_files`, sql))
        .map(([value]) => value);

    await t.test(
      '217 equality deletes treat NULL as a value, as the spec requires',
      async () => {
        const id = table('memberships');
        await lake.execute(
          'CREATE TABLE deletes.memberships (tenant STRING, user_id INT, ' +
            "v STRING) TBLPROPERTIES ('format-version'='2')",
          sql,
        );
        await lake.execute(
          "INSERT INTO memberships VALUES ('a', 1, 'x'), ('a', NULL, 'y'), " +
            "(NULL, 2, 'z'), (NULL, NULL, 'w'), ('b', NULL, 'q')",
          sql,
        );
        // Flink upserts keyed by a nullable column write NULL keys.
        await catalog.deleteEqual(id, ['tenant'], [{ tenant: null }]);
        await catalog.deleteEqual(id, ['tenant', 'user_id'],
          [{ tenant: 'a', user_id: null }]);
        const expected = [['a', 1, 'x'], ['b', null, 'q']];
        assert.deepEqual(
          sortRows(await lake.rows('SELECT * FROM memberships', sql)),
          sortRows(expected),
        );
        assert.deepEqual(
          sortRows((await collect(catalog.scan(id)))
            .map(({ tenant, user_id: user, v }) => [tenant, user, v])),
          sortRows(expected),
        );
        // Deletes apply to older data only: a later NULL row survives.
        await lake.execute(
          "INSERT INTO memberships VALUES (NULL, 9, 'late')", sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT v FROM memberships WHERE tenant IS NULL', sql,
          ),
          [['late']],
        );
      },
    );

    await t.test(
      '218 v3 deletion vectors: one live vector per data file',
      async () => {
        await lake.execute(
          'CREATE TABLE deletes.sessions (id INT) TBLPROPERTIES (' +
            "'format-version'='3', 'write.delete.mode'='merge-on-read')",
          sql,
        );
        await lake.execute(
          'INSERT INTO sessions VALUES (1), (2), (3), (4), (5), (6)', sql,
        );
        await lake.execute('DELETE FROM sessions WHERE id = 1', sql);
        await lake.execute('DELETE FROM sessions WHERE id = 2', sql);
        const retrying = async (statement) => {
          for (;;) {
            const response = await lake.sqlRequest(statement,
              { ...sql, mode: 'execute' });
            await response.text();
            if (response.status === 200) {
              return;
            }
            assert.equal(response.status, 409);
          }
        };
        await Promise.all([
          retrying('DELETE FROM sessions WHERE id = 3'),
          retrying('DELETE FROM sessions WHERE id = 4'),
        ]);
        assert.deepEqual(
          await lake.rows('SELECT id FROM sessions ORDER BY id', sql),
          [[5], [6]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT file_format, record_count FROM sessions.delete_files',
            sql,
          ),
          [['PUFFIN', 4n]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT pos FROM sessions.position_deletes ORDER BY pos', sql,
          ),
          [[0n], [1n], [2n], [3n]],
        );
        assert.deepEqual(
          await lake.rows('SELECT SUM(dv_count) FROM sessions.partitions',
            sql),
          [[1n]],
        );
      },
    );

    await t.test(
      '219 equality deletes follow field IDs through promotion and rename',
      async () => {
        const id = table('scores');
        await lake.execute(
          'CREATE TABLE deletes.scores (k INT, v STRING) ' +
            "TBLPROPERTIES ('format-version'='2')",
          sql,
        );
        await lake.execute(
          "INSERT INTO scores VALUES (1, 'a'), (5, 'old'), (7, 'c')", sql,
        );
        await catalog.deleteEqual(id, ['k'], [{ k: 5 }]);
        await lake.execute('ALTER TABLE scores ALTER COLUMN k TYPE BIGINT',
          sql);
        await lake.execute('ALTER TABLE scores RENAME COLUMN k TO key', sql);
        await lake.execute("INSERT INTO scores VALUES (5, 'new')", sql);
        const expected = [[1n, 'a'], [5n, 'new'], [7n, 'c']];
        const read = () => lake.rows('SELECT * FROM scores ORDER BY key', sql);
        assert.deepEqual(await read(), expected);
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'deletes.scores', " +
            'rewrite_all => TRUE)',
          sql,
        );
        assert.deepEqual(await read(), expected);
        assert.deepEqual(
          (await collect(catalog.scan(id)))
            .map(({ key, v }) => [key, v])
            .sort(([left], [right]) => Number(left - right)),
          expected,
        );
      },
    );

    await t.test(
      '220 DELETE and UPDATE with subqueries match a MERGE rewrite',
      async () => {
        await lake.execute(
          'CREATE TABLE deletes.users (id INT, status STRING) ' +
            "TBLPROPERTIES ('format-version'='2')",
          sql,
        );
        await lake.execute('CREATE TABLE deletes.blocklist (id INT)', sql);
        const seed = async () => {
          await lake.execute('DELETE FROM users WHERE id > 0', sql);
          await lake.execute(
            "INSERT INTO users VALUES (1, 'ok'), (2, 'ok'), (3, 'ok'), " +
              "(4, 'ok')",
            sql,
          );
        };
        await lake.execute('INSERT INTO blocklist VALUES (2), (4), (9)', sql);
        const expected = [[1, 'ok'], [3, 'ok']];
        for (const statement of [
          'DELETE FROM users WHERE id IN (SELECT id FROM blocklist)',
          'DELETE FROM users u WHERE EXISTS ' +
            '(SELECT 1 FROM blocklist b WHERE b.id = u.id)',
        ]) {
          await seed();
          const response = await lake.sqlRequest(statement,
            { ...sql, mode: 'execute' });
          await response.text();
          const rows = await lake.rows('SELECT * FROM users ORDER BY id',
            sql);
          if (response.status === 200) {
            assert.deepEqual(rows, expected, statement);
          } else {
            // Spark runs these; refusing is acceptable, half-applying is not.
            assert.ok(response.status === 501 ||
              (response.status >= 400 && response.status < 500),
              `${statement}: ${response.status}`);
            assert.equal(rows.length, 4, statement);
          }
        }
        await seed();
        await lake.execute(
          'MERGE INTO users u USING blocklist b ON u.id = b.id ' +
            'WHEN MATCHED THEN DELETE',
          sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT * FROM users ORDER BY id', sql), expected,
        );
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '221 orphan cleanup spares files only tags, branches, or WAP reach',
      async () => {
        const id = table('archive');
        await lake.execute(
          'CREATE TABLE deletes.archive (id INT) ' +
            "TBLPROPERTIES ('format-version'='2')",
          sql,
        );
        await lake.execute('INSERT INTO archive VALUES (1)', sql);
        const [tagOnly] = await files('archive');
        await lake.execute('ALTER TABLE archive CREATE TAG audit', sql);
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'deletes.archive', " +
            'rewrite_all => TRUE)',
          sql,
        );
        await lake.execute('INSERT INTO archive VALUES (2)', sql);
        await lake.execute(
          "CALL system.expire_snapshots(table => 'deletes.archive', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        await lake.execute('ALTER TABLE archive CREATE BRANCH dev', sql);
        await lake.execute(
          'INSERT INTO deletes.archive.branch_dev VALUES (3)', sql,
        );
        const devFiles = (await lake.rows(
          "SELECT file_path FROM archive.all_data_files", sql,
        )).map(([path]) => path);
        // A Spark WAP job staged a snapshot that no ref points at yet.
        await catalog.append(id, [{ id: 4 }],
          { stageOnly: true, wapId: 'nightly-42' });
        const staged = (await metadataOf(catalog, id)).snapshots
          .find((snapshot) => snapshot.summary?.['wap.id'] === 'nightly-42');
        assert.ok(staged);
        const before = new Set([tagOnly, ...devFiles]);
        await lake.execute(
          "CALL system.remove_orphan_files(table => 'deletes.archive', " +
            'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)',
          sql,
        );
        for (const file of before) {
          assert.equal(await exists(file), true, file);
        }
        const version = (clause) => lake.rows(
          `SELECT id FROM archive ${clause} ORDER BY id`, sql,
        );
        assert.deepEqual(await version("VERSION AS OF 'audit'"), [[1]]);
        assert.deepEqual(await version("VERSION AS OF 'dev'"), [[1], [2],
          [3]]);
        assert.deepEqual(
          await version(`VERSION AS OF ${staged['snapshot-id']}`),
          [[1], [2], [4]],
        );
        assert.deepEqual(await version(''), [[1], [2]]);
        // Once nothing reaches them, they become collectible.
        await lake.execute('ALTER TABLE archive DROP TAG audit', sql);
        await lake.execute(
          "CALL system.expire_snapshots(table => 'deletes.archive', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        await lake.execute(
          "CALL system.remove_orphan_files(table => 'deletes.archive', " +
            'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)',
          sql,
        );
        assert.equal(await exists(tagOnly), false);
        assert.deepEqual(await version("VERSION AS OF 'dev'"), [[1], [2],
          [3]]);
      },
    );

    await t.test(
      '222 change feeds skip compaction and manifest rewrites',
      async () => {
        const id = table('inventory');
        await lake.execute(
          'CREATE TABLE deletes.inventory (sku INT NOT NULL, qty INT) ' +
            "TBLPROPERTIES ('format-version'='3', " +
            "'write.delete.mode'='merge-on-read')",
          sql,
        );
        await lake.execute('INSERT INTO inventory VALUES (1, 10)', sql);
        const start = (await metadataOf(catalog, id))['current-snapshot-id'];
        await lake.execute('INSERT INTO inventory VALUES (2, 20), (3, 30)',
          sql);
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'deletes.inventory', " +
            'rewrite_all => TRUE)',
          sql,
        );
        await lake.execute(
          "CALL system.rewrite_manifests('deletes.inventory')", sql,
        );
        await lake.execute('DELETE FROM inventory WHERE sku = 2', sql);
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'deletes.inventory', " +
            'rewrite_all => TRUE)',
          sql,
        );
        await lake.execute('INSERT INTO inventory VALUES (4, 40)', sql);
        const end = (await metadataOf(catalog, id))['current-snapshot-id'];
        const { columns, rows } = await lake.query(
          'SELECT * FROM TABLE_CHANGES(inventory, $1, $2)',
          { ...sql, parameters: [start, end] },
        );
        const changeType = columns.find((name) => /change_type/u.test(name));
        assert.ok(changeType, String(columns));
        const changes = rows.map((row) => [
          row[columns.indexOf(changeType)], row[columns.indexOf('sku')],
        ]).sort(([leftType, left], [rightType, right]) =>
          left - right || (leftType < rightType ? -1 : 1));
        // Compaction and manifest rewrites are not changes to a consumer.
        assert.deepEqual(changes, [
          ['INSERT', 2], ['DELETE', 2], ['INSERT', 3], ['INSERT', 4],
        ].sort(([leftType, left], [rightType, right]) =>
          left - right || (leftType < rightType ? -1 : 1)));
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*) FROM TABLE_APPENDS(inventory, $1, $2)',
            { ...sql, parameters: [start, end] },
          ),
          [[3n]],
        );
      },
    );
  },
);
