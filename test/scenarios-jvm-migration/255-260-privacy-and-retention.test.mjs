import assert from 'node:assert/strict';
import { readFile, rm } from 'node:fs/promises';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  collect,
  exists,
  farFuture,
  filesUnder,
  head,
  metadataOf,
  pointer,
  snapshotSummaries,
  startLakehouse,
} from './migration.mjs';

// Erasure requests, retention jobs, and legal holds. A delete in Iceberg is
// a new snapshot; the bytes stay on disk until compaction, expiry, and
// orphan cleanup agree that nothing reaches them. These cases look at the
// files themselves, not just query results.
const victim = 'aaa.victim@example.com';
// Column bounds keep the first 16 characters of a string by default.
const victimPrefix = victim.slice(0, 16);

/** Files under a location whose raw bytes contain `needle`. */
async function filesContaining(location, needle) {
  const bytes = Buffer.from(needle);
  const hits = [];
  for (const path of await filesUnder(location)) {
    if ((await readFile(path)).includes(bytes)) {
      hits.push(path);
    }
  }
  return hits;
}

const plainFiles = "'write.parquet.compression-codec'='uncompressed'";

test(
  '255-260 erasure, retention, and the bytes left behind',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['privacy'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const location = async (name) =>
      (await metadataOf(catalog, table(name))).location;
    const purgeUnreachable = async (name) => {
      await lake.execute(
        `CALL system.expire_snapshots(table => 'privacy.${name}', ` +
          `older_than => ${farFuture}, retain_last => 1)`,
        sql,
      );
      await lake.execute(
        `CALL system.remove_orphan_files(table => 'privacy.${name}', ` +
          'older_than => CURRENT_TIMESTAMP)',
        sql,
      );
    };

    await t.test(
      '255 equality-delete erasure keeps the PII on disk until cleanup',
      async () => {
        await lake.execute(
          'CREATE TABLE privacy.customers (id INT, email STRING) ' +
            "TBLPROPERTIES ('write.delete.mode'='merge-on-read', " +
            `${plainFiles})`,
          sql,
        );
        await lake.execute(
          `INSERT INTO customers VALUES (1, '${victim}'), ` +
            "(2, 'bob@example.com'), (3, 'carol@example.com')",
          sql,
        );
        await lake.execute(
          "INSERT INTO customers VALUES (4, 'dave@example.com'), " +
            "(5, 'erin@example.com')",
          sql,
        );
        const id = table('customers');
        const root = await location('customers');
        const beforeDelete = await head(catalog, id);
        const dataHits = await filesContaining(root, victim);
        assert.ok(dataHits.length >= 1, 'the data file holds the email');

        // A Flink-style equality delete by email: the delete file stores
        // the erased value itself.
        await catalog.deleteEqual(id, ['email'], [{ email: victim }]);
        assert.deepEqual(
          await lake.rows('SELECT id FROM customers ORDER BY id', sql),
          [[2], [3], [4], [5]],
        );
        const afterDelete = await filesContaining(root, victim);
        assert.ok(afterDelete.length > dataHits.length,
          'the equality delete file should hold the erased email');
        // Time travel still shows the row.
        assert.deepEqual(await lake.rows(
          `SELECT id FROM customers VERSION AS OF ${beforeDelete} ` +
            `WHERE email = '${victim}'`,
          sql,
        ), [[1]]);

        // Rewrite the data, drop the now-dangling delete file, expire the
        // history that reaches either, and sweep what is left.
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'privacy.customers', " +
            'rewrite_all => TRUE)',
          sql,
        );
        await catalog.removeDanglingDeletes(id);
        await purgeUnreachable('customers');
        assert.deepEqual(await filesContaining(root, victim), []);
        assert.deepEqual(await filesContaining(root, victimPrefix), []);
        assert.deepEqual(
          await lake.rows('SELECT id FROM customers ORDER BY id', sql),
          [[2], [3], [4], [5]],
        );
        const { status, error } = await lake.sqlFailure(
          `SELECT * FROM customers VERSION AS OF ${beforeDelete}`, sql,
        );
        assert.equal(status, 404);
        assert.equal(error.code, 'SNAPSHOT_NOT_FOUND');
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '256 nested PII is redacted field by field through the client',
      async (t) => {
        const id = table('people');
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', required: true, type: 'int' },
            {
              id: 2, name: 'contact', required: false,
              type: {
                type: 'struct',
                fields: [
                  { id: 4, name: 'name', required: false, type: 'string' },
                  { id: 5, name: 'email', required: false, type: 'string' },
                ],
              },
            },
            {
              id: 3, name: 'emails', required: false,
              type: {
                type: 'list', 'element-id': 6, element: 'string',
                'element-required': false,
              },
            },
          ],
        }, {
          properties: { 'write.parquet.compression-codec': 'uncompressed' },
        });
        await catalog.append(id, [
          {
            id: 1, contact: { name: 'Vic', email: victim },
            emails: [victim, 'vic@work.example'],
          },
          {
            id: 2, contact: { name: 'Bob', email: 'bob@example.com' },
            emails: ['bob@example.com'],
          },
        ]);
        await catalog.updateWhere(id, { op: 'eq', column: 'id', value: 1 },
          (row) => ({
            contact: { ...row.contact, email: null },
            emails: row.emails.filter((email) => email !== victim),
          }));
        const rows = await collect(catalog.scan(id));
        rows.sort((left, right) => left.id - right.id);
        assert.deepEqual(rows, [
          {
            id: 1, contact: { name: 'Vic', email: null },
            emails: ['vic@work.example'],
          },
          {
            id: 2, contact: { name: 'Bob', email: 'bob@example.com' },
            emails: ['bob@example.com'],
          },
        ]);
        await purgeUnreachable('people');
        assert.deepEqual(await filesContaining(await location('people'),
          victim), []);

        await t.test(
          '256b Spark nested redaction SQL runs',
          async () => {
            await lake.execute(
              "UPDATE people SET contact = named_struct('name', " +
                "contact.name, 'email', CAST(NULL AS STRING)) WHERE id = 2",
              sql,
            );
            await lake.execute(
              "UPDATE people SET emails = array_remove(emails, " +
                "'bob@example.com') WHERE id = 2",
              sql,
            );
            assert.deepEqual(await lake.rows(
              'SELECT contact.email, size(emails) FROM people WHERE id = 2',
              sql,
            ), [[null, 0]]);
          },
        );
      },
    );

    await t.test(
      '257 retention deletes stay inside the partitions they match',
      async (t) => {
        await lake.execute(
          'CREATE TABLE privacy.events (id BIGINT, ts TIMESTAMP, ' +
            'status STRING) PARTITIONED BY (days(ts)) ' +
            "TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
          sql,
        );
        await lake.execute(
          'INSERT INTO events VALUES ' +
            "(1, TIMESTAMP '2026-01-01 06:00:00', 'active'), " +
            "(2, TIMESTAMP '2026-01-01 18:00:00', 'active'), " +
            "(3, TIMESTAMP '2026-01-02 06:00:00', 'active'), " +
            "(4, TIMESTAMP '2026-01-02 18:00:00', 'active'), " +
            "(5, TIMESTAMP '2026-01-03 06:00:00', 'active'), " +
            "(6, TIMESTAMP '2026-01-03 18:00:00', 'active'), " +
            "(7, TIMESTAMP '2026-01-04 06:00:00', 'active'), " +
            "(8, TIMESTAMP '2026-01-04 18:00:00', 'active'), " +
            "(9, TIMESTAMP '2026-01-05 06:00:00', 'expired'), " +
            "(10, TIMESTAMP '2026-01-05 18:00:00', 'expired')",
          sql,
        );
        const id = table('events');
        const last = async () => (await snapshotSummaries(catalog, id)).at(-1);
        const fileCounts = async () => lake.rows(
          'SELECT content, COUNT(*) FROM events.files GROUP BY content ' +
            'ORDER BY content',
          sql,
        );
        assert.deepEqual(await fileCounts(), [[0, 5n]]);
        const deletes = [
          // Midnight: exactly two whole day partitions.
          ["ts < TIMESTAMP '2026-01-03 00:00:00'", '2'],
          // Noon: splits one partition and touches only that one.
          ["ts < TIMESTAMP '2026-01-03 12:00:00'", '1'],
          // Every row of one file matches by that file's min/max.
          ["status = 'expired'", '1'],
        ];
        for (const [where, partitions] of deletes) {
          await lake.execute(`DELETE FROM events WHERE ${where}`, sql);
          const { operation, summary } = await last();
          assert.equal(operation, 'delete', where);
          assert.equal(summary['changed-partition-count'], partitions, where);
        }
        assert.deepEqual(
          await lake.rows('SELECT id FROM events ORDER BY id', sql),
          [[6n], [7n], [8n]],
        );
        lake.assertNoServerErrors();

        await t.test(
          '257b partition-aligned deletes drop files instead of masking rows',
          async () => {
            await lake.execute(
              'CREATE TABLE privacy.events_daily (id BIGINT, day DATE) ' +
                'PARTITIONED BY (day) ' +
                "TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
              sql,
            );
            await lake.execute(
              "INSERT INTO events_daily VALUES (1, DATE '2026-01-01'), " +
                "(2, DATE '2026-01-02'), (3, DATE '2026-01-03')",
              sql,
            );
            await lake.execute(
              "DELETE FROM events_daily WHERE day < DATE '2026-01-03'", sql,
            );
            const { summary } = (await snapshotSummaries(catalog,
              table('events_daily'))).at(-1);
            assert.equal(summary['deleted-data-files'], '2');
            assert.equal(summary['added-delete-files'] ?? '0', '0');
          },
        );
      },
    );

    await t.test(
      '258 time travel into erased history fails instead of answering',
      async () => {
        await lake.execute('CREATE TABLE privacy.audit (id INT)', sql);
        const id = table('audit');
        const snapshots = [];
        for (const value of [1, 2, 3]) {
          await lake.execute(`INSERT INTO audit VALUES (${value})`, sql);
          snapshots.push(await head(catalog, id));
          await new Promise((resolve) => setTimeout(resolve, 5));
        }
        const firstMs = Number((await metadataOf(catalog, id)).snapshots
          .find((snapshot) => snapshot['snapshot-id'] === snapshots[0])[
            'timestamp-ms']);
        await lake.execute(
          "CALL system.expire_snapshots(table => 'privacy.audit', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        const before = await pointer(catalog, id);
        const failures = [
          `SELECT * FROM audit VERSION AS OF ${snapshots[0]}`,
          'SELECT * FROM audit TIMESTAMP AS OF ' +
            `'${new Date(firstMs + 1).toISOString()}'`,
          `SELECT * FROM TABLE_CHANGES(audit, ${snapshots[0]}, ` +
            `${snapshots[2]})`,
          `SELECT * FROM TABLE_APPENDS(audit, ${snapshots[0]}, ` +
            `${snapshots[2]})`,
        ];
        for (const query of failures) {
          const { status } = await lake.sqlFailure(query, sql);
          assert.ok(status >= 400 && status < 500, `${query}: ${status}`);
        }
        const rollback = await lake.sqlFailure(
          "CALL system.rollback_to_snapshot('privacy.audit', " +
            `${snapshots[0]})`,
          { ...sql, mode: 'execute' },
        );
        assert.ok(rollback.status >= 400 && rollback.status < 500);
        assert.equal(await pointer(catalog, id), before);
        assert.deepEqual(
          await lake.rows('SELECT id FROM audit ORDER BY id', sql),
          [[1], [2], [3]],
        );
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '259 erasure has to reach every branch and tag',
      async () => {
        await lake.execute(
          'CREATE TABLE privacy.members (id INT, email STRING) ' +
            "TBLPROPERTIES ('write.delete.mode'='copy-on-write', " +
            `${plainFiles})`,
          sql,
        );
        await lake.execute(
          `INSERT INTO members VALUES (1, '${victim}'), ` +
            "(2, 'bob@example.com')",
          sql,
        );
        await lake.execute('ALTER TABLE members CREATE BRANCH audit', sql);
        await lake.execute('ALTER TABLE members CREATE TAG year_end', sql);
        await lake.execute(
          "INSERT INTO members VALUES (3, 'carol@example.com')", sql,
        );
        await lake.execute(
          "INSERT INTO members.branch_audit VALUES (4, 'dave@example.com')",
          sql,
        );
        const root = await location('members');
        const remaining = async () => (await filesContaining(root, victim))
          .length;

        await lake.execute(`DELETE FROM members WHERE email = '${victim}'`,
          sql);
        await purgeUnreachable('members');
        assert.ok(await remaining() > 0, 'the branch and tag keep the row');

        await lake.execute(
          `DELETE FROM members.branch_audit WHERE email = '${victim}'`, sql,
        );
        await purgeUnreachable('members');
        assert.ok(await remaining() > 0, 'the tag still keeps the row');
        assert.deepEqual(await lake.rows(
          "SELECT id FROM members VERSION AS OF 'year_end' ORDER BY id", sql,
        ), [[1], [2]]);

        await lake.execute('ALTER TABLE members DROP TAG year_end', sql);
        await purgeUnreachable('members');
        assert.equal(await remaining(), 0);
        assert.deepEqual(await filesContaining(root, victimPrefix), []);
        assert.deepEqual(
          await lake.rows('SELECT id FROM members ORDER BY id', sql),
          [[2], [3]],
        );
        assert.deepEqual(await lake.rows(
          'SELECT id FROM members.branch_audit ORDER BY id', sql,
        ), [[2], [4]]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '260 orphan cleanup and a writer that has not committed yet',
      async () => {
        await lake.execute('CREATE TABLE privacy.inflight (id INT)', sql);
        await lake.execute('INSERT INTO inflight VALUES (1), (2)', sql);
        const id = table('inflight');
        const live = async () => (await lake.rows(
          'SELECT file_path FROM inflight.files', sql,
        )).map(([path]) => path);
        const twoDaysAgo = new Date(Date.now() - 2 * 86_400_000)
          .toISOString();

        // Java's default window keeps files a running writer has written
        // but not committed.
        await catalog.transaction(id, async (transaction) => {
          await transaction.append([{ id: 3 }]);
          await lake.execute(
            "CALL system.remove_orphan_files(table => 'privacy.inflight', " +
              `older_than => TIMESTAMP '${twoDaysAgo}')`,
            sql,
          );
        });
        for (const path of await live()) {
          assert.ok(await exists(path), `${path} is gone`);
        }
        assert.deepEqual(
          await lake.rows('SELECT id FROM inflight ORDER BY id', sql),
          [[1], [2], [3]],
        );

        // A data file that disappears anyway fails reads loudly rather
        // than shrinking the answer.
        await lake.execute('CREATE TABLE privacy.lost (id INT)', sql);
        await lake.execute('INSERT INTO lost VALUES (1)', sql);
        await lake.execute('INSERT INTO lost VALUES (2)', sql);
        const [lostFile] = (await lake.rows(
          'SELECT file_path FROM lost.files WHERE record_count = 1 ' +
            'ORDER BY file_path LIMIT 1',
          sql,
        )).map(([path]) => path);
        await rm(fileURLToPath(lostFile));
        const response = await lake.sqlRequest('SELECT id FROM lost', sql);
        const body = await response.text();
        assert.notEqual(response.status, 200, `answered ${body}`);
        lake.takeServerErrors();

        // Spark refuses older_than within 24 hours. Here the call runs and
        // sweeps the running writer's staged files, but the catalog refuses
        // the snapshot that would reference them: the writer fails, the
        // table does not rot.
        const before = await pointer(catalog, id);
        await assert.rejects(
          catalog.transaction(id, async (transaction) => {
            await transaction.append([{ id: 4 }]);
            await lake.execute(
              'CALL system.remove_orphan_files(table => ' +
                "'privacy.inflight', older_than => CURRENT_TIMESTAMP)",
              sql,
            );
          }),
          /missing manifest list/u,
        );
        assert.equal(await pointer(catalog, id), before);
        for (const path of await live()) {
          assert.ok(await exists(path),
            `the table references deleted file ${path}`);
        }
        assert.deepEqual(
          await lake.rows('SELECT id FROM inflight ORDER BY id', sql),
          [[1], [2], [3]],
        );
        lake.takeServerErrors();
      },
    );
  },
);
