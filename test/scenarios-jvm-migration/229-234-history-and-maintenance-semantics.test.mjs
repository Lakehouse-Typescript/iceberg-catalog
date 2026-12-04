import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  farFuture,
  filesUnder,
  icebergSink,
  metadataOf,
  seededRandom,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

const pause = (ms = 6) => new Promise((resolve) => setTimeout(resolve, ms));
const iso = (ms) => new Date(Number(ms)).toISOString();

test(
  '229-234 history, retention, and layout rules from Iceberg Java',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['history'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const ids = async (query, options = sql) =>
      (await lake.rows(query, options)).map(([value]) => value);

    await t.test(
      '229 time travel after a rollback follows the history log',
      async () => {
        const id = table('prices');
        await lake.execute('CREATE TABLE history.prices (id INT)', sql);
        await lake.execute('INSERT INTO prices VALUES (1)', sql);
        const s1 = (await metadataOf(catalog, id))['current-snapshot-id'];
        await pause();
        await lake.execute('INSERT INTO prices VALUES (2)', sql);
        await pause();
        await lake.execute(
          `CALL system.rollback_to_snapshot('history.prices', ${s1})`, sql,
        );
        await pause();
        await lake.execute('INSERT INTO prices VALUES (3)', sql);
        const log = (await metadataOf(catalog, id))['snapshot-log']
          .map((entry) => Number(entry['timestamp-ms']));
        assert.equal(log.length, 4);
        const asOf = (ms) => ids(
          `SELECT id FROM prices TIMESTAMP AS OF '${iso(ms)}' ORDER BY id`,
        );
        // Java's snapshotIdAsOfTime reads the history log, so the window
        // where the rolled-back snapshot was current still answers with it.
        assert.deepEqual(await asOf(log[1]), [1, 2]);
        assert.deepEqual(await asOf(log[2]), [1]);
        assert.deepEqual(await asOf(log[3]), [1, 3]);
        // rollback_to_timestamp only picks ancestors of the current state.
        await lake.execute(
          "CALL system.rollback_to_timestamp('history.prices', " +
            `TIMESTAMP '${iso(log[1] + 1)}')`,
          sql,
        );
        assert.equal((await metadataOf(catalog, id))['current-snapshot-id'],
          s1);
        assert.deepEqual(await ids('SELECT id FROM prices'), [1]);
      },
    );

    await t.test(
      '230 expiry can prune schemas and specs no retained snapshot uses',
      async (t) => {
        const id = table('evolving');
        await lake.execute(
          'CREATE TABLE history.evolving (id INT, a STRING) ' +
            'PARTITIONED BY (a)',
          sql,
        );
        await lake.execute("INSERT INTO evolving VALUES (1, 'x')", sql);
        await lake.execute('ALTER TABLE evolving CREATE TAG genesis', sql);
        for (const [index, column] of ['b', 'c', 'd'].entries()) {
          await lake.execute(
            `ALTER TABLE evolving ADD COLUMN ${column} INT`, sql,
          );
          await lake.execute(
            'ALTER TABLE evolving REPLACE PARTITION FIELD ' +
              `${index === 0 ? 'a' : ['b', 'c'][index - 1]} WITH ${column}`,
            sql,
          );
          await lake.execute(
            `INSERT INTO evolving (id, ${column}) VALUES (${index + 2}, 1)`,
            sql,
          );
        }
        const before = await metadataOf(catalog, id);
        assert.equal(before.schemas.length, 4);
        assert.equal(before['partition-specs'].length, 4);
        // Plain expiry keeps every schema and spec, as Java does.
        await lake.execute(
          "CALL system.expire_snapshots(table => 'history.evolving', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        assert.equal((await metadataOf(catalog, id)).schemas.length, 4);

        await t.test(
          '230b clean_expired_metadata prunes what no snapshot uses',
          {
            todo: 'Spark 1.8+ passes clean_expired_metadata => true; the ' +
              'SQL procedure has no such argument and the REST client ' +
              'refuses cleanExpiredMetadata without a metadata location ' +
              'guard, so unused schemas and specs pile up forever',
          },
          async () => {
            await lake.execute(
              "CALL system.expire_snapshots(table => 'history.evolving', " +
                `older_than => ${farFuture}, retain_last => 1, ` +
                'clean_expired_metadata => TRUE)',
              sql,
            );
            const after = await metadataOf(catalog, id);
            const used = new Set(after.snapshots
              .map((snapshot) => snapshot['schema-id']));
            used.add(after['current-schema-id']);
            assert.deepEqual(
              after.schemas.map((schema) => schema['schema-id']).sort(),
              [...used].sort(),
            );
            // The genesis tag keeps the first schema alive.
            assert.ok(used.has(0));
            assert.ok(after['partition-specs'].length < 4);
          },
        );
        await assert.rejects(
          catalog.expireSnapshots(id, {
            olderThan: Date.now() + 60_000, retainLast: 1,
            cleanExpiredMetadata: true,
          }),
          /metadata location guard/u,
        );
        assert.deepEqual(
          (await lake.query("SELECT * FROM evolving VERSION AS OF 'genesis'",
            sql)).columns,
          ['id', 'a'],
        );
        assert.deepEqual(
          await ids('SELECT id FROM evolving ORDER BY id'), [1, 2, 3, 4],
        );
      },
    );

    await t.test(
      '231 streaming appends merge manifests when Java properties ask',
      async () => {
        const counts = {};
        for (const merge of [false, true]) {
          const name = merge ? 'clicks_merged' : 'clicks_unmerged';
          const id = table(name);
          await catalog.createTable(id, bronzeSchema([
            { name: 'url', required: true, type: 'string' },
          ]), {
            formatVersion: 2,
            properties: {
              'commit.manifest-merge.enabled': String(merge),
              'commit.manifest.min-count-to-merge': '4',
            },
          });
          const topic = new Topic(name, `${name}-1`, 2);
          const map = withEnvelope((record) => ({ url: record.value }));
          for (let batch = 0; batch < 20; batch += 1) {
            await icebergSink(catalog, id, topic.source(), map).sink
              .processBatch(topic.burst(2, (index) => `/${batch}/${index}`));
          }
          counts[name] = (await lake.rows(
            `SELECT COUNT(*) FROM ${name}.manifests`, sql,
          ))[0][0];
          assert.deepEqual(
            await lake.rows(`SELECT COUNT(*) FROM ${name}`, sql), [[40n]],
          );
          const replay = await icebergSink(catalog, id, topic.source(), map)
            .sink.processBatch(topic.log);
          assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        }
        assert.equal(counts.clicks_unmerged, 20n);
        assert.ok(counts.clicks_merged <= 4n,
          `merged table kept ${counts.clicks_merged} manifests`);
        await lake.execute(
          "CALL system.rewrite_manifests('history.clicks_unmerged')", sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM clicks_unmerged.manifests',
            sql),
          [[1n]],
        );
      },
    );

    await t.test(
      '232 compaction honors write.target-file-size-bytes',
      async () => {
        await lake.execute(
          'CREATE TABLE history.blobs (id INT, body STRING) TBLPROPERTIES (' +
            "'write.target-file-size-bytes'='16384')",
          sql,
        );
        // Incompressible bodies, so compressed sizes stay near raw sizes.
        const random = seededRandom(232);
        const noise = () => Array.from({ length: 160 }, () =>
          random.integer(0, 15).toString(16)).join('');
        let next = 0;
        for (let batch = 0; batch < 12; batch += 1) {
          const values = Array.from({ length: 40 }, () => {
            next += 1;
            return `(${next}, '${noise()}')`;
          });
          await lake.execute(`INSERT INTO blobs VALUES ${values.join(', ')}`,
            sql);
        }
        const sizes = async () => (await lake.rows(
          'SELECT file_size_in_bytes FROM blobs.data_files', sql,
        )).map(([size]) => Number(size));
        const total = (await sizes()).reduce((sum, size) => sum + size, 0);
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'history.blobs', " +
            'rewrite_all => TRUE)',
          sql,
        );
        const compacted = await sizes();
        assert.ok(compacted.length >= 2,
          `one ${compacted[0]}-byte file for a 16 KiB target`);
        assert.ok(compacted.length <= Math.ceil(total / 16_384) + 2,
          String(compacted));
        assert.ok(Math.max(...compacted) <= 16_384 * 2, String(compacted));
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*), SUM(id) FROM blobs', sql),
          [[480n, BigInt(480 * 481 / 2)]],
        );
      },
    );

    await t.test(
      '233 Spark write-audit-publish with wap.id staged snapshots',
      async () => {
        const id = table('daily_report');
        await lake.execute(
          'CREATE TABLE history.daily_report (day STRING, total INT) ' +
            "TBLPROPERTIES ('write.wap.enabled'='true')",
          sql,
        );
        await lake.execute("INSERT INTO daily_report VALUES ('d1', 10)", sql);
        // spark.wap.id=job-42: the write is staged, not published.
        await catalog.append(id, [{ day: 'd2', total: 20 }],
          { stageOnly: true, wapId: 'job-42' });
        const staged = (await metadataOf(catalog, id)).snapshots
          .find((snapshot) => snapshot.summary?.['wap.id'] === 'job-42');
        assert.deepEqual(await ids('SELECT day FROM daily_report'), ['d1']);
        assert.deepEqual(
          await lake.rows(
            "SELECT snapshot_id FROM daily_report.snapshots WHERE " +
              "summary['wap.id'] = 'job-42'",
            sql,
          ),
          [[staged['snapshot-id']]],
        );
        // The audit reads the staged snapshot directly.
        assert.deepEqual(
          await lake.rows(
            'SELECT SUM(total) FROM daily_report VERSION AS OF $1',
            { ...sql, parameters: [staged['snapshot-id']] },
          ),
          [[30n]],
        );
        // Meanwhile another job publishes to main.
        await lake.execute("INSERT INTO daily_report VALUES ('d0', 5)", sql);
        await catalog.cherryPick(id, staged['snapshot-id']);
        const published = (await metadataOf(catalog, id)).snapshots
          .find((snapshot) =>
            snapshot.summary?.['published-wap-id'] === 'job-42');
        assert.ok(published);
        assert.deepEqual(
          await ids('SELECT day FROM daily_report ORDER BY day'),
          ['d0', 'd1', 'd2'],
        );
        // Publishing job-42 twice would double-count the day.
        await catalog.append(id, [{ day: 'd2', total: 20 }],
          { stageOnly: true, wapId: 'job-42' });
        const retry = (await metadataOf(catalog, id)).snapshots
          .filter((snapshot) => snapshot.summary?.['wap.id'] === 'job-42')
          .at(-1);
        await assert.rejects(catalog.cherryPick(id, retry['snapshot-id']),
          /already published/u);
        await assert.rejects(catalog.cherryPick(id, staged['snapshot-id']),
          /already published/u);
        assert.deepEqual(
          await lake.rows('SELECT SUM(total) FROM daily_report', sql),
          [[35n]],
        );
      },
    );

    await t.test(
      '234 a ref-graph puzzle: rollback, divergence, and safe expiry',
      async () => {
        const id = table('graph');
        await lake.execute('CREATE TABLE history.graph (id INT)', sql);
        const head = async () => (await metadataOf(catalog, id))
          ['current-snapshot-id'];
        await lake.execute('INSERT INTO graph VALUES (1)', sql);
        const s1 = await head();
        await lake.execute('ALTER TABLE graph CREATE TAG first', sql);
        await lake.execute('INSERT INTO graph VALUES (2)', sql);
        await lake.execute('ALTER TABLE graph CREATE BRANCH feature', sql);
        await lake.execute('INSERT INTO graph VALUES (3)', sql);
        await lake.execute('INSERT INTO history.graph.branch_feature ' +
          'VALUES (20)', sql);
        await lake.execute('INSERT INTO history.graph.branch_feature ' +
          'VALUES (21)', sql);
        await lake.execute(
          `CALL system.rollback_to_snapshot('history.graph', ${s1})`, sql,
        );
        await lake.execute('INSERT INTO graph VALUES (4)', sql);
        // feature does not descend from main any more.
        const refused = await lake.sqlFailure(
          "CALL system.fast_forward('history.graph', 'main', 'feature')",
          { ...sql, mode: 'execute' },
        );
        assert.equal(refused.status, 400);
        // Java's ManageSnapshots.setCurrentSnapshot may jump anywhere.
        const feature = (await metadataOf(catalog, id)).refs.feature
          ['snapshot-id'];
        await catalog.setCurrentSnapshot(id, feature);
        assert.deepEqual(await ids('SELECT id FROM graph ORDER BY id'),
          [1, 2, 20, 21]);
        const location = (await metadataOf(catalog, id)).location;
        await lake.execute(
          "CALL system.expire_snapshots(table => 'history.graph', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        await lake.execute(
          "CALL system.remove_orphan_files(table => 'history.graph', " +
            'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)',
          sql,
        );
        const kept = new Set((await metadataOf(catalog, id)).snapshots
          .map((snapshot) => snapshot['snapshot-id']));
        assert.ok(kept.has(s1), 'the tag lost its snapshot');
        assert.ok(kept.has(feature));
        assert.deepEqual(
          await ids("SELECT id FROM graph VERSION AS OF 'first'"), [1],
        );
        assert.deepEqual(await ids('SELECT id FROM graph ORDER BY id'),
          [1, 2, 20, 21]);
        await lake.execute('ALTER TABLE graph DROP TAG first', sql);
        await lake.execute(
          "CALL system.expire_snapshots(table => 'history.graph', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        await lake.execute(
          "CALL system.remove_orphan_files(table => 'history.graph', " +
            'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)',
          sql,
        );
        // Row 1 lives on in feature's files even after s1 is gone.
        assert.deepEqual(await ids('SELECT id FROM graph ORDER BY id'),
          [1, 2, 20, 21]);
        assert.ok((await filesUnder(location)).length > 0);
      },
    );
  },
);
