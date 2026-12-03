import assert from 'node:assert/strict';
import { copyFile, utimes } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  collect,
  exists,
  farFuture,
  filesUnder,
  icebergSink,
  metadataOf,
  rejectsWithoutSideEffects,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

test(
  '145-150 table operations from the Iceberg Java playbook',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['ops'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace, { owner: 'platform' });
    const insertBatches = async (name, batches, size = 2) => {
      for (let batch = 0; batch < batches; batch += 1) {
        const values = Array.from({ length: size }, (_, index) =>
          `(${batch * size + index})`);
        await lake.execute(`INSERT INTO ${name} VALUES ${values.join(', ')}`,
          sql);
      }
    };

    await t.test(
      '145 gc.enabled=false protects files that another table may share',
      async () => {
        const id = table('shared_events');
        await lake.execute('CREATE TABLE ops.shared_events (id BIGINT)', sql);
        await insertBatches('shared_events', 3);
        const metadata = await metadataOf(catalog, id);
        // A file another table's `snapshot` procedure would reference.
        const [dataFile] = (await lake.rows(
          'SELECT file_path FROM shared_events.data_files', sql,
        ))[0];
        const borrowed = join(dirname(fileURLToPath(dataFile)),
          'borrowed-from-source.parquet');
        await copyFile(fileURLToPath(dataFile), borrowed);
        const old = new Date(Date.now() - 30 * 86_400_000);
        await utimes(borrowed, old, old);
        await lake.execute(
          "ALTER TABLE shared_events SET TBLPROPERTIES ('gc.enabled'='false')",
          sql,
        );
        const before = await filesUnder(metadata.location);

        await rejectsWithoutSideEffects(lake, catalog, id, [
          "CALL system.expire_snapshots(table => 'ops.shared_events', " +
            `older_than => ${farFuture}, retain_last => 1)`,
        ], { status: 400, code: 'INVALID_OPERATION' }, sql);
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "CALL system.remove_orphan_files(table => 'ops.shared_events', " +
            `older_than => ${farFuture}, dry_run => FALSE)`,
          "CALL system.remove_orphan_files(table => 'ops.shared_events', " +
            `older_than => ${farFuture}, dry_run => TRUE)`,
        ], { status: 400, code: 'INVALID_ARGUMENT' }, sql);
        await assert.rejects(catalog.removeOrphanFiles(id, {
          olderThan: Date.now(), dryRun: false,
        }));
        assert.deepEqual(await filesUnder(metadata.location), before);

        await lake.execute(
          "ALTER TABLE shared_events SET TBLPROPERTIES ('gc.enabled'='true')",
          sql,
        );
        await lake.execute(
          "CALL system.expire_snapshots(table => 'ops.shared_events', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM shared_events.snapshots', sql),
          [[1n]],
        );
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM shared_events', sql), [[6n]],
        );
        await lake.execute(
          "CALL system.remove_orphan_files(table => 'ops.shared_events', " +
            'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)',
          sql,
        );
        assert.equal(await exists(borrowed), false);
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM shared_events', sql), [[6n]],
        );
      },
    );

    await t.test(
      '146 metadata cleanup properties and mixed data file formats',
      async () => {
        const id = table('audit_log');
        await lake.execute(
          'CREATE TABLE ops.audit_log (id BIGINT) TBLPROPERTIES (' +
            "'write.metadata.delete-after-commit.enabled'='true', " +
            "'write.metadata.previous-versions-max'='2', " +
            "'write.format.default'='orc')",
          sql,
        );
        await insertBatches('audit_log', 2);
        const first = (await metadataOf(catalog, id)).snapshots[0]
          ['snapshot-id'];
        await lake.execute(
          "ALTER TABLE audit_log SET TBLPROPERTIES " +
            "('write.format.default'='avro')",
          sql,
        );
        await lake.execute('INSERT INTO audit_log VALUES (100), (101)', sql);
        await lake.execute(
          "ALTER TABLE audit_log SET TBLPROPERTIES " +
            "('write.format.default'='parquet')",
          sql,
        );
        await lake.execute('INSERT INTO audit_log VALUES (200)', sql);

        const metadata = await catalog.loadTableMetadata(id);
        const directory = dirname(fileURLToPath(metadata.metadataLocation));
        const jsonFiles = (await filesUnder(metadata.metadata.location))
          .filter((file) => file.startsWith(directory) &&
            file.endsWith('.metadata.json'));
        assert.equal(jsonFiles.length, 3);
        assert.equal(metadata.metadata['metadata-log'].length, 2);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*) FROM audit_log.metadata_log_entries', sql,
          ),
          [[3n]],
        );
        // Snapshots outlive the metadata files that first recorded them.
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM audit_log VERSION AS OF $1',
            { ...sql, parameters: [first] }),
          [[2n]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT file_format, SUM(record_count) FROM audit_log.data_files ' +
              'GROUP BY file_format ORDER BY file_format',
            sql,
          ),
          [['AVRO', 2n], ['ORC', 4n], ['PARQUET', 1n]],
        );
        const sum = [[407n]];
        assert.deepEqual(await lake.rows('SELECT SUM(id) FROM audit_log', sql),
          sum);
        assert.equal(
          (await collect(catalog.scan(id)))
            .reduce((total, row) => total + row.id, 0n),
          407n,
        );
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'ops.audit_log', " +
            'rewrite_all => TRUE)',
          sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT file_format, COUNT(*) FROM audit_log.data_files ' +
              'GROUP BY file_format',
            sql,
          ),
          [['PARQUET', 1n]],
        );
        assert.deepEqual(await lake.rows('SELECT SUM(id) FROM audit_log', sql),
          sum);
      },
    );

    await t.test(
      '147 tag and branch retention follow Java SnapshotRef rules',
      async () => {
        const id = table('positions');
        await lake.execute(
          'CREATE TABLE ops.positions (id BIGINT) TBLPROPERTIES (' +
            "'history.expire.max-snapshot-age-ms'='1', " +
            "'history.expire.min-snapshots-to-keep'='2')",
          sql,
        );
        await insertBatches('positions', 2);
        const snapshots = (await metadataOf(catalog, id)).snapshots
          .map((snapshot) => snapshot['snapshot-id']);
        const setRef = (name, body) => lake.rest(
          'POST', '/v1/namespaces/ops/tables/positions',
          {
            requirements: [],
            updates: [{ action: 'set-snapshot-ref', 'ref-name': name,
              ...body }],
          },
        );
        // Spark's CREATE TAG ... RETAIN is not parsed, so the REST update
        // carries the retention.
        assert.equal((await setRef('month_end',
          { type: 'tag', 'snapshot-id': snapshots[0] })).status, 200);
        assert.equal((await setRef('scratch', {
          type: 'tag', 'snapshot-id': snapshots[1], 'max-ref-age-ms': 1,
        })).status, 200);
        await lake.execute('ALTER TABLE positions CREATE BRANCH dev', sql);
        for (let index = 0; index < 3; index += 1) {
          await lake.execute(
            `INSERT INTO ops.positions.branch_dev VALUES (${50 + index})`, sql,
          );
        }
        const devHead = (await metadataOf(catalog, id)).refs.dev;
        assert.equal((await setRef('dev', {
          type: 'branch', 'snapshot-id': devHead['snapshot-id'],
          'min-snapshots-to-keep': 3, 'max-snapshot-age-ms': 1,
        })).status, 200);
        await insertBatches('positions', 3);
        await new Promise((resolve) => setTimeout(resolve, 5));

        await lake.execute("CALL system.expire_snapshots('ops.positions')",
          sql);
        const after = await metadataOf(catalog, id);
        assert.deepEqual(Object.keys(after.refs).sort(),
          ['dev', 'main', 'month_end']);
        const kept = new Set(after.snapshots
          .map((snapshot) => snapshot['snapshot-id']));
        assert.ok(kept.has(snapshots[0]), 'the month-end tag lost its data');
        // main keeps two, dev keeps three of its own.
        const lineage = (start) => {
          const byId = new Map(after.snapshots
            .map((snapshot) => [snapshot['snapshot-id'], snapshot]));
          const chain = [];
          for (let current = byId.get(start); current;
            current = byId.get(current['parent-snapshot-id'])) {
            chain.push(current['snapshot-id']);
          }
          return chain;
        };
        assert.equal(lineage(after['current-snapshot-id']).length, 2);
        assert.equal(lineage(after.refs.dev['snapshot-id']).length, 3);
        assert.equal(after.snapshots.length, 2 + 3 + 1);
        assert.deepEqual(
          await lake.rows(
            "SELECT COUNT(*) FROM positions VERSION AS OF 'month_end'", sql,
          ),
          [[2n]],
        );
        assert.deepEqual(
          await lake.rows("SELECT COUNT(*) FROM positions VERSION AS OF 'dev'",
            sql),
          [[7n]],
        );
        assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM positions',
          sql), [[10n]]);
      },
    );

    await t.test(
      '148 upgrade to v3 the TypeScript way while a stream keeps writing',
      async () => {
        const id = table('trades_bronze');
        await catalog.createTable(id, bronzeSchema([
          { name: 'symbol', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        const topic = new Topic('trades', 'trades-1', 2);
        const map = withEnvelope((record) => ({ symbol: record.value }));
        const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
        await sink().processBatch(topic.burst(8, (index) => `S${index}`));

        // The Java habit: bump the property. Refused, and not stored.
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "ALTER TABLE trades_bronze SET TBLPROPERTIES ('format-version'='3')",
        ], { status: 400, code: 'INVALID_ARGUMENT' }, sql);
        assert.equal((await metadataOf(catalog, id))
          .properties['format-version'], undefined);

        await lake.execute("CALL system.upgrade_table('ops.trades_bronze', 3)",
          sql);
        await sink().processBatch(topic.burst(4, (index) => `T${index}`));
        let metadata = await metadataOf(catalog, id);
        assert.equal(metadata['format-version'], 3);
        // Row lineage starts at the first v3 commit and covers every row.
        assert.equal(metadata['next-row-id'], 12n);
        const replay = await sink().processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "CALL system.upgrade_table('ops.trades_bronze', 2)",
        ], { status: 400, code: 'INVALID_OPERATION' }, sql);
        await lake.execute(
          "UPDATE trades_bronze SET symbol = 'S0-fixed' WHERE symbol = 'S0'",
          sql,
        );
        await sink().processBatch(topic.burst(2, (index) => `U${index}`));
        metadata = await metadataOf(catalog, id);
        assert.ok(metadata['next-row-id'] >= 14n);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT symbol), ' +
              "COUNT_IF(symbol = 'S0-fixed') FROM trades_bronze",
            sql,
          ),
          [[14n, 14n, 1n]],
        );
      },
    );

    await t.test(
      '149 compaction and manifest rewrites race a live sink',
      async () => {
        const id = table('ticks_bronze');
        await catalog.createTable(id, bronzeSchema([
          { name: 'price', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('ticks', 'ticks-1', 3);
        const map = withEnvelope((record) => ({
          price: BigInt(record.value),
        }));
        const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
        for (let batch = 0; batch < 6; batch += 1) {
          await sink().processBatch(topic.burst(3, (index) =>
            batch * 3 + index));
        }
        const maintenance = [
          "CALL system.rewrite_data_files(table => 'ops.ticks_bronze', " +
            'rewrite_all => TRUE)',
          "CALL system.rewrite_manifests('ops.ticks_bronze')",
        ];
        for (let round = 0; round < 3; round += 1) {
          const settled = await Promise.allSettled([
            sink().processBatch(topic.burst(6, (index) =>
              100 * (round + 1) + index)),
            ...maintenance.map((statement) => lake.sqlRequest(statement, {
              ...sql, mode: 'execute',
            }).then(async (response) => {
              await response.body?.cancel();
              return response.status;
            })),
          ]);
          assert.equal(settled[0].status, 'fulfilled',
            String(settled[0].reason));
          for (const result of settled.slice(1)) {
            // A losing maintenance commit is a retryable conflict, never
            // a corrupted table.
            assert.ok([200, 409].includes(result.value), String(result.value));
          }
        }
        for (const statement of maintenance) {
          await lake.execute(statement, sql);
        }
        const exact = async () => (await lake.rows(
          'SELECT COUNT(*), COUNT(DISTINCT kafka_partition * 1000 + ' +
            'kafka_offset), SUM(price) FROM ticks_bronze',
          sql,
        ))[0];
        const expected = topic.log.reduce((sum, record) =>
          sum + BigInt(record.value), 0n);
        assert.deepEqual(await exact(), [36n, 36n, expected]);
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM ticks_bronze.data_files', sql),
          [[1n]],
        );
        // The checkpoint is found behind the compaction snapshots.
        const replay = await sink().processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        await sink().processBatch(topic.burst(3, (index) => 1000 + index));
        await lake.execute(
          "CALL system.expire_snapshots(table => 'ops.ticks_bronze', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        assert.equal(
          (await sink().processBatch(topic.log)).statuses.get('iceberg')
            .insertedRows,
          0,
        );
        assert.deepEqual((await exact()).slice(0, 2), [39n, 39n]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '150 Polaris-style maintenance policies resolve most-specific-first',
      async () => {
        const base = '/management/v1/warehouse/iceberg/maintenance-policies';
        const put = (body) => lake.rest('PUT', base, body);
        const content = (config) => ({ version: '1', enabled: true, config });
        const resolve = async (scope) => {
          const response = await lake.rest('POST', `${base}/resolve`,
            { scope });
          assert.equal(response.status, 200);
          return Object.fromEntries(response.body.policies.map((policy) =>
            [policy.type, { at: policy.appliedAt, config: policy.config }]));
        };
        const positions = { type: 'table',
          identifier: { namespace, name: 'positions' } };

        assert.equal((await put({
          type: 'system.orphan-file-removal', scope: { type: 'warehouse' },
          content: content({ 'dry-run': true, 'interval-ms': 3_600_000 }),
        })).status, 200);
        assert.equal((await put({
          type: 'system.orphan-file-removal',
          scope: { type: 'namespace', namespace },
          content: content({ 'dry-run': false,
            'older-than-ms': 3 * 86_400_000 }),
        })).status, 200);
        assert.equal((await put({
          type: 'system.snapshot-expiry', scope: positions,
          content: content({ 'min-snapshots-to-keep': 5,
            'max-snapshot-age-ms': 5 * 86_400_000 }),
        })).status, 200);

        assert.deepEqual(await resolve(positions), {
          'system.orphan-file-removal': {
            at: 'namespace',
            config: { 'dry-run': false, 'interval-ms': 3_600_000,
              'older-than-ms': 3 * 86_400_000 },
          },
          'system.snapshot-expiry': {
            at: 'table',
            config: { 'min-snapshots-to-keep': 5,
              'max-snapshot-age-ms': 5 * 86_400_000 },
          },
        });
        assert.deepEqual(
          await resolve({ type: 'namespace', namespace: ['elsewhere'] }),
          {
            'system.orphan-file-removal': {
              at: 'warehouse',
              config: { 'dry-run': true, 'interval-ms': 3_600_000 },
            },
          },
        );

        // Habits from Polaris policy JSON and over-eager schedules.
        for (const [body, message] of [
          [{ type: 'system.data-compaction', scope: { type: 'warehouse' },
            content: { version: '2025-02-03', enable: true,
              config: { target_file_size_bytes: 134_217_728 } } },
          /content/u],
          [{ type: 'system.vacuum', scope: { type: 'warehouse' },
            content: content({}) }, /type/u],
          [{ type: 'system.snapshot-expiry', scope: { type: 'warehouse' },
            content: content({ 'interval-ms': 1000 }) }, /1 minute/u],
          [{ type: 'system.snapshot-expiry', scope: { type: 'warehouse' },
            content: content({ 'max-snapshot-age-ms': 1000 }) }, /24 hours/u],
        ]) {
          const response = await put(body);
          assert.equal(response.status, 400, JSON.stringify(body));
          assert.match(response.body.error.message, message);
        }
        assert.equal((await put({
          type: 'system.snapshot-expiry', scope: { type: 'warehouse' },
          content: content({ 'max-snapshot-age-ms': 1000,
            'disable-min-age-check': true }),
        })).status, 200);

        const removed = await lake.rest('DELETE', base, {
          type: 'system.orphan-file-removal',
          scope: { type: 'namespace', namespace },
        });
        assert.equal(removed.status, 204);
        const fallback = await resolve(positions);
        assert.equal(fallback['system.orphan-file-removal'].at, 'warehouse');
        assert.equal(fallback['system.snapshot-expiry'].at, 'table');
        const page = await lake.rest('GET', `${base}?pageSize=2`);
        assert.equal(page.status, 200);
        assert.equal(page.body.policies.length, 2);
        const stats = await lake.rest(
          'GET', '/management/v1/warehouse/iceberg/tasks/stats',
        );
        assert.equal(stats.status, 200);
        assert.equal(stats.body.failed, 0);
        lake.assertNoServerErrors();
      },
    );
  },
);
