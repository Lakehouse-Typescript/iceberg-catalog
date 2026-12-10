// Workflow 22: snapshot retention, orphan cleanup, and scheduled maintenance.
//
// A service-health table receives one tiny commit per minute, which is how
// streaming sinks really behave: hundreds of snapshots, manifest lists, and
// small files. The platform team pins a release tag, a compliance tag with
// its own max-ref-age, a short-lived tag that should age out, and a backfill
// branch with its own snapshot retention. Retention then runs through the
// SQL procedure, orphan cleanup runs through the TypeScript client with a
// planted stray file and a sibling directory that shares the table's name
// prefix, compaction turns the small files into orphans that tags must
// still protect, and finally layered maintenance policies are resolved and
// executed by the catalog maintenance worker.
import assert from 'node:assert/strict';
import { mkdir, readdir, stat, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { runSQLiteCatalogMaintenanceWorker } from '../../dist/index.js';
import {
  seededRandom,
  sqlTimestamp,
  startLakehouse,
} from './lakehouse.mjs';

const commitCount = 64;
const services = ['checkout', 'search', 'payments', 'auth'];
const managementPath = '/management/v1/warehouse/iceberg';
const policiesPath = `${managementPath}/maintenance-policies`;
const dayMs = 86_400_000;

const heartbeatSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'beat_id', required: true, type: 'long' },
    { id: 2, name: 'service', required: true, type: 'string' },
    { id: 3, name: 'latency_ms', required: true, type: 'int' },
    { id: 4, name: 'at', required: true, type: 'timestamptz' },
  ],
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function future() {
  return sqlTimestamp(new Date(Date.now() + 60_000).toISOString());
}

function policy(type, scope, config, enabled = true) {
  return { type, scope, content: { version: '1', enabled, config } };
}

async function plantOldFile(path) {
  await writeFile(path, 'stray bytes from a crashed writer');
  const old = new Date(Date.now() - 30 * dayMs);
  await utimes(path, old, old);
}

test('22 snapshot retention, orphan cleanup, and maintenance policies', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(2201);
  const sql = { namespace: ['ops'] };
  const heartbeats = { namespace: ['ops'], name: 'heartbeats' };
  const snapshots = [];
  let root;
  let location;

  const retained = async () => {
    const rows = await lake.rows(
      'SELECT snapshot_id FROM heartbeats.snapshots', sql);
    return rows.map(([id]) => snapshots.indexOf(id)).sort((left, right) =>
      left - right);
  };
  const countAt = async (version) => {
    const [[rows]] = await lake.rows(
      'SELECT COUNT(*) FROM heartbeats VERSION AS OF $1',
      { ...sql, parameters: [version] },
    );
    return rows;
  };

  await t.test('land 64 one-row micro-batches', async () => {
    await catalog.createNamespace(['ops'], { owner: 'sre-data' });
    await catalog.createTable(heartbeats, heartbeatSchema, {
      formatVersion: 2,
    });
    for (let index = 0; index < commitCount; index += 1) {
      const committed = await catalog.append(heartbeats, [{
        beat_id: BigInt(index),
        service: random.pick(services),
        latency_ms: random.integer(1, 900),
        at: new Date(Date.UTC(2026, 11, 1, 0, index)),
      }]);
      snapshots.push(committed.metadata['current-snapshot-id']);
    }
    const { metadata } = await catalog.loadTableMetadata(heartbeats);
    location = metadata.location;
    root = fileURLToPath(location);
    const lineage = await lake.rows(
      'SELECT snapshot_id, parent_id FROM heartbeats.snapshots ' +
        'ORDER BY committed_at',
      sql,
    );
    assert.deepEqual(lineage.map(([id]) => id), snapshots);
    lineage.slice(1).forEach(([, parent], index) =>
      assert.equal(parent, snapshots[index], 'linear lineage'));
    const [[files]] = await lake.rows(
      'SELECT COUNT(*) FROM heartbeats.files', sql);
    assert.equal(files, BigInt(commitCount));
  });

  await t.test('pin tags and a branch with their own retention', async () => {
    await lake.execute(
      'ALTER TABLE heartbeats CREATE TAG release_10 AS OF VERSION $1',
      { ...sql, parameters: [snapshots[10]] },
    );
    await catalog.setRef(heartbeats, 'sox_audit', snapshots[20], 'tag', {
      maxRefAgeMs: 400 * dayMs,
    });
    // A tag whose max-ref-age has already passed when retention runs.
    await catalog.setRef(heartbeats, 'smoke_test', snapshots[15], 'tag', {
      maxRefAgeMs: 1,
    });
    await catalog.setRef(heartbeats, 'backfill', snapshots[30], 'branch', {
      minSnapshotsToKeep: 3,
      maxSnapshotAgeMs: 1,
    });
    const refs = await lake.rows(
      'SELECT name, type, snapshot_id FROM heartbeats.refs ORDER BY name',
      sql,
    );
    assert.deepEqual(refs, [
      ['backfill', 'BRANCH', snapshots[30]],
      ['main', 'BRANCH', snapshots.at(-1)],
      ['release_10', 'TAG', snapshots[10]],
      ['smoke_test', 'TAG', snapshots[15]],
      ['sox_audit', 'TAG', snapshots[20]],
    ]);
  });

  await t.test('reject invalid retention requests without side effects', async () => {
    const before = await retained();
    for (const [query, status] of [
      ["CALL system.expire_snapshots(table => 'ops.heartbeats', " +
        'retain_last => 0)', 400],
      ["CALL system.expire_snapshots(table => 'ops.heartbeats', " +
        "keep => 'all')", 400],
      ["CALL system.expire_snapshots(table => 'ops.nope', " +
        'retain_last => 1)', 404],
    ]) {
      const failure = await lake.sqlFailure(query, {
        ...sql,
        mode: 'execute',
      });
      assert.equal(failure.status, status, query);
    }
    assert.deepEqual(await retained(), before);
  });

  await t.test('expire with retain_last through the SQL procedure', async () => {
    await sleep(5);
    await lake.execute(
      "CALL system.expire_snapshots(table => 'ops.heartbeats', " +
        'older_than => $1, retain_last => 5, ' +
        "cleanup_level => 'none')",
      { ...sql, parameters: [future()] },
    );
    // Main keeps its last five; refs keep theirs; the aged tag is dropped
    // and its snapshot goes with it; the branch keeps three ancestors.
    assert.deepEqual(await retained(), [10, 20, 28, 29, 30,
      59, 60, 61, 62, 63]);
    const refs = await lake.rows(
      'SELECT name FROM heartbeats.refs ORDER BY name', sql);
    assert.deepEqual(refs.flat(),
      ['backfill', 'main', 'release_10', 'sox_audit']);
    const [[rows]] = await lake.rows('SELECT COUNT(*) FROM heartbeats', sql);
    assert.equal(rows, BigInt(commitCount), 'expiration never loses rows');
  });

  await t.test('fail time travel to expired snapshots with a clean 404', async () => {
    for (const parameters of [[snapshots[0]], [snapshots[15]]]) {
      const failure = await lake.sqlFailure(
        'SELECT COUNT(*) FROM heartbeats VERSION AS OF $1',
        { ...sql, parameters },
      );
      assert.equal(failure.status, 404);
      assert.equal(failure.error.type, 'NoSuchSnapshotException');
    }
    const early = await lake.sqlFailure(
      "SELECT COUNT(*) FROM heartbeats TIMESTAMP AS OF '2000-01-01T00:00:00Z'",
      sql,
    );
    assert.equal(early.status, 404);
    const tag = await lake.sqlFailure(
      "SELECT COUNT(*) FROM heartbeats VERSION AS OF 'smoke_test'", sql);
    assert.equal(tag.status, 404);
    assert.equal(await countAt('release_10'), 11n);
    assert.equal(await countAt('sox_audit'), 21n);
    assert.equal(await countAt('backfill'), 31n);
    assert.equal(await countAt(snapshots[29]), 30n);
  });

  await t.test('expire snapshots without a metadata location guard', async () => {
    const probe = { namespace: ['ops'], name: 'expiration_probe' };
    await catalog.createTable(probe, heartbeatSchema, { formatVersion: 2 });
    for (const beatId of [0n, 1n]) {
      await catalog.append(probe, [{
        beat_id: beatId,
        service: 'probe',
        latency_ms: 1,
        at: new Date(),
      }]);
    }
    const before = await catalog.loadTableMetadata(probe);
    assert.equal(before.metadata.snapshots.length, 2);
    const currentSnapshotId = before.metadata['current-snapshot-id'];
    const expired = await catalog.expireSnapshots(probe, {
      retainLast: 1,
      olderThan: Date.now(),
    });
    assert.deepEqual(
      expired.metadata.snapshots.map(({ 'snapshot-id': id }) => id),
      [currentSnapshotId],
    );
  });

  await t.test('expire snapshots from the TypeScript client', async () => {
    const guarded = await lake.connect({
      metadataLocationGuard: (expected) => ({
        type: 'assert-metadata-location',
        'metadata-location': expected,
      }),
    });
    await guarded.expireSnapshots(heartbeats, {
      retainLast: 3,
      olderThan: Date.now(),
      cleanupLevel: 'none',
    });
    assert.deepEqual(await retained(), [10, 20, 28, 29, 30, 61, 62, 63]);
  });

  await t.test('find orphan candidates without touching neighbours', async () => {
    const stray = join(root, 'data', 'part-00000-crashed-writer.parquet');
    await plantOldFile(stray);
    await mkdir(join(`${root}-archive`, 'data'), { recursive: true });
    const sibling = join(`${root}-archive`, 'data', 'archived.parquet');
    await plantOldFile(sibling);
    const outside = join(lake.warehouse, 'ops', 'loose-export.parquet');
    await plantOldFile(outside);

    // The default three-day safety window only sees the old stray file.
    const conservative = await catalog.removeOrphanFiles(heartbeats);
    assert.deepEqual(conservative.candidates, [`${location}/data/` +
      'part-00000-crashed-writer.parquet']);
    assert.deepEqual(conservative.deleted, []);

    await sleep(5);
    const preview = await catalog.removeOrphanFiles(heartbeats, {
      olderThan: Date.now(),
    });
    const expiredLists = snapshots.length - (await retained()).length;
    assert.equal(preview.candidates.length, expiredLists + 1,
      'expired manifest lists plus the stray file');
    assert.ok(preview.candidates.every((path) =>
      path.startsWith(`${location}/`)));
    assert.deepEqual(preview.deleted, []);
    for (const options of [
      { dryRun: false },
      { dryRun: false, trustedLocation: `${location}-archive` },
      { location: `${location}-archive` },
      { location: new URL('..', `${location}/`).href },
      { olderThan: Date.now() + dayMs },
    ]) {
      await assert.rejects(
        catalog.removeOrphanFiles(heartbeats, {
          olderThan: Date.now(),
          ...options,
        }),
        JSON.stringify(options),
      );
    }
    for (const path of [stray, sibling, outside]) {
      await stat(path);
    }
  });

  await t.test('delete orphans inside the table root only', async () => {
    const removed = await catalog.removeOrphanFiles(heartbeats, {
      olderThan: Date.now(),
      dryRun: false,
      trustedLocation: location,
    });
    assert.ok(removed.deleted.length > 1);
    assert.deepEqual(removed.skipped, []);
    await assert.rejects(stat(join(root, 'data',
      'part-00000-crashed-writer.parquet')));
    assert.deepEqual(await readdir(join(`${root}-archive`, 'data')),
      ['archived.parquet']);
    await stat(join(lake.warehouse, 'ops', 'loose-export.parquet'));
    const [[rows]] = await lake.rows('SELECT COUNT(*) FROM heartbeats', sql);
    assert.equal(rows, BigInt(commitCount));
    assert.equal(await countAt('release_10'), 11n);
  });

  await t.test('keep files that only tags and branches still reference', async () => {
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'ops.heartbeats', " +
        'rewrite_all => TRUE)',
      sql,
    );
    const [[files]] = await lake.rows(
      'SELECT COUNT(*) FROM heartbeats.files', sql);
    assert.equal(files, 1n);
    await lake.execute(
      "CALL system.expire_snapshots(table => 'ops.heartbeats', " +
        'older_than => $1, retain_last => 1, ' +
        "cleanup_level => 'none')",
      { ...sql, parameters: [future()] },
    );
    await sleep(5);
    const removed = await catalog.removeOrphanFiles(heartbeats, {
      olderThan: Date.now(),
      dryRun: false,
      trustedLocation: location,
    });
    // Files 0..30 are still reachable from release_10, sox_audit, and the
    // backfill branch; only the small files from later commits are orphans.
    const parquet = removed.deleted.filter((path) =>
      path.endsWith('.parquet'));
    assert.equal(parquet.length, commitCount - 31);
    assert.equal(await countAt('release_10'), 11n);
    assert.equal(await countAt('sox_audit'), 21n);
    assert.equal(await countAt('backfill'), 31n);
    const [[rows, beats]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT beat_id) FROM heartbeats', sql);
    assert.deepEqual([rows, beats],
      [BigInt(commitCount), BigInt(commitCount)]);
  });

  await t.test('validate and page maintenance policies', async () => {
    const warehouse = { type: 'warehouse' };
    for (const [body, pattern] of [
      [policy('system.vacuum', warehouse, {}), /policy type/u],
      [{ ...policy('system.snapshot-expiry', warehouse, {}),
        content: { version: '2', enabled: true, config: {} } }, /version/u],
      [policy('system.snapshot-expiry', warehouse, { nested: { a: 1 } }),
        /setting nested/u],
      [policy('system.data-compaction', warehouse, { 'interval-ms': 10 }),
        /1 minute/u],
      [policy('system.snapshot-expiry', warehouse,
        { 'max-snapshot-age-ms': 1_000 }), /24 hours/u],
      [policy('system.orphan-file-removal', warehouse,
        { 'min-snapshots-to-keep': 2 }), /Unknown/u],
      [policy('system.data-compaction', { type: 'namespace', namespace: [] },
        {}), /scope/u],
    ]) {
      const response = await lake.rest('PUT', policiesPath, body);
      assert.equal(response.status, 400, JSON.stringify(body));
      assert.match(response.body.error.message, pattern);
    }
    const namespace = { type: 'namespace', namespace: ['ops'] };
    const table = { type: 'table', identifier: heartbeats };
    const writes = [
      policy('system.snapshot-expiry', warehouse,
        { 'min-snapshots-to-keep': 50 }, false),
      policy('system.orphan-file-removal', warehouse, { 'dry-run': true }),
      policy('system.snapshot-expiry', namespace,
        { 'interval-ms': 3_600_000, 'min-snapshots-to-keep': 10 }),
      policy('system.snapshot-expiry', table, {
        'min-snapshots-to-keep': 3,
        'max-snapshot-age-ms': 1,
        'disable-min-age-check': true,
      }),
      policy('system.data-compaction', table, { 'min-input-files': 2 },
        false),
    ];
    for (const body of writes) {
      const response = await lake.rest('PUT', policiesPath, body);
      assert.equal(response.status, 200, JSON.stringify(response.body));
    }
    const seen = [];
    let token = '';
    do {
      const query = `?pageSize=2${token ?
        `&pageToken=${encodeURIComponent(token)}` : ''}`;
      const page = await lake.rest('GET', `${policiesPath}${query}`);
      assert.equal(page.status, 200);
      assert.ok(page.body.policies.length <= 2);
      seen.push(...page.body.policies.map((entry) => entry['policy-id']));
      token = page.body['next-page-token'];
    } while (token);
    assert.equal(seen.length, writes.length);
    assert.equal(new Set(seen).size, writes.length);
    const elsewhere = await lake.rest('GET',
      '/management/v1/warehouse/other/maintenance-policies');
    assert.equal(elsewhere.status, 404);
  });

  await t.test('resolve the most specific policy and merge settings', async () => {
    const resolve = async (scope) => {
      const response = await lake.rest('POST', `${policiesPath}/resolve`,
        { scope });
      assert.equal(response.status, 200);
      return Object.fromEntries(response.body.policies.map((entry) =>
        [entry.type, entry]));
    };
    const table = await resolve({ type: 'table', identifier: heartbeats });
    assert.equal(table['system.snapshot-expiry'].appliedAt, 'table');
    assert.deepEqual(table['system.snapshot-expiry'].config, {
      'min-snapshots-to-keep': 3,
      'interval-ms': 3_600_000,
      'max-snapshot-age-ms': 1,
      'disable-min-age-check': true,
    });
    assert.equal(table['system.orphan-file-removal'].appliedAt, 'warehouse');
    assert.equal(table['system.data-compaction'].enabled, false);
    const sibling = await resolve({
      type: 'table',
      identifier: { namespace: ['ops'], name: 'incidents' },
    });
    assert.equal(sibling['system.snapshot-expiry'].appliedAt, 'namespace');
    assert.equal(sibling['system.snapshot-expiry'].enabled, true);
    assert.equal(sibling['system.data-compaction'], undefined);
  });

  await t.test('apply a namespace policy to nested namespaces', async () => {
    const response = await lake.rest('POST', `${policiesPath}/resolve`, {
      scope: {
        type: 'table',
        identifier: { namespace: ['ops', 'raw'], name: 'syslog' },
      },
    });
    const expiry = response.body.policies.find(({ type }) =>
      type === 'system.snapshot-expiry');
    assert.equal(expiry.appliedAt, 'namespace');
    assert.equal(expiry.enabled, true);
  });

  await t.test('run the maintenance worker until its tasks finish', async () => {
    for (let index = 0; index < 6; index += 1) {
      const committed = await catalog.append(heartbeats, [{
        beat_id: BigInt(commitCount + index),
        service: 'checkout',
        latency_ms: 5,
        at: new Date(Date.UTC(2026, 11, 2, 0, index)),
      }]);
      snapshots.push(committed.metadata['current-snapshot-id']);
    }
    const before = await lake.rest('GET', `${managementPath}/tasks/stats`);
    assert.equal(before.body.running, 0);
    const last = snapshots.length - 1;
    const expected = [10, 20, 28, 29, 30, last - 2, last - 1, last];
    const controller = new AbortController();
    const taskErrors = [];
    const worker = runSQLiteCatalogMaintenanceWorker({
      database: join(lake.directory, 'catalog.sqlite'),
      warehouse: lake.warehouse,
      worker: {
        signal: controller.signal,
        pollIntervalMs: 25,
        scheduleCheckIntervalMs: 1_000,
        fullReconcileIntervalMs: 60_000,
        onTaskError: (task, error) => {
          taskErrors.push(`${task.type}: ${error.message}`);
        },
      },
    });
    let stats;
    let retainedSnapshots = [];
    const deadline = Date.now() + 8_000;
    do {
      await sleep(50);
      stats = (await lake.rest('GET', `${managementPath}/tasks/stats`)).body;
      retainedSnapshots = await retained();
    } while (Date.now() < deadline && (
      !stats['by-type'].some(({ type, succeeded }) =>
        type === 'table.maintenance.run' && succeeded > 0) ||
      retainedSnapshots.length !== expected.length ||
      retainedSnapshots.some((index, position) => index !== expected[position])
    ));
    controller.abort();
    const stoppedAt = Date.now();
    await worker;
    assert.ok(Date.now() - stoppedAt < 2_000, 'worker stops promptly');
    // Stopping the worker may interrupt a task that is still running.
    assert.deepEqual(taskErrors.filter((message) =>
      !/aborted/u.test(message)), []);
    assert.equal(stats.failed, 0);
    assert.ok(stats['by-type'].some(({ type, succeeded }) =>
      type === 'table.maintenance.run' && succeeded > 0));
    // The table policy keeps three snapshots on main and leaves every
    // ref-protected snapshot alone.
    assert.deepEqual(retainedSnapshots, expected);
    const [[rows]] = await lake.rows('SELECT COUNT(*) FROM heartbeats', sql);
    assert.equal(rows, BigInt(commitCount + 6));
  });

  await t.test('delete a policy and fall back to the namespace', async () => {
    const scope = { type: 'table', identifier: heartbeats };
    const removed = await lake.rest('DELETE', policiesPath, {
      type: 'system.snapshot-expiry',
      scope,
    });
    assert.equal(removed.status, 204);
    const again = await lake.rest('DELETE', policiesPath, {
      type: 'system.snapshot-expiry',
      scope,
    });
    assert.equal(again.status, 404);
    const resolved = await lake.rest('POST', `${policiesPath}/resolve`,
      { scope });
    const expiry = resolved.body.policies.find(({ type }) =>
      type === 'system.snapshot-expiry');
    assert.equal(expiry.appliedAt, 'namespace');
    assert.deepEqual(expiry.config, {
      'min-snapshots-to-keep': 10,
      'interval-ms': 3_600_000,
    });
    lake.assertNoServerErrors();
  });
});
