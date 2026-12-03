// Reference workflow 22: snapshot retention, orphan cleanup, and maintenance
// policies on Spark + Polaris.
//
// The same scenario as test/workflows/22, run against Apache Polaris and
// Spark SQL with the Iceberg Java runtime. A service-health table receives
// one tiny commit per minute. The platform team pins a release tag, a
// compliance tag with its own max-ref-age, a short-lived tag that should age
// out, and a backfill branch with its own retention. Retention runs through
// Spark's expire_snapshots procedure, orphan cleanup through
// remove_orphan_files with a planted stray file and a sibling directory that
// shares the table's name prefix, compaction turns small files into garbage
// that tags must still protect, and layered maintenance policies are stored
// and resolved through the Polaris policy API.
//
// Iceberg Java's expire_snapshots deletes the files of expired snapshots
// itself, so orphan cleanup only finds the planted stray file here, and
// remove_orphan_files refuses intervals under 24 hours: the test ages the
// table's files on disk instead of waiting.
import assert from 'node:assert/strict';
import {
  mkdir, readdir, stat, utimes, writeFile,
} from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import {
  referenceSkip,
  seededRandom,
  sqlTimestamp,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const commitCount = 64;
const services = ['checkout', 'search', 'payments', 'auth'];
const dayMs = 86_400_000;
const policyVersion = '2025-02-03';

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

/** A cutoff just past Spark's 24-hour orphan-file safety interval. */
function cutoff() {
  return sqlTimestamp(new Date(Date.now() - 25 * 3_600_000).toISOString());
}

async function age(path, days) {
  const old = new Date(Date.now() - days * dayMs);
  await utimes(path, old, old);
}

async function plantOldFile(path) {
  await writeFile(path, 'stray bytes from a crashed writer');
  await age(path, 30);
}

/** Ages every file under a directory, as if the table were days old. */
async function ageTree(directory, days) {
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) {
      await ageTree(path, days);
    } else {
      await age(path, days);
    }
  }
}

function policy(name, type, config, enable = true) {
  return {
    name,
    type,
    content: JSON.stringify({ version: policyVersion, enable, config }),
  };
}

test('22 reference: retention, orphan cleanup, and maintenance policies', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(2201);
  const sql = { namespace: ['ops'] };
  const heartbeats = { namespace: ['ops'], name: 'heartbeats' };
  const snapshots = [];
  let root;
  let location;

  const retained = async () => {
    const rows = await lake.rows(
      'SELECT snapshot_id FROM ops.heartbeats.snapshots', sql);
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
  const dataFiles = async () => (await readdir(join(root, 'data')))
    .filter((name) => name.endsWith('.parquet'));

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
      'SELECT snapshot_id, parent_id FROM ops.heartbeats.snapshots ' +
        'ORDER BY committed_at',
      sql,
    );
    assert.deepEqual(lineage.map(([id]) => id), snapshots);
    lineage.slice(1).forEach(([, parent], index) =>
      assert.equal(parent, snapshots[index], 'linear lineage'));
    const [[files]] = await lake.rows(
      'SELECT COUNT(*) FROM ops.heartbeats.files', sql);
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
      'SELECT name, type, snapshot_id FROM ops.heartbeats.refs ' +
        'ORDER BY name',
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

  await t.test('reject invalid retention requests without side effects',
    async () => {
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

  await t.test('expire with retain_last through the Spark procedure',
    async () => {
      await sleep(5);
      await lake.execute(
        "CALL system.expire_snapshots(table => 'ops.heartbeats', " +
          'older_than => $1, retain_last => 5)',
        { ...sql, parameters: [future()] },
      );
      // Main keeps its last five; refs keep theirs; the aged tag is dropped
      // and its snapshot goes with it; the branch keeps three ancestors.
      assert.deepEqual(await retained(), [10, 20, 28, 29, 30,
        59, 60, 61, 62, 63]);
      const refs = await lake.rows(
        'SELECT name FROM ops.heartbeats.refs ORDER BY name', sql);
      assert.deepEqual(refs.flat(),
        ['backfill', 'main', 'release_10', 'sox_audit']);
      const [[rows]] = await lake.rows(
        'SELECT COUNT(*) FROM heartbeats', sql);
      assert.equal(rows, BigInt(commitCount), 'expiration never loses rows');
    });

  await t.test('fail time travel to expired snapshots cleanly', async () => {
    // Spark reports a missing snapshot as an IllegalArgumentException (400).
    for (const parameters of [[snapshots[0]], [snapshots[15]]]) {
      const failure = await lake.sqlFailure(
        'SELECT COUNT(*) FROM heartbeats VERSION AS OF $1',
        { ...sql, parameters },
      );
      assert.equal(failure.status, 400);
      assert.match(failure.error.message, /Cannot find snapshot with ID/u);
    }
    const early = await lake.sqlFailure(
      'SELECT COUNT(*) FROM heartbeats ' +
        "TIMESTAMP AS OF '2000-01-01T00:00:00Z'",
      sql,
    );
    assert.equal(early.status, 400);
    const tag = await lake.sqlFailure(
      "SELECT COUNT(*) FROM heartbeats VERSION AS OF 'smoke_test'", sql);
    assert.equal(tag.status, 400);
    assert.equal(await countAt('release_10'), 11n);
    assert.equal(await countAt('sox_audit'), 21n);
    assert.equal(await countAt('backfill'), 31n);
    assert.equal(await countAt(snapshots[29]), 30n);
  });

  await t.test(
    'expire snapshots from the TypeScript client without a metadata guard',
    async () => {
      await catalog.expireSnapshots(heartbeats, {
        retainLast: 3,
        olderThan: Date.now(),
      });
      assert.deepEqual(await retained(), [10, 20, 28, 29, 30, 61, 62, 63]);
    },
  );

  await t.test('find orphan candidates without touching neighbours',
    async () => {
      const stray = join(root, 'data', 'part-00000-crashed-writer.parquet');
      await plantOldFile(stray);
      await mkdir(join(`${root}-archive`, 'data'), { recursive: true });
      const sibling = join(`${root}-archive`, 'data', 'archived.parquet');
      await plantOldFile(sibling);
      const outside = join(lake.warehouse, 'ops', 'loose-export.parquet');
      await plantOldFile(outside);

      // The default three-day safety window only sees the old stray file.
      const conservative = await lake.rows(
        "CALL system.remove_orphan_files(table => 'ops.heartbeats', " +
          'dry_run => true)',
        sql,
      );
      assert.deepEqual(conservative.flat(),
        [`file:${root}/data/part-00000-crashed-writer.parquet`]);

      // Spark refuses intervals under 24 hours; age the table instead.
      await ageTree(root, 2);
      const preview = await lake.rows(
        "CALL system.remove_orphan_files(table => 'ops.heartbeats', " +
          'older_than => $1, dry_run => true)',
        { ...sql, parameters: [cutoff()] },
      );
      // expire_snapshots already deleted the expired manifest lists.
      assert.deepEqual(preview.flat(), conservative.flat());
      const tooRecent = await lake.sqlFailure(
        "CALL system.remove_orphan_files(table => 'ops.heartbeats', " +
          'older_than => $1, dry_run => true)',
        { ...sql, parameters: [sqlTimestamp(new Date().toISOString())] },
      );
      assert.equal(tooRecent.status, 400);
      for (const path of [stray, sibling, outside]) {
        await stat(path);
      }
    });

  await t.test('refuse orphan cleanup outside the table root', {
    todo: 'BUG Iceberg Spark: remove_orphan_files accepts any location ' +
      '(a sibling directory or the whole warehouse) and lists, or without ' +
      'dry_run deletes, every file there that this table does not ' +
      'reference, including live data files of other tables',
  }, async () => {
    const other = { namespace: ['ops'], name: 'incidents' };
    await catalog.createTable(other, heartbeatSchema, { formatVersion: 2 });
    await catalog.append(other, [{
      beat_id: 1n, service: 'auth', latency_ms: 1, at: new Date(),
    }]);
    const otherRoot = fileURLToPath(
      (await catalog.loadTableMetadata(other)).metadata.location);
    await ageTree(otherRoot, 2);
    for (const target of [`file://${lake.warehouse}`,
      `file://${root}-archive`]) {
      const response = await lake.sqlRequest(
        "CALL system.remove_orphan_files(table => 'ops.heartbeats', " +
          `older_than => $1, location => '${target}', dry_run => true)`,
        { ...sql, parameters: [cutoff()] },
      );
      const body = await response.json();
      const listed = (body.rows ?? []).flat();
      assert.ok(!listed.some((path) => path.includes('/incidents/')),
        `${target} would delete another table's live files`);
      assert.notEqual(response.status, 200, `${target} was accepted`);
    }
  });

  await t.test('delete orphans inside the table root only', async () => {
    const removed = await lake.rows(
      "CALL system.remove_orphan_files(table => 'ops.heartbeats', " +
        'older_than => $1)',
      { ...sql, parameters: [cutoff()] },
    );
    assert.equal(removed.length, 1);
    await assert.rejects(stat(join(root, 'data',
      'part-00000-crashed-writer.parquet')));
    assert.deepEqual(await readdir(join(`${root}-archive`, 'data')),
      ['archived.parquet']);
    await stat(join(lake.warehouse, 'ops', 'loose-export.parquet'));
    const [[rows]] = await lake.rows(
      'SELECT COUNT(*) FROM heartbeats', sql);
    assert.equal(rows, BigInt(commitCount));
    assert.equal(await countAt('release_10'), 11n);
  });

  await t.test('keep files that only tags and branches still reference',
    async () => {
      await lake.execute(
        "CALL system.rewrite_data_files(table => 'ops.heartbeats', " +
          "options => map('rewrite-all', 'true'))",
        sql,
      );
      const [[files]] = await lake.rows(
        'SELECT COUNT(*) FROM ops.heartbeats.files', sql);
      assert.equal(files, 1n);
      await lake.execute(
        "CALL system.expire_snapshots(table => 'ops.heartbeats', " +
          'older_than => $1, retain_last => 1)',
        { ...sql, parameters: [future()] },
      );
      await ageTree(root, 2);
      const removed = await lake.rows(
        "CALL system.remove_orphan_files(table => 'ops.heartbeats', " +
          'older_than => $1)',
        { ...sql, parameters: [cutoff()] },
      );
      assert.deepEqual(removed, [], 'expiration already removed garbage');
      // Files 0..30 stay reachable from release_10, sox_audit, and the
      // backfill branch; the small files of later commits are gone and the
      // compacted file holds everything for main.
      assert.equal((await dataFiles()).length, 31 + 1);
      assert.equal(await countAt('release_10'), 11n);
      assert.equal(await countAt('sox_audit'), 21n);
      assert.equal(await countAt('backfill'), 31n);
      const [[rows, beats]] = await lake.rows(
        'SELECT COUNT(*), COUNT(DISTINCT beat_id) FROM heartbeats', sql);
      assert.deepEqual([rows, beats],
        [BigInt(commitCount), BigInt(commitCount)]);
    });

  const policies = '/namespaces/ops/policies';
  const applicable = async (namespace, table) => {
    const query = new URLSearchParams({
      namespace: namespace.join('\u001f'),
      ...(table && { 'target-name': table }),
    });
    const response = await lake.polaris(
      'GET', `/applicable-policies?${query}`);
    assert.equal(response.status, 200, JSON.stringify(response.body));
    return Object.fromEntries(response.body['applicable-policies'].map(
      (entry) => [entry['policy-type'], entry]));
  };

  await t.test('validate and page maintenance policies', async () => {
    for (const [body, pattern] of [
      [policy('vacuum', 'system.vacuum', {}), /policy type/u],
      [{ ...policy('v2', 'system.snapshot-expiry', {}),
        content: JSON.stringify({ version: '2', enable: true, config: {} }),
      }, /version/u],
      [policy('nested', 'system.snapshot-expiry', { nested: { a: 1 } }),
        /Invalid policy/u],
      [{ name: 'garbled', type: 'system.snapshot-expiry', content: '{nope' },
        /Invalid policy/u],
    ]) {
      const response = await lake.polaris('POST', policies, body);
      assert.equal(response.status, 400, JSON.stringify(body));
      assert.match(response.body.error.message, pattern);
    }
    const writes = [
      [policy('wh_expiry', 'system.snapshot-expiry',
        { 'min-snapshots-to-keep': 50 }, false), { type: 'catalog' }],
      [policy('wh_orphans', 'system.orphan-file-removal', {}),
        { type: 'catalog' }],
      [policy('ns_expiry', 'system.snapshot-expiry',
        { 'min-snapshots-to-keep': 10 }),
      { type: 'namespace', path: ['ops'] }],
      [policy('tbl_expiry', 'system.snapshot-expiry',
        { 'min-snapshots-to-keep': 3 }),
      { type: 'table-like', path: ['ops', 'heartbeats'] }],
      [policy('tbl_compaction', 'system.data-compaction',
        { 'target_file_size_bytes': 134_217_728 }, false),
      { type: 'table-like', path: ['ops', 'heartbeats'] }],
    ];
    for (const [body, target] of writes) {
      const created = await lake.polaris('POST', policies, body);
      assert.equal(created.status, 200, JSON.stringify(created.body));
      const attached = await lake.polaris(
        'PUT', `${policies}/${body.name}/mappings`,
        { target: { path: [], ...target } });
      assert.equal(attached.status, 204, JSON.stringify(attached.body));
    }
    const seen = [];
    let token = '';
    do {
      const query = `?pageSize=2${token ?
        `&pageToken=${encodeURIComponent(token)}` : ''}`;
      const page = await lake.polaris('GET', `${policies}${query}`);
      assert.equal(page.status, 200);
      assert.ok(page.body.identifiers.length <= 2);
      seen.push(...page.body.identifiers.map(({ name }) => name));
      token = page.body['next-page-token'];
    } while (token);
    assert.equal(seen.length, writes.length);
    assert.equal(new Set(seen).size, writes.length);
  });

  await t.test('resolve the most specific policy for each type', async () => {
    // Polaris returns the winning policy per type; it does not merge the
    // config of less specific levels the way the trio does.
    const table = await applicable(['ops'], 'heartbeats');
    assert.equal(table['system.snapshot-expiry'].name, 'tbl_expiry');
    assert.equal(table['system.snapshot-expiry'].inherited, false);
    assert.equal(table['system.orphan-file-removal'].name, 'wh_orphans');
    assert.equal(table['system.orphan-file-removal'].inherited, true);
    assert.equal(JSON.parse(table['system.data-compaction'].content).enable,
      false);
    await catalog.createTable(
      { namespace: ['ops'], name: 'audit_log' }, heartbeatSchema);
    const sibling = await applicable(['ops'], 'audit_log');
    assert.equal(sibling['system.snapshot-expiry'].name, 'ns_expiry');
    assert.equal(sibling['system.data-compaction'], undefined);
  });

  await t.test('apply a namespace policy to nested namespaces', async () => {
    await catalog.createNamespace(['ops', 'raw']);
    await catalog.createTable(
      { namespace: ['ops', 'raw'], name: 'syslog' }, heartbeatSchema);
    const nested = await applicable(['ops', 'raw'], 'syslog');
    assert.equal(nested['system.snapshot-expiry'].name, 'ns_expiry');
    assert.equal(nested['system.snapshot-expiry'].inherited, true);
  });

  await t.test('run the maintenance worker until its tasks finish', {
    skip: 'UNSUPPORTED Polaris: policies are stored and resolved only; ' +
      'Polaris has no maintenance worker or task queue that executes them',
  }, () => {});

  await t.test('delete a policy and fall back to the namespace', async () => {
    const path = `${policies}/tbl_expiry`;
    const inUse = await lake.polaris('DELETE', path);
    assert.equal(inUse.status, 400);
    assert.equal(inUse.body.error.type, 'PolicyInUseException');
    assert.equal((await lake.polaris('POST', `${path}/mappings`, {
      target: { type: 'table-like', path: ['ops', 'heartbeats'] },
    })).status, 204);
    assert.equal((await lake.polaris('DELETE', path)).status, 204);
    const again = await lake.polaris('DELETE', path);
    assert.equal(again.status, 404);
    const resolved = await applicable(['ops'], 'heartbeats');
    assert.equal(resolved['system.snapshot-expiry'].name, 'ns_expiry');
    assert.deepEqual(
      JSON.parse(resolved['system.snapshot-expiry'].content).config,
      { 'min-snapshots-to-keep': 10 },
    );
    lake.assertNoServerErrors();
  });
});
