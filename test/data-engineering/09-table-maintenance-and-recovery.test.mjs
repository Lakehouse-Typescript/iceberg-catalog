// Workflow 09: operating a high-churn IoT table.
//
// Five-minute micro-batches leave a sensor table with many small files,
// manifests, and snapshots. The on-call data engineer compacts data files,
// rewrites manifests, expires history, and removes an orphan left by a crashed
// job, proving after each step that query results did not change. A
// scheduled maintenance policy is then resolved and executed by the
// maintenance worker. Finally an accidental drop is recovered from the
// soft-delete bin, a purge really removes files, and a rename keeps storage.
import assert from 'node:assert/strict';
import { readdir, stat, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  runSQLiteCatalogMaintenanceWorker,
} from '../../dist/index.js';
import {
  seededRandom,
  sqlTimestamp,
  startLakehouse,
} from './lakehouse.mjs';

const readingSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'device_id', required: true, type: 'int' },
    { id: 2, name: 'reading_ts', required: true, type: 'timestamptz' },
    { id: 3, name: 'temperature_c', required: true, type: 'decimal(6,2)' },
    { id: 4, name: 'humidity_pct', required: true, type: 'int' },
    { id: 5, name: 'battery_pct', required: true, type: 'int' },
  ],
};

const fingerprintQuery = `
  SELECT device_id, COUNT(*), MIN(temperature_c), MAX(temperature_c),
         SUM(temperature_c), SUM(humidity_pct), MIN(battery_pct)
  FROM sensor_readings
  GROUP BY device_id
  ORDER BY device_id`;

async function listFiles(directory) {
  const entries = await readdir(directory, {
    recursive: true,
    withFileTypes: true,
  }).catch((error) => {
    if (error.code === 'ENOENT') {
      return [];
    }
    throw error;
  });
  return entries
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name));
}

function microBatch(random, batch) {
  return Array.from({ length: 64 }, (_, index) => {
    const deviceId = (index % 32) + 1;
    return {
      device_id: deviceId,
      reading_ts: new Date(Date.UTC(2026, 11, 1) + batch * 300_000 +
        index * 1_000),
      temperature_c: (random.integer(-1_500, 4_500) / 100).toFixed(2),
      humidity_pct: random.integer(10, 95),
      battery_pct: Math.max(1, 100 - batch - random.integer(0, 3)),
    };
  });
}

test('09 small-file compaction, snapshot expiry, scheduled maintenance, and table recovery', async (t) => {
  const lake = await startLakehouse(t, {
    softDelete: { retentionMs: 7 * 86_400_000 },
  });
  const catalog = await lake.connect();
  const random = seededRandom(909);
  const readings = { namespace: ['iot'], name: 'sensor_readings' };
  const sql = { namespace: ['iot'] };
  const batches = 24;
  let fingerprint;
  let tableDirectory;
  let firstSnapshot;

  const count = async (metadataTable) => {
    const [[rows]] = await lake.rows(
      `SELECT COUNT(*) FROM sensor_readings.${metadataTable}`, sql);
    return Number(rows);
  };

  await t.test('ingest five-minute micro-batches into a bucketed table', async () => {
    await catalog.createNamespace(['iot'], { owner: 'device-telemetry' });
    const created = await catalog.createTable(readings, readingSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 1,
          'field-id': 1000,
          name: 'device_bucket',
          transform: 'bucket[4]',
        }],
      },
      properties: { 'history.expire.min-snapshots-to-keep': '1' },
    });
    for (let batch = 0; batch < batches; batch += 1) {
      const committed = await catalog.append(readings,
        microBatch(random, batch));
      firstSnapshot ??= committed.metadata['current-snapshot-id'];
    }
    const { metadata } = await catalog.loadTableMetadata(readings);
    tableDirectory = fileURLToPath(metadata.location);
    assert.ok(created.metadataLocation);
    assert.equal(await count('snapshots'), batches);
    assert.equal(await count('manifests'), batches);
    assert.equal(await count('files'), batches * 4);
    fingerprint = await lake.rows(fingerprintQuery, sql);
    assert.equal(fingerprint.length, 32);
  });

  await t.test('compact small files without changing results', async () => {
    const result = await lake.execute(
      "CALL system.rewrite_data_files(table => 'sensor_readings', " +
        'rewrite_all => TRUE)',
      sql,
    );
    assert.equal(result.kind, 'maintenance');
    assert.equal(await count('files'), 4);
    assert.deepEqual(await lake.rows(fingerprintQuery, sql), fingerprint);
    const [[operation]] = await lake.rows(
      'SELECT operation FROM sensor_readings.snapshots ' +
        'ORDER BY committed_at DESC LIMIT 1',
      sql,
    );
    assert.equal(operation, 'replace');
  });

  await t.test('rewrite manifests into a single manifest', async () => {
    await lake.execute(
      "CALL system.rewrite_manifests('sensor_readings')", sql);
    assert.equal(await count('manifests'), 1);
    assert.deepEqual(await lake.rows(fingerprintQuery, sql), fingerprint);
  });

  await t.test('expire old snapshots with the SQL procedure', async () => {
    await lake.execute(
      "CALL system.expire_snapshots(table => 'sensor_readings', " +
        'older_than => $1, retain_last => 2)',
      { ...sql, parameters: [sqlTimestamp('2099-01-01T00:00:00Z')] },
    );
    assert.equal(await count('snapshots'), 2);
    const expired = await lake.sqlFailure(
      'SELECT COUNT(*) FROM sensor_readings VERSION AS OF $1',
      { ...sql, parameters: [firstSnapshot] },
    );
    assert.equal(expired.status, 404);
    assert.deepEqual(await lake.rows(fingerprintQuery, sql), fingerprint);
  });

  await t.test('decline client-side expiration without a metadata guard', async () => {
    const before = await catalog.loadTableMetadata(readings);
    await assert.rejects(
      catalog.expireSnapshots(readings, {
        retainLast: 1,
        olderThan: Date.now() + 60_000,
      }),
      /metadata location guard/u,
    );
    const after = await catalog.loadTableMetadata(readings);
    assert.equal(after.metadataLocation, before.metadataLocation);
  });

  await t.test('remove an orphan file left by a crashed writer', async () => {
    const orphan = join(tableDirectory, 'data', 'crashed-job-00042.parquet');
    await writeFile(orphan, 'partial write from a killed executor');
    const threeDaysAgo = new Date(Date.now() - 3 * 86_400_000);
    await utimes(orphan, threeDaysAgo, threeDaysAgo);
    const dryRun = await catalog.removeOrphanFiles(readings, {
      olderThan: Date.now() - 86_400_000,
      dryRun: true,
    });
    assert.ok(dryRun.candidates.some((path) =>
      path.endsWith('crashed-job-00042.parquet')));
    assert.deepEqual(dryRun.deleted, []);
    // Deletion is opt-in and limited to a location the caller vouches for.
    const { metadata } = await catalog.loadTableMetadata(readings);
    const cleaned = await catalog.removeOrphanFiles(readings, {
      olderThan: Date.now() - 86_400_000,
      dryRun: false,
      trustedLocation: metadata.location,
    });
    assert.deepEqual(
      cleaned.deleted.map((path) => path.split('/').at(-1)),
      ['crashed-job-00042.parquet'],
    );
    await assert.rejects(stat(orphan), { code: 'ENOENT' });
    assert.deepEqual(await lake.rows(fingerprintQuery, sql), fingerprint);
  });

  await t.test('resolve layered maintenance policies for the table', async () => {
    const policies = '/management/v1/warehouse/iceberg/maintenance-policies';
    const namespacePolicy = await lake.rest('PUT', policies, {
      type: 'system.snapshot-expiry',
      scope: { type: 'namespace', namespace: ['iot'] },
      content: {
        version: '1',
        enabled: true,
        config: {
          'max-snapshot-age-ms': 86_400_000,
          'min-snapshots-to-keep': 10,
        },
      },
    });
    assert.equal(namespacePolicy.status < 300, true,
      JSON.stringify(namespacePolicy.body));
    const tablePolicy = await lake.rest('PUT', policies, {
      type: 'system.snapshot-expiry',
      scope: { type: 'table', identifier: readings },
      content: {
        version: '1',
        enabled: true,
        config: {
          'min-snapshots-to-keep': 1,
          'max-snapshot-age-ms': 1,
          'disable-min-age-check': true,
          'cleanup-level': 'all',
          'interval-ms': 60_000,
        },
      },
    });
    assert.equal(tablePolicy.status < 300, true,
      JSON.stringify(tablePolicy.body));
    const resolved = await lake.rest('POST', `${policies}/resolve`, {
      scope: { type: 'table', identifier: readings },
    });
    assert.equal(resolved.status, 200, JSON.stringify(resolved.body));
    const [expiry] = resolved.body.policies.filter(({ type }) =>
      type === 'system.snapshot-expiry');
    assert.equal(expiry.appliedAt, 'table');
    assert.equal(expiry.config['min-snapshots-to-keep'], 1);
  });

  await t.test('let the maintenance worker execute the scheduled policy', async () => {
    for (let batch = batches; batch < batches + 3; batch += 1) {
      await catalog.append(readings, microBatch(random, batch));
    }
    const snapshotsBefore = await count('snapshots');
    const manifestListsBefore = (await listFiles(
      join(tableDirectory, 'metadata'))).filter((path) =>
      path.split('/').at(-1).startsWith('snap-')).length;
    await runSQLiteCatalogMaintenanceWorker({
      database: join(lake.directory, 'catalog.sqlite'),
      warehouse: lake.warehouse,
      worker: {
        workerId: 'workflow-09-worker',
        idleTimeoutMs: 3_000,
        pollIntervalMs: 50,
        scheduleCheckIntervalMs: 1_000,
        onTaskError: (_task, error) => {
          throw error;
        },
      },
    });
    const stats = await lake.rest('GET',
      '/management/v1/warehouse/iceberg/tasks/stats');
    assert.equal(stats.status, 200);
    t.diagnostic(`maintenance task stats: ${JSON.stringify(stats.body)}`);
    const snapshotsAfter = await count('snapshots');
    assert.ok(snapshotsAfter < snapshotsBefore,
      `snapshots ${snapshotsBefore} -> ${snapshotsAfter}`);
    // cleanup-level "all" also deletes manifest lists of expired snapshots.
    const manifestListsAfter = (await listFiles(
      join(tableDirectory, 'metadata'))).filter((path) =>
      path.split('/').at(-1).startsWith('snap-')).length;
    assert.ok(manifestListsAfter < manifestListsBefore,
      `manifest lists ${manifestListsBefore} -> ${manifestListsAfter}`);
    const [[rows]] = await lake.rows(
      'SELECT COUNT(*) FROM sensor_readings', sql);
    assert.equal(rows, BigInt((batches + 3) * 64));
  });

  await t.test('recover an accidentally dropped table from the soft-delete bin', async () => {
    const [[rowsBefore]] = await lake.rows(
      'SELECT COUNT(*) FROM sensor_readings', sql);
    const historyBefore = await count('history');
    await catalog.dropTable(readings);
    assert.equal(await catalog.tableExists(readings), false);
    const missing = await lake.sqlFailure(
      'SELECT COUNT(*) FROM sensor_readings', sql);
    assert.equal(missing.status, 404);

    const bin = '/management/v1/warehouse/iceberg/deleted-tabulars';
    const listed = await lake.rest('GET', `${bin}?pageSize=10`);
    const [entry] = listed.body['deleted-tabulars'];
    assert.deepEqual(
      [entry.type, entry.namespace, entry.name],
      ['table', ['iot'], 'sensor_readings'],
    );
    const retention = Date.parse(entry['expiration-date']) -
      Date.parse(entry['deleted-at']);
    assert.equal(retention, 7 * 86_400_000);
    const restored = await lake.rest(
      'POST', `${bin}/${entry['deleted-id']}/undrop`);
    assert.ok(restored.status < 300, JSON.stringify(restored.body));
    const [[rowsAfter]] = await lake.rows(
      'SELECT COUNT(*) FROM sensor_readings', sql);
    assert.equal(rowsAfter, rowsBefore);
    assert.equal(await count('history'), historyBefore);
    const afterRestore = await lake.rest('GET', `${bin}?pageSize=10`);
    assert.deepEqual(afterRestore.body['deleted-tabulars'], []);
  });

  await t.test('purge a scratch table and its files for good', async () => {
    const scratch = { namespace: ['iot'], name: 'backfill_scratch' };
    await catalog.createTable(scratch, readingSchema, { formatVersion: 2 });
    await catalog.append(scratch, microBatch(random, 0));
    const { metadata } = await catalog.loadTableMetadata(scratch);
    const scratchDirectory = fileURLToPath(metadata.location);
    assert.ok((await listFiles(scratchDirectory)).length > 0);
    await catalog.dropTable(scratch, true);
    assert.deepEqual(await listFiles(scratchDirectory), []);
    const listed = await lake.rest('GET',
      '/management/v1/warehouse/iceberg/deleted-tabulars?pageSize=10');
    assert.deepEqual(listed.body['deleted-tabulars'], []);
  });

  await t.test('promote a staging table by rename and keep its storage', async () => {
    const staging = { namespace: ['iot'], name: 'readings_v2_staging' };
    const promoted = { namespace: ['iot'], name: 'readings_v2' };
    await catalog.createTable(staging, readingSchema, { formatVersion: 2 });
    await catalog.append(staging, microBatch(random, 1));
    const before = await catalog.loadTableMetadata(staging);
    await catalog.renameTable(staging, promoted);
    const after = await catalog.loadTableMetadata(promoted);
    assert.equal(after.metadata.location, before.metadata.location);
    assert.equal(await catalog.tableExists(staging), false);
    const [[rows]] = await lake.rows('SELECT COUNT(*) FROM readings_v2', sql);
    assert.equal(rows, 64n);
    // The freed name gets a fresh location instead of reusing the old one.
    await catalog.createTable(staging, readingSchema, { formatVersion: 2 });
    const reused = await catalog.loadTableMetadata(staging);
    assert.notEqual(reused.metadata.location, before.metadata.location);
    lake.assertNoServerErrors();
  });
});
