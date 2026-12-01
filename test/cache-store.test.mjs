import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { openSQLiteSnapshotValidationCache } from
  '../dist/metadata/cache-store.js';

test('coalesces persistent snapshot cache recency writes', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cache-test-'));
  const filename = join(directory, 'catalog.sqlite');
  const cache = await openSQLiteSnapshotValidationCache(filename, 'test');
  assert.ok(cache);
  const database = new DatabaseSync(filename);
  t.after(async () => {
    database.close();
    await cache.close?.();
    await rm(directory, { recursive: true, force: true });
  });

  const entry = {
    key: 'snapshot-batch',
    dependencies: [{
      path: 'file:///warehouse/metadata/manifest.avro',
      version: 'version-1',
      lastModifiedMs: 1,
    }],
  };
  await cache.save([entry], 10);
  database.prepare(
    'UPDATE iceberg_catalog_snapshot_validation_cache ' +
      'SET accessed_at = ? WHERE catalog_name = ? AND cache_key = ?',
  ).run(Date.now() - 120_000, 'test', entry.key);
  const readTimestamp = () => database.prepare(
    'SELECT accessed_at FROM iceberg_catalog_snapshot_validation_cache ' +
      'WHERE catalog_name = ? AND cache_key = ?',
  ).get('test', entry.key).accessed_at;

  const firstLoad = await cache.load([entry.key]);
  assert.deepEqual(firstLoad.get(entry.key), entry.dependencies);
  const firstTouch = readTimestamp();
  assert.ok(firstTouch > Date.now() - 120_000);

  await cache.load([entry.key]);
  assert.equal(readTimestamp(), firstTouch);
});
