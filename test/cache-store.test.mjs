import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { Worker } from 'node:worker_threads';
import test from 'node:test';
import {
  openPostgreSQLSnapshotValidationCache,
  openSQLiteSnapshotValidationCache,
} from
  '../dist/metadata/cache-store.js';
import { LruMap } from '../dist/shared/lru-map.js';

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

test('waits through concurrent SQLite catalog writes', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cache-lock-'));
  const filename = join(directory, 'catalog.sqlite');
  const cache = await openSQLiteSnapshotValidationCache(
    filename,
    'test',
    1_000,
  );
  assert.ok(cache);
  const database = new DatabaseSync(filename);
  t.after(async () => {
    database.close();
    await cache.close?.();
    await rm(directory, { recursive: true, force: true });
  });

  database.exec('BEGIN IMMEDIATE');
  const save = cache.save([{
    key: 'busy-cache-entry',
    dependencies: [{
      path: 'file:///warehouse/metadata/manifest.avro',
      version: 'version-1',
      lastModifiedMs: 1,
    }],
  }], 10);
  await new Promise((resolve) => setTimeout(resolve, 50));
  database.exec('COMMIT');
  await save;
  assert.ok((await cache.load(['busy-cache-entry'])).has('busy-cache-entry'));
});

test('refreshes recency and trims the oldest entry', () => {
  const cache = new LruMap(2);
  cache.set('first', { value: 1 });
  cache.set('second', { value: 2 });
  assert.equal(cache.get('first')?.value, 1);
  cache.set('third', { value: 3 });

  assert.deepEqual([...cache.keys()], ['first', 'third']);
  assert.equal(cache.get('second'), undefined);
  assert.equal(cache.delete('missing'), false);
  assert.equal(cache.delete('first'), true);
  cache.clear();
  assert.equal(cache.size, 0);
});

test('enforces weight and byte limits for inserts and replacements', () => {
  const cache = new LruMap(
    5,
    3,
    (value) => value.weight,
    5,
    (value) => value.bytes,
  );
  cache.set('first', { weight: 2, bytes: 1 });
  cache.set('second', { weight: 1, bytes: 2 });
  cache.set('third', { weight: 1, bytes: 2 });
  assert.equal(cache.has('first'), false);

  cache.set('second', { weight: 4, bytes: 1 });
  assert.equal(cache.has('second'), false);
  cache.set('third', { weight: 1, bytes: 6 });
  assert.equal(cache.has('third'), false);
  assert.equal(cache.size, 0);
});

test('ignores malformed SQLite cache rows and treats memory stores as disabled',
  async (t) => {
    assert.equal(
      await openSQLiteSnapshotValidationCache(':memory:', 'test'),
      undefined,
    );
    assert.equal(
      await openSQLiteSnapshotValidationCache(
        'catalog.sqlite?mode=memory',
        'test',
      ),
      undefined,
    );
    assert.equal(
      await openSQLiteSnapshotValidationCache('file::memory:', 'test'),
      undefined,
    );
    assert.equal(
      await openSQLiteSnapshotValidationCache(
        new URL('https://example.com/catalog.sqlite'),
        'test',
      ),
      undefined,
    );

    const directory = await mkdtemp(join(tmpdir(), 'iceberg-cache-rows-'));
    const filename = join(directory, 'catalog.sqlite');
    const cache = await openSQLiteSnapshotValidationCache(filename, 'test');
    assert.ok(cache);
    const database = new DatabaseSync(filename);
    t.after(async () => {
      database.close();
      await cache.close?.();
      await rm(directory, { recursive: true, force: true });
    });

    const insert = database.prepare(
      'INSERT INTO iceberg_catalog_snapshot_validation_cache ' +
        '(catalog_name, cache_key, dependencies, accessed_at) ' +
        'VALUES (?, ?, ?, ?)',
    );
    const valid = [{
      path: 'file:///warehouse/metadata/manifest.avro',
      version: 'version-1',
      lastModifiedMs: 12,
    }];
    insert.run('test', 'valid', JSON.stringify(valid), 0);
    insert.run('test', 'bad-json', '{', 0);
    insert.run('test', 'not-array', '{}', 0);
    insert.run('test', 'non-record', '[1]', 0);
    insert.run('test', 'invalid-path', JSON.stringify([{ path: 1 }]), 0);
    insert.run('test', 'invalid-version', JSON.stringify([{
      path: 'file:///metadata.json',
      version: '',
      lastModifiedMs: 1,
    }]), 0);
    insert.run('test', 'invalid-time', JSON.stringify([{
      path: 'file:///metadata.json',
      version: 'version-1',
      lastModifiedMs: null,
    }]), 0);
    insert.run('test', 12, JSON.stringify(valid), 0);
    insert.run('test', 'bad-time', JSON.stringify(valid), 'not-a-number');
    database.exec(
      'CREATE TRIGGER reject_cache_touch BEFORE UPDATE ON ' +
        'iceberg_catalog_snapshot_validation_cache BEGIN ' +
        "SELECT RAISE(ABORT, 'cache touch unavailable'); END",
    );

    const entries = await cache.load([
      'valid',
      'bad-json',
      'not-array',
      'non-record',
      'invalid-path',
      'invalid-version',
      'invalid-time',
      'bad-time',
      'missing',
    ]);
    assert.equal(entries.size, 2);
    assert.deepEqual(entries.get('valid'), valid);
    assert.deepEqual(entries.get('bad-time'), valid);
    await cache.save([], 10);
  },
);

test('opens file URL caches and closes a worker after startup failure',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-cache-url-'));
    t.after(() => rm(directory, { recursive: true, force: true }));

    const filename = join(directory, 'catalog.sqlite');
    const cache = await openSQLiteSnapshotValidationCache(
      pathToFileURL(filename),
      'file-url',
    );
    assert.ok(cache);
    await cache.close?.();

    await assert.rejects(
      openSQLiteSnapshotValidationCache(
        join(directory, 'missing', 'catalog.sqlite'),
        'startup-error',
      ),
    );
  },
);

test('validates SQLite cache worker startup data', async () => {
  const workerFile = new URL(
    '../dist/metadata/cache-store-worker.js',
    import.meta.url,
  );
  const valid = {
    filename: ':memory:',
    catalogName: 'test',
    table: 'cache',
    loadBatchSize: 10,
    touchInterval: 60_000,
    busyTimeoutMs: 5_000,
  };
  const invalidConfigurations = [
    null,
    { ...valid, filename: 1 },
    { ...valid, catalogName: null },
    { ...valid, table: {} },
    { ...valid, loadBatchSize: '10' },
    { ...valid, loadBatchSize: 1.5 },
    { ...valid, loadBatchSize: 0 },
    { ...valid, touchInterval: '60' },
    { ...valid, touchInterval: Infinity },
    { ...valid, touchInterval: -1 },
    { ...valid, busyTimeoutMs: 1.5 },
    { ...valid, busyTimeoutMs: -1 },
  ];

  for (const workerData of invalidConfigurations) {
    const error = await new Promise((resolve, reject) => {
      const worker = new Worker(workerFile, { workerData });
      worker.once('error', resolve);
      worker.once('exit', (code) => {
        if (code === 0) {
          reject(new Error('Invalid worker configuration was accepted'));
        }
      });
    });
    assert.match(error.message, /Invalid SQLite cache worker configuration/u);
  }
});

test('reports cache worker requests made before opening its database', async () => {
  const worker = new Worker(
    new URL('../dist/metadata/cache-store-worker.js', import.meta.url),
    {
      workerData: {
        filename: ':memory:',
        catalogName: 'test',
        table: 'cache',
        loadBatchSize: 10,
        touchInterval: 60_000,
        busyTimeoutMs: 5_000,
      },
    },
  );
  try {
    const result = await new Promise((resolve, reject) => {
      worker.once('message', resolve);
      worker.once('error', reject);
      worker.postMessage({
        operation: 'load',
        catalogName: 'test',
        keys: [],
        id: 1,
      });
    });
    assert.equal(result.id, 1);
    assert.equal(result.error.message, 'SQLite cache worker is not open');
  } finally {
    await worker.terminate();
  }
});

test('batches PostgreSQL cache reads and writes and tolerates touch failures',
  async () => {
    const calls = [];
    const valid = [{
      path: 's3://warehouse/metadata/manifest.avro',
      version: 'version-1',
      lastModifiedMs: 12,
    }];
    const pool = {
      async query(sql, values) {
        calls.push([sql, values]);
        if (sql.startsWith('SELECT cache_key')) {
          return {
            rows: [
              {
                cache_key: 'valid',
                dependencies: valid,
                accessed_at: '0',
              },
              { cache_key: 12, dependencies: valid, accessed_at: 0 },
              { cache_key: 'invalid', dependencies: '{', accessed_at: 0 },
            ],
          };
        }
        if (sql.startsWith('UPDATE')) {
          throw new Error('cache touch failed');
        }
        return { rows: [] };
      },
    };
    const cache = await openPostgreSQLSnapshotValidationCache(pool, 'test');

    assert.deepEqual(await cache.load([]), new Map());
    const loaded = await cache.load(Array.from({ length: 2_001 }, (_, index) =>
      `key-${index}`));
    assert.deepEqual(loaded, new Map([['valid', valid]]));
    await cache.save([], 10);
    await cache.save(Array.from({ length: 501 }, (_, index) => ({
      key: `key-${index}`,
      dependencies: valid,
    })), 10);

    assert.equal(
      calls.filter(([sql]) => sql.startsWith('SELECT cache_key')).length,
      2,
    );
    assert.equal(calls.filter(([sql]) => sql.startsWith('UPDATE')).length, 2);
    assert.equal(calls.filter(([sql]) => sql.startsWith('INSERT')).length, 2);
    assert.equal(calls.filter(([sql]) => sql.startsWith('DELETE')).length, 1);
  },
);
