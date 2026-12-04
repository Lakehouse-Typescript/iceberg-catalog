import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Worker } from 'node:worker_threads';
import test from 'node:test';
import { openSQLiteSnapshotValidationCache } from
  '../dist/metadata/cache-store.js';

const cacheTable = 'iceberg_catalog_snapshot_validation_cache';

test('handles SQLite write rollback, uncloneable entries, and closed caches',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-cache-branches-'));
    const filename = join(directory, 'catalog.sqlite');
    const cache = await openSQLiteSnapshotValidationCache(filename, 'test');
    assert.ok(cache);
    const database = new DatabaseSync(filename);
    t.after(async () => {
      await cache.close?.();
      database.close();
      await rm(directory, { recursive: true, force: true });
    });
    assert.deepEqual(await cache.load([]), new Map());
    await cache.save([], 10);

    database.exec(
      `CREATE TRIGGER reject_cache_write BEFORE INSERT ON ${cacheTable} ` +
        "WHEN NEW.cache_key = 'rollback' BEGIN " +
        "SELECT RAISE(ROLLBACK, 'cache write rejected'); END",
    );
    await assert.rejects(cache.save([{
      key: 'rollback',
      dependencies: [{
        path: 'file:///warehouse/metadata/manifest.avro',
        version: 'version-1',
        lastModifiedMs: 1,
      }],
    }], 10), (error) => error.message === 'cache write rejected');

    await assert.rejects(cache.save([{
      key: 'uncloneable',
      dependencies: [() => undefined],
    }], 10), (error) => error.name === 'DataCloneError');

    await cache.close?.();
    await cache.close?.();
    await assert.rejects(
      cache.load(['after-close']),
      (error) => error.message === 'SQLite cache worker is closed',
    );
  },
);

test('rejects pending SQLite cache requests after an unexpected worker exit',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-cache-exit-'));
    const filename = join(directory, 'catalog.sqlite');
    const originalOn = Worker.prototype.on;
    let cacheWorker;
    let cache;
    Worker.prototype.on = function (event, listener) {
      const result = originalOn.call(this, event, listener);
      if (event === 'message' && !cacheWorker) {
        cacheWorker = this;
      }
      return result;
    };
    try {
      cache = await openSQLiteSnapshotValidationCache(filename, 'test');
    } finally {
      Worker.prototype.on = originalOn;
    }
    assert.ok(cache);
    assert.ok(cacheWorker);
    t.after(async () => {
      await cache.close?.().catch(() => undefined);
      await rm(directory, { recursive: true, force: true });
    });

    const lateResponse = new Promise((resolve) => {
      cacheWorker.once('message', resolve);
    });
    const pending = cache.load(['pending-before-exit']);
    cacheWorker.emit('exit', 7);
    cacheWorker.emit('error', new Error('duplicate worker failure'));
    cacheWorker.ref();

    await assert.rejects(pending, /worker exited with code 7/u);
    await lateResponse;
    await assert.rejects(cache.close(), /worker exited with code 7/u);
  },
);

test('accepts an empty save in the SQLite cache worker protocol', async (t) => {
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
  t.after(() => worker.terminate());

  let id = 0;
  const request = async (payload) => {
    const response = await new Promise((resolve, reject) => {
      const onMessage = (message) => {
        cleanup();
        resolve(message);
      };
      const onError = (error) => {
        cleanup();
        reject(error);
      };
      const cleanup = () => {
        worker.off('message', onMessage);
        worker.off('error', onError);
      };
      worker.once('message', onMessage);
      worker.once('error', onError);
      try {
        worker.postMessage({ ...payload, id: ++id });
      } catch (error) {
        cleanup();
        reject(error);
      }
    });
    assert.equal(response.error, undefined, response.error?.message);
    return response.result;
  };

  assert.equal(await request({ operation: 'open' }), true);
  assert.equal(await request({
    operation: 'save',
    catalogName: 'test',
    entries: [],
    maximumEntries: 10,
  }), true);
  assert.equal(await request({ operation: 'close' }), true);
});
