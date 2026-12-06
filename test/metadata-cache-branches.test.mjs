import assert from 'node:assert/strict';
import test from 'node:test';
import {
  canonicalStoragePath,
  createMetadataCacheKey,
  localValidationCacheFreshnessMs,
  remoteValidationCacheFreshnessMs,
  unwatchedValidationCacheFreshnessMs,
} from '../dist/metadata/validation-support.js';
import {
  hasValidMetadataCache,
  loadValidSnapshotBatches,
  metadataCacheFreshness,
} from '../dist/metadata/cache-lookups.js';

const root = 'file:///warehouse/tenant-a/events';
const otherRoot = 'file:///warehouse/tenant-b/events';
const path = canonicalStoragePath(`${root}/metadata/snap.avro`);
const dependency = { path, version: 'etag:one', lastModifiedMs: 7 };
const batch = { key: 'batch-one', snapshots: [{ 'snapshot-id': 1n }] };
const withinRoot = async () => true;
const staleTimestamp = () =>
  performance.now() - remoteValidationCacheFreshnessMs - 1;

test('keys validated metadata by its immutable metadata location', () => {
  assert.equal(
    createMetadataCacheKey(`${root}/metadata/v1.metadata.json`, root),
    createMetadataCacheKey(`${root}/metadata/v1.metadata.json`, root),
  );
  assert.notEqual(
    createMetadataCacheKey(`${root}/metadata/v1.metadata.json`, root),
    createMetadataCacheKey(`${root}/metadata/v2.metadata.json`, root),
  );
});

function createContext(overrides = {}) {
  return {
    fileIO: {},
    persistentCache: undefined,
    validated: new Map(),
    validatedMetadata: new Map(),
    latestMetadataCacheKeys: new Map(),
    validationDependencyPool: new Map(),
    dirtyDependencies: new Set(),
    unwatchedDependencies: new Set(),
    watchLocalFiles: false,
    ...overrides,
  };
}

function metadataRecord(overrides = {}) {
  return {
    root: canonicalStoragePath(root),
    dependencies: [],
    guardedPaths: [],
    snapshotKeys: [],
    validatedAt: performance.now(),
    ...overrides,
  };
}

function fileIOFor(version) {
  return {
    async getFileVersion() {
      return version;
    },
  };
}

test('checks metadata cache roots, freshness, and dirty paths', () => {
  const missing = createContext();
  assert.equal(hasValidMetadataCache(missing, 'missing', root), false);

  const wrongRoot = createContext({
    validatedMetadata: new Map([
      ['wrong-root', metadataRecord({ root: canonicalStoragePath(otherRoot) })],
    ]),
  });
  assert.equal(hasValidMetadataCache(wrongRoot, 'wrong-root', root), false);
  assert.equal(wrongRoot.validatedMetadata.size, 1);

  const clean = createContext({
    validatedMetadata: new Map([
      ['fresh', metadataRecord({ dependencies: [dependency] })],
    ]),
  });
  assert.equal(hasValidMetadataCache(clean, 'fresh', root), true);

  const siblingRecord = metadataRecord();
  const otherRecord = metadataRecord({ root: canonicalStoragePath(otherRoot) });
  const dirty = createContext({
    validatedMetadata: new Map([
      ['dirty', metadataRecord({ dependencies: [dependency] })],
      ['same-root', siblingRecord],
      ['other-root', otherRecord],
    ]),
    latestMetadataCacheKeys: new Map([
      [canonicalStoragePath(root), 'dirty'],
    ]),
    dirtyDependencies: new Set([path]),
  });
  assert.equal(hasValidMetadataCache(dirty, 'dirty', root), false);
  assert.deepEqual([...dirty.validatedMetadata.keys()], ['other-root']);
  assert.equal(
    dirty.latestMetadataCacheKeys.has(canonicalStoragePath(root)),
    false,
  );

  const dirtyGuard = createContext({
    validatedMetadata: new Map([
      ['guarded', metadataRecord({ guardedPaths: [path] })],
    ]),
    dirtyDependencies: new Set([path]),
  });
  assert.equal(hasValidMetadataCache(dirtyGuard, 'guarded', root), false);

  const expired = createContext({
    validatedMetadata: new Map([
      ['expired', metadataRecord({ validatedAt: staleTimestamp() })],
    ]),
  });
  assert.equal(hasValidMetadataCache(expired, 'expired', root), false);
});

test('selects metadata cache freshness from file watching and dependency state', () => {
  assert.equal(remoteValidationCacheFreshnessMs, 300_000);
  const record = metadataRecord({ dependencies: [dependency] });
  const remote = createContext({ watchLocalFiles: false });
  const local = createContext({ watchLocalFiles: true });
  assert.equal(
    metadataCacheFreshness(remote, record),
    remoteValidationCacheFreshnessMs,
  );
  assert.equal(
    metadataCacheFreshness(local, record),
    localValidationCacheFreshnessMs,
  );

  const unwatchedDependency = createContext({
    unwatchedDependencies: new Set([path]),
  });
  assert.equal(
    metadataCacheFreshness(unwatchedDependency, record),
    unwatchedValidationCacheFreshnessMs,
  );
  const unwatchedGuard = createContext({
    unwatchedDependencies: new Set([path]),
  });
  assert.equal(
    metadataCacheFreshness(
      unwatchedGuard,
      metadataRecord({ guardedPaths: [path] }),
    ),
    unwatchedValidationCacheFreshnessMs,
  );
});

test('loads memory and persistent snapshot records only when versions match', async () => {
  const freshContext = createContext({
    validated: new Map([
      ['batch-one', {
        root: canonicalStoragePath(root),
        snapshotCount: 1,
        dependencies: [dependency],
        validatedAt: performance.now(),
      }],
    ]),
  });
  const fresh = await loadValidSnapshotBatches(
    freshContext,
    [batch],
    root,
    withinRoot,
    undefined,
    new Set(),
  );
  assert.deepEqual([...fresh.keys], ['batch-one']);
  assert.deepEqual([...fresh.versions.values()], [dependency]);

  const staleContext = createContext({
    fileIO: fileIOFor({ version: dependency.version, lastModifiedMs: 7 }),
    validated: new Map([
      ['batch-one', {
        root: canonicalStoragePath(root),
        snapshotCount: 1,
        dependencies: [dependency],
        validatedAt: staleTimestamp(),
      }],
    ]),
  });
  const revalidated = await loadValidSnapshotBatches(
    staleContext,
    [batch],
    root,
    withinRoot,
    undefined,
    new Set(),
  );
  assert.deepEqual([...revalidated.keys], ['batch-one']);

  const mismatchContext = createContext({
    fileIO: fileIOFor({ version: 'etag:changed', lastModifiedMs: 7 }),
    validated: new Map([
      ['batch-one', {
        root: canonicalStoragePath(root),
        snapshotCount: 1,
        dependencies: [dependency],
        validatedAt: staleTimestamp(),
      }],
    ]),
  });
  const mismatched = await loadValidSnapshotBatches(
    mismatchContext,
    [batch],
    root,
    withinRoot,
    undefined,
    new Set(),
  );
  assert.equal(mismatched.keys.size, 0);

  const dirtyContext = createContext({
    fileIO: fileIOFor({ version: dependency.version, lastModifiedMs: 7 }),
    validated: new Map([
      ['batch-one', {
        root: canonicalStoragePath(root),
        snapshotCount: 1,
        dependencies: [dependency],
        validatedAt: staleTimestamp(),
      }],
    ]),
    dirtyDependencies: new Set([path]),
  });
  const dirty = await loadValidSnapshotBatches(
    dirtyContext,
    [batch],
    root,
    withinRoot,
    undefined,
    new Set(),
  );
  assert.equal(dirty.keys.size, 0);
});

test('rechecks fresh dirty records and expires unwatched snapshot records',
  async () => {
    const freshDirtyContext = createContext({
      validated: new Map([
        ['batch-one', {
          root: canonicalStoragePath(root),
          snapshotCount: 1,
          dependencies: [dependency],
          validatedAt: performance.now(),
        }],
      ]),
      dirtyDependencies: new Set([path]),
    });
    const dirty = await loadValidSnapshotBatches(
      freshDirtyContext,
      [batch],
      root,
      withinRoot,
      undefined,
      new Set(),
    );
    assert.equal(dirty.keys.size, 0);

    const unwatchedContext = createContext({
      fileIO: fileIOFor({ version: 'etag:changed', lastModifiedMs: 7 }),
      validated: new Map([
        ['batch-one', {
          root: canonicalStoragePath(root),
          snapshotCount: 1,
          dependencies: [dependency],
          validatedAt:
            performance.now() - unwatchedValidationCacheFreshnessMs - 1,
        }],
      ]),
      unwatchedDependencies: new Set([path]),
    });
    const expired = await loadValidSnapshotBatches(
      unwatchedContext,
      [batch],
      root,
      withinRoot,
      undefined,
      new Set(),
    );
    assert.equal(expired.keys.size, 0);
  });

test('handles missing, failing, and canceled persistent cache reads', async () => {
  const noCache = await loadValidSnapshotBatches(
    createContext(),
    [batch],
    root,
    withinRoot,
    undefined,
    new Set(),
  );
  assert.equal(noCache.keys.size, 0);

  const emptyBatchCache = createContext({
    persistentCache: {
      async load() {
        throw new Error('empty batches should not load');
      },
    },
  });
  await loadValidSnapshotBatches(
    emptyBatchCache,
    [],
    root,
    withinRoot,
    undefined,
    new Set(),
  );

  const cachedContext = createContext({
    fileIO: fileIOFor({ version: dependency.version, lastModifiedMs: 7 }),
    persistentCache: {
      async load(keys) {
        assert.deepEqual(keys, ['batch-one']);
        return new Map([['batch-one', [dependency]]]);
      },
    },
  });
  const cached = await loadValidSnapshotBatches(
    cachedContext,
    [batch],
    root,
    withinRoot,
    undefined,
    new Set(),
  );
  assert.deepEqual([...cached.keys], ['batch-one']);

  const failingContext = createContext({
    persistentCache: {
      async load() {
        throw new Error('cache unavailable');
      },
    },
  });
  const unavailable = await loadValidSnapshotBatches(
    failingContext,
    [batch],
    root,
    withinRoot,
    undefined,
    new Set(),
  );
  assert.equal(unavailable.keys.size, 0);

  const controller = new AbortController();
  const reason = new Error('validation canceled');
  controller.abort(reason);
  const canceledContext = createContext({
    persistentCache: {
      async load() {
        throw new Error('storage stopped');
      },
    },
  });
  await assert.rejects(
    loadValidSnapshotBatches(
      canceledContext,
      [batch],
      root,
      withinRoot,
      controller.signal,
      new Set(),
    ),
    (error) => error === reason,
  );
});
