import assert from 'node:assert/strict';
import {
  mkdtemp,
  mkdir,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { IcebergError } from 'iceberg-typescript';
import {
  assertNoOverlappingTable,
  assertNamespaceLocationAvailable,
  cacheCatalogViewStorageLocations,
  failInvalidPublication,
  forgetCatalogViewStorageLocations,
  moveCatalogViewStorageLocations,
  rollbackPublishedTable,
  withCatalogLocationLock,
  withCatalogLocationLockRequests,
  withCatalogLocationLocks,
  withUniqueTableLocation,
} from '../dist/catalog/security.js';
import {
  assertSafeIdentifier,
  assertSafeNamespace,
  canonicalStorageLocation,
  createLocationChecker,
  isLocationWithin,
  loadNamespaceLocation,
  namespaceLocationFor,
  parentStorageLocation,
  resolveTableLocation,
  tableLocationFor,
  tableLocationLockKey,
  tableLocationLockRequests,
} from '../dist/catalog/locations.js';
import {
  isStorageLocationWithin,
  localPath,
  normalizeStorageLocation,
  remoteLocation,
  realPathOrResolve,
  storageLocationLookupKeys,
  storageLocationsOverlap,
} from '../dist/catalog/storage-location.js';

test('resolves missing local path segments in order', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-location-'));
  try {
    const warehouse = join(directory, 'warehouse');
    assert.equal(
      await isLocationWithin(
        warehouse,
        join(warehouse, 'namespace', 'table'),
        true,
      ),
      true,
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('blocks local symlinks that lead outside the warehouse', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-location-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const outside = join(directory, 'outside');
    await mkdir(warehouse);
    await mkdir(outside);
    await symlink(outside, join(warehouse, 'escape'));
    assert.equal(
      await isLocationWithin(
        warehouse,
        join(warehouse, 'escape', 'table'),
        true,
      ),
      false,
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('rejects local locations with encoded parent segments', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-location-'));
  try {
    const warehouse = join(directory, 'warehouse');
    await mkdir(warehouse);
    const candidate =
      `file:${warehouse}/table-t/%2e%2e/%2e%2e/secret/table-s/data.parquet`;
    assert.equal(await isLocationWithin(warehouse, candidate, true), false);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('rejects local parent segments after a symlink', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-location-'));
  try {
    const warehouse = join(directory, 'warehouse');
    await mkdir(warehouse);
    await symlink(directory, join(warehouse, 'escape'));
    const candidate = `file:${warehouse}/escape/../secret/data.parquet`;
    assert.equal(await isLocationWithin(warehouse, candidate, true), false);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('rejects parent segments in remote storage locations', async () => {
  for (const root of [
    's3://bucket/warehouse',
    'gs://bucket/warehouse',
    'abfss://container@account.dfs.core.windows.net/warehouse',
  ]) {
    assert.equal(
      await isLocationWithin(root, `${root}/table/../outside/data.parquet`),
      false,
    );
    assert.equal(
      await isLocationWithin(root, `${root}/table/%2e%2e/outside/data.parquet`),
      false,
    );
  }
});

test('normalizes repeated slashes in remote storage paths', async () => {
  for (const root of [
    's3a://bucket/warehouse',
    'hdfs://namenode:8020/warehouse',
  ]) {
    assert.equal(
      await isLocationWithin(root, `${root}//finance/table-ledger`),
      true,
    );
    assert.equal(
      await isLocationWithin(
        `${root}/finance`,
        `${root}//finance/table-ledger`,
      ),
      true,
    );
  }
});

test('encodes identifiers into local warehouse locations', () => {
  const namespaceLocation = namespaceLocationFor(
    '/warehouse',
    ['tenant one'],
  );
  const location = tableLocationFor(namespaceLocation, 'events+daily');
  assert.equal(
    location,
    'file:///warehouse/tenant%20one/table-events+daily',
  );
});

test('resolves and canonicalizes remote storage locations', async () => {
  const namespace = namespaceLocationFor(
    's3://bucket/warehouse///',
    ['tenant one', 'region/eu'],
  );
  assert.equal(
    namespace,
    's3://bucket/warehouse/tenant%20one/region%2Feu',
  );
  assert.equal(
    tableLocationFor(namespace, 'events+daily'),
    's3://bucket/warehouse/tenant%20one/region%2Feu/table-events%2Bdaily',
  );
  assert.equal(
    resolveTableLocation('s3://bucket/warehouse/ns', 'table one'),
    's3://bucket/warehouse/ns/table one',
  );
  assert.equal(
    resolveTableLocation('s3://bucket/warehouse/ns', '/shared/table'),
    's3://bucket/shared/table',
  );
  assert.equal(resolveTableLocation('relative-root', 'table'), 'table');
  assert.equal(
    resolveTableLocation('s3://bucket/warehouse/ns', 'file:///table'),
    'file:///table',
  );
  assert.equal(
    canonicalStorageLocation('s3a://bucket/warehouse//'),
    's3://bucket/warehouse//',
  );
  assert.equal(
    parentStorageLocation('s3a://bucket/warehouse/ns'),
    's3://bucket/warehouse/',
  );
  assert.equal(parentStorageLocation('s3://bucket/warehouse'),
    's3://bucket/');
  assert.equal(parentStorageLocation('https://example.com/a/b'),
    'https://example.com/a/');
  assert.equal(canonicalStorageLocation('https://example.com/a/../b'),
    'https://example.com/a/../b');
  assert.equal(namespaceLocationFor('relative-root', ['ns']),
    pathToFileURL(resolve('relative-root', 'ns')).href);
  assert.equal(tableLocationFor('relative-ns', 'events'),
    pathToFileURL(resolve('relative-ns', 'table-events')).href);
  assert.equal(parentStorageLocation('relative-path'), undefined);
  assert.equal(canonicalStorageLocation('relative-path'), 'relative-path');
});

test('covers storage URL aliases, normalization fallbacks, and overlap checks', async () => {
  const fileUrl = new URL('file:///tmp/warehouse/table');
  assert.equal(normalizeStorageLocation(fileUrl).kind, 'local');
  const legacyFileUrl = normalizeStorageLocation('file:/tmp/a%20b');
  assert.deepEqual(legacyFileUrl.localPaths, ['/tmp/a%20b', '/tmp/a b']);
  assert.equal(normalizeStorageLocation('relative/path'), undefined);

  const azure = normalizeStorageLocation(
    'wasbs://Container@account.blob.core.windows.net/data',
  );
  assert.equal(azure.storage, 'azure:account.dfs.core.windows.net/container');
  assert.equal(azure.canonicalOrigin,
    'abfss://container@account.dfs.core.windows.net');
  assert.equal(normalizeStorageLocation(
    'abfs:///container/data',
  ), undefined);
  assert.equal(normalizeStorageLocation(
    'abfss://container@account.dfs.core.windows.net:8080/data',
  ), undefined);
  assert.equal(normalizeStorageLocation(
    'abfss://container@[invalid/data',
  ), undefined);
  assert.equal(normalizeStorageLocation(
    'abfss://bad_container@account.dfs.core.windows.net/data',
  ), undefined);
  assert.equal(normalizeStorageLocation(
    'abfss://account.dfs.core.windows.net/data',
  ), undefined);
  assert.equal(normalizeStorageLocation(
    'abfss://@account.dfs.core.windows.net/data',
  ), undefined);
  assert.equal(normalizeStorageLocation(
    'abfs://container@account.dfs.core.windows.net',
  ).path, '/');
  assert.equal(normalizeStorageLocation(
    'abfss://My_Container@onelake.dfs.fabric.microsoft.com/data',
  ).storage, 'azure:onelake.dfs.fabric.microsoft.com/my_container');

  const gcs = normalizeStorageLocation('gcs://user:secret@bucket/data');
  assert.equal(gcs.storage, 'gs:user:secret@bucket');
  assert.deepEqual(storageLocationLookupKeys('gcs://bucket/data'), [
    'gs://bucket/data',
    'gcs://bucket/data',
  ]);
  assert.equal(normalizeStorageLocation('s3://bucket?version=1').path, '/');
  assert.equal(normalizeStorageLocation('s3://bad host/data'), undefined);
  assert.equal(normalizeStorageLocation('s3://user@bucket/data').storage,
    's3:user@bucket');
  assert.equal(normalizeStorageLocation('opaque:value'), undefined);
  assert.equal(normalizeStorageLocation('file:///tmp/bad%'), undefined);
  assert.equal(normalizeStorageLocation('file:/tmp/bad%').kind, 'local');
  assert.equal(remoteLocation('s3://bucket/path/%ZZ')
    .hasEncodedParentSegment, false);
  assert.deepEqual(
    storageLocationLookupKeys('relative/path'),
    ['relative/path'],
  );
  assert.equal(storageLocationLookupKeys('file:/tmp/a%20b').length, 2);
  assert.deepEqual(remoteLocation('/tmp/warehouse'), undefined);
  assert.equal(localPath('/tmp/warehouse'), '/tmp/warehouse');
  assert.equal(localPath('s3://bucket/warehouse'), undefined);

  assert.equal(await isStorageLocationWithin('s3://bucket', 's3://bucket/key'),
    true);
  assert.equal(await isStorageLocationWithin(
    's3://bucket/root',
    's3://bucket/rooted/key',
  ), false);
  assert.equal(await isStorageLocationWithin(
    's3://bucket/root',
    'gs://bucket/root/key',
  ), false);
  assert.equal(await storageLocationsOverlap(
    's3://bucket/root/table',
    's3a://bucket/root/table/metadata',
  ), true);
  assert.equal(await storageLocationsOverlap(
    's3://bucket/left',
    's3://bucket/right',
  ), false);
  assert.equal(await storageLocationsOverlap(
    's3://bucket/a/%2e%2e/b',
    's3://bucket/b',
  ), true);
  assert.equal(await storageLocationsOverlap(
    'file:/tmp/a/%2e%2e/private',
    'file:///tmp/private',
  ), true);
  const deeplyEncodedParent = '%2525252525252525252e%2525252525252525252e';
  assert.equal(await isStorageLocationWithin(
    's3://bucket/root',
    `s3://bucket/root/${deeplyEncodedParent}/data`,
  ), false);
  assert.equal(await isStorageLocationWithin('/tmp', '/tmp/\0invalid'), false);
  await assert.rejects(realPathOrResolve('/tmp/\0invalid'));
});

test('checks remote location roots and builds hierarchical lock requests', async () => {
  const within = createLocationChecker('s3://bucket/warehouse');
  assert.equal(await within('s3://bucket/warehouse'), true);
  assert.equal(await within('s3://bucket/warehouse', true), false);
  assert.equal(await within('s3://bucket/warehouse/ns/table'), true);
  assert.equal(await within('s3://bucket/warehouse/ns/table', true), true);
  assert.equal(await within('s3://other/warehouse/ns/table'), false);

  assert.equal(
    await tableLocationLockKey(
      's3://bucket/warehouse',
      's3://bucket/warehouse/ns/table',
    ),
    's3://bucket/warehouse/ns',
  );
  assert.deepEqual(
    await tableLocationLockRequests(
      's3://bucket/warehouse',
      's3://bucket/warehouse/ns/table',
    ),
    [
      { key: 's3://bucket/warehouse/ns', mode: 'shared' },
      { key: 's3://bucket/warehouse/ns/table', mode: 'exclusive' },
    ],
  );
  await assert.rejects(
    tableLocationLockRequests(
      's3://bucket/warehouse',
      's3://bucket/warehouse/ns/%2Ftable',
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.equal(
    await tableLocationLockKey(
      's3://bucket/warehouse',
      's3://bucket/warehouse/ns/%2e%2e/outside/table',
    ),
    undefined,
  );
  assert.deepEqual(
    await tableLocationLockRequests(
      's3://bucket/warehouse',
      's3://bucket/warehouse/ns/%2e%2e/outside/table',
    ),
    [],
  );
  assert.deepEqual(
    await tableLocationLockRequests(
      's3://bucket/warehouse',
      's3://bucket/outside/table',
    ),
    [],
  );
  assert.equal(
    await tableLocationLockKey(
      's3://bucket/warehouse',
      'gs://bucket/warehouse/ns/table',
    ),
    undefined,
  );
  assert.deepEqual(
    await tableLocationLockRequests(
      's3://bucket/warehouse',
      'gs://bucket/warehouse/ns/table',
    ),
    [],
  );
  assert.equal(
    await tableLocationLockKey(
      's3://bucket/warehouse',
      's3://bucket/warehouse-sibling/ns/table',
    ),
    undefined,
  );
  assert.deepEqual(
    await tableLocationLockRequests(
      's3://bucket/warehouse',
      's3://bucket/warehouse-sibling/ns/table',
    ),
    [],
  );
  assert.equal(
    await tableLocationLockKey(
      's3://bucket/warehouse',
      's3://bucket/warehouse',
    ),
    undefined,
  );
  assert.deepEqual(
    await tableLocationLockRequests(
      's3://bucket/warehouse',
      's3://bucket/warehouse',
    ),
    [],
  );
  assert.equal(await tableLocationLockKey('relative-root', 'relative-table'),
    undefined);
  assert.deepEqual(
    await tableLocationLockRequests('relative-root', 'relative-table'),
    []);
  assert.deepEqual(await tableLocationLockRequests(
    '/warehouse',
    's3://bucket/warehouse/table',
  ), []);
});

test('builds local lock requests and checks identifier segments', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-lock-key-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const warehouse = join(directory, 'warehouse');
  const table = join(warehouse, 'tenant', 'table');
  await mkdir(warehouse);

  assert.equal(await tableLocationLockKey(warehouse, table),
    `file://${join(warehouse, 'tenant')}`);
  assert.equal(await tableLocationLockKey(warehouse, warehouse), undefined);
  assert.deepEqual(await tableLocationLockRequests(warehouse, table), [
    { key: `file://${join(warehouse, 'tenant')}`, mode: 'shared' },
    { key: `file://${table}`, mode: 'exclusive' },
  ]);
  assert.deepEqual(
    await tableLocationLockRequests(warehouse, join(directory, 'outside')),
    [],
  );
  assert.deepEqual(await tableLocationLockRequests(warehouse, warehouse), []);

  const file = join(warehouse, 'not-a-directory');
  await writeFile(file, 'file');
  assert.deepEqual(await tableLocationLockRequests(
    warehouse,
    join(file, 'child', 'table'),
  ), [
    { key: `file://${file}`, mode: 'shared' },
    { key: `file://${join(file, 'child')}`, mode: 'shared' },
    { key: `file://${join(file, 'child', 'table')}`, mode: 'exclusive' },
  ]);

  const firstLoop = join(warehouse, 'loop-a');
  const secondLoop = join(warehouse, 'loop-b');
  await symlink(secondLoop, firstLoop);
  await symlink(firstLoop, secondLoop);
  await assert.rejects(tableLocationLockKey(warehouse, firstLoop), {
    code: 'ELOOP',
  });

  assert.equal(assertSafeNamespace([], true), undefined);
  assert.equal(
    assertSafeIdentifier({ namespace: [], name: 'table' }),
    undefined,
  );
  assert.throws(() => assertSafeNamespace([]), /at least one/u);
  assert.throws(() =>
    assertSafeIdentifier({ namespace: [], name: '../table' }));
});

test('loads namespace properties before using the warehouse fallback', async () => {
  const calls = [];
  const withLocation = await loadNamespaceLocation({
    async loadNamespace(namespace, options) {
      calls.push([namespace, options]);
      return { location: 's3://bucket/custom/ns' };
    },
  }, 's3://bucket/warehouse', ['custom', 'ns']);
  const fallback = await loadNamespaceLocation({
    async loadNamespace() {
      return {};
    },
  }, '/warehouse', ['tenant']);

  assert.equal(withLocation, 's3://bucket/custom/ns');
  assert.equal(fallback, 'file:///warehouse/tenant');
  assert.deepEqual(calls, [[['custom', 'ns'], undefined]]);
});

test('covers namespace isolation, table collisions, locks, and rollback paths', async () => {
  const warehouse = join(tmpdir(), 'iceberg-security-branches');
  const signal = new AbortController().signal;
  const identifier = { namespace: ['finance'], name: 'present' };
  const location = pathToFileURL(
    join(warehouse, 'finance', 'present'),
  ).href;
  const indexedTable = {
    identifier: { namespace: ['analytics'], name: 'existing' },
    location,
    metadataLocation: pathToFileURL(
      join(warehouse, 'finance', 'present', 'metadata', 'v1.json'),
    ).href,
  };
  const catalog = {
    warehouse,
    async listTableLocations({ overlappingLocation }) {
      return overlappingLocation === location ? [indexedTable] : [];
    },
  };

  await assert.rejects(
    assertNoOverlappingTable(catalog, identifier, location, signal),
    { status: 400 },
  );
  await assertNoOverlappingTable(
    catalog,
    indexedTable.identifier,
    location,
    signal,
  );
  await assert.rejects(
    assertNoOverlappingTable({
      warehouse,
      async listTableLocations() {
        return [{ identifier: indexedTable.identifier, location }];
      },
    }, identifier, location, signal),
    { status: 503 },
  );
  await assert.rejects(
    assertNoOverlappingTable({ warehouse }, identifier, location, signal),
    { status: 501 },
  );

  const otherTable = { namespace: ['analytics'], name: 'new-table' };
  const otherLocation = pathToFileURL(
    join(warehouse, 'analytics', 'new-table'),
  ).href;
  const viewIdentifier = { namespace: ['archive'], name: 'daily' };
  const viewLocation = pathToFileURL(
    join(warehouse, 'archive', 'daily'),
  ).href;
  const createViewCatalog = (overrides = {}) => ({
    warehouse,
    async listTableLocations() {
      return [];
    },
    async listViews() {
      return [];
    },
    async loadView() {
      return {
        metadata: { location: viewLocation },
        metadataLocation: `${viewLocation}/metadata.json`,
      };
    },
    async createView() {},
    async registerView() {},
    async commitViewMetadata() {},
    async renameView() {},
    async dropView() {},
    ...overrides,
  });
  let liveViewIdentifiers = [viewIdentifier];
  const indexedViewCatalog = createViewCatalog({
    async listViewsAcrossCatalog() {
      return liveViewIdentifiers;
    },
  });
  await assertNoOverlappingTable(
    indexedViewCatalog,
    otherTable,
    otherLocation,
    signal,
  );
  cacheCatalogViewStorageLocations(indexedViewCatalog, identifier, {
    metadata: { location },
    metadataLocation: indexedTable.metadataLocation,
  });
  liveViewIdentifiers = [];
  await assertNoOverlappingTable(
    indexedViewCatalog,
    otherTable,
    otherLocation,
    signal,
  );

  await assert.rejects(assertNoOverlappingTable(createViewCatalog({
    async listViewsAcrossCatalog() {
      return [viewIdentifier];
    },
    async loadView() {
      throw new Error('view metadata unavailable');
    },
    async loadNamespace() {
      return {};
    },
  }), otherTable, otherLocation, signal), { status: 503 });
  await assert.rejects(
    assertNoOverlappingTable(createViewCatalog({
      async listViewsAcrossCatalog() {
        return [viewIdentifier];
      },
      async loadView() {
        return {
          metadata: { location: otherLocation },
          metadataLocation: `${otherLocation}/metadata.json`,
        };
      },
    }), otherTable, otherLocation, signal),
    { status: 400 },
  );
  await assert.rejects(assertNoOverlappingTable(createViewCatalog({
    async listViewsAcrossCatalog() {
      return [viewIdentifier];
    },
    async loadView() {
      return {
        metadata: {
          location: pathToFileURL(join(warehouse, '..', 'outside')).href,
        },
        metadataLocation: 'file:///outside/metadata.json',
      };
    },
    async loadNamespace() {
      return {};
    },
  }), otherTable, otherLocation, signal), { status: 400 });
  await assertNoOverlappingTable(createViewCatalog({
    async listViewsAcrossCatalog() {
      return [otherTable];
    },
  }), otherTable, otherLocation, signal, { allowSameView: true });
  await assert.rejects(
    assertNoOverlappingTable(createViewCatalog({
      async listViewsAcrossCatalog() {
        throw new Error('catalog view listing failed');
      },
    }), otherTable, otherLocation, signal),
    { status: 503 },
  );

  const fallbackViewCatalog = createViewCatalog({
    async listViews(namespace) {
      return namespace[0] === 'archive' ? [viewIdentifier] : [];
    },
    async listNamespaces(parent) {
      return parent.length === 0 ? [['analytics'], ['archive']] : [];
    },
  });
  await assertNoOverlappingTable(
    fallbackViewCatalog,
    otherTable,
    otherLocation,
    signal,
  );
  await assert.rejects(
    assertNoOverlappingTable(createViewCatalog({
      async listViews() {
        return [otherTable];
      },
    }), otherTable, otherLocation, signal),
    { status: 409 },
  );
  await assertNoOverlappingTable(createViewCatalog({
    async listViews() {
      return [otherTable];
    },
    async listNamespaces() {
      return [];
    },
  }), otherTable, otherLocation, signal, { allowSameView: true });

  const fallbackNamespaceCatalog = {
    warehouse,
    async listNamespaces(parent) {
      if (parent.length === 0) {
        return [['analytics'], ['analytics'], ['finance']];
      }
      return parent[0] === 'finance' ? [['finance', 'nested']] : [];
    },
    async loadNamespace() {
      return {};
    },
  };
  await assertNamespaceLocationAvailable(
    fallbackNamespaceCatalog,
    ['analytics'],
    pathToFileURL(join(warehouse, 'analytics-new')).href,
    false,
    signal,
  );
  await assertNamespaceLocationAvailable({
    warehouse,
    async listNamespaceLocations() {
      return [];
    },
  }, ['analytics'], location, false, signal);
  const defaultNamespaceRoot = pathToFileURL(
    join(warehouse, 'analytics'),
  ).href;
  await assertNamespaceLocationAvailable({
    warehouse,
    async listNamespaceLocationProperties() {
      return [
        { namespace: ['analytics'] },
        { namespace: ['analytics', 'daily'] },
      ];
    },
  }, ['analytics'], defaultNamespaceRoot, true, signal);
  await assert.rejects(
    assertNamespaceLocationAvailable({
      warehouse,
      async listNamespaceLocationProperties() {
        return Array(100_001).fill({ namespace: ['finance'] });
      },
    }, ['analytics'], defaultNamespaceRoot, true, signal),
    { status: 503 },
  );

  const sharedLockCalls = [];
  const sharedLock = async (_signal, action, key, mode) => {
    sharedLockCalls.push([key, mode]);
    return await action();
  };
  assert.equal(
    await withCatalogLocationLock(
      catalog,
      signal,
      async () => 'shared',
      sharedLock,
      'namespace-root',
      'shared',
    ),
    'shared',
  );
  assert.equal(
    await withCatalogLocationLock(
      catalog,
      signal,
      async () => 'exclusive',
      sharedLock,
      'table-root',
    ),
    'exclusive',
  );
  assert.deepEqual(sharedLockCalls, [
    ['namespace-root', 'shared'],
    ['table-root', 'exclusive'],
  ]);
  assert.equal(
    await withCatalogLocationLocks(
      catalog,
      signal,
      async () => 'unlocked',
      undefined,
      [undefined],
    ),
    'unlocked',
  );
  let orderedLockRequests;
  await withCatalogLocationLockRequests(
    catalog,
    signal,
    async () => 'locked-set',
    undefined,
    async (_signal, action, requests) => {
      orderedLockRequests = requests;
      return await action();
    },
    [
      { key: 'table', mode: 'shared' },
      { key: 'namespace', mode: 'shared' },
      { key: 'table', mode: 'exclusive' },
    ],
  );
  assert.deepEqual(orderedLockRequests, [
    { key: 'namespace', mode: 'shared' },
    { key: 'table', mode: 'exclusive' },
  ]);

  const viewCacheCatalog = {};
  const renamedView = { namespace: ['finance'], name: 'renamed' };
  cacheCatalogViewStorageLocations(viewCacheCatalog, identifier, {
    metadata: { location },
    metadataLocation: indexedTable.metadataLocation,
  });
  moveCatalogViewStorageLocations(viewCacheCatalog, identifier, renamedView);
  forgetCatalogViewStorageLocations(viewCacheCatalog, renamedView);
  moveCatalogViewStorageLocations(viewCacheCatalog, identifier, renamedView);
  forgetCatalogViewStorageLocations({}, identifier);

  const publicationFailure = new Error('publication failed');
  await assert.rejects(
    failInvalidPublication({}, identifier, undefined, publicationFailure),
    (error) => error === publicationFailure,
  );
  let dropped = 0;
  await assert.rejects(
    failInvalidPublication({
      async loadTable() {
        return { metadataLocation: location };
      },
      async dropTable() {
        dropped += 1;
      },
    }, identifier, location, publicationFailure),
    (error) => error === publicationFailure,
  );
  assert.equal(dropped, 1);
  await rollbackPublishedTable({
    async loadTable() {
      throw new IcebergError('CATALOG_NOT_FOUND', 'already removed');
    },
    async dropTable() {
      assert.fail('a missing table must not be dropped');
    },
  }, identifier, location);
  const cleanupFailure = new Error('drop failed');
  await assert.rejects(
    failInvalidPublication({
      async loadTable() {
        return { metadataLocation: location };
      },
      async dropTable() {
        throw cleanupFailure;
      },
    }, identifier, location, publicationFailure),
    (error) => error instanceof AggregateError &&
      error.errors[0] === publicationFailure &&
      error.errors[1] === cleanupFailure,
  );

  const selectedLocation = await withUniqueTableLocation(
    catalog,
    identifier,
    location,
    signal,
    async (selected) => selected,
    undefined,
    true,
  );
  assert.notEqual(selectedLocation, location);
  assert.ok(selectedLocation.startsWith(`${location}-`));
});

test('expires cached view locations so later requests reload metadata', async () => {
  const previousNow = Date.now;
  let now = previousNow();
  Date.now = () => now;
  try {
    const warehouse = join(tmpdir(), 'iceberg-view-cache-expiration');
    const viewIdentifier = { namespace: ['analytics'], name: 'summary' };
    let loads = 0;
    const catalog = {
      warehouse,
      async listTableLocations() {
        return [];
      },
      async listViewsAcrossCatalog() {
        return [viewIdentifier];
      },
      async loadView() {
        loads += 1;
        const location = pathToFileURL(
          join(warehouse, 'analytics', `summary-${loads}`),
        ).href;
        return {
          metadata: { location },
          metadataLocation: `${location}/metadata/v1.json`,
        };
      },
    };
    const identifier = { namespace: ['analytics'], name: 'events' };
    const location = pathToFileURL(
      join(warehouse, 'analytics', 'events'),
    ).href;
    const signal = new AbortController().signal;

    await assertNoOverlappingTable(catalog, identifier, location, signal);
    await assertNoOverlappingTable(catalog, identifier, location, signal);
    assert.equal(loads, 1);
    now += 5_001;
    await assertNoOverlappingTable(catalog, identifier, location, signal);
    assert.equal(loads, 2);
  } finally {
    Date.now = previousNow;
  }
});
