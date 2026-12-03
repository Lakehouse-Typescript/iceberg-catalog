import type { TableIdentifier } from 'iceberg-typescript/sql';
import { HttpError } from '../shared/http-utils.js';
import {
  isLocationWithin,
  locationsOverlap,
  tableLocationLookupKeys,
} from './locations.js';
import type {
  CatalogLocationLock,
  CatalogLocationLockRequest,
  CatalogLocationLockSet,
  CatalogTableLocation,
  CatalogViewBackend,
  IcebergCatalogBackend,
} from './types.js';
import { awaitWithSignal } from '../shared/async-utils.js';
import { validateIndexedTableStorageLocation } from '../metadata/guard.js';
import { compareKeyParts } from '../shared/key-order.js';

type CatalogViewLocationBackend = Pick<CatalogViewBackend, 'loadView'> &
  Partial<Pick<
    CatalogViewBackend,
    'listViews' | 'listViewsAcrossCatalog'
  >>;

function catalogViewLocations(
  catalog: IcebergCatalogBackend,
): CatalogViewLocationBackend | undefined {
  const loadView = catalog.loadView;
  const listViews = catalog.listViews;
  const listViewsAcrossCatalog = catalog.listViewsAcrossCatalog;
  if (
    typeof loadView !== 'function' ||
    (typeof listViews !== 'function' &&
      typeof listViewsAcrossCatalog !== 'function')
  ) {
    return undefined;
  }
  return {
    loadView: loadView.bind(catalog),
    ...(typeof listViews === 'function' && {
      listViews: listViews.bind(catalog),
    }),
    ...(typeof listViewsAcrossCatalog === 'function' && {
      listViewsAcrossCatalog: listViewsAcrossCatalog.bind(catalog),
    }),
  };
}

export const maximumLocationScanNamespaces = 100_000;

interface ViewStorageLocations {
  location: string;
  metadataLocation: string;
}

interface CachedViewStorageLocations {
  locations: ViewStorageLocations;
  expiresAt: number;
}

const viewStorageLocationCacheTtlMs = 5_000;

const viewStorageLocations = new WeakMap<
  object,
  Map<string, CachedViewStorageLocations>
>();
const catalogLocks = new WeakMap<object, Map<string, Promise<void>>>();

function pruneViewStorageLocations(
  cache: Map<string, CachedViewStorageLocations>,
  liveKeys: ReadonlySet<string>,
): void {
  for (const key of cache.keys()) {
    if (!liveKeys.has(key)) {
      cache.delete(key);
    }
  }
}

function viewStorageKey(identifier: TableIdentifier): string {
  return JSON.stringify([identifier.namespace, identifier.name]);
}

function compareLockKeys(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  return left > right ? 1 : 0;
}

export function cacheCatalogViewStorageLocations(
  catalog: object,
  identifier: TableIdentifier,
  view: { metadata: { location: string }; metadataLocation: string },
): void {
  let cache = viewStorageLocations.get(catalog);
  if (!cache) {
    cache = new Map();
    viewStorageLocations.set(catalog, cache);
  }
  cache.set(viewStorageKey(identifier), {
    locations: {
      location: view.metadata.location,
      metadataLocation: view.metadataLocation,
    },
    expiresAt: Date.now() + viewStorageLocationCacheTtlMs,
  });
}

export function forgetCatalogViewStorageLocations(
  catalog: object,
  identifier: TableIdentifier,
): void {
  viewStorageLocations.get(catalog)?.delete(viewStorageKey(identifier));
}

export function moveCatalogViewStorageLocations(
  catalog: object,
  from: TableIdentifier,
  to: TableIdentifier,
): void {
  const cache = viewStorageLocations.get(catalog);
  const locations = cache?.get(viewStorageKey(from));
  cache?.delete(viewStorageKey(from));
  if (locations) {
    cache?.set(viewStorageKey(to), locations);
  }
}

export async function withCatalogLocationLock<T>(
  catalog: object,
  signal: AbortSignal,
  action: () => Promise<T>,
  sharedLock?: CatalogLocationLock,
  lockKey?: string,
  mode: 'shared' | 'exclusive' = 'exclusive',
): Promise<T> {
  if (mode === 'shared' && sharedLock) {
    signal.throwIfAborted();
    return await awaitWithSignal(
      sharedLock(signal, action, lockKey ?? 'catalog', 'shared'),
      signal,
    );
  }
  let locks = catalogLocks.get(catalog);
  if (!locks) {
    locks = new Map();
    catalogLocks.set(catalog, locks);
  }
  const key = lockKey ?? 'catalog';
  const previous = locks.get(key) ?? Promise.resolve();
  const work = previous.then(() => {
    signal.throwIfAborted();
    return sharedLock
      ? sharedLock(signal, action, key, 'exclusive')
      : action();
  });
  const tail = work.then(() => {}, () => {}).then(() => {
    if (locks?.get(key) === tail) {
      locks.delete(key);
      if (!locks.size && catalogLocks.get(catalog) === locks) {
        catalogLocks.delete(catalog);
      }
    }
  });
  locks.set(key, tail);
  return await awaitWithSignal(work, signal);
}

export async function withCatalogLocationLocks<T>(
  catalog: object,
  signal: AbortSignal,
  action: () => Promise<T>,
  sharedLock: CatalogLocationLock | undefined,
  lockKeys: readonly (string | undefined)[],
): Promise<T> {
  const keys = [...new Set(lockKeys.filter(
    (key): key is string => key !== undefined,
  ))].sort();
  if (!keys.length) {
    return await withCatalogLocationLock(
      catalog,
      signal,
      action,
      sharedLock,
    );
  }
  const acquire = (index: number): Promise<T> => {
    const key = keys[index];
    if (key === undefined) {
      return action();
    }
    return withCatalogLocationLock(
      catalog,
      signal,
      () => acquire(index + 1),
      sharedLock,
      key,
    );
  };
  return await acquire(0);
}

export async function withCatalogLocationLockRequests<T>(
  catalog: object,
  signal: AbortSignal,
  action: () => Promise<T>,
  sharedLock: CatalogLocationLock | undefined,
  lockSet: CatalogLocationLockSet | undefined,
  lockRequests: readonly CatalogLocationLockRequest[],
): Promise<T> {
  const requests = new Map<string, CatalogLocationLockRequest['mode']>();
  for (const request of lockRequests) {
    const previous = requests.get(request.key);
    requests.set(
      request.key,
      previous === 'exclusive' || request.mode === 'exclusive'
        ? 'exclusive'
        : 'shared',
    );
  }
  const ordered = [...requests].map(([key, mode]) => ({ key, mode }))
    .sort((left, right) => compareLockKeys(left.key, right.key));
  if (lockSet) {
    return await awaitWithSignal(lockSet(signal, action, ordered), signal);
  }
  return await withCatalogLocationLocks(
    catalog,
    signal,
    action,
    sharedLock,
    ordered.map(({ key }) => key),
  );
}

export async function assertNoOverlappingTable(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  location: string,
  signal: AbortSignal,
  options: { allowSameView?: boolean } = {},
): Promise<void> {
  const listTableLocations = catalog.listTableLocations;
  if (!listTableLocations) {
    throw new HttpError(
      501,
      'Table publication requires indexed table location lookup',
      'UnsupportedOperationException',
    );
  }
  const tablesByIdentifier = new Map<string, CatalogTableLocation>();
  for (const overlappingLocation of tableLocationLookupKeys(location)) {
    const indexedTables = await listTableLocations.call(catalog, {
      signal,
      overlappingLocation,
    });
    for (const table of indexedTables) {
      tablesByIdentifier.set(
        JSON.stringify([table.identifier.namespace, table.identifier.name]),
        table,
      );
    }
  }
  const tables = [...tablesByIdentifier.values()];
  for (const table of tables) {
    signal.throwIfAborted();
    if (
      table.identifier.name === identifier.name &&
      compareKeyParts(table.identifier.namespace, identifier.namespace) === 0
    ) {
      continue;
    }
    try {
      await validateIndexedTableStorageLocation(
        catalog.warehouse,
        table,
      );
    } catch (error) {
      if (signal.aborted) {
        throw signal.reason ?? error;
      }
      throw new HttpError(
        503,
        'Unable to verify catalog table locations',
        'ServiceUnavailableException',
      );
    }
    if (
      (table.location && await locationsOverlap(location, table.location)) ||
      (table.metadataLocation && await locationsOverlap(
        location,
        table.metadataLocation,
      ))
    ) {
      throw new HttpError(
        400,
        'Table locations cannot overlap another catalog table',
        'BadRequestException',
        'INVALID_ARGUMENT',
      );
    }
  }
  await assertNoOverlappingViewLocation(
    catalog,
    identifier,
    location,
    signal,
    options.allowSameView ?? false,
  );
}

async function assertNoOverlappingViewLocation(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  location: string,
  signal: AbortSignal,
  allowSameView: boolean,
): Promise<void> {
  const views = catalogViewLocations(catalog);
  if (!views) {
    return;
  }
  const pending: string[][] = [[]];
  const seen = new Set<string>();
  let parentIndex = 0;
  try {
    const listViewsAcrossCatalog = views.listViewsAcrossCatalog;
    if (listViewsAcrossCatalog) {
      const viewIds = await listViewsAcrossCatalog.call(views, { signal });
      const liveKeys = new Set(viewIds.map(viewStorageKey));
      const cache = viewStorageLocations.get(catalog);
      if (cache) {
        pruneViewStorageLocations(cache, liveKeys);
      }
      await assertViewLocationsAvailable(
        catalog,
        views,
        identifier,
        viewIds,
        location,
        signal,
        allowSameView,
      );
      return;
    }
    const listViews = views.listViews;
    if (!listViews) {
      return;
    }
    const sameNamespaceViews = await listViews.call(
      views,
      identifier.namespace,
    );
    if (!allowSameView && sameNamespaceViews.some((viewId) =>
      viewId.name === identifier.name &&
      compareKeyParts(viewId.namespace, identifier.namespace) === 0)) {
      throw new HttpError(
        409,
        'A catalog view already uses this identifier',
        'AlreadyExistsException',
        'INVALID_OPERATION',
      );
    }
    const viewIdsByNamespace = new Map([
      [JSON.stringify(identifier.namespace), sameNamespaceViews],
    ]);
    while (parentIndex < pending.length) {
      signal.throwIfAborted();
      const parent = pending[parentIndex++];
      if (!parent) {
        continue;
      }
      const namespaces = await catalog.listNamespaces(parent, { signal });
      for (const namespace of namespaces) {
        const key = JSON.stringify(namespace);
        if (seen.has(key)) {
          continue;
        }
        seen.add(key);
        if (seen.size > maximumLocationScanNamespaces) {
          throw new HttpError(
            503,
            'Catalog namespace limit exceeded',
            'ServiceUnavailableException',
          );
        }
        pending.push([...namespace]);
        const viewIds = viewIdsByNamespace.get(key) ??
          await listViews.call(views, namespace);
        viewIdsByNamespace.set(key, viewIds);
        await assertViewLocationsAvailable(
          catalog,
          views,
          identifier,
          viewIds,
          location,
          signal,
          allowSameView,
        );
      }
    }
  } catch (error) {
    if (signal.aborted || error instanceof HttpError) {
      throw error;
    }
    throw new HttpError(
      503,
      'Unable to verify catalog view locations',
      'ServiceUnavailableException',
    );
  }
}

async function assertViewLocationsAvailable(
  catalog: IcebergCatalogBackend,
  views: CatalogViewLocationBackend,
  identifier: TableIdentifier,
  viewIds: readonly TableIdentifier[],
  location: string,
  signal: AbortSignal,
  allowSameView: boolean,
): Promise<void> {
  const concurrency = 16;
  for (let offset = 0; offset < viewIds.length; offset += concurrency) {
    signal.throwIfAborted();
    await Promise.all(viewIds.slice(offset, offset + concurrency).map(
      (viewId) => assertViewLocationAvailable(
        catalog,
        views,
        identifier,
        viewId,
        location,
        signal,
        allowSameView,
      ),
    ));
  }
}

async function assertViewLocationAvailable(
  catalog: IcebergCatalogBackend,
  views: CatalogViewLocationBackend,
  identifier: TableIdentifier,
  viewId: TableIdentifier,
  location: string,
  signal: AbortSignal,
  allowSameView: boolean,
): Promise<void> {
  signal.throwIfAborted();
  const sameId = viewId.name === identifier.name &&
    compareKeyParts(viewId.namespace, identifier.namespace) === 0;
  if (sameId) {
    if (allowSameView) {
      return;
    }
    throw new HttpError(
      409,
      'A catalog view already uses this identifier',
      'AlreadyExistsException',
      'INVALID_OPERATION',
    );
  }
  const cache = viewStorageLocations.get(catalog);
  const key = viewStorageKey(viewId);
  const cached = cache?.get(key);
  let locations = cached && cached.expiresAt > Date.now()
    ? cached.locations
    : undefined;
  if (cached && !locations) {
    cache?.delete(key);
  }
  if (!locations) {
    try {
      const view = await views.loadView(viewId);
      locations = {
        location: view.metadata.location,
        metadataLocation: view.metadataLocation,
      };
      cacheCatalogViewStorageLocations(catalog, viewId, view);
    } catch (error) {
      if (signal.aborted) {
        throw signal.reason ?? error;
      }
      throw new HttpError(
        503,
        'Unable to verify catalog view locations',
        'ServiceUnavailableException',
      );
    }
  }
  if (!await isLocationWithin(
    catalog.warehouse,
    locations.location,
    true,
  ) || !await isLocationWithin(
    catalog.warehouse,
    locations.metadataLocation,
    true,
  )) {
    locations = {
      location: catalog.warehouse,
      metadataLocation: catalog.warehouse,
    };
  }
  if (
    await locationsOverlap(location, locations.location) ||
    await locationsOverlap(location, locations.metadataLocation)
  ) {
    throw new HttpError(
      400,
      'Catalog table and view locations cannot overlap',
      'BadRequestException',
      'INVALID_ARGUMENT',
    );
  }
}

