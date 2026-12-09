import type { Namespace, TableIdentifier } from
  'iceberg-typescript/catalog-sql';
import { HttpError } from '../shared/http-utils.js';
import {
  isLocationWithin,
  locationsOverlap,
} from './locations.js';
import type {
  CatalogTableLocation,
  CatalogViewBackend,
  IcebergCatalogBackend,
} from './types.js';
import { validateIndexedTableStorageLocation } from '../metadata/guard.js';
import { compareKeyParts } from '../shared/key-order.js';

export {
  withCatalogLocationLock,
  withCatalogLocationLocks,
  withCatalogLocationLockRequests,
} from './location-locks.js';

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

export async function visitCatalogNamespaceTree(
  catalog: Pick<IcebergCatalogBackend, 'listNamespaces'>,
  signal: AbortSignal,
  visit: (namespace: Namespace) => Promise<void>,
): Promise<void> {
  const pending: Namespace[] = [[]];
  const seen = new Set<string>();
  let parentIndex = 0;
  while (parentIndex < pending.length) {
    signal.throwIfAborted();
    const parent = pending[parentIndex++];
    if (!parent) {
      continue;
    }
    for (const namespace of await catalog.listNamespaces(parent, { signal })) {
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
      await visit(namespace);
    }
  }
}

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

export async function assertNoOverlappingTable(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  location: string,
  signal: AbortSignal,
  options: {
    allowSameView?: boolean;
    skipActiveTableOverlapScan?: boolean;
  } = {},
): Promise<void> {
  if (!options.skipActiveTableOverlapScan) {
    const listTableLocations = catalog.listTableLocations;
    if (!listTableLocations) {
      throw new HttpError(
        501,
        'Table publication requires indexed table location lookup',
        'UnsupportedOperationException',
      );
    }
    const tablesByIdentifier = new Map<string, CatalogTableLocation>();
    const indexedTables = await listTableLocations.call(catalog, {
      signal,
      overlappingLocation: location,
    });
    for (const table of indexedTables) {
      tablesByIdentifier.set(
        JSON.stringify([table.identifier.namespace, table.identifier.name]),
        table,
      );
    }
    const tables = [...tablesByIdentifier.values()];
    for (const table of tables) {
      signal.throwIfAborted();
      if (
        table.identifier.name === identifier.name &&
        compareKeyParts(table.identifier.namespace, identifier.namespace) ===
          0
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
    await visitCatalogNamespaceTree(catalog, signal, async (namespace) => {
      const key = JSON.stringify(namespace);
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
    });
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
      const view = await views.loadView(viewId, { signal });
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

