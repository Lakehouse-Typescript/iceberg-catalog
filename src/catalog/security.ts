import { randomUUID } from 'node:crypto';
import { IcebergError } from 'iceberg-typescript';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import { getIcebergErrorCode, HttpError } from '../shared/http-utils.js';
import {
  isLocationWithin,
  loadNamespaceLocation,
  locationsOverlap,
  namespaceLocationFor,
  tableLocationLockKey,
} from './locations.js';
import type {
  CatalogLocationLock,
  CatalogViewBackend,
  IcebergCatalogBackend,
} from './types.js';
import { awaitWithSignal } from '../shared/async-utils.js';
import {
  validateIndexedTableStorageLocation,
} from '../metadata/guard.js';
import { compareKeyParts } from '../shared/key-order.js';
import { catalogViews } from './view-capability.js';

const maximumLocationScanNamespaces = 100_000;

const catalogLocks = new WeakMap<object, Map<string, Promise<void>>>();

export async function withCatalogLocationLock<T>(
  catalog: object,
  signal: AbortSignal,
  action: () => Promise<T>,
  sharedLock?: CatalogLocationLock,
  lockKey?: string,
): Promise<T> {
  let locks = catalogLocks.get(catalog);
  if (!locks) {
    locks = new Map();
    catalogLocks.set(catalog, locks);
  }
  const key = lockKey ?? 'catalog';
  const previous = locks.get(key) ?? Promise.resolve();
  const work = previous.then(() => {
    signal.throwIfAborted();
    return sharedLock ? sharedLock(signal, action, key) : action();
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
  const tables = await listTableLocations.call(catalog, {
    signal,
    overlappingLocation: location,
  });
  for (const table of tables) {
    signal.throwIfAborted();
    if (
      table.identifier.name === identifier.name &&
      compareKeyParts(table.identifier.namespace, identifier.namespace) === 0
    ) {
      continue;
    }
    try {
      const namespaceLocation = await loadNamespaceLocation(
        catalog,
        catalog.warehouse,
        table.identifier.namespace,
        signal,
      );
      await validateIndexedTableStorageLocation(
        catalog.warehouse,
        table,
        namespaceLocation,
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
        409,
        'Table locations cannot overlap another catalog table',
        'AlreadyExistsException',
        'INVALID_OPERATION',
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

export async function assertNamespaceLocationAvailable(
  catalog: IcebergCatalogBackend,
  namespace: readonly string[],
  location: string,
  isDefaultLocation: boolean,
  signal: AbortSignal,
): Promise<void> {
  const pending: string[][] = [[]];
  const seen = new Set<string>();
  let parentIndex = 0;
  while (parentIndex < pending.length) {
    signal.throwIfAborted();
    const parent = pending[parentIndex++];
    if (!parent) {
      continue;
    }
    for (const otherNamespace of await catalog.listNamespaces(parent, {
      signal,
    })) {
      const key = JSON.stringify(otherNamespace);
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
      pending.push([...otherNamespace]);
      if (compareKeyParts(otherNamespace, namespace) === 0) {
        continue;
      }
      const properties = await catalog.loadNamespace(otherNamespace, {
        signal,
      });
      const otherIsDefault = properties.location === undefined;
      const otherLocation = properties.location ?? namespaceLocationFor(
        catalog.warehouse,
        otherNamespace,
      );
      if (!await locationsOverlap(location, otherLocation)) {
        continue;
      }
      const related = isNamespacePathPrefix(namespace, otherNamespace) ||
        isNamespacePathPrefix(otherNamespace, namespace);
      if (!(isDefaultLocation && otherIsDefault && related)) {
        throw new HttpError(
          409,
          'Namespace locations cannot overlap',
          'NamespaceAlreadyExistsException',
          'INVALID_OPERATION',
        );
      }
    }
  }
}

function isNamespacePathPrefix(
  prefix: readonly string[],
  path: readonly string[],
): boolean {
  return prefix.length <= path.length &&
    prefix.every((part, index) => part === path[index]);
}

async function assertNoOverlappingViewLocation(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  location: string,
  signal: AbortSignal,
  allowSameView: boolean,
): Promise<void> {
  const views = catalogViews(catalog);
  if (!views) {
    return;
  }
  const pending: string[][] = [[]];
  const seen = new Set<string>();
  let parentIndex = 0;
  try {
    const sameNamespaceViews = await views.listViews(identifier.namespace);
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
        const namespaceLocation = await loadNamespaceLocation(
          catalog,
          catalog.warehouse,
          namespace,
          signal,
        );
        if (!await locationsOverlap(location, namespaceLocation)) {
          continue;
        }
        const viewIds = viewIdsByNamespace.get(key) ??
          await views.listViews(namespace);
        viewIdsByNamespace.set(key, viewIds);
        for (const viewId of viewIds) {
          await assertViewLocationAvailable(
            catalog,
            views,
            identifier,
            viewId,
            location,
            namespaceLocation,
            signal,
            allowSameView,
          );
        }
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

async function assertViewLocationAvailable(
  catalog: IcebergCatalogBackend,
  views: CatalogViewBackend,
  identifier: TableIdentifier,
  viewId: TableIdentifier,
  location: string,
  namespaceLocation: string,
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
  const view = await views.loadView(viewId);
  if (!await isLocationWithin(
    catalog.warehouse,
    view.metadata.location,
    true,
  ) || !await isLocationWithin(
    namespaceLocation,
    view.metadata.location,
    true,
  ) || !await isLocationWithin(
    catalog.warehouse,
    view.metadataLocation,
    true,
  ) || !await isLocationWithin(
    namespaceLocation,
    view.metadataLocation,
    true,
  )) {
    throw new HttpError(
      503,
      'Unable to verify catalog view locations',
      'ServiceUnavailableException',
    );
  }
  if (
    await locationsOverlap(location, view.metadata.location) ||
    await locationsOverlap(location, view.metadataLocation)
  ) {
    throw new HttpError(
      409,
      'Catalog table and view locations cannot overlap',
      'AlreadyExistsException',
      'INVALID_OPERATION',
    );
  }
}

export async function failInvalidPublication(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  metadataLocation: string | undefined,
  error: unknown,
): Promise<never> {
  if (!metadataLocation) {
    throw error;
  }
  try {
    await rollbackPublishedTable(catalog, identifier, metadataLocation);
  } catch (cleanupError) {
    throw new AggregateError(
      [error, cleanupError],
      'Table validation failed and its catalog entry could not be removed',
    );
  }
  throw error;
}

export async function withUniqueTableLocation<T>(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  location: string,
  signal: AbortSignal,
  action: (location: string) => Promise<T>,
  sharedLock?: CatalogLocationLock,
  allowAlternateLocation = false,
  lockScopeLocation = location,
): Promise<T> {
  const key = await tableLocationLockKey(catalog.warehouse, lockScopeLocation);
  return withCatalogLocationLock(catalog, signal, async () => {
    let selectedLocation = location;
    try {
      await assertNoOverlappingTable(
        catalog,
        identifier,
        selectedLocation,
        signal,
      );
    } catch (error) {
      if (
        !allowAlternateLocation || !(error instanceof HttpError) ||
        error.status !== 409 || error.errorType !== 'AlreadyExistsException'
      ) {
        throw error;
      }
      selectedLocation = `${location.replace(/\/+$/u, '')}-${randomUUID()}`;
      await assertNoOverlappingTable(
        catalog,
        identifier,
        selectedLocation,
        signal,
      );
    }
    return await action(selectedLocation);
  }, sharedLock, key);
}

export async function rollbackPublishedTable(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  expectedMetadataLocation: string,
): Promise<void> {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(
    new IcebergError(
      'TIMEOUT',
      'Table publication cleanup exceeded its time limit',
    ),
  ), 5_000);
  timeout.unref();
  try {
    let currentMetadataLocation: string | undefined;
    try {
      currentMetadataLocation = (await catalog.loadTable(identifier, {
        signal: controller.signal,
      })).metadataLocation;
    } catch (error) {
      if (getIcebergErrorCode(error) !== 'CATALOG_NOT_FOUND') {
        throw error;
      }
    }
    if (currentMetadataLocation === expectedMetadataLocation) {
      await catalog.dropTable(identifier, false, {
        signal: controller.signal,
      });
    }
  } finally {
    clearTimeout(timeout);
  }
}
