import { randomUUID } from 'node:crypto';
import { IcebergError } from 'iceberg-typescript';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import { getIcebergErrorCode, HttpError } from '../shared/http-utils.js';
import {
  canonicalStorageLocation,
  locationsOverlap,
  namespaceLocationFor,
  tableLocationLockRequests,
} from './locations.js';
import type {
  CatalogLocationLock,
  CatalogLocationLockSet,
  CatalogNamespaceLocation,
  IcebergCatalogBackend,
} from './types.js';
import { compareKeyParts } from '../shared/key-order.js';
import { backendValidatesTableLocationOverlaps } from './backend-validation.js';
import {
  assertNoOverlappingTable,
  maximumLocationScanNamespaces,
  visitCatalogNamespaceTree,
  withCatalogLocationLockRequests,
} from './location-security.js';
export {
  assertNoOverlappingTable,
  cacheCatalogViewStorageLocations,
  forgetCatalogViewStorageLocations,
  moveCatalogViewStorageLocations,
  withCatalogLocationLock,
  withCatalogLocationLocks,
  withCatalogLocationLockRequests,
} from './location-security.js';

async function assertOtherNamespaceLocationAvailable(
  catalog: IcebergCatalogBackend,
  warehouseRoot: string,
  namespace: readonly string[],
  location: string,
  isDefaultLocation: boolean,
  otherNamespace: readonly string[],
  otherLocationValue: string | undefined,
): Promise<void> {
  if (compareKeyParts(otherNamespace, namespace) === 0) {
    return;
  }
  const otherDefaultLocation = namespaceLocationFor(
    catalog.warehouse,
    otherNamespace,
  );
  const otherLocation = otherLocationValue ?? otherDefaultLocation;
  if (
    canonicalStorageLocation(location) === warehouseRoot &&
    canonicalStorageLocation(otherLocation) === warehouseRoot
  ) {
    return;
  }
  const otherIsDefault = otherLocationValue === undefined ||
    canonicalStorageLocation(otherLocationValue) ===
      canonicalStorageLocation(otherDefaultLocation);
  if (!await locationsOverlap(location, otherLocation)) {
    return;
  }
  const related = isNamespacePathPrefix(namespace, otherNamespace) ||
    isNamespacePathPrefix(otherNamespace, namespace);
  if (!(isDefaultLocation && otherIsDefault && related)) {
    throw new HttpError(
      400,
      'Namespace locations cannot overlap',
      'BadRequestException',
      'INVALID_ARGUMENT',
    );
  }
}

async function assertOtherNamespaceLocationsAvailable(
  catalog: IcebergCatalogBackend,
  warehouseRoot: string,
  namespace: readonly string[],
  location: string,
  isDefaultLocation: boolean,
  signal: AbortSignal,
  others: readonly CatalogNamespaceLocation[],
): Promise<void> {
  if (others.length > maximumLocationScanNamespaces) {
    throw new HttpError(
      503,
      'Catalog namespace limit exceeded',
      'ServiceUnavailableException',
    );
  }
  for (const other of others) {
    signal.throwIfAborted();
    await assertOtherNamespaceLocationAvailable(
      catalog,
      warehouseRoot,
      namespace,
      location,
      isDefaultLocation,
      other.namespace,
      other.location,
    );
  }
}

export async function assertNamespaceLocationAvailable(
  catalog: IcebergCatalogBackend,
  namespace: readonly string[],
  location: string,
  isDefaultLocation: boolean,
  signal: AbortSignal,
): Promise<void> {
  const warehouseRoot = canonicalStorageLocation(catalog.warehouse);
  if (isDefaultLocation && catalog.listNamespaceLocationProperties) {
    const namespaces = await catalog.listNamespaceLocationProperties({
      signal,
      limit: maximumLocationScanNamespaces + 1,
    });
    await assertOtherNamespaceLocationsAvailable(
      catalog,
      warehouseRoot,
      namespace,
      location,
      isDefaultLocation,
      signal,
      namespaces,
    );
    return;
  }

  if (catalog.listNamespaceLocations) {
    const namespaces = await catalog.listNamespaceLocations({
      signal,
      limit: maximumLocationScanNamespaces + 1,
    });
    await assertOtherNamespaceLocationsAvailable(
      catalog,
      warehouseRoot,
      namespace,
      location,
      isDefaultLocation,
      signal,
      namespaces,
    );
    return;
  }

  if (typeof catalog.listNamespaces !== 'function') {
    throw new HttpError(
      501,
      'Namespace location validation requires namespace listing support',
      'UnsupportedOperationException',
    );
  }
  await visitCatalogNamespaceTree(catalog, signal, async (otherNamespace) => {
    if (compareKeyParts(otherNamespace, namespace) === 0) {
      return;
    }
    const properties = await catalog.loadNamespace(otherNamespace, {
      signal,
    });
    await assertOtherNamespaceLocationAvailable(
      catalog, warehouseRoot, namespace, location, isDefaultLocation,
      otherNamespace, properties.location,
    );
  });
}

function isNamespacePathPrefix(
  prefix: readonly string[],
  path: readonly string[],
): boolean {
  return prefix.length <= path.length &&
    prefix.every((part, index) => part === path[index]);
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

export async function validateOrRollbackPublication(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  metadataLocation: string | undefined,
  validate: () => Promise<void>,
  mapError?: (error: unknown) => unknown,
): Promise<void> {
  try {
    await validate();
  } catch (error) {
    return await failInvalidPublication(
      catalog,
      identifier,
      metadataLocation,
      mapError ? mapError(error) : error,
    );
  }
}

export async function validateWithRollback(
  validate: () => Promise<void>,
  rollback: () => Promise<void> | void,
  failureMessage: string,
): Promise<void> {
  try {
    await validate();
  } catch (error) {
    try {
      await rollback();
    } catch (cleanupError) {
      throw new AggregateError([error, cleanupError], failureMessage);
    }
    throw error;
  }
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
  lockSet?: CatalogLocationLockSet,
): Promise<T> {
  const [locationLocks, lockScopeLocks] = await Promise.all([
    tableLocationLockRequests(catalog.warehouse, location),
    lockScopeLocation === location
      ? Promise.resolve([])
      : tableLocationLockRequests(
        catalog.warehouse,
        lockScopeLocation,
        'shared',
      ),
  ]);
  const locks = [...locationLocks, ...lockScopeLocks];
  const assertLocationDoesNotOverlap = (candidateLocation: string) =>
    assertNoOverlappingTable(
      catalog,
      identifier,
      candidateLocation,
      signal,
      {
        skipActiveTableOverlapScan:
          backendValidatesTableLocationOverlaps(catalog),
      },
    );
  return withCatalogLocationLockRequests(
    catalog,
    signal,
    async () => {
      let selectedLocation = location;
      try {
        await assertLocationDoesNotOverlap(selectedLocation);
      } catch (error) {
        if (
          !allowAlternateLocation || !(error instanceof HttpError) ||
          error.status !== 400 || error.errorType !== 'BadRequestException' ||
          error.icebergCode !== 'INVALID_ARGUMENT'
        ) {
          throw error;
        }
        selectedLocation = `${location.replace(/\/+$/u, '')}-${randomUUID()}`;
        await assertLocationDoesNotOverlap(selectedLocation);
      }
      for (let attempt = 0; ; attempt += 1) {
        try {
          return await action(selectedLocation);
        } catch (error) {
          if (
            !allowAlternateLocation || attempt >= 2 ||
            !isNonEmptyTableLocationError(error)
          ) {
            throw error;
          }
          selectedLocation =
            `${location.replace(/\/+$/u, '')}-${randomUUID()}`;
          await assertLocationDoesNotOverlap(selectedLocation);
        }
      }
    },
    sharedLock,
    lockSet,
    locks,
    { finishStartedAction: true },
  );
}

function isNonEmptyTableLocationError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : undefined;
  return getIcebergErrorCode(error) === 'INVALID_ARGUMENT' &&
    (
      message === 'Table locations must be empty when created' ||
      message === 'Table locations cannot overlap another catalog table' ||
      message === 'Table locations must not overlap'
    );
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
      await catalog.dropTable(identifier, {
        purge: false,
        signal: controller.signal,
      });
    }
  } finally {
    clearTimeout(timeout);
  }
}
