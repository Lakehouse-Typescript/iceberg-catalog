import { randomUUID } from 'node:crypto';
import { IcebergError } from 'iceberg-typescript';
import type { TableIdentifier } from 'iceberg-typescript/sql';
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
  IcebergCatalogBackend,
} from './types.js';
import { compareKeyParts } from '../shared/key-order.js';
import { backendValidatesTableLocationOverlaps } from './backend-validation.js';
import {
  assertNoOverlappingTable,
  maximumLocationScanNamespaces,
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
    if (namespaces.length > maximumLocationScanNamespaces) {
      throw new HttpError(
        503,
        'Catalog namespace limit exceeded',
        'ServiceUnavailableException',
      );
    }
    for (const other of namespaces) {
      signal.throwIfAborted();
      await assertOtherNamespaceLocationAvailable(
        catalog, warehouseRoot, namespace, location, isDefaultLocation,
        other.namespace, other.location,
      );
    }
    return;
  }

  if (catalog.listNamespaceLocations) {
    const namespaces = await catalog.listNamespaceLocations({
      signal,
      limit: maximumLocationScanNamespaces + 1,
    });
    if (namespaces.length > maximumLocationScanNamespaces) {
      throw new HttpError(
        503,
        'Catalog namespace limit exceeded',
        'ServiceUnavailableException',
      );
    }
    for (const other of namespaces) {
      signal.throwIfAborted();
      await assertOtherNamespaceLocationAvailable(
        catalog, warehouseRoot, namespace, location, isDefaultLocation,
        other.namespace, other.location,
      );
    }
    return;
  }

  const pending: string[][] = [[]];
  const seen = new Set<string>();
  let parentIndex = 0;
  if (typeof catalog.listNamespaces !== 'function') {
    throw new HttpError(
      501,
      'Namespace location validation requires namespace listing support',
      'UnsupportedOperationException',
    );
  }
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
      await assertOtherNamespaceLocationAvailable(
        catalog, warehouseRoot, namespace, location, isDefaultLocation,
        otherNamespace, properties.location,
      );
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
  lockSet?: CatalogLocationLockSet,
): Promise<T> {
  const locks = [
    ...await tableLocationLockRequests(catalog.warehouse, location),
    ...(lockScopeLocation === location
      ? []
      : await tableLocationLockRequests(
        catalog.warehouse,
        lockScopeLocation,
        'shared',
      )),
  ];
  return withCatalogLocationLockRequests(
    catalog,
    signal,
    async () => {
      let selectedLocation = location;
      try {
        await assertNoOverlappingTable(
          catalog,
          identifier,
          selectedLocation,
          signal,
          {
            skipActiveTableOverlapScan:
              backendValidatesTableLocationOverlaps(catalog),
          },
        );
      } catch (error) {
        if (
          !allowAlternateLocation || !(error instanceof HttpError) ||
          error.status !== 400 || error.errorType !== 'BadRequestException' ||
          error.icebergCode !== 'INVALID_ARGUMENT'
        ) {
          throw error;
        }
        selectedLocation = `${location.replace(/\/+$/u, '')}-${randomUUID()}`;
        await assertNoOverlappingTable(
          catalog,
          identifier,
          selectedLocation,
          signal,
          {
            skipActiveTableOverlapScan:
              backendValidatesTableLocationOverlaps(catalog),
          },
        );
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
          await assertNoOverlappingTable(
            catalog,
            identifier,
            selectedLocation,
            signal,
            {
              skipActiveTableOverlapScan:
                backendValidatesTableLocationOverlaps(catalog),
            },
          );
        }
      }
    },
    sharedLock,
    lockSet,
    locks,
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
