import { randomUUID } from 'node:crypto';
import { IcebergError } from 'iceberg-typescript';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import { getIcebergErrorCode, HttpError } from '../shared/http-utils.js';
import {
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

export async function assertNamespaceLocationAvailable(
  catalog: IcebergCatalogBackend,
  namespace: readonly string[],
  location: string,
  isDefaultLocation: boolean,
  signal: AbortSignal,
): Promise<void> {
  const checkOtherNamespace = async (
    otherNamespace: readonly string[],
    otherLocationValue: string | undefined,
  ): Promise<void> => {
    if (compareKeyParts(otherNamespace, namespace) === 0) {
      return;
    }
    const otherIsDefault = otherLocationValue === undefined;
    const otherLocation = otherLocationValue ?? namespaceLocationFor(
      catalog.warehouse,
      otherNamespace,
    );
    if (!await locationsOverlap(location, otherLocation)) {
      return;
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
  };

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
      await checkOtherNamespace(other.namespace, other.location);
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
      await checkOtherNamespace(other.namespace, other.location);
    }
    return;
  }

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
      await checkOtherNamespace(otherNamespace, properties.location);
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
        );
      } catch (error) {
        if (
          !allowAlternateLocation || !(error instanceof HttpError) ||
          error.status !== 409 ||
          error.errorType !== 'AlreadyExistsException'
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
    },
    sharedLock,
    lockSet,
    locks,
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
      await catalog.dropTable(identifier, false, {
        signal: controller.signal,
      });
    }
  } finally {
    clearTimeout(timeout);
  }
}
