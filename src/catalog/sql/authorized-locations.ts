import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type {
  CatalogFileIO,
  IcebergCatalogBackend,
} from '../types.js';
import {
  loadNamespaceLocation,
  assertTableLocationWithinNamespace,
  resolveTableLocation,
  tableLocationForNamespace,
} from '../locations.js';
import { assertWritePathsWithin } from '../../metadata/guard.js';
import { assertNoDeletedTableLocationOverlap } from
  '../rest/deleted-table-location-security.js';

export async function resolveNamespaceTableLocation(
  backend: IcebergCatalogBackend,
  identifier: TableIdentifier,
  requestedLocation: string | undefined,
  signal: AbortSignal,
): Promise<string> {
  const namespaceLocation = await loadNamespaceLocation(
    backend,
    backend.warehouse,
    identifier.namespace,
    signal,
  );
  const location = resolveTableLocation(
    backend.warehouse,
    requestedLocation ??
      tableLocationForNamespace(
        backend.warehouse,
        identifier.namespace,
        namespaceLocation,
        identifier.name,
      ),
  );
  await assertTableLocationWithinNamespace(
    backend.warehouse,
    namespaceLocation,
    location,
  );
  return location;
}

export async function ensureSelectedLocation(
  backend: IcebergCatalogBackend,
  fileIO: CatalogFileIO | undefined,
  identifier: TableIdentifier,
  selectedLocation: string,
  expectedLocation: string,
  properties: Record<string, string> | undefined,
  signal: AbortSignal,
): Promise<void> {
  const namespaceLocation = await loadNamespaceLocation(
    backend,
    backend.warehouse,
    identifier.namespace,
    signal,
  );
  await assertTableLocationWithinNamespace(
    backend.warehouse,
    namespaceLocation,
    selectedLocation,
  );
  if (selectedLocation !== expectedLocation) {
    await assertTableLocationWithinNamespace(
      backend.warehouse,
      namespaceLocation,
      selectedLocation,
    );
    await assertWritePathsWithin(selectedLocation, properties);
  }
  await assertNoDeletedTableLocationOverlap(
    backend,
    fileIO,
    selectedLocation,
    undefined,
    signal,
  );
}

