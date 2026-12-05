import type { IcebergLocalCatalog } from 'iceberg-sql';
import type {
  CatalogFileIO,
  CatalogLocationLock,
  CatalogLocationLockSet,
  IcebergCatalogBackend,
  ResourceAuthorizer,
} from '../types.js';
import {
  assertWritePathsWithin,
  type TableMetadataValidator,
} from '../../metadata/guard.js';
import { failInvalidPublication, withUniqueTableLocation } from
  '../security.js';
import {
  assertTableLocationWithinNamespace,
  assertSafeIdentifier,
  loadNamespaceLocation,
  resolveTableLocation,
  tableLocationForNamespace,
} from '../locations.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';
import { ensureSelectedLocation } from './authorized-locations.js';
import { assertNoDeletedTableLocationOverlap } from
  '../rest/deleted-table-location-security.js';
import { tableResource, validatePublishedTable } from './table-access.js';

type CreateTableArguments = Parameters<IcebergLocalCatalog['createTable']>;

export async function createAuthorizedTable(
  catalog: IcebergLocalCatalog,
  backend: IcebergCatalogBackend,
  fileIO: CatalogFileIO | undefined,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
  defaultSignal: AbortSignal,
  identifier: CreateTableArguments[0],
  schema: CreateTableArguments[1],
  definition: CreateTableArguments[2],
) {
  assertSafeIdentifier(identifier);
  await authorize('write', {
    kind: 'namespace',
    namespace: identifier.namespace,
  });
  await authorize('write', tableResource(identifier));
  const signal = definition?.signal ?? defaultSignal;
  const namespaceLocation = await loadNamespaceLocation(
    backend,
    backend.warehouse,
    identifier.namespace,
    signal,
  );
  const location = resolveTableLocation(
    backend.warehouse,
    definition?.location ??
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
  await assertWritePathsWithin(location, definition?.properties);
  return withUniqueTableLocation(
    backend,
    identifier,
    location,
    signal,
    async (selectedLocation) => {
      const currentNamespaceLocation = await loadNamespaceLocation(
        backend,
        backend.warehouse,
        identifier.namespace,
        signal,
      );
      await assertTableLocationWithinNamespace(
        backend.warehouse,
        currentNamespaceLocation,
        selectedLocation,
      );
      await ensureSelectedLocation(
        backend,
        currentNamespaceLocation,
        selectedLocation,
        location,
        definition?.properties,
      );
      await assertNoDeletedTableLocationOverlap(
        backend,
        fileIO,
        selectedLocation,
        undefined,
        signal,
      );
      const published = await catalog.createTable(identifier, schema, {
        ...definition,
        location: selectedLocation,
        signal,
      });
      try {
        await validatePublishedTable(
          identifier,
          published,
          definition?.signal,
          validateTable,
          backendValidatesTableMetadata(catalog),
        );
      } catch (error) {
        return await failInvalidPublication(
          backend,
          identifier,
          published.metadataLocation,
          error,
        );
      }
      return published;
    },
    catalogLocationLock,
    definition?.location === undefined,
    location,
    catalogLocationLockSet,
  );
}
