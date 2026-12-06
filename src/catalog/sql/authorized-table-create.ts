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
import { assertSafeIdentifier } from '../locations.js';
import { resolveNamespaceTableLocation } from './authorized-locations.js';
import { tableResource } from './table-access.js';
import { publishAuthorizedTable } from './authorized-table-publication.js';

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
  const location = await resolveNamespaceTableLocation(
    backend,
    identifier,
    definition?.location,
    signal,
  );
  await assertWritePathsWithin(location, definition?.properties);
  return publishAuthorizedTable({
    catalog,
    backend,
    fileIO,
    identifier,
    location,
    properties: definition?.properties,
    signal,
    validationSignal: definition?.signal,
    validateTable,
    catalogLocationLock,
    catalogLocationLockSet,
    allowAlternateLocation: definition?.location === undefined,
    publish: (selectedLocation) =>
      catalog.createTable(identifier, schema, {
        ...definition,
        location: selectedLocation,
        signal,
      }),
  });
}
