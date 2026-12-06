import type { IcebergLocalCatalog } from 'iceberg-sql';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import type {
  CatalogFileIO,
  CatalogLocationLock,
  CatalogLocationLockSet,
  CatalogTableHandle,
  IcebergCatalogBackend,
} from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import {
  validateOrRollbackPublication,
  withUniqueTableLocation,
} from '../security.js';
import { HttpError } from '../../shared/http-utils.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';
import { ensureSelectedLocation } from './authorized-locations.js';
import { isTableMetadata, validatePublishedTable } from './table-access.js';

interface PublishedTableValue {
  metadata?: unknown;
  metadataLocation?: string;
}

interface AuthorizedTablePublicationOptions {
  catalog: IcebergLocalCatalog;
  backend: IcebergCatalogBackend;
  fileIO: CatalogFileIO | undefined;
  identifier: TableIdentifier;
  location: string;
  properties: Record<string, string> | undefined;
  signal: AbortSignal;
  validationSignal: AbortSignal | undefined;
  validateTable: TableMetadataValidator;
  catalogLocationLock: CatalogLocationLock | undefined;
  catalogLocationLockSet: CatalogLocationLockSet | undefined;
  allowAlternateLocation: boolean;
  publish: (location: string) => Promise<PublishedTableValue>;
}

export async function publishAuthorizedTable(
  options: AuthorizedTablePublicationOptions,
): Promise<CatalogTableHandle> {
  const {
    catalog,
    backend,
    fileIO,
    identifier,
    location,
    properties,
    signal,
    validationSignal,
    validateTable,
    catalogLocationLock,
    catalogLocationLockSet,
    allowAlternateLocation,
    publish,
  } = options;
  return await withUniqueTableLocation(
    backend,
    identifier,
    location,
    signal,
    async (selectedLocation) => {
      await ensureSelectedLocation(
        backend,
        fileIO,
        identifier,
        selectedLocation,
        location,
        properties,
        signal,
      );
      const published = await publish(selectedLocation);
      await validateOrRollbackPublication(
        backend,
        identifier,
        published.metadataLocation,
        async () => {
          const table = requirePublishedTable(published);
          await validatePublishedTable(
            identifier,
            table,
            validationSignal,
            validateTable,
            backendValidatesTableMetadata(catalog),
          );
        },
      );
      return requirePublishedTable(published);
    },
    catalogLocationLock,
    allowAlternateLocation,
    location,
    catalogLocationLockSet,
  );
}

function requirePublishedTable(
  published: PublishedTableValue,
): CatalogTableHandle {
  if (
    !isTableMetadata(published.metadata) ||
    typeof published.metadataLocation !== 'string'
  ) {
    throw new HttpError(
      503,
      'The SQL catalog must return complete table metadata',
      'ServiceUnavailableException',
    );
  }
  return {
    metadata: published.metadata,
    metadataLocation: published.metadataLocation,
  };
}
