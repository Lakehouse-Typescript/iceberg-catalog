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
import { backendValidatesTableMetadata } from '../backend-validation.js';
import { ensureSelectedLocation } from './authorized-locations.js';
import { validatePublishedTable } from './table-access.js';

interface AuthorizedTablePublicationOptions<
  Published extends CatalogTableHandle,
> {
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
  publish: (location: string) => Promise<Published>;
}

export async function publishAuthorizedTable<
  Published extends CatalogTableHandle,
>(options: AuthorizedTablePublicationOptions<Published>): Promise<Published> {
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
        () => validatePublishedTable(
          identifier,
          published,
          validationSignal,
          validateTable,
          backendValidatesTableMetadata(catalog),
        ),
      );
      return published;
    },
    catalogLocationLock,
    allowAlternateLocation,
    location,
    catalogLocationLockSet,
  );
}
