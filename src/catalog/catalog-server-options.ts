import type { IcebergServerOptions } from './types.js';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { LocalCatalog } from './catalog-adapters.js';
import {
  scopedPurgeBackend,
  sqlCatalogAdapter,
} from './catalog-adapters.js';

type CatalogServerBaseOptions = Omit<
  IcebergServerOptions,
  'catalog' | 'fileIO' | 'snapshotValidationCache' | 'sqlCatalog'
>;

type ServerCatalog = LocalCatalog &
  NonNullable<IcebergServerOptions['delegatedRestCatalog']>;

interface CatalogServerOptionValues<Catalog extends ServerCatalog> {
  authorizationManagement: IcebergServerOptions['authorizationManagement'];
  catalog: Catalog;
  fileIO: WritableFileIO & NonNullable<IcebergServerOptions['fileIO']>;
  snapshotValidationCache: IcebergServerOptions['snapshotValidationCache'];
  routeOptions?: Partial<Pick<
    IcebergServerOptions,
    | 'closeCatalog'
    | 'locking'
    | 'catalogLocationLock'
    | 'catalogLocationLockSet'
  >>;
}

export function createCatalogServerOptions<Catalog extends ServerCatalog>(
  serverOptions: CatalogServerBaseOptions,
  values: CatalogServerOptionValues<Catalog>,
): IcebergServerOptions {
  return {
    ...serverOptions,
    ...(values.authorizationManagement !== undefined && {
      authorizationManagement: values.authorizationManagement,
    }),
    scanPlanning: serverOptions.scanPlanning ?? {},
    catalog: scopedPurgeBackend(values.catalog, values.fileIO),
    delegatedRestCatalog: values.catalog,
    fileIO: values.fileIO,
    ...(values.snapshotValidationCache && {
      snapshotValidationCache: values.snapshotValidationCache,
    }),
    sqlCatalog: sqlCatalogAdapter(values.catalog, values.fileIO),
    ...(values.routeOptions ?? {}),
  };
}
