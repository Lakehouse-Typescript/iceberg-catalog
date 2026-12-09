import type {
  BuiltInCatalogServerOptions,
  IcebergServerOptions,
} from './server-types.js';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { LocalCatalog } from './catalog-adapters.js';
import {
  scopedPurgeBackend,
  sqlCatalogAdapter,
} from './catalog-adapters.js';

type CatalogServerBaseOptions = Omit<
  BuiltInCatalogServerOptions,
  'fileIO' | 'snapshotValidationCache'
>;

export function assertBuiltInCatalogAdapters(options: object): void {
  if (Object.hasOwn(options, 'sqlCatalog')) {
    throw new TypeError(
      'Use createIcebergServer() or createIcebergMultiWarehouseServer() ' +
        'to set sqlCatalog',
    );
  }
}

interface CatalogServerOptionValues {
  authorizationManagement: IcebergServerOptions['authorizationManagement'];
  catalog: LocalCatalog;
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

export function createCatalogServerOptions(
  serverOptions: CatalogServerBaseOptions,
  values: CatalogServerOptionValues,
): IcebergServerOptions {
  return {
    ...serverOptions,
    ...(values.authorizationManagement !== undefined && {
      authorizationManagement: values.authorizationManagement,
    }),
    scanPlanning: serverOptions.scanPlanning ?? {},
    catalog: scopedPurgeBackend(values.catalog, values.fileIO),
    fileIO: values.fileIO,
    ...(values.snapshotValidationCache && {
      snapshotValidationCache: values.snapshotValidationCache,
    }),
    sqlCatalog: sqlCatalogAdapter(values.catalog, values.fileIO),
    ...values.routeOptions,
  };
}
