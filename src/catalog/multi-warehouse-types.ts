import type { WritableFileIO } from 'iceberg-typescript';
import type { PostgreSQLPool } from 'iceberg-typescript/sql';
import type {
  CatalogFileIO,
  IcebergServerOptions,
  SnapshotValidationCache,
} from './types.js';

export interface IcebergMultiWarehouseServerOptions {
  /** Warehouse IDs become REST prefixes and are used in config selection. */
  readonly warehouses: Readonly<
    Record<string, Omit<IcebergServerOptions, 'prefix'>>
  >;
  /** Defaults to the first configured warehouse. */
  readonly defaultWarehouse?: string;
}

export interface SQLiteWarehouseRouteOptions {
  readonly warehouse: string | URL;
  readonly name?: string;
  readonly strictNamespaces?: boolean;
  readonly fileIO?: WritableFileIO & CatalogFileIO;
  readonly snapshotValidationCache?: SnapshotValidationCache;
}

export interface SQLiteMultiWarehouseServerOptions
  extends Omit<
    IcebergServerOptions,
    | 'catalog'
    | 'closeCatalog'
    | 'fileIO'
    | 'prefix'
    | 'snapshotValidationCache'
    | 'sqlCatalog'
  > {
  readonly database?: string | URL;
  readonly warehouses: Readonly<Record<string, SQLiteWarehouseRouteOptions>>;
  readonly defaultWarehouse?: string;
  readonly busyTimeoutMs?: number;
  readonly fileIO?: WritableFileIO & CatalogFileIO;
}

export interface PostgreSQLWarehouseRouteOptions {
  readonly warehouse: string | URL;
  readonly name?: string;
  readonly strictNamespaces?: boolean;
  readonly initialize?: boolean;
  readonly fileIO?: WritableFileIO & CatalogFileIO;
  readonly snapshotValidationCache?: SnapshotValidationCache;
}

export interface PostgreSQLMultiWarehouseServerOptions
  extends Omit<
    IcebergServerOptions,
    | 'catalog'
    | 'closeCatalog'
    | 'fileIO'
    | 'prefix'
    | 'snapshotValidationCache'
    | 'sqlCatalog'
  > {
  readonly pool: PostgreSQLPool;
  readonly warehouses: Readonly<
    Record<string, PostgreSQLWarehouseRouteOptions>
  >;
  readonly defaultWarehouse?: string;
  readonly fileIO?: WritableFileIO & CatalogFileIO;
}
