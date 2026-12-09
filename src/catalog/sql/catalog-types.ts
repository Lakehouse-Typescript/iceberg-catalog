import type { IcebergLocalCatalog } from 'iceberg-sql';
import type { ViewDefinition } from 'iceberg-typescript/catalog-metadata';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type { CatalogViewHandle } from '../types.js';

export interface CatalogSqlViewMethods {
  loadView?: (
    identifier: TableIdentifier,
    options?: { signal?: AbortSignal },
  ) => Promise<CatalogViewHandle>;
  createView?: (
    identifier: TableIdentifier,
    definition: ViewDefinition,
    options?: { signal?: AbortSignal },
  ) => Promise<CatalogViewHandle>;
}

export type CatalogSqlCatalog =
  Omit<IcebergLocalCatalog, 'loadView' | 'createView'> &
    CatalogSqlViewMethods;

export type CatalogSqlCatalogWithViews =
  Omit<IcebergLocalCatalog, 'loadView' | 'createView'> &
    Required<CatalogSqlViewMethods>;
