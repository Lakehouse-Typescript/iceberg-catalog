import type {
  Catalog,
  RestCatalog,
  SupportsNamespaces,
  TableIdentifier,
} from 'iceberg-typescript';
import type { PostgreSQLCatalog, SQLiteCatalog } from
  'iceberg-typescript/catalog-sql';
import type { LocalTable } from 'iceberg-typescript/table';
import {
  SqlSession,
  icebergLocalCatalog,
  icebergRestCatalog,
  icebergSource,
  writableIcebergSource,
} from 'iceberg-sql';
import type {
  createPostgreSQLCatalogServer,
  createPostgreSQLMultiWarehouseServer,
  createSQLiteCatalogServer,
  createSQLiteMultiWarehouseServer,
} from 'iceberg-catalog';

type BuiltInServerOptionKeys =
  | keyof Parameters<typeof createPostgreSQLCatalogServer>[0]
  | keyof Parameters<typeof createPostgreSQLMultiWarehouseServer>[0]
  | keyof Parameters<typeof createSQLiteCatalogServer>[0]
  | keyof Parameters<typeof createSQLiteMultiWarehouseServer>[0];

type ExpectNever<T extends never> = T;

export type BuiltInFactoriesOwnTheirAdapters = ExpectNever<
  Extract<BuiltInServerOptionKeys, 'delegatedRestCatalog' | 'sqlCatalog'>
>;

export function attachCatalogs(
  rest: RestCatalog,
  sqlite: SQLiteCatalog,
  postgres: PostgreSQLCatalog,
): SqlSession {
  return new SqlSession()
    .attachCatalog('rest', icebergRestCatalog(rest))
    .attachCatalog('sqlite', icebergLocalCatalog(sqlite))
    .attachCatalog('postgres', icebergLocalCatalog(postgres));
}

export async function registerTable(
  catalog: Catalog & SupportsNamespaces,
  id: TableIdentifier,
  local: LocalTable,
): Promise<SqlSession> {
  const table = await catalog.loadTable(id);
  return new SqlSession()
    .attachCatalog('iceberg', icebergRestCatalog(catalog))
    .register('loaded', icebergSource(table))
    .register('writable', writableIcebergSource(table))
    .register('local', writableIcebergSource(local));
}
