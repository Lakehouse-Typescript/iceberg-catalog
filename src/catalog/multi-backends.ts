import { AsyncLocalStorage } from 'node:async_hooks';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/sql';
import type { PostgreSQLPool } from 'iceberg-typescript/sql';
import { localFileIO } from 'iceberg-typescript/storage';
import type {
  CatalogLocationLock,
  IcebergServerOptions,
  SnapshotValidationCache,
} from './types.js';
import type {
  PostgreSQLMultiWarehouseServerOptions,
  SQLiteMultiWarehouseServerOptions,
} from './multi-warehouse-types.js';
import {
  postgreSQLLocationLock,
  scopedPostgreSQLPool,
  scopedPurgeBackend,
  sqlCatalogAdapter,
} from './catalog-adapters.js';
import type { PostgreSQLLockScope } from './catalog-adapters.js';
import {
  openPostgreSQLSnapshotValidationCache,
  openSQLiteSnapshotValidationCache,
} from '../metadata/cache-store.js';
import { createIcebergMultiWarehouseServer } from './server/create-server.js';
import { isValidWarehouseRouteId } from './server/warehouse-routing.js';
import {
  attachAuthorizationManagementCleanup,
  openPostgreSQLCatalogAuthorizationManagement,
  openSQLiteCatalogAuthorizationManagement,
} from './authorization-management.js';

interface OpenedSQLiteWarehouse {
  catalog: SQLiteCatalog;
  snapshotValidationCache?: SnapshotValidationCache;
}

interface OpenedPostgreSQLWarehouse {
  catalog: PostgreSQLCatalog;
  snapshotValidationCache?: SnapshotValidationCache;
}

export async function createSQLiteMultiWarehouseServer(
  options: SQLiteMultiWarehouseServerOptions,
): Promise<ReturnType<typeof createIcebergMultiWarehouseServer>> {
  const {
    database = './catalog.sqlite',
    warehouses,
    defaultWarehouse,
    busyTimeoutMs,
    fileIO,
    ...serverOptions
  } = options;
  const defaultFileIO = fileIO ?? localFileIO;
  const openedWarehouses: OpenedSQLiteWarehouse[] = [];
  const routeOptions: Record<string, Omit<IcebergServerOptions, 'prefix'>> = {};
  let authorizationManagement:
    Awaited<ReturnType<typeof openSQLiteCatalogAuthorizationManagement>> =
      undefined;
  try {
    authorizationManagement = await openSQLiteCatalogAuthorizationManagement(
      database,
      busyTimeoutMs,
      serverOptions.authorizationManagement,
    );
    for (const [id, warehouseOptions] of Object.entries(warehouses)) {
      if (!isValidWarehouseRouteId(id)) {
        throw new TypeError(`Invalid warehouse route ID: ${id}`);
      }
      const storage = warehouseOptions.fileIO ?? defaultFileIO;
      const name = warehouseOptions.name ?? id;
      const catalog = await SQLiteCatalog.open(database, {
        warehouse: warehouseOptions.warehouse,
        fileIO: storage,
        name,
        ...(busyTimeoutMs !== undefined && { busyTimeoutMs }),
        ...(warehouseOptions.strictNamespaces !== undefined && {
          strictNamespaces: warehouseOptions.strictNamespaces,
        }),
      });
      const openedWarehouse: OpenedSQLiteWarehouse = { catalog };
      openedWarehouses.push(openedWarehouse);
      let snapshotValidationCache = warehouseOptions.snapshotValidationCache;
      if (!snapshotValidationCache) {
        try {
          snapshotValidationCache = await openSQLiteSnapshotValidationCache(
            database,
            name,
          );
        } catch {
          // Validation caching is optional; full validation remains available.
        }
      }
      if (snapshotValidationCache) {
        openedWarehouse.snapshotValidationCache = snapshotValidationCache;
      }
      routeOptions[id] = {
        ...serverOptions,
        authorizationManagement: authorizationManagement?.options ?? false,
        scanPlanning: serverOptions.scanPlanning ?? {},
        catalog: scopedPurgeBackend(catalog, storage),
        fileIO: storage,
        ...(snapshotValidationCache && { snapshotValidationCache }),
        sqlCatalog: sqlCatalogAdapter(catalog, storage),
        closeCatalog: true,
      };
    }
    const server = createIcebergMultiWarehouseServer({
      warehouses: routeOptions,
      ...(defaultWarehouse && { defaultWarehouse }),
    });
    return attachAuthorizationManagementCleanup(
      server,
      authorizationManagement?.close,
    );
  } catch (error) {
    await Promise.allSettled([
      ...(authorizationManagement ? [authorizationManagement.close()] : []),
      ...openedWarehouses.map(async (warehouse) => {
        try {
          await warehouse.snapshotValidationCache?.close?.();
        } finally {
          warehouse.catalog.close();
        }
      }),
    ]);
    throw error;
  }
}

export async function createPostgreSQLMultiWarehouseServer(
  options: PostgreSQLMultiWarehouseServerOptions,
): Promise<ReturnType<typeof createIcebergMultiWarehouseServer>> {
  const {
    pool,
    warehouses,
    defaultWarehouse,
    fileIO,
    ...serverOptions
  } = options;
  const defaultFileIO = fileIO ?? localFileIO;
  const openedWarehouses: OpenedPostgreSQLWarehouse[] = [];
  const routeOptions: Record<string, Omit<IcebergServerOptions, 'prefix'>> = {};
  let authorizationManagement:
    Awaited<ReturnType<typeof openPostgreSQLCatalogAuthorizationManagement>> =
      undefined;
  try {
    authorizationManagement =
      await openPostgreSQLCatalogAuthorizationManagement(
        pool,
        serverOptions.authorizationManagement,
      );
    for (const [id, warehouseOptions] of Object.entries(warehouses)) {
      if (!isValidWarehouseRouteId(id)) {
        throw new TypeError(`Invalid warehouse route ID: ${id}`);
      }
      const storage = warehouseOptions.fileIO ?? defaultFileIO;
      const name = warehouseOptions.name ?? id;
      const lockScope = new AsyncLocalStorage<PostgreSQLLockScope>();
      const catalogPool: PostgreSQLPool = scopedPostgreSQLPool(pool, lockScope);
      const catalog = await PostgreSQLCatalog.open(catalogPool, {
        warehouse: warehouseOptions.warehouse,
        fileIO: storage,
        name,
        ...(warehouseOptions.strictNamespaces !== undefined && {
          strictNamespaces: warehouseOptions.strictNamespaces,
        }),
        ...(warehouseOptions.initialize !== undefined && {
          initialize: warehouseOptions.initialize,
        }),
      });
      const openedWarehouse: OpenedPostgreSQLWarehouse = { catalog };
      openedWarehouses.push(openedWarehouse);
      let snapshotValidationCache = warehouseOptions.snapshotValidationCache;
      if (!snapshotValidationCache) {
        try {
          snapshotValidationCache = await openPostgreSQLSnapshotValidationCache(
            catalogPool,
            name,
          );
        } catch {
          // Validation caching is optional; full validation remains available.
        }
      }
      if (snapshotValidationCache) {
        openedWarehouse.snapshotValidationCache = snapshotValidationCache;
      }
      const postgresLock = postgreSQLLocationLock(pool, lockScope, name);
      const suppliedLock = serverOptions.catalogLocationLock;
      const catalogLocationLock: CatalogLocationLock = suppliedLock
        ? async (signal, action, lockKey) =>
          suppliedLock(
            signal,
            () => postgresLock(signal, action, lockKey),
            lockKey,
          )
        : postgresLock;
      routeOptions[id] = {
        ...serverOptions,
        authorizationManagement: authorizationManagement?.options ?? false,
        scanPlanning: serverOptions.scanPlanning ?? {},
        catalog: scopedPurgeBackend(catalog, storage),
        fileIO: storage,
        ...(snapshotValidationCache && { snapshotValidationCache }),
        catalogLocationLock,
        sqlCatalog: sqlCatalogAdapter(catalog, storage),
        closeCatalog: false,
      };
    }
    const server = createIcebergMultiWarehouseServer({
      warehouses: routeOptions,
      ...(defaultWarehouse && { defaultWarehouse }),
    });
    return attachAuthorizationManagementCleanup(
      server,
      authorizationManagement?.close,
    );
  } catch (error) {
    await Promise.allSettled([
      ...(authorizationManagement ? [authorizationManagement.close()] : []),
      ...openedWarehouses.map(async (warehouse) =>
        await warehouse.snapshotValidationCache?.close?.()),
    ]);
    throw error;
  }
}
