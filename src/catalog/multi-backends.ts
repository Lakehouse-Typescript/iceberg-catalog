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
  CatalogAuthorizationManagementOptions,
} from './management-types.js';
import type {
  PostgreSQLMultiWarehouseServerOptions,
  PostgreSQLWarehouseRouteOptions,
  SQLiteMultiWarehouseServerOptions,
  SQLiteWarehouseRouteOptions,
} from './multi-warehouse-types.js';
import {
  scopedPurgeBackend,
  sqlCatalogAdapter,
} from './catalog-adapters.js';
import {
  postgreSQLLocationLock,
  postgreSQLLocationLockSet,
  scopedPostgreSQLPool,
  wrapPostgreSQLLocationLock,
  wrapPostgreSQLLocationLockSet,
} from './postgres-location-lock.js';
import type { PostgreSQLLockScope } from './postgres-location-lock.js';
import {
  openPostgreSQLSnapshotValidationCache,
  openSQLiteSnapshotValidationCache,
} from '../metadata/cache-store.js';
import {
  assertStorageLocationAllowed,
  assertStorageDoesNotOverlapConfigured,
  assertWarehouseRootsDoNotOverlap,
  createPostgreSQLWarehouseResolver,
  createSQLiteWarehouseResolver,
  guardWarehouseRegistry,
  type SharedMultiWarehouseOptions,
  type WarehouseFileIO,
} from './multi-backend-helpers.js';
import { createIcebergMultiWarehouseServer } from './server/create-server.js';
import { isValidWarehouseRouteId } from './server/warehouse-routing.js';
import { logValidationCacheOpenFailure } from './validation-cache-logging.js';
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

async function openSQLiteWarehouseRoute(
  id: string,
  warehouseOptions: SQLiteWarehouseRouteOptions,
  options: {
    database: string | URL;
    busyTimeoutMs: number | undefined;
    defaultFileIO: WarehouseFileIO;
    serverOptions: SharedMultiWarehouseOptions;
    authorizationManagement: CatalogAuthorizationManagementOptions | false;
    openedWarehouses: OpenedSQLiteWarehouse[];
  },
): Promise<{
  name: string;
  routeOptions: Omit<IcebergServerOptions, 'prefix'>;
}> {
  if (!isValidWarehouseRouteId(id)) {
    throw new TypeError(`Invalid warehouse route ID: ${id}`);
  }
  const storage = warehouseOptions.fileIO ?? options.defaultFileIO;
  const name = warehouseOptions.name ?? id;
  const catalog = await SQLiteCatalog.open(options.database, {
    warehouse: warehouseOptions.warehouse,
    fileIO: storage,
    name,
    ...(options.busyTimeoutMs !== undefined && {
      busyTimeoutMs: options.busyTimeoutMs,
    }),
    ...(warehouseOptions.strictNamespaces !== undefined && {
      strictNamespaces: warehouseOptions.strictNamespaces,
    }),
  });
  const openedWarehouse: OpenedSQLiteWarehouse = { catalog };
  options.openedWarehouses.push(openedWarehouse);
  let snapshotValidationCache = warehouseOptions.snapshotValidationCache;
  if (!snapshotValidationCache) {
    try {
      snapshotValidationCache = await openSQLiteSnapshotValidationCache(
        options.database,
        name,
        options.busyTimeoutMs ?? 5_000,
      );
    } catch {
      logValidationCacheOpenFailure(options.serverOptions.logger, 'SQLite');
    }
  }
  if (snapshotValidationCache) {
    openedWarehouse.snapshotValidationCache = snapshotValidationCache;
  }
  return {
    name,
    routeOptions: {
      ...options.serverOptions,
      authorizationManagement: options.authorizationManagement,
      scanPlanning: options.serverOptions.scanPlanning ?? {},
      catalog: scopedPurgeBackend(catalog, storage),
      delegatedRestCatalog: catalog,
      fileIO: storage,
      ...(snapshotValidationCache && { snapshotValidationCache }),
      sqlCatalog: sqlCatalogAdapter(catalog, storage),
      closeCatalog: true,
    },
  };
}

async function openPostgreSQLWarehouseRoute(
  id: string,
  warehouseOptions: PostgreSQLWarehouseRouteOptions,
  options: {
    pool: PostgreSQLPool;
    lockScope: AsyncLocalStorage<PostgreSQLLockScope>;
    defaultFileIO: WarehouseFileIO;
    serverOptions: SharedMultiWarehouseOptions;
    authorizationManagement: CatalogAuthorizationManagementOptions | false;
    openedWarehouses: OpenedPostgreSQLWarehouse[];
  },
): Promise<{
  name: string;
  routeOptions: Omit<IcebergServerOptions, 'prefix'>;
}> {
  if (!isValidWarehouseRouteId(id)) {
    throw new TypeError(`Invalid warehouse route ID: ${id}`);
  }
  const storage = warehouseOptions.fileIO ?? options.defaultFileIO;
  const name = warehouseOptions.name ?? id;
  const catalogPool: PostgreSQLPool = scopedPostgreSQLPool(
    options.pool,
    options.lockScope,
  );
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
  options.openedWarehouses.push(openedWarehouse);
  let snapshotValidationCache = warehouseOptions.snapshotValidationCache;
  if (!snapshotValidationCache) {
    try {
      snapshotValidationCache = await openPostgreSQLSnapshotValidationCache(
        catalogPool,
        name,
      );
    } catch {
      logValidationCacheOpenFailure(options.serverOptions.logger, 'PostgreSQL');
    }
  }
  if (snapshotValidationCache) {
    openedWarehouse.snapshotValidationCache = snapshotValidationCache;
  }
  const postgresLock = postgreSQLLocationLock(
    options.pool,
    options.lockScope,
    name,
  );
  const postgresLockSet = postgreSQLLocationLockSet(
    options.pool,
    options.lockScope,
    name,
  );
  const suppliedLock = options.serverOptions.locking?.catalogLocation ??
    options.serverOptions.catalogLocationLock;
  const suppliedLockSet = options.serverOptions.locking?.catalogLocationSet ??
    options.serverOptions.catalogLocationLockSet;
  const catalogLocationLock: CatalogLocationLock =
    wrapPostgreSQLLocationLock(postgresLock, suppliedLock);
  const catalogLocationLockSet = wrapPostgreSQLLocationLockSet(
    postgresLockSet,
    suppliedLock,
    suppliedLockSet,
  );
  return {
    name,
    routeOptions: {
      ...options.serverOptions,
      authorizationManagement: options.authorizationManagement,
      scanPlanning: options.serverOptions.scanPlanning ?? {},
      catalog: scopedPurgeBackend(catalog, storage),
      delegatedRestCatalog: catalog,
      fileIO: storage,
      ...(snapshotValidationCache && { snapshotValidationCache }),
      locking: {
        ...options.serverOptions.locking,
        catalogLocation: catalogLocationLock,
        catalogLocationSet: catalogLocationLockSet,
      },
      catalogLocationLock,
      catalogLocationLockSet,
      sqlCatalog: sqlCatalogAdapter(catalog, storage),
      closeCatalog: false,
    },
  };
}

export async function createSQLiteMultiWarehouseServer(
  options: SQLiteMultiWarehouseServerOptions,
): Promise<ReturnType<typeof createIcebergMultiWarehouseServer>> {
  const {
    database = './catalog.sqlite',
    warehouses,
    defaultWarehouse,
    allowedWarehouseRoots = [],
    busyTimeoutMs,
    fileIO,
    ...serverOptions
  } = options;
  const effectiveBusyTimeoutMs = busyTimeoutMs ?? 5_000;
  const defaultFileIO = fileIO ?? localFileIO;
  const openedWarehouses: OpenedSQLiteWarehouse[] = [];
  const routeOptions: Record<string, Omit<IcebergServerOptions, 'prefix'>> = {};
  let authorizationManagement:
    Awaited<ReturnType<typeof openSQLiteCatalogAuthorizationManagement>> =
      undefined;
  try {
    await assertWarehouseRootsDoNotOverlap(warehouses);
    authorizationManagement = await openSQLiteCatalogAuthorizationManagement(
      database,
      effectiveBusyTimeoutMs,
      serverOptions.authorizationManagement,
    );
    const staticWarehouseIds = new Set(Object.keys(warehouses));
    const staticCatalogNames = new Set<string>();
    for (const [id, warehouseOptions] of Object.entries(warehouses)) {
      const opened = await openSQLiteWarehouseRoute(id, warehouseOptions, {
        database,
        busyTimeoutMs: effectiveBusyTimeoutMs,
        defaultFileIO,
        serverOptions,
        authorizationManagement: authorizationManagement?.options ?? false,
        openedWarehouses,
      });
      staticCatalogNames.add(opened.name);
      routeOptions[id] = opened.routeOptions;
    }
    const registry = authorizationManagement?.options.registry;
    const guardedRegistry = authorizationManagement && registry
      ? guardWarehouseRegistry(
        registry,
        Object.values(warehouses).map((warehouse) => warehouse.warehouse),
        allowedWarehouseRoots,
        staticWarehouseIds,
        staticCatalogNames,
      )
      : undefined;
    if (authorizationManagement && guardedRegistry) {
      authorizationManagement.options.registry = guardedRegistry;
    }
    const dynamicWarehouseResolver = guardedRegistry
      ? createSQLiteWarehouseResolver({
          registry: guardedRegistry,
          database,
          busyTimeoutMs: effectiveBusyTimeoutMs,
          fileIO: defaultFileIO,
          serverOptions,
          authorizationManagement: authorizationManagement?.options ?? false,
          assertStorageLocation: async (location) => {
            await assertStorageLocationAllowed(location, allowedWarehouseRoots);
            await assertStorageDoesNotOverlapConfigured(location, warehouses);
          },
        })
      : undefined;
    const server = createIcebergMultiWarehouseServer({
      warehouses: routeOptions,
      authenticate: serverOptions.authenticate,
      ...(serverOptions.allowedHosts !== undefined && {
        allowedHosts: serverOptions.allowedHosts,
      }),
      ...(defaultWarehouse && { defaultWarehouse }),
      ...(allowedWarehouseRoots.length > 0 && { allowedWarehouseRoots }),
      ...(dynamicWarehouseResolver && {
        resolveWarehouse: dynamicWarehouseResolver,
      }),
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
    allowedWarehouseRoots = [],
    fileIO,
    ...serverOptions
  } = options;
  const defaultFileIO = fileIO ?? localFileIO;
  const lockScope = new AsyncLocalStorage<PostgreSQLLockScope>();
  const catalogPool = scopedPostgreSQLPool(pool, lockScope);
  const openedWarehouses: OpenedPostgreSQLWarehouse[] = [];
  const routeOptions: Record<string, Omit<IcebergServerOptions, 'prefix'>> = {};
  let authorizationManagement:
    Awaited<ReturnType<typeof openPostgreSQLCatalogAuthorizationManagement>> =
      undefined;
  try {
    await assertWarehouseRootsDoNotOverlap(warehouses);
    authorizationManagement =
      await openPostgreSQLCatalogAuthorizationManagement(
        catalogPool,
        serverOptions.authorizationManagement,
      );
    const staticWarehouseIds = new Set(Object.keys(warehouses));
    const staticCatalogNames = new Set<string>();
    for (const [id, warehouseOptions] of Object.entries(warehouses)) {
      const opened = await openPostgreSQLWarehouseRoute(id, warehouseOptions, {
        pool,
        lockScope,
        defaultFileIO,
        serverOptions,
        authorizationManagement: authorizationManagement?.options ?? false,
        openedWarehouses,
      });
      staticCatalogNames.add(opened.name);
      routeOptions[id] = opened.routeOptions;
    }
    const registry = authorizationManagement?.options.registry;
    const guardedRegistry = authorizationManagement && registry
      ? guardWarehouseRegistry(
        registry,
        Object.values(warehouses).map((warehouse) => warehouse.warehouse),
        allowedWarehouseRoots,
        staticWarehouseIds,
        staticCatalogNames,
      )
      : undefined;
    if (authorizationManagement && guardedRegistry) {
      authorizationManagement.options.registry = guardedRegistry;
    }
    const dynamicWarehouseResolver = guardedRegistry
      ? createPostgreSQLWarehouseResolver({
          registry: guardedRegistry,
          pool,
          lockScope,
          fileIO: defaultFileIO,
          serverOptions,
          authorizationManagement: authorizationManagement?.options ?? false,
          assertStorageLocation: async (location) => {
            await assertStorageLocationAllowed(location, allowedWarehouseRoots);
            await assertStorageDoesNotOverlapConfigured(location, warehouses);
          },
        })
      : undefined;
    const server = createIcebergMultiWarehouseServer({
      warehouses: routeOptions,
      authenticate: serverOptions.authenticate,
      ...(serverOptions.allowedHosts !== undefined && {
        allowedHosts: serverOptions.allowedHosts,
      }),
      ...(defaultWarehouse && { defaultWarehouse }),
      ...(allowedWarehouseRoots.length > 0 && { allowedWarehouseRoots }),
      ...(dynamicWarehouseResolver && {
        resolveWarehouse: dynamicWarehouseResolver,
      }),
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
