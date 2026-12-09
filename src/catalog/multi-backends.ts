import { AsyncLocalStorage } from 'node:async_hooks';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/catalog-sql';
import type { PostgreSQLPool } from 'iceberg-typescript/catalog-sql';
import { localFileIO } from 'iceberg-typescript/storage';
import type {
  IcebergServerOptions,
  SnapshotValidationCache,
} from './types.js';
import type {
  CatalogRegistry,
  CatalogAuthorizationManagementOptions,
} from './management-types.js';
import type {
  PostgreSQLMultiWarehouseServerOptions,
  PostgreSQLWarehouseRouteOptions,
  SharedMultiWarehouseOptions,
  SQLiteMultiWarehouseServerOptions,
  SQLiteWarehouseRouteOptions,
} from './multi-warehouse-types.js';
import {
  createPostgreSQLCatalogLocationLocks,
  scopedPostgreSQLPool,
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
  type WarehouseFileIO,
} from './multi-backend-helpers.js';
import { createIcebergMultiWarehouseServer } from './server/create-server.js';
import { isValidWarehouseRouteId } from './server/warehouse-routing.js';
import { openSnapshotValidationCacheOrWarn } from
  './validation-cache-logging.js';
import {
  assertBuiltInCatalogAdapters,
  createCatalogServerOptions,
} from './catalog-server-options.js';
import {
  attachAuthorizationManagementCleanup,
  openPostgreSQLCatalogAuthorizationManagement,
  openSQLiteCatalogAuthorizationManagement,
  type OpenedCatalogAuthorizationManagement,
} from './authorization-management.js';
import { failSetupAfterCleanup } from './server/setup-failure.js';

interface OpenedWarehouse<Catalog> {
  catalog: Catalog;
  snapshotValidationCache?: SnapshotValidationCache;
}

type OpenedSQLiteWarehouse = OpenedWarehouse<SQLiteCatalog>;
type OpenedPostgreSQLWarehouse = OpenedWarehouse<PostgreSQLCatalog>;

async function openStaticWarehouseRoutes<WarehouseOptions>(
  warehouses: Readonly<Record<string, WarehouseOptions>>,
  openRoute: (
    id: string,
    options: WarehouseOptions,
  ) => Promise<{
    name: string;
    routeOptions: Omit<IcebergServerOptions, 'prefix'>;
  }>,
): Promise<{
  staticWarehouseIds: Set<string>;
  staticCatalogNames: Set<string>;
  routeOptions: Record<string, Omit<IcebergServerOptions, 'prefix'>>;
}> {
  const staticWarehouseIds = new Set(Object.keys(warehouses));
  const staticCatalogNames = new Set<string>();
  const routeOptions: Record<string, Omit<IcebergServerOptions, 'prefix'>> = {};
  for (const [id, warehouseOptions] of Object.entries(warehouses)) {
    const opened = await openRoute(id, warehouseOptions);
    staticCatalogNames.add(opened.name);
    routeOptions[id] = opened.routeOptions;
  }
  return { staticWarehouseIds, staticCatalogNames, routeOptions };
}

function guardStaticWarehouseRegistry(
  authorizationManagement: OpenedCatalogAuthorizationManagement | undefined,
  warehouses: Readonly<Record<string, { warehouse: string | URL }>>,
  allowedWarehouseRoots: readonly (string | URL)[],
  staticWarehouseIds: ReadonlySet<string>,
  staticCatalogNames: ReadonlySet<string>,
): CatalogRegistry | undefined {
  const registry = authorizationManagement?.options.registry;
  if (!authorizationManagement || !registry) {
    return;
  }
  const guardedRegistry = guardWarehouseRegistry(
    registry,
    Object.values(warehouses).map((warehouse) => warehouse.warehouse),
    allowedWarehouseRoots,
    staticWarehouseIds,
    staticCatalogNames,
  );
  authorizationManagement.options.registry = guardedRegistry;
  return guardedRegistry;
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
    ...(warehouseOptions.allowCrossNamespaceRegistration && {
      allowCrossNamespaceRegistration: true,
    }),
  });
  const openedWarehouse: OpenedSQLiteWarehouse = { catalog };
  options.openedWarehouses.push(openedWarehouse);
  const snapshotValidationCache = await openSnapshotValidationCacheOrWarn(
    warehouseOptions.snapshotValidationCache,
    () => openSQLiteSnapshotValidationCache(
      options.database,
      name,
      options.busyTimeoutMs ?? 5_000,
    ),
    options.serverOptions.logger,
    'SQLite',
  );
  if (snapshotValidationCache) {
    openedWarehouse.snapshotValidationCache = snapshotValidationCache;
  }
  return {
    name,
    routeOptions: createCatalogServerOptions(options.serverOptions, {
      authorizationManagement: options.authorizationManagement,
      catalog,
      fileIO: storage,
      snapshotValidationCache,
      routeOptions: { closeCatalog: true },
    }),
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
    ...(warehouseOptions.allowCrossNamespaceRegistration && {
      allowCrossNamespaceRegistration: true,
    }),
    ...(warehouseOptions.initialize !== undefined && {
      initialize: warehouseOptions.initialize,
    }),
  });
  const openedWarehouse: OpenedPostgreSQLWarehouse = { catalog };
  options.openedWarehouses.push(openedWarehouse);
  const snapshotValidationCache = await openSnapshotValidationCacheOrWarn(
    warehouseOptions.snapshotValidationCache,
    () => openPostgreSQLSnapshotValidationCache(catalogPool, name),
    options.serverOptions.logger,
    'PostgreSQL',
  );
  if (snapshotValidationCache) {
    openedWarehouse.snapshotValidationCache = snapshotValidationCache;
  }
  const { catalogLocationLock, catalogLocationLockSet } =
    createPostgreSQLCatalogLocationLocks(
      options.pool,
      options.lockScope,
      name,
      options.serverOptions,
    );
  return {
    name,
    routeOptions: createCatalogServerOptions(options.serverOptions, {
      authorizationManagement: options.authorizationManagement,
      catalog,
      fileIO: storage,
      snapshotValidationCache,
      routeOptions: {
        locking: {
          ...options.serverOptions.locking,
          catalogLocation: catalogLocationLock,
          catalogLocationSet: catalogLocationLockSet,
        },
        catalogLocationLock,
        catalogLocationLockSet,
        closeCatalog: false,
      },
    }),
  };
}

export async function createSQLiteMultiWarehouseServer(
  options: SQLiteMultiWarehouseServerOptions,
): Promise<ReturnType<typeof createIcebergMultiWarehouseServer>> {
  assertBuiltInCatalogAdapters(options);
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
    const {
      staticWarehouseIds,
      staticCatalogNames,
      routeOptions,
    } = await openStaticWarehouseRoutes(warehouses, (id, warehouseOptions) =>
      openSQLiteWarehouseRoute(id, warehouseOptions, {
        database,
        busyTimeoutMs: effectiveBusyTimeoutMs,
        defaultFileIO,
        serverOptions,
        authorizationManagement: authorizationManagement?.options ?? false,
        openedWarehouses,
      }));
    const guardedRegistry = guardStaticWarehouseRegistry(
      authorizationManagement,
      warehouses,
      allowedWarehouseRoots,
      staticWarehouseIds,
      staticCatalogNames,
    );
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
    return await failSetupAfterCleanup(error, [
      () => authorizationManagement?.close(),
      ...openedWarehouses.map((warehouse) => async () => {
        try {
          await warehouse.snapshotValidationCache?.close?.();
        } finally {
          warehouse.catalog.close();
        }
      }),
    ], 'SQLite multi-warehouse setup failed');
  }
}

export async function createPostgreSQLMultiWarehouseServer(
  options: PostgreSQLMultiWarehouseServerOptions,
): Promise<ReturnType<typeof createIcebergMultiWarehouseServer>> {
  assertBuiltInCatalogAdapters(options);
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
    const {
      staticWarehouseIds,
      staticCatalogNames,
      routeOptions,
    } = await openStaticWarehouseRoutes(warehouses, (id, warehouseOptions) =>
      openPostgreSQLWarehouseRoute(id, warehouseOptions, {
        pool,
        lockScope,
        defaultFileIO,
        serverOptions,
        authorizationManagement: authorizationManagement?.options ?? false,
        openedWarehouses,
      }));
    const guardedRegistry = guardStaticWarehouseRegistry(
      authorizationManagement,
      warehouses,
      allowedWarehouseRoots,
      staticWarehouseIds,
      staticCatalogNames,
    );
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
    return await failSetupAfterCleanup(error, [
      () => authorizationManagement?.close(),
      ...openedWarehouses.map((warehouse) => async () =>
        await warehouse.snapshotValidationCache?.close?.()),
    ], 'PostgreSQL multi-warehouse setup failed');
  }
}
