import { AsyncLocalStorage } from 'node:async_hooks';
import { IcebergError } from 'iceberg-typescript';
import type { WritableFileIO } from 'iceberg-typescript';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/sql';
import type { PostgreSQLPool } from 'iceberg-typescript/sql';
import { localFileIO } from 'iceberg-typescript/storage';
import type {
  CatalogFileIO,
  CatalogLocationLock,
  IcebergServerOptions,
  SnapshotValidationCache,
} from './types.js';
import type {
  CatalogRegistry,
  CatalogRegistryWarehouse,
  CatalogAuthorizationManagementOptions,
} from './management-types.js';
import type {
  PostgreSQLMultiWarehouseServerOptions,
  SQLiteMultiWarehouseServerOptions,
} from './multi-warehouse-types.js';
import type {
  IcebergWarehouseRuntimeResolution,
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
import { locationsOverlap } from './locations.js';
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

async function assertWarehouseRootsDoNotOverlap(
  warehouses: Readonly<Record<string, { warehouse: string | URL }>>,
): Promise<void> {
  const entries = Object.entries(warehouses);
  for (let leftIndex = 0; leftIndex < entries.length; leftIndex += 1) {
    const left = entries[leftIndex];
    if (!left) {
      continue;
    }
    for (
      let rightIndex = leftIndex + 1;
      rightIndex < entries.length;
      rightIndex += 1
    ) {
      const right = entries[rightIndex];
      if (
        right &&
        await locationsOverlap(
          String(left[1].warehouse),
          String(right[1].warehouse),
        )
      ) {
        throw new TypeError(
          `Warehouse storage roots for "${left[0]}" and "${right[0]}" overlap`,
        );
      }
    }
  }
}

type SharedMultiWarehouseOptions = Omit<
  IcebergServerOptions,
  | 'catalog'
  | 'closeCatalog'
  | 'fileIO'
  | 'prefix'
  | 'snapshotValidationCache'
  | 'sqlCatalog'
>;

type WarehouseFileIO = WritableFileIO & CatalogFileIO;

function guardWarehouseRegistry(
  registry: CatalogRegistry,
  configuredRoots: readonly (string | URL)[],
  configuredIds: ReadonlySet<string>,
  configuredCatalogNames: ReadonlySet<string>,
): CatalogRegistry {
  return new Proxy(registry, {
    get(target, property) {
      const value = Reflect.get(target, property, target) as unknown;
      if (property === 'createWarehouse' && typeof value === 'function') {
        return async (warehouse: Parameters<
          CatalogRegistry['createWarehouse']
        >[0]) => {
          if (
            warehouse.id !== undefined &&
            (configuredIds.has(warehouse.id) ||
              configuredCatalogNames.has(warehouse.id))
          ) {
            throw new IcebergError(
              'CATALOG_ALREADY_EXISTS',
              'Warehouse ID conflicts with a configured warehouse',
            );
          }
          for (const root of configuredRoots) {
            if (await locationsOverlap(
              String(root),
              String(warehouse.storageLocation),
            )) {
              throw new IcebergError(
                'INVALID_ARGUMENT',
                'Warehouse storage location overlaps a configured warehouse',
              );
            }
          }
          return await Reflect.apply(value, target, [warehouse]) as
            Awaited<ReturnType<CatalogRegistry['createWarehouse']>>;
        };
      }
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

async function assertStorageDoesNotOverlapConfigured(
  location: string,
  warehouses: Readonly<Record<string, { warehouse: string | URL }>>,
): Promise<void> {
  for (const [id, warehouse] of Object.entries(warehouses)) {
    if (await locationsOverlap(String(warehouse.warehouse), location)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Warehouse storage location overlaps configured warehouse "${id}"`,
      );
    }
  }
}

async function resolveRegistryWarehouse(
  registry: CatalogRegistry,
  reference: string,
): Promise<CatalogRegistryWarehouse | undefined> {
  let warehouse = isValidWarehouseRouteId(reference)
    ? await registry.getWarehouse(reference)
    : undefined;
  warehouse ??= await registry.resolveWarehouse(reference);
  if (!warehouse) {
    for (const project of await registry.listProjects()) {
      const warehouses = await registry.listWarehouses(project.id);
      warehouse = warehouses.find((candidate) =>
        candidate.catalogName === reference
      );
      if (warehouse) {
        break;
      }
    }
  }
  return warehouse?.status === 'active' ? warehouse : undefined;
}

function createSQLiteWarehouseResolver(options: {
  registry: CatalogRegistry;
  database: string | URL;
  busyTimeoutMs: number | undefined;
  fileIO: WarehouseFileIO;
  serverOptions: SharedMultiWarehouseOptions;
  authorizationManagement: CatalogAuthorizationManagementOptions | false;
  assertStorageLocation: (location: string) => Promise<void>;
}): (reference: string) => Promise<
  IcebergWarehouseRuntimeResolution | undefined
> {
  return async (reference) => {
    const warehouse = await resolveRegistryWarehouse(
      options.registry,
      reference,
    );
    if (!warehouse) {
      return;
    }
    return {
      id: warehouse.id,
      load: async () => {
        await options.assertStorageLocation(warehouse.storageLocation);
        const catalog = await SQLiteCatalog.open(options.database, {
          warehouse: warehouse.storageLocation,
          fileIO: options.fileIO,
          name: warehouse.catalogName,
          ...(options.busyTimeoutMs !== undefined && {
            busyTimeoutMs: options.busyTimeoutMs,
          }),
        });
        let snapshotValidationCache: SnapshotValidationCache | undefined;
        try {
          snapshotValidationCache = await openSQLiteSnapshotValidationCache(
            options.database,
            warehouse.catalogName,
          );
        } catch {
          logValidationCacheOpenFailure(options.serverOptions.logger, 'SQLite');
        }
        return {
          ...options.serverOptions,
          authorizationManagement: options.authorizationManagement,
          scanPlanning: options.serverOptions.scanPlanning ?? {},
          catalog: scopedPurgeBackend(catalog, options.fileIO),
          delegatedRestCatalog: catalog,
          fileIO: options.fileIO,
          ...(snapshotValidationCache && { snapshotValidationCache }),
          sqlCatalog: sqlCatalogAdapter(catalog, options.fileIO),
          closeCatalog: true,
        };
      },
    };
  };
}

function createPostgreSQLWarehouseResolver(options: {
  registry: CatalogRegistry;
  pool: PostgreSQLPool;
  fileIO: WarehouseFileIO;
  serverOptions: SharedMultiWarehouseOptions;
  authorizationManagement: CatalogAuthorizationManagementOptions | false;
  assertStorageLocation: (location: string) => Promise<void>;
}): (reference: string) => Promise<
  IcebergWarehouseRuntimeResolution | undefined
> {
  return async (reference) => {
    const warehouse = await resolveRegistryWarehouse(
      options.registry,
      reference,
    );
    if (!warehouse) {
      return;
    }
    return {
      id: warehouse.id,
      load: async () => {
        await options.assertStorageLocation(warehouse.storageLocation);
        const lockScope = new AsyncLocalStorage<PostgreSQLLockScope>();
        const catalogPool = scopedPostgreSQLPool(options.pool, lockScope);
        const catalog = await PostgreSQLCatalog.open(catalogPool, {
          warehouse: warehouse.storageLocation,
          fileIO: options.fileIO,
          name: warehouse.catalogName,
        });
        let snapshotValidationCache: SnapshotValidationCache | undefined;
        try {
          snapshotValidationCache = await openPostgreSQLSnapshotValidationCache(
            catalogPool,
            warehouse.catalogName,
          );
        } catch {
          logValidationCacheOpenFailure(
            options.serverOptions.logger,
            'PostgreSQL',
          );
        }
        const postgresLock = postgreSQLLocationLock(
          options.pool,
          lockScope,
          warehouse.catalogName,
        );
        const postgresLockSet = postgreSQLLocationLockSet(
          options.pool,
          lockScope,
          warehouse.catalogName,
        );
        const suppliedLock = options.serverOptions.catalogLocationLock;
        const suppliedLockSet = options.serverOptions.catalogLocationLockSet;
        return {
          ...options.serverOptions,
          authorizationManagement: options.authorizationManagement,
          scanPlanning: options.serverOptions.scanPlanning ?? {},
          catalog: scopedPurgeBackend(catalog, options.fileIO),
          delegatedRestCatalog: catalog,
          fileIO: options.fileIO,
          ...(snapshotValidationCache && { snapshotValidationCache }),
          catalogLocationLock: wrapPostgreSQLLocationLock(
            postgresLock,
            suppliedLock,
          ),
          catalogLocationLockSet: wrapPostgreSQLLocationLockSet(
            postgresLockSet,
            suppliedLock,
            suppliedLockSet,
          ),
          sqlCatalog: sqlCatalogAdapter(catalog, options.fileIO),
          closeCatalog: false,
        };
      },
    };
  };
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
    await assertWarehouseRootsDoNotOverlap(warehouses);
    authorizationManagement = await openSQLiteCatalogAuthorizationManagement(
      database,
      busyTimeoutMs,
      serverOptions.authorizationManagement,
    );
    const staticWarehouseIds = new Set(Object.keys(warehouses));
    const staticCatalogNames = new Set<string>();
    for (const [id, warehouseOptions] of Object.entries(warehouses)) {
      if (!isValidWarehouseRouteId(id)) {
        throw new TypeError(`Invalid warehouse route ID: ${id}`);
      }
      const storage = warehouseOptions.fileIO ?? defaultFileIO;
      const name = warehouseOptions.name ?? id;
      staticCatalogNames.add(name);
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
          logValidationCacheOpenFailure(serverOptions.logger, 'SQLite');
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
        delegatedRestCatalog: catalog,
        fileIO: storage,
        ...(snapshotValidationCache && { snapshotValidationCache }),
        sqlCatalog: sqlCatalogAdapter(catalog, storage),
        closeCatalog: true,
      };
    }
    const registry = authorizationManagement?.options.registry;
    if (registry && authorizationManagement) {
      authorizationManagement.options.registry = guardWarehouseRegistry(
        registry,
        Object.values(warehouses).map((warehouse) => warehouse.warehouse),
        staticWarehouseIds,
        staticCatalogNames,
      );
    }
    const dynamicWarehouseResolver = registry
      ? createSQLiteWarehouseResolver({
          registry: authorizationManagement?.options.registry ?? registry,
          database,
          busyTimeoutMs,
          fileIO: defaultFileIO,
          serverOptions,
          authorizationManagement: authorizationManagement?.options ?? false,
          assertStorageLocation: (location) =>
            assertStorageDoesNotOverlapConfigured(location, warehouses),
        })
      : undefined;
    const server = createIcebergMultiWarehouseServer({
      warehouses: routeOptions,
      ...(defaultWarehouse && { defaultWarehouse }),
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
    await assertWarehouseRootsDoNotOverlap(warehouses);
    authorizationManagement =
      await openPostgreSQLCatalogAuthorizationManagement(
        pool,
        serverOptions.authorizationManagement,
      );
    const staticWarehouseIds = new Set(Object.keys(warehouses));
    const staticCatalogNames = new Set<string>();
    for (const [id, warehouseOptions] of Object.entries(warehouses)) {
      if (!isValidWarehouseRouteId(id)) {
        throw new TypeError(`Invalid warehouse route ID: ${id}`);
      }
      const storage = warehouseOptions.fileIO ?? defaultFileIO;
      const name = warehouseOptions.name ?? id;
      staticCatalogNames.add(name);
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
          logValidationCacheOpenFailure(serverOptions.logger, 'PostgreSQL');
        }
      }
      if (snapshotValidationCache) {
        openedWarehouse.snapshotValidationCache = snapshotValidationCache;
      }
      const postgresLock = postgreSQLLocationLock(pool, lockScope, name);
      const postgresLockSet = postgreSQLLocationLockSet(
        pool,
        lockScope,
        name,
      );
      const suppliedLock = serverOptions.catalogLocationLock;
      const suppliedLockSet = serverOptions.catalogLocationLockSet;
      const catalogLocationLock: CatalogLocationLock =
        wrapPostgreSQLLocationLock(postgresLock, suppliedLock);
      const catalogLocationLockSet = wrapPostgreSQLLocationLockSet(
        postgresLockSet,
        suppliedLock,
        suppliedLockSet,
      );
      routeOptions[id] = {
        ...serverOptions,
        authorizationManagement: authorizationManagement?.options ?? false,
        scanPlanning: serverOptions.scanPlanning ?? {},
        catalog: scopedPurgeBackend(catalog, storage),
        delegatedRestCatalog: catalog,
        fileIO: storage,
        ...(snapshotValidationCache && { snapshotValidationCache }),
        catalogLocationLock,
        catalogLocationLockSet,
        sqlCatalog: sqlCatalogAdapter(catalog, storage),
        closeCatalog: false,
      };
    }
    const registry = authorizationManagement?.options.registry;
    if (registry && authorizationManagement) {
      authorizationManagement.options.registry = guardWarehouseRegistry(
        registry,
        Object.values(warehouses).map((warehouse) => warehouse.warehouse),
        staticWarehouseIds,
        staticCatalogNames,
      );
    }
    const dynamicWarehouseResolver = registry
      ? createPostgreSQLWarehouseResolver({
          registry: authorizationManagement?.options.registry ?? registry,
          pool,
          fileIO: defaultFileIO,
          serverOptions,
          authorizationManagement: authorizationManagement?.options ?? false,
          assertStorageLocation: (location) =>
            assertStorageDoesNotOverlapConfigured(location, warehouses),
        })
      : undefined;
    const server = createIcebergMultiWarehouseServer({
      warehouses: routeOptions,
      ...(defaultWarehouse && { defaultWarehouse }),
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
