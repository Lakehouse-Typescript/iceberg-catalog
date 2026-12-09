import type { AsyncLocalStorage } from 'node:async_hooks';
import { IcebergError } from 'iceberg-typescript';
import type { WritableFileIO } from 'iceberg-typescript';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/catalog-sql';
import type { PostgreSQLPool } from 'iceberg-typescript/catalog-sql';
import type {
  CatalogFileIO,
} from './types.js';
import type {
  CatalogRegistry,
  CatalogRegistryWarehouse,
  CatalogAuthorizationManagementOptions,
} from './management-types.js';
import type {
  IcebergWarehouseRuntimeResolution,
  SharedMultiWarehouseOptions,
} from './multi-warehouse-types.js';
export type { SharedMultiWarehouseOptions };
import {
  createPostgreSQLCatalogLocationLocks,
  scopedPostgreSQLPool,
} from './postgres-location-lock.js';
import type { PostgreSQLLockScope } from './postgres-location-lock.js';
import {
  openPostgreSQLSnapshotValidationCache,
  openSQLiteSnapshotValidationCache,
} from '../metadata/cache-store.js';
import { isLocationWithin, locationsOverlap } from './locations.js';
import { assertNoUrlQueryOrFragment } from '../metadata/path-guard.js';
import { isValidWarehouseRouteId } from './server/warehouse-routing.js';
import { openSnapshotValidationCacheOrWarn } from
  './validation-cache-logging.js';
import { createCatalogServerOptions } from './catalog-server-options.js';
import { failSetupAfterCleanup } from './server/setup-failure.js';

export type WarehouseFileIO = WritableFileIO & CatalogFileIO;

export async function assertWarehouseRootsDoNotOverlap(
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
      if (!right) {
        continue;
      }
      if (await locationsOverlap(
        String(left[1].warehouse),
        String(right[1].warehouse),
      )) {
        throw new TypeError(
          `Warehouse storage roots for "${left[0]}" and "${right[0]}" overlap`,
        );
      }
    }
  }
}

export function guardWarehouseRegistry(
  registry: CatalogRegistry,
  configuredRoots: readonly (string | URL)[],
  allowedWarehouseRoots: readonly (string | URL)[],
  configuredIds: ReadonlySet<string>,
  configuredCatalogNames: ReadonlySet<string>,
): CatalogRegistry {
  return new Proxy(registry, {
    get(target, property): unknown {
      const value: unknown = Reflect.get(target, property, target);
      if (property === 'createWarehouse' && typeof value === 'function') {
        return async (warehouse: Parameters<
          CatalogRegistry['createWarehouse']
        >[0]) => {
          await assertStorageLocationAllowed(
            warehouse.storageLocation,
            allowedWarehouseRoots,
          );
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
          return await target.createWarehouse(warehouse);
        };
      }
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

export async function assertStorageLocationAllowed(
  location: string | URL,
  allowedRoots: readonly (string | URL)[],
): Promise<void> {
  assertNoUrlQueryOrFragment(String(location));
  for (const root of allowedRoots) {
    assertNoUrlQueryOrFragment(String(root));
    if (await isLocationWithin(String(root), String(location))) {
      return;
    }
  }
  throw new IcebergError(
    'ACCESS_DENIED',
    'Warehouse storage location is outside the configured roots',
  );
}

export async function assertStorageDoesNotOverlapConfigured(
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

function createRegistryWarehouseResolver(
  registry: CatalogRegistry,
  assertStorageLocation: (location: string) => Promise<void>,
  loadWarehouse: (
    warehouse: CatalogRegistryWarehouse,
  ) => Promise<Awaited<ReturnType<IcebergWarehouseRuntimeResolution['load']>>>,
): (reference: string) => Promise<
  IcebergWarehouseRuntimeResolution | undefined
> {
  return async (reference) => {
    const warehouse = await resolveRegistryWarehouse(registry, reference);
    if (!warehouse) {
      return;
    }
    return {
      id: warehouse.id,
      load: async () => {
        await assertStorageLocation(warehouse.storageLocation);
        return await loadWarehouse(warehouse);
      },
    };
  };
}

export function createSQLiteWarehouseResolver(options: {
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
  return createRegistryWarehouseResolver(
    options.registry,
    options.assertStorageLocation,
    async (warehouse) => {
      const catalog = await SQLiteCatalog.open(options.database, {
        warehouse: warehouse.storageLocation,
        fileIO: options.fileIO,
        name: warehouse.catalogName,
        ...(options.busyTimeoutMs !== undefined && {
          busyTimeoutMs: options.busyTimeoutMs,
        }),
      });
      let snapshotValidationCache:
        Awaited<ReturnType<typeof openSQLiteSnapshotValidationCache>> |
        undefined;
      try {
        snapshotValidationCache = await openSnapshotValidationCacheOrWarn(
          undefined,
          () => openSQLiteSnapshotValidationCache(
            options.database,
            warehouse.catalogName,
            options.busyTimeoutMs ?? 5_000,
          ),
          options.serverOptions.logger,
          'SQLite',
        );
        return createCatalogServerOptions(options.serverOptions, {
          authorizationManagement: options.authorizationManagement,
          catalog,
          fileIO: options.fileIO,
          snapshotValidationCache,
          routeOptions: { closeCatalog: true },
        });
      } catch (error) {
        return await failSetupAfterCleanup(error, [
          () => snapshotValidationCache?.close?.(),
          () => catalog.close(),
        ], 'SQLite warehouse setup failed');
      }
    },
  );
}

export function createPostgreSQLWarehouseResolver(options: {
  registry: CatalogRegistry;
  pool: PostgreSQLPool;
  lockScope: AsyncLocalStorage<PostgreSQLLockScope>;
  fileIO: WarehouseFileIO;
  serverOptions: SharedMultiWarehouseOptions;
  authorizationManagement: CatalogAuthorizationManagementOptions | false;
  assertStorageLocation: (location: string) => Promise<void>;
}): (reference: string) => Promise<
  IcebergWarehouseRuntimeResolution | undefined
> {
  return createRegistryWarehouseResolver(
    options.registry,
    options.assertStorageLocation,
    async (warehouse) => {
      const catalogPool = scopedPostgreSQLPool(
        options.pool,
        options.lockScope,
      );
      const catalog = await PostgreSQLCatalog.open(catalogPool, {
        warehouse: warehouse.storageLocation,
        fileIO: options.fileIO,
        name: warehouse.catalogName,
      });
      let snapshotValidationCache:
        Awaited<ReturnType<typeof openPostgreSQLSnapshotValidationCache>> |
        undefined;
      try {
        snapshotValidationCache = await openSnapshotValidationCacheOrWarn(
          undefined,
          () => openPostgreSQLSnapshotValidationCache(
            catalogPool,
            warehouse.catalogName,
          ),
          options.serverOptions.logger,
          'PostgreSQL',
        );
        const { catalogLocationLock, catalogLocationLockSet } =
          createPostgreSQLCatalogLocationLocks(
            options.pool,
            options.lockScope,
            warehouse.catalogName,
            options.serverOptions,
          );
        return createCatalogServerOptions(options.serverOptions, {
          authorizationManagement: options.authorizationManagement,
          catalog,
          fileIO: options.fileIO,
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
        });
      } catch (error) {
        return await failSetupAfterCleanup(error, [
          () => snapshotValidationCache?.close?.(),
        ], 'PostgreSQL warehouse setup failed');
      }
    },
  );
}
