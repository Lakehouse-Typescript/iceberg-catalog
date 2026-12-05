import type { AsyncLocalStorage } from 'node:async_hooks';
import { IcebergError } from 'iceberg-typescript';
import type { WritableFileIO } from 'iceberg-typescript';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/sql';
import type { PostgreSQLPool } from 'iceberg-typescript/sql';
import type {
  CatalogFileIO,
  IcebergServerOptions,
  SnapshotValidationCache,
} from './types.js';
import type {
  CatalogRegistry,
  CatalogRegistryWarehouse,
  CatalogAuthorizationManagementOptions,
} from './management-types.js';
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
import { isLocationWithin, locationsOverlap } from './locations.js';
import { assertNoUrlQueryOrFragment } from '../metadata/path-guard.js';
import { isValidWarehouseRouteId } from './server/warehouse-routing.js';
import { logValidationCacheOpenFailure } from './validation-cache-logging.js';

export type SharedMultiWarehouseOptions = Omit<
  IcebergServerOptions,
  | 'catalog'
  | 'closeCatalog'
  | 'fileIO'
  | 'prefix'
  | 'snapshotValidationCache'
  | 'sqlCatalog'
>;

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
            options.busyTimeoutMs ?? 5_000,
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
        const catalogPool = scopedPostgreSQLPool(
          options.pool,
          options.lockScope,
        );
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
          options.lockScope,
          warehouse.catalogName,
        );
        const postgresLockSet = postgreSQLLocationLockSet(
          options.pool,
          options.lockScope,
          warehouse.catalogName,
        );
        const suppliedLock = options.serverOptions.locking?.catalogLocation ??
          options.serverOptions.catalogLocationLock;
        const suppliedLockSet =
          options.serverOptions.locking?.catalogLocationSet ??
            options.serverOptions.catalogLocationLockSet;
        const catalogLocationLock = wrapPostgreSQLLocationLock(
          postgresLock,
          suppliedLock,
        );
        const catalogLocationLockSet = wrapPostgreSQLLocationLockSet(
          postgresLockSet,
          suppliedLock,
          suppliedLockSet,
        );
        return {
          ...options.serverOptions,
          authorizationManagement: options.authorizationManagement,
          scanPlanning: options.serverOptions.scanPlanning ?? {},
          catalog: scopedPurgeBackend(catalog, options.fileIO),
          delegatedRestCatalog: catalog,
          fileIO: options.fileIO,
          ...(snapshotValidationCache && { snapshotValidationCache }),
          locking: {
            ...options.serverOptions.locking,
            catalogLocation: catalogLocationLock,
            catalogLocationSet: catalogLocationLockSet,
          },
          catalogLocationLock,
          catalogLocationLockSet,
          sqlCatalog: sqlCatalogAdapter(catalog, options.fileIO),
          closeCatalog: false,
        };
      },
    };
  };
}
