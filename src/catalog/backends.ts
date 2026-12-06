import { AsyncLocalStorage } from 'node:async_hooks';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/sql';
import { localFileIO } from 'iceberg-typescript/storage';
import type {
  PostgreSQLCatalogServerOptions,
  SQLiteCatalogServerOptions,
} from './types.js';
import {
  openPostgreSQLSnapshotValidationCache,
  openSQLiteSnapshotValidationCache,
} from '../metadata/cache-store.js';
import { openSnapshotValidationCacheOrWarn } from
  './validation-cache-logging.js';
import { createIcebergServer } from './server/create-server.js';
import {
  attachAuthorizationManagementCleanup,
  openPostgreSQLCatalogAuthorizationManagement,
  openSQLiteCatalogAuthorizationManagement,
} from './authorization-management.js';
import {
  createPostgreSQLCatalogLocationLocks,
  scopedPostgreSQLPool,
} from './postgres-location-lock.js';
import type { PostgreSQLLockScope } from './postgres-location-lock.js';
import { createCatalogServerOptions } from './catalog-server-options.js';

export async function createSQLiteCatalogServer(
  options: SQLiteCatalogServerOptions,
): Promise<ReturnType<typeof createIcebergServer>> {
  const {
    database = './catalog.sqlite',
    warehouse,
    fileIO,
    name,
    busyTimeoutMs,
    strictNamespaces,
    ...serverOptions
  } = options;
  const storage = fileIO ?? localFileIO;
  const effectiveBusyTimeoutMs = busyTimeoutMs ?? 5_000;
  const catalog = await SQLiteCatalog.open(database, {
    warehouse,
    fileIO: storage,
    ...(name && { name }),
    busyTimeoutMs: effectiveBusyTimeoutMs,
    ...(strictNamespaces !== undefined && { strictNamespaces }),
  });
  let snapshotValidationCache = serverOptions.snapshotValidationCache;
  let authorizationManagement:
    Awaited<ReturnType<typeof openSQLiteCatalogAuthorizationManagement>> =
      undefined;
  try {
    snapshotValidationCache = await openSnapshotValidationCacheOrWarn(
      snapshotValidationCache,
      () => openSQLiteSnapshotValidationCache(
        database,
        name ?? 'iceberg',
        effectiveBusyTimeoutMs,
      ),
      serverOptions.logger,
      'SQLite',
    );
    authorizationManagement = await openSQLiteCatalogAuthorizationManagement(
      database,
      effectiveBusyTimeoutMs,
      serverOptions.authorizationManagement,
    );
    const server = createIcebergServer(createCatalogServerOptions(
      serverOptions,
      {
        authorizationManagement: authorizationManagement?.options ?? false,
        catalog,
        fileIO: storage,
        snapshotValidationCache,
        routeOptions: { closeCatalog: true },
      },
    ));
    return attachAuthorizationManagementCleanup(
      server,
      authorizationManagement?.close,
    );
  } catch (error) {
    const cleanupErrors: unknown[] = [];
    for (const cleanup of [
      () => authorizationManagement?.close(),
      () => snapshotValidationCache?.close?.(),
      () => catalog.close(),
    ]) {
      try {
        await cleanup();
      } catch (cleanupError) {
        cleanupErrors.push(cleanupError);
      }
    }
    if (cleanupErrors.length > 0) {
      throw new AggregateError(
        [error, ...cleanupErrors],
        'SQLite catalog server setup failed',
      );
    }
    throw error;
  }
}

export async function createPostgreSQLCatalogServer(
  options: PostgreSQLCatalogServerOptions,
): Promise<ReturnType<typeof createIcebergServer>> {
  const {
    pool,
    warehouse,
    fileIO,
    name,
    strictNamespaces,
    initialize,
    ...serverOptions
  } = options;
  const storage = fileIO ?? localFileIO;
  const lockScope = new AsyncLocalStorage<PostgreSQLLockScope>();
  const catalogPool = scopedPostgreSQLPool(pool, lockScope);
  const catalog = await PostgreSQLCatalog.open(catalogPool, {
    warehouse,
    fileIO: storage,
    ...(name && { name }),
    ...(strictNamespaces !== undefined && { strictNamespaces }),
    ...(initialize !== undefined && { initialize }),
  });
  let snapshotValidationCache = serverOptions.snapshotValidationCache;
  let authorizationManagement:
    Awaited<ReturnType<typeof openPostgreSQLCatalogAuthorizationManagement>> =
      undefined;
  try {
    snapshotValidationCache = await openSnapshotValidationCacheOrWarn(
      snapshotValidationCache,
      () => openPostgreSQLSnapshotValidationCache(
        catalogPool,
        name ?? 'iceberg',
      ),
      serverOptions.logger,
      'PostgreSQL',
    );
    authorizationManagement =
      await openPostgreSQLCatalogAuthorizationManagement(
        catalogPool,
        serverOptions.authorizationManagement,
      );
    const { catalogLocationLock, catalogLocationLockSet } =
      createPostgreSQLCatalogLocationLocks(
        pool,
        lockScope,
        name ?? 'iceberg',
        serverOptions,
      );
    const server = createIcebergServer(createCatalogServerOptions(
      serverOptions,
      {
        authorizationManagement: authorizationManagement?.options ?? false,
        catalog,
        fileIO: storage,
        snapshotValidationCache,
        routeOptions: {
          locking: {
            ...serverOptions.locking,
            catalogLocation: catalogLocationLock,
            catalogLocationSet: catalogLocationLockSet,
          },
          catalogLocationLock,
          catalogLocationLockSet,
        },
      },
    ));
    return attachAuthorizationManagementCleanup(
      server,
      authorizationManagement?.close,
    );
  } catch (error) {
    const cleanupErrors: unknown[] = [];
    for (const cleanup of [
      () => authorizationManagement?.close(),
      () => snapshotValidationCache?.close?.(),
    ]) {
      try {
        await cleanup();
      } catch (cleanupError) {
        cleanupErrors.push(cleanupError);
      }
    }
    if (cleanupErrors.length > 0) {
      throw new AggregateError(
        [error, ...cleanupErrors],
        'PostgreSQL catalog server setup failed',
      );
    }
    throw error;
  }
}
