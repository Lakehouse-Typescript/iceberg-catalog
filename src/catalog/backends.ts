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
import { logValidationCacheOpenFailure } from './validation-cache-logging.js';
import { createIcebergServer } from './server/create-server.js';
import {
  attachAuthorizationManagementCleanup,
  openPostgreSQLCatalogAuthorizationManagement,
  openSQLiteCatalogAuthorizationManagement,
} from './authorization-management.js';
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
    if (!snapshotValidationCache) {
      try {
        snapshotValidationCache = await openSQLiteSnapshotValidationCache(
          database,
          name ?? 'iceberg',
          effectiveBusyTimeoutMs,
        );
      } catch {
        logValidationCacheOpenFailure(serverOptions.logger, 'SQLite');
      }
    }
    authorizationManagement = await openSQLiteCatalogAuthorizationManagement(
      database,
      effectiveBusyTimeoutMs,
      serverOptions.authorizationManagement,
    );
    const server = createIcebergServer({
      ...serverOptions,
      authorizationManagement: authorizationManagement?.options ?? false,
      scanPlanning: serverOptions.scanPlanning ?? {},
      catalog: scopedPurgeBackend(catalog, storage),
      delegatedRestCatalog: catalog,
      fileIO: storage,
      ...(snapshotValidationCache && { snapshotValidationCache }),
      sqlCatalog: sqlCatalogAdapter(catalog, storage),
      closeCatalog: true,
    });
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
    if (!snapshotValidationCache) {
      try {
        snapshotValidationCache = await openPostgreSQLSnapshotValidationCache(
          catalogPool,
          name ?? 'iceberg',
        );
      } catch {
        logValidationCacheOpenFailure(serverOptions.logger, 'PostgreSQL');
      }
    }
    authorizationManagement =
      await openPostgreSQLCatalogAuthorizationManagement(
        catalogPool,
        serverOptions.authorizationManagement,
      );
    const postgresLock = postgreSQLLocationLock(
      pool,
      lockScope,
      name ?? 'iceberg',
    );
    const postgresLockSet = postgreSQLLocationLockSet(
      pool,
      lockScope,
      name ?? 'iceberg',
    );
    const suppliedLock = serverOptions.locking?.catalogLocation ??
      serverOptions.catalogLocationLock;
    const suppliedLockSet = serverOptions.locking?.catalogLocationSet ??
      serverOptions.catalogLocationLockSet;
    const catalogLocationLock = wrapPostgreSQLLocationLock(
      postgresLock,
      suppliedLock,
    );
    const catalogLocationLockSet = wrapPostgreSQLLocationLockSet(
      postgresLockSet,
      suppliedLock,
      suppliedLockSet,
    );
    const server = createIcebergServer({
      ...serverOptions,
      authorizationManagement: authorizationManagement?.options ?? false,
      scanPlanning: serverOptions.scanPlanning ?? {},
      catalog: scopedPurgeBackend(catalog, storage),
      delegatedRestCatalog: catalog,
      fileIO: storage,
      ...(snapshotValidationCache && { snapshotValidationCache }),
      locking: {
        ...serverOptions.locking,
        catalogLocation: catalogLocationLock,
        catalogLocationSet: catalogLocationLockSet,
      },
      catalogLocationLock,
      catalogLocationLockSet,
      sqlCatalog: sqlCatalogAdapter(catalog, storage),
    });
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
