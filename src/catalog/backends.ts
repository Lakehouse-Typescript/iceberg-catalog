import { AsyncLocalStorage } from 'node:async_hooks';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/sql';
import { localFileIO } from 'iceberg-typescript/storage';
import type {
  CatalogLocationLock,
  PostgreSQLCatalogServerOptions,
  SQLiteCatalogServerOptions,
} from './types.js';
import {
  openPostgreSQLSnapshotValidationCache,
  openSQLiteSnapshotValidationCache,
} from '../metadata/cache-store.js';
import { createIcebergServer } from './server/create-server.js';
import {
  attachAuthorizationManagementCleanup,
  openPostgreSQLCatalogAuthorizationManagement,
  openSQLiteCatalogAuthorizationManagement,
} from './authorization-management.js';
import {
  postgreSQLLocationLock,
  scopedPostgreSQLPool,
  scopedPurgeBackend,
  sqlCatalogAdapter,
} from './catalog-adapters.js';
import type { PostgreSQLLockScope } from './catalog-adapters.js';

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
  const catalog = await SQLiteCatalog.open(database, {
    warehouse,
    fileIO: storage,
    ...(name && { name }),
    ...(busyTimeoutMs !== undefined && { busyTimeoutMs }),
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
        );
      } catch {
        // Validation caching is optional; full validation remains available.
      }
    }
    authorizationManagement = await openSQLiteCatalogAuthorizationManagement(
      database,
      busyTimeoutMs,
      serverOptions.authorizationManagement,
    );
    const server = createIcebergServer({
      ...serverOptions,
      authorizationManagement: authorizationManagement?.options ?? false,
      scanPlanning: serverOptions.scanPlanning ?? {},
      catalog: scopedPurgeBackend(catalog, storage),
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
        // Validation caching is optional; full validation remains available.
      }
    }
    authorizationManagement =
      await openPostgreSQLCatalogAuthorizationManagement(
        pool,
        serverOptions.authorizationManagement,
      );
    const postgresLock = postgreSQLLocationLock(
      pool,
      lockScope,
      name ?? 'iceberg',
    );
    const suppliedLock = serverOptions.catalogLocationLock;
    const catalogLocationLock: CatalogLocationLock = suppliedLock
      ? async (signal, action, lockKey) =>
        suppliedLock(
          signal,
          () => postgresLock(signal, action, lockKey),
          lockKey,
        )
      : postgresLock;
    const server = createIcebergServer({
      ...serverOptions,
      authorizationManagement: authorizationManagement?.options ?? false,
      scanPlanning: serverOptions.scanPlanning ?? {},
      catalog: scopedPurgeBackend(catalog, storage),
      fileIO: storage,
      ...(snapshotValidationCache && { snapshotValidationCache }),
      catalogLocationLock,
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

