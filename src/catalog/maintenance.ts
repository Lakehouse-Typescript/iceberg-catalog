import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/sql';
import { IcebergError } from 'iceberg-typescript';
import type { PostgreSQLPool } from 'iceberg-typescript/sql';
import * as maintenance from 'iceberg-typescript/maintenance';
import { localFileIO } from 'iceberg-typescript/storage';
import type { WritableFileIO } from 'iceberg-typescript/storage';

interface CatalogMaintenanceTask {
  id: string;
  catalogName: string;
  type: string;
  status: 'queued' | 'running' | 'succeeded' | 'failed' | 'cancelled';
  payload: unknown;
  result?: unknown;
  error?: string;
  attempts: number;
  maxAttempts: number;
  availableAt: number;
  createdAt: number;
  updatedAt: number;
  workerId?: string;
  leaseExpiresAt?: number;
}

export interface CatalogMaintenanceWorkerOptions {
  workerId?: string;
  leaseMs?: number;
  pollIntervalMs?: number;
  idleTimeoutMs?: number;
  signal?: AbortSignal;
  taskTypes?: readonly string[];
  onTaskError?: (
    task: CatalogMaintenanceTask,
    error: unknown,
  ) => void | Promise<void>;
  scheduleCheckIntervalMs?: number;
  fullReconcileIntervalMs?: number;
}

async function runMaintenanceWorker(
  catalog: object,
  options: CatalogMaintenanceWorkerOptions | undefined,
): Promise<void> {
  const runWorker: unknown = Reflect.get(
    maintenance,
    'runCatalogMaintenanceWorker',
  );
  if (typeof runWorker !== 'function') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Catalog maintenance workers require a newer ' +
        'iceberg-typescript dependency',
    );
  }
  await Reflect.apply(runWorker, undefined, [catalog, options]);
}

export interface SQLiteCatalogMaintenanceWorkerOptions {
  database?: string | URL;
  warehouse: string | URL;
  fileIO?: WritableFileIO;
  name?: string;
  busyTimeoutMs?: number;
  strictNamespaces?: boolean;
  worker?: CatalogMaintenanceWorkerOptions;
}

export interface PostgreSQLCatalogMaintenanceWorkerOptions {
  pool: PostgreSQLPool;
  warehouse: string | URL;
  fileIO?: WritableFileIO;
  name?: string;
  strictNamespaces?: boolean;
  initialize?: boolean;
  worker?: CatalogMaintenanceWorkerOptions;
}

export async function runSQLiteCatalogMaintenanceWorker(
  options: SQLiteCatalogMaintenanceWorkerOptions,
): Promise<void> {
  const {
    database = './catalog.sqlite',
    warehouse,
    fileIO = localFileIO,
    name,
    busyTimeoutMs,
    strictNamespaces,
    worker,
  } = options;
  const catalog = await SQLiteCatalog.open(database, {
    warehouse,
    fileIO,
    ...(name !== undefined && { name }),
    ...(busyTimeoutMs !== undefined && { busyTimeoutMs }),
    ...(strictNamespaces !== undefined && { strictNamespaces }),
  });
  try {
    await runMaintenanceWorker(catalog, worker);
  } finally {
    catalog.close();
  }
}

export async function runPostgreSQLCatalogMaintenanceWorker(
  options: PostgreSQLCatalogMaintenanceWorkerOptions,
): Promise<void> {
  const {
    pool,
    warehouse,
    fileIO = localFileIO,
    name,
    strictNamespaces,
    initialize,
    worker,
  } = options;
  const catalog = await PostgreSQLCatalog.open(pool, {
    warehouse,
    fileIO,
    ...(name !== undefined && { name }),
    ...(strictNamespaces !== undefined && { strictNamespaces }),
    ...(initialize !== undefined && { initialize }),
  });
  await runMaintenanceWorker(catalog, worker);
}
