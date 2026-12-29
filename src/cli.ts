#!/usr/bin/env node
import { createRequire } from 'node:module';
import { IcebergError } from 'iceberg-typescript';
import { isRecord } from './shared/value-utils.js';
import {
  authenticator,
  readPostgreSQLPoolSettings,
  readSQLiteBusyTimeoutMs,
  readSettings,
  readWarehouseSettings,
} from './catalog/cli-settings.js';
import {
  createPostgreSQLCatalogServer,
  createSQLiteCatalogServer,
} from './catalog/backends.js';
import {
  createPostgreSQLMultiWarehouseServer,
  createSQLiteMultiWarehouseServer,
} from './catalog/multi-backends.js';
import {
  runPostgreSQLCatalogMaintenanceWorker,
  runSQLiteCatalogMaintenanceWorker,
} from './catalog/maintenance.js';
import type {
  CatalogRestIdempotencyStore,
  IcebergCatalogServer,
} from './catalog/types.js';
import {
  openSQLiteCatalogIdempotencyStore,
} from './catalog/idempotency-store.js';
import {
  openPostgreSQLCatalogIdempotencyStore,
} from './catalog/idempotency-postgres-store.js';
import {
  closeResources,
  createCliFileIORuntime,
  createCliMetricsRuntime,
  createPostgreSQLPool,
  isPostgreSQLDatabase,
  loadCliExtension,
} from './catalog/cli-runtime.js';
import type {
  CliWarehouse,
  CliFileIORuntime,
  IcebergCatalogCliExtension,
} from './catalog/cli-runtime.js';
import {
  createCliStorageCredentialVendor,
} from './catalog/cli-credential-vending.js';
import type { IcebergServerOptions } from './catalog/server-types.js';
import type {
  CliSettings,
} from './catalog/cli-settings.js';

type SharedCliServerOptions = Omit<
  IcebergServerOptions,
  'catalog' | 'closeCatalog' | 'fileIO' | 'prefix' | 'sqlCatalog'
>;

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === '--version') {
    const manifest: unknown = createRequire(import.meta.url)('../package.json');
    if (!isRecord(manifest) || typeof manifest.version !== 'string') {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid package version');
    }
    console.log(manifest.version);
    return;
  }
  const command = args[0] === 'serve' || args[0] === 'worker'
    ? args.shift()
    : undefined;
  if (args.length === 1 && (args[0] === '--help' || args[0] === '-h')) {
    if (command === 'worker') {
      process.stdout.write(
        'Usage: iceberg-catalog worker\n\n' +
          'Run the catalog maintenance worker.\n',
      );
      return;
    }
    process.stdout.write(
      'Usage: iceberg-catalog [serve [--port <port>] | worker]\n' +
        'The serve port defaults to ICEBERG_PORT or 8181.\n\n' +
        'Options:\n  -h, --help  Show this help\n' +
        '  --version   Print the version\n\n' +
        'Example:\n  iceberg-catalog serve --port 8182\n',
    );
    return;
  }
  if (command === 'worker') {
    if (args.length) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Usage: iceberg-catalog [serve | worker]',
      );
    }
    await runMaintenanceWorker();
    return;
  }
  let port: string | undefined;
  if (args.length === 2 && args[0] === '--port') {
    port = args[1];
  } else if (args.length === 1 && args[0]?.startsWith('--port=')) {
    port = args[0].slice('--port='.length);
  } else if (args.length !== 0) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      args[0]?.startsWith('-')
        ? `Unknown option ${args[0]}. Run iceberg-catalog --help for usage.`
        : 'Usage: iceberg-catalog [serve | worker]',
    );
  }
  if (port !== undefined && (!/^\d+$/u.test(port) || Number(port) > 65535)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', '--port must be an integer from 0 to 65535',
    );
  }
  await serveCatalog(port === undefined
    ? process.env
    : { ...process.env, ICEBERG_PORT: port });
}

async function serveCatalog(environment: NodeJS.ProcessEnv): Promise<void> {
  const settings = readSettings(environment);
  const warehouses: CliWarehouse[] = settings.warehouses
    ? Object.entries(settings.warehouses).map(([id, location]) => ({
      id,
      location,
    }))
    : [{ id: settings.prefix ?? 'iceberg', location: settings.warehouse }];
  const closers: Array<() => void | Promise<void>> = [];
  let server: IcebergCatalogServer | undefined;
  const cleanup = () => closeResources([...closers].reverse());
  try {
    const extension = await loadCliExtension(
      environment.ICEBERG_CONFIG_MODULE,
      { environment, database: settings.database, warehouses },
    );
    assertCliAuthorizationPolicy(settings, extension);
    const fileIO = createCliFileIORuntime(environment, extension);
    closers.push(fileIO.close);
    const authenticate = await authenticator(settings, extension);
    const credentialVendor = createCliStorageCredentialVendor(
      environment,
      warehouses,
      extension,
    );
    if (credentialVendor) {
      closers.push(credentialVendor.close);
    }
    const metrics = createCliMetricsRuntime(environment, extension);
    closers.push(metrics.close);
    const database = isPostgreSQLDatabase(settings.database)
      ? createPostgreSQLPool(settings.database, {
          max: settings.postgresPoolMax,
          idleTimeoutMillis: settings.postgresPoolIdleTimeoutMs,
          connectionTimeoutMillis:
            settings.postgresPoolConnectionTimeoutMs,
        })
      : undefined;
    if (database) {
      closers.push(database.close);
    }
    const idempotencyRuntime = database
      ? await openPostgreSQLCatalogIdempotencyStore(database.pool)
      : await openSQLiteCatalogIdempotencyStore(
          settings.database,
          settings.sqliteBusyTimeoutMs,
        );
    closers.push(idempotencyRuntime.close);
    const sharedServerOptions = createSharedServerOptions(
      settings,
      extension,
      authenticate,
      credentialVendor?.vendor,
      idempotencyRuntime.store,
    );
    server = await createConfiguredServer(
      settings,
      warehouses,
      sharedServerOptions,
      fileIO,
      database,
    );
    closers.push(() => server?.close());
    const address = await server.listen(settings.port, settings.host);
    process.stdout.write(
      `Iceberg catalog listening on ${address.address}:${address.port}\n`,
    );
    if (metrics.endpoint) {
      process.stdout.write(`Prometheus metrics at ${metrics.endpoint}\n`);
    }
    installShutdownHandlers(cleanup);
  } catch (startupError) {
    try {
      await cleanup();
    } catch (cleanupError) {
      throw new AggregateError(
        [startupError, cleanupError],
        'Catalog startup and cleanup failed',
      );
    }
    throw startupError;
  }
}

function createSharedServerOptions(
  settings: CliSettings,
  extension: IcebergCatalogCliExtension,
  authenticate: Awaited<ReturnType<typeof authenticator>>,
  loadStorageCredentials:
    | ReturnType<typeof createCliStorageCredentialVendor>['vendor']
    | undefined,
  idempotencyStore: CatalogRestIdempotencyStore,
): SharedCliServerOptions {
  return {
    authenticate,
    ...(extension.authorize && { authorize: extension.authorize }),
    ...(extension.authorizationManagement && {
      authorizationManagement: extension.authorizationManagement,
    }),
    ...(extension.logger && { logger: extension.logger }),
    ...(loadStorageCredentials && {
      loadStorageCredentials,
    }),
    ...(extension.signStorageRequest && {
      signStorageRequest: extension.signStorageRequest,
    }),
    ...(extension.reportMetrics && { reportMetrics: extension.reportMetrics }),
    idempotency: { store: idempotencyStore },
    shutdownTimeoutMs: settings.shutdownTimeoutMs,
    ...(settings.allowedHosts !== undefined && {
      allowedHosts: settings.allowedHosts,
    }),
    limits: {
      http: {
        requestTimeoutMs: settings.requestTimeoutMs,
        ...(settings.maxRequestBytes !== undefined && {
          maxRequestBodyBytes: settings.maxRequestBytes,
        }),
      },
      rest: {
        defaultPageSize: settings.restDefaultPageSize,
        maxPageSize: settings.restMaxPageSize,
      },
      metadata: {
        maxValidatedSnapshots: settings.maxValidatedSnapshots,
      },
      sql: {
        timeoutMs: settings.sqlTimeoutMs,
        maxConcurrentRequests: settings.sqlMaxConcurrentRequests,
        maxQueuedRequests: settings.sqlMaxQueuedRequests,
        ...(settings.sqlMaxRequestBytes !== undefined && {
          maxRequestBodyBytes: settings.sqlMaxRequestBytes,
        }),
        ...(settings.sqlMaxLength !== undefined && {
          query: { maxSqlLength: settings.sqlMaxLength },
        }),
      },
    },
    sql: {
      enabled: settings.sqlEnabled,
      writeEnabled: settings.sqlWrites,
    },
  };
}

function assertCliAuthorizationPolicy(
  settings: CliSettings,
  extension: IcebergCatalogCliExtension,
): void {
  if (
    !extension.authorize &&
    (settings.oidcIssuer !== undefined || extension.authenticate !== undefined)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'External authentication requires an authorize callback in ' +
        'ICEBERG_CONFIG_MODULE',
    );
  }
}

async function createConfiguredServer(
  settings: CliSettings,
  warehouses: readonly CliWarehouse[],
  sharedOptions: SharedCliServerOptions,
  fileIO: CliFileIORuntime,
  database: ReturnType<typeof createPostgreSQLPool> | undefined,
): Promise<IcebergCatalogServer> {
  if (settings.warehouses) {
    return await createMultiWarehouseServer(
      settings,
      warehouses,
      sharedOptions,
      fileIO,
      database,
    );
  }
  return await createSingleWarehouseServer(
    settings,
    warehouses,
    sharedOptions,
    fileIO,
    database,
  );
}

async function createMultiWarehouseServer(
  settings: CliSettings,
  warehouses: readonly CliWarehouse[],
  sharedOptions: SharedCliServerOptions,
  fileIO: CliFileIORuntime,
  database: ReturnType<typeof createPostgreSQLPool> | undefined,
): Promise<IcebergCatalogServer> {
  const routes: Record<string, {
    warehouse: string;
    allowCrossNamespaceRegistration: boolean;
    fileIO: Awaited<ReturnType<CliFileIORuntime['forWarehouse']>>;
  }> = {};
  for (const warehouse of warehouses) {
    routes[warehouse.id] = {
      warehouse: warehouse.location,
      allowCrossNamespaceRegistration:
        settings.crossNamespaceRegistrationWarehouses.has(warehouse.id),
      fileIO: await fileIO.forWarehouse(warehouse),
    };
  }
  const defaultWarehouse = settings.defaultWarehouse
    ? { defaultWarehouse: settings.defaultWarehouse }
    : {};
  if (database) {
    return await createPostgreSQLMultiWarehouseServer({
      ...sharedOptions,
      pool: database.pool,
      warehouses: routes,
      ...defaultWarehouse,
    });
  }
  return await createSQLiteMultiWarehouseServer({
    ...sharedOptions,
    database: settings.database,
    busyTimeoutMs: settings.sqliteBusyTimeoutMs,
    warehouses: routes,
    ...defaultWarehouse,
  });
}

async function createSingleWarehouseServer(
  settings: CliSettings,
  warehouses: readonly CliWarehouse[],
  sharedOptions: SharedCliServerOptions,
  fileIO: CliFileIORuntime,
  database: ReturnType<typeof createPostgreSQLPool> | undefined,
): Promise<IcebergCatalogServer> {
  const warehouse = warehouses[0];
  if (!warehouse) {
    throw new IcebergError('INVALID_ARGUMENT', 'No warehouse is configured');
  }
  const warehouseFileIO = await fileIO.forWarehouse(warehouse);
  const prefix = settings.prefix ? { prefix: settings.prefix } : {};
  if (database) {
    return await createPostgreSQLCatalogServer({
      ...sharedOptions,
      pool: database.pool,
      warehouse: settings.warehouse,
      allowCrossNamespaceRegistration:
        settings.allowCrossNamespaceRegistration,
      fileIO: warehouseFileIO,
      ...prefix,
    });
  }
  return await createSQLiteCatalogServer({
    ...sharedOptions,
    database: settings.database,
    busyTimeoutMs: settings.sqliteBusyTimeoutMs,
    warehouse: settings.warehouse,
    allowCrossNamespaceRegistration: settings.allowCrossNamespaceRegistration,
    fileIO: warehouseFileIO,
    ...prefix,
  });
}

function installShutdownHandlers(cleanup: () => Promise<void>): void {
  const close = async () => {
    process.off('SIGINT', close);
    process.off('SIGTERM', close);
    try {
      await cleanup();
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Unknown error';
      process.stderr.write(`Failed to close catalog resources: ${message}\n`);
      process.exitCode = 1;
    }
  };
  process.once('SIGINT', close);
  process.once('SIGTERM', close);
}

async function runMaintenanceWorker(): Promise<void> {
  const environment = process.env;
  const database = environment.ICEBERG_DATABASE ?? './catalog.sqlite';
  const sqliteBusyTimeoutMs = readSQLiteBusyTimeoutMs(environment);
  const postgresPoolSettings = readPostgreSQLPoolSettings(environment);
  const warehouseSettings = readWarehouseSettings(environment, undefined);
  const selectedWarehouse = environment.ICEBERG_MAINTENANCE_WAREHOUSE;
  let warehouse = warehouseSettings.warehouse;
  let name = 'iceberg';
  if (warehouseSettings.warehouses) {
    if (!selectedWarehouse) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Set ICEBERG_MAINTENANCE_WAREHOUSE to a name in ICEBERG_WAREHOUSES',
      );
    }
    const selectedPath = warehouseSettings.warehouses[selectedWarehouse];
    if (!selectedPath) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'ICEBERG_MAINTENANCE_WAREHOUSE must name an entry in ' +
          'ICEBERG_WAREHOUSES',
      );
    }
    warehouse = selectedPath;
    name = selectedWarehouse;
  } else if (selectedWarehouse !== undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_MAINTENANCE_WAREHOUSE requires ICEBERG_WAREHOUSES',
    );
  }
  if (!database.trim() || !warehouse.trim()) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_DATABASE and ICEBERG_WAREHOUSE must be non-empty',
    );
  }
  const allWarehouses: CliWarehouse[] = warehouseSettings.warehouses
    ? Object.entries(warehouseSettings.warehouses).map(([id, location]) => ({
      id,
      location,
    }))
    : [{ id: name, location: warehouse }];
  const controller = new AbortController();
  const stop = () => controller.abort();
  const closers: Array<() => void | Promise<void>> = [];
  let handlersInstalled = false;
  let workerStarted = false;
  try {
    const extension = await loadCliExtension(
      environment.ICEBERG_CONFIG_MODULE,
      { environment, database, warehouses: allWarehouses },
    );
    const fileIO = createCliFileIORuntime(environment, extension);
    closers.push(fileIO.close);
    const selected = { id: name, location: warehouse };
    const warehouseFileIO = await fileIO.forWarehouse(selected);
    const databasePool = isPostgreSQLDatabase(database)
      ? createPostgreSQLPool(database, postgresPoolSettings)
      : undefined;
    if (databasePool) {
      closers.push(databasePool.close);
    }
    process.once('SIGINT', stop);
    process.once('SIGTERM', stop);
    handlersInstalled = true;
    process.stdout.write(
      `Iceberg catalog maintenance worker using ${
        isPostgreSQLDatabase(database) ? 'PostgreSQL' : 'SQLite'
      }\n`,
    );
    workerStarted = true;
    if (databasePool) {
      await runPostgreSQLCatalogMaintenanceWorker({
        pool: databasePool.pool,
        warehouse,
        fileIO: warehouseFileIO,
        name,
        worker: { signal: controller.signal },
      });
    } else {
      await runSQLiteCatalogMaintenanceWorker({
        database,
        warehouse,
        fileIO: warehouseFileIO,
        name,
        busyTimeoutMs: sqliteBusyTimeoutMs,
        worker: { signal: controller.signal },
      });
    }
  } finally {
    if (handlersInstalled) {
      process.off('SIGINT', stop);
      process.off('SIGTERM', stop);
    }
    await closeResources([...closers].reverse());
    if (workerStarted) {
      process.stdout.write('Iceberg catalog maintenance worker stopped\n');
    }
  }
}

try {
  await main();
} catch (error) {
  const message = error instanceof Error ? error.message : 'Unknown error';
  process.stderr.write(`${message}\n`);
  process.exitCode = 1;
}
