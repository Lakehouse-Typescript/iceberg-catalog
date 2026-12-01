#!/usr/bin/env node
import { IcebergError } from 'iceberg-typescript';
import { bearerToken } from './catalog/auth.js';
import { createSQLiteCatalogServer } from './catalog/backends.js';
import {
  createSQLiteMultiWarehouseServer,
} from './catalog/multi-backends.js';
import { isValidWarehouseRouteId } from './catalog/server/warehouse-routing.js';
import { isRecord } from './shared/value-utils.js';
import {
  runSQLiteCatalogMaintenanceWorker,
} from './catalog/maintenance.js';

interface CliSettings {
  token: string;
  prefix: string | undefined;
  host: string;
  database: string;
  warehouse: string;
  warehouses: Readonly<Record<string, string>> | undefined;
  defaultWarehouse: string | undefined;
  port: number;
  maxRequestBytes: number | undefined;
  sqlMaxRequestBytes: number | undefined;
  requestTimeoutMs: number;
  shutdownTimeoutMs: number;
  maxValidatedSnapshots: number;
  sqlTimeoutMs: number;
  sqlMaxConcurrentRequests: number;
  sqlMaxQueuedRequests: number;
  sqlEnabled: boolean;
  sqlWrites: boolean;
  allowedHosts: string[] | undefined;
}

function integerSetting(
  environment: NodeJS.ProcessEnv,
  name: string,
  fallback: number | undefined,
  minimum: number,
  maximum: number,
): number | undefined {
  const rawSetting = environment[name];
  if (rawSetting === undefined) {
    return fallback;
  }
  const parsedInteger = Number(rawSetting);
  if (!/^\d+$/u.test(rawSetting) || !Number.isSafeInteger(parsedInteger) ||
    parsedInteger < minimum || parsedInteger > maximum) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${name} must be an integer from ${minimum} to ${maximum}`,
    );
  }
  return parsedInteger;
}

function warehouseMapSetting(
  rawSetting: string | undefined,
): Readonly<Record<string, string>> | undefined {
  if (rawSetting === undefined) {
    return;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawSetting);
  } catch (cause) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_WAREHOUSES must be a JSON object of warehouse paths',
      { cause },
    );
  }
  if (!isRecord(parsed) || Object.keys(parsed).length === 0) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_WAREHOUSES must contain at least one warehouse path',
    );
  }
  const warehouses: Record<string, string> = {};
  for (const [id, location] of Object.entries(parsed)) {
    if (!isValidWarehouseRouteId(id) || typeof location !== 'string' ||
      !location.trim()) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'ICEBERG_WAREHOUSES must map valid names to non-empty paths',
      );
    }
    warehouses[id] = location;
  }
  return warehouses;
}

interface WarehouseSettings {
  warehouse: string;
  warehouses: Readonly<Record<string, string>> | undefined;
  defaultWarehouse: string | undefined;
}

function readWarehouseSettings(
  environment: NodeJS.ProcessEnv,
  prefix: string | undefined,
): WarehouseSettings {
  const warehouse = environment.ICEBERG_WAREHOUSE ?? './warehouse';
  const warehouses = warehouseMapSetting(environment.ICEBERG_WAREHOUSES);
  const defaultWarehouse = environment.ICEBERG_DEFAULT_WAREHOUSE;
  if (warehouses && environment.ICEBERG_WAREHOUSE !== undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Set either ICEBERG_WAREHOUSES or ICEBERG_WAREHOUSE, not both',
    );
  }
  if (warehouses && prefix !== undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_CATALOG_PREFIX is set by ICEBERG_WAREHOUSES',
    );
  }
  if (
    defaultWarehouse !== undefined &&
    (!warehouses || !Object.hasOwn(warehouses, defaultWarehouse))
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_DEFAULT_WAREHOUSE must name an entry in ICEBERG_WAREHOUSES',
    );
  }
  return { warehouse, warehouses, defaultWarehouse };
}

function readSettings(environment: NodeJS.ProcessEnv): CliSettings {
  const token = environment.ICEBERG_BEARER_TOKEN;
  const prefix = environment.ICEBERG_CATALOG_PREFIX;
  const host = (environment.ICEBERG_HOST ?? '127.0.0.1').trim();
  const database = environment.ICEBERG_DATABASE ?? './catalog.sqlite';
  const warehouseSettings = readWarehouseSettings(environment, prefix);
  const { warehouse, warehouses, defaultWarehouse } = warehouseSettings;
  if (!host) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_HOST must be a non-empty host name',
    );
  }
  if (!database.trim() || (!warehouses && !warehouse.trim())) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_DATABASE and the configured warehouse path must be non-empty',
    );
  }
  if (!token) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_BEARER_TOKEN must be set before starting the catalog',
    );
  }
  if (prefix !== undefined && (!prefix || /[/?#]/u.test(prefix))) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_CATALOG_PREFIX must be a single URL path segment',
    );
  }
  for (const key of ['ICEBERG_SQL_ENABLED', 'ICEBERG_SQL_WRITES']) {
    const flagValue = environment[key];
    if (flagValue !== undefined && flagValue !== 'true' &&
      flagValue !== 'false') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `${key} must be true or false`,
      );
    }
  }
  return {
    token,
    prefix,
    host,
    database,
    warehouse,
    warehouses,
    defaultWarehouse,
    port: integerSetting(environment, 'ICEBERG_PORT', 8181, 0, 65535) ?? 8181,
    maxRequestBytes: integerSetting(
      environment,
      'ICEBERG_MAX_REQUEST_BYTES',
      undefined,
      1,
      1_073_741_824,
    ),
    sqlMaxRequestBytes: integerSetting(
      environment,
      'ICEBERG_SQL_MAX_REQUEST_BYTES',
      undefined,
      1,
      1_073_741_824,
    ),
    requestTimeoutMs: integerSetting(
      environment,
      'ICEBERG_REQUEST_TIMEOUT_MS',
      120_000,
      1,
      2_147_483_647,
    ) ?? 120_000,
    shutdownTimeoutMs: integerSetting(
      environment,
      'ICEBERG_SHUTDOWN_TIMEOUT_MS',
      30_000,
      1,
      2_147_483_647,
    ) ?? 30_000,
    maxValidatedSnapshots: integerSetting(
      environment,
      'ICEBERG_MAX_VALIDATED_SNAPSHOTS',
      100_000,
      1,
      Number.MAX_SAFE_INTEGER,
    ) ?? 100_000,
    sqlTimeoutMs: integerSetting(
      environment,
      'ICEBERG_SQL_TIMEOUT_MS',
      30_000,
      1,
      2_147_483_647,
    ) ?? 30_000,
    sqlMaxConcurrentRequests: integerSetting(
      environment,
      'ICEBERG_SQL_MAX_CONCURRENT_REQUESTS',
      8,
      1,
      1024,
    ) ?? 8,
    sqlMaxQueuedRequests: integerSetting(
      environment,
      'ICEBERG_SQL_MAX_QUEUED_REQUESTS',
      32,
      0,
      4096,
    ) ?? 32,
    sqlEnabled: environment.ICEBERG_SQL_ENABLED !== 'false',
    sqlWrites: environment.ICEBERG_SQL_WRITES === 'true',
    allowedHosts: environment.ICEBERG_ALLOWED_HOSTS?.split(',')
      .map((host) => host.trim())
      .filter(Boolean),
  };
}

async function main(): Promise<void> {
  const command = process.argv[2];
  if (command === 'worker') {
    await runMaintenanceWorker();
    return;
  }
  if (command !== undefined && command !== 'serve') {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Usage: iceberg-catalog [serve | worker]',
    );
  }
  const settings = readSettings(process.env);
  const sharedServerOptions = {
    authenticate: bearerToken(settings.token),
    requestTimeoutMs: settings.requestTimeoutMs,
    shutdownTimeoutMs: settings.shutdownTimeoutMs,
    maxValidatedSnapshots: settings.maxValidatedSnapshots,
    ...(settings.maxRequestBytes !== undefined && {
      maxRequestBytes: settings.maxRequestBytes,
    }),
    ...(settings.allowedHosts !== undefined && {
      allowedHosts: settings.allowedHosts,
    }),
    sql: {
      enabled: settings.sqlEnabled,
      writeEnabled: settings.sqlWrites,
      timeoutMs: settings.sqlTimeoutMs,
      maxConcurrentRequests: settings.sqlMaxConcurrentRequests,
      maxQueuedRequests: settings.sqlMaxQueuedRequests,
      ...(settings.sqlMaxRequestBytes !== undefined && {
        maxRequestBytes: settings.sqlMaxRequestBytes,
      }),
    },
  };
  const server = settings.warehouses
    ? await createSQLiteMultiWarehouseServer({
      ...sharedServerOptions,
      database: settings.database,
      warehouses: Object.fromEntries(
        Object.entries(settings.warehouses).map(([id, warehousePath]) => [
          id,
          { warehouse: warehousePath },
        ]),
      ),
      ...(settings.defaultWarehouse && {
        defaultWarehouse: settings.defaultWarehouse,
      }),
    })
    : await createSQLiteCatalogServer({
      ...sharedServerOptions,
      database: settings.database,
      warehouse: settings.warehouse,
      ...(settings.prefix && { prefix: settings.prefix }),
    });
  let address: Awaited<ReturnType<typeof server.listen>>;
  try {
    address = await server.listen(settings.port, settings.host);
  } catch (startupError) {
    try {
      await server.close();
    } catch (cleanupError) {
      const message = cleanupError instanceof Error
        ? cleanupError.message
        : 'Unknown error';
      process.stderr.write(
        `Failed to clean up after startup failure: ${message}\n`,
      );
    }
    throw startupError;
  }
  process.stdout.write(
    `Iceberg catalog listening on ${address.address}:${address.port}\n`,
  );
  let closing = false;
  const close = async () => {
    if (closing) {
      return;
    }
    closing = true;
    process.off('SIGINT', close);
    process.off('SIGTERM', close);
    try {
      await server.close();
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Unknown error';
      process.stderr.write(`Failed to close catalog: ${message}\n`);
      process.exitCode = 1;
    }
  };
  process.once('SIGINT', close);
  process.once('SIGTERM', close);
}

async function runMaintenanceWorker(): Promise<void> {
  const database = process.env.ICEBERG_DATABASE ?? './catalog.sqlite';
  const warehouse = process.env.ICEBERG_WAREHOUSE ?? './warehouse';
  if (!database.trim() || !warehouse.trim()) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_DATABASE and ICEBERG_WAREHOUSE must be non-empty',
    );
  }
  const controller = new AbortController();
  const stop = () => controller.abort();
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  process.stdout.write(
    `Iceberg catalog maintenance worker using ${database}\n`,
  );
  try {
    await runSQLiteCatalogMaintenanceWorker({
      database,
      warehouse,
      worker: { signal: controller.signal },
    });
  } finally {
    process.off('SIGINT', stop);
    process.off('SIGTERM', stop);
    process.stdout.write('Iceberg catalog maintenance worker stopped\n');
  }
}

try {
  await main();
} catch (error) {
  const message = error instanceof Error ? error.message : 'Unknown error';
  process.stderr.write(`${message}\n`);
  process.exitCode = 1;
}
