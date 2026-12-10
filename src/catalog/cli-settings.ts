import { IcebergError } from 'iceberg-typescript';
import { bearerToken, createOidcJwtAuthenticator } from './auth.js';
import { booleanSetting, integerSetting } from './cli-env.js';
import { isValidWarehouseRouteId } from './server/warehouse-routing.js';
import type {
  IcebergCatalogCliExtension,
} from './cli-runtime.js';
import { isRecord } from '../shared/value-utils.js';

export interface CliSettings {
  token: string | undefined;
  oidcIssuer: string | undefined;
  oidcAudience: string | undefined;
  prefix: string | undefined;
  host: string;
  database: string;
  sqliteBusyTimeoutMs: number;
  postgresPoolMax: number;
  postgresPoolIdleTimeoutMs: number;
  postgresPoolConnectionTimeoutMs: number;
  warehouse: string;
  warehouses: Readonly<Record<string, string>> | undefined;
  defaultWarehouse: string | undefined;
  allowCrossNamespaceRegistration: boolean;
  crossNamespaceRegistrationWarehouses: ReadonlySet<string>;
  port: number;
  maxRequestBytes: number | undefined;
  sqlMaxRequestBytes: number | undefined;
  restDefaultPageSize: number;
  restMaxPageSize: number;
  requestTimeoutMs: number;
  shutdownTimeoutMs: number;
  maxValidatedSnapshots: number;
  sqlTimeoutMs: number;
  sqlMaxConcurrentRequests: number;
  sqlMaxQueuedRequests: number;
  sqlMaxLength: number | undefined;
  sqlEnabled: boolean;
  sqlWrites: boolean;
  allowedHosts: string[] | undefined;
}

export interface PostgreSQLPoolSettings {
  max: number;
  idleTimeoutMillis: number;
  connectionTimeoutMillis: number;
}

export function readSQLiteBusyTimeoutMs(
  environment: NodeJS.ProcessEnv,
): number {
  return integerSetting(
    environment,
    'ICEBERG_SQLITE_BUSY_TIMEOUT_MS',
    5_000,
    0,
    2_147_483_647,
  );
}

export function readPostgreSQLPoolSettings(
  environment: NodeJS.ProcessEnv,
): PostgreSQLPoolSettings {
  return {
    max: integerSetting(
      environment,
      'ICEBERG_POSTGRES_POOL_MAX',
      10,
      1,
      1024,
    ),
    idleTimeoutMillis: integerSetting(
      environment,
      'ICEBERG_POSTGRES_POOL_IDLE_TIMEOUT_MS',
      10_000,
      0,
      2_147_483_647,
    ),
    connectionTimeoutMillis: integerSetting(
      environment,
      'ICEBERG_POSTGRES_POOL_CONNECTION_TIMEOUT_MS',
      0,
      0,
      2_147_483_647,
    ),
  };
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

export interface WarehouseSettings {
  warehouse: string;
  warehouses: Readonly<Record<string, string>> | undefined;
  defaultWarehouse: string | undefined;
}

export function readWarehouseSettings(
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

function validateSettings(
  environment: NodeJS.ProcessEnv,
  prefix: string | undefined,
  host: string,
  database: string,
  warehouseSettings: WarehouseSettings,
): void {
  const { warehouse, warehouses } = warehouseSettings;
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
  if (prefix !== undefined && (!prefix || /[/?#]/u.test(prefix))) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_CATALOG_PREFIX must be a single URL path segment',
    );
  }
  for (const key of [
    'ICEBERG_SQL_ENABLED',
    'ICEBERG_SQL_WRITES',
    'ICEBERG_CREDENTIAL_VENDING',
  ]) {
    booleanSetting(environment, key, false);
  }
}

function crossNamespaceRegistrationSettings(
  environment: NodeJS.ProcessEnv,
  warehouses: WarehouseSettings['warehouses'],
): Pick<CliSettings,
  'allowCrossNamespaceRegistration' | 'crossNamespaceRegistrationWarehouses'
> {
  const allowCrossNamespaceRegistration = booleanSetting(
    environment, 'ICEBERG_ALLOW_CROSS_NAMESPACE_REGISTRATION', false,
  );
  const routes = environment.ICEBERG_CROSS_NAMESPACE_REGISTRATION_WAREHOUSES;
  if (warehouses && allowCrossNamespaceRegistration) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Set ICEBERG_CROSS_NAMESPACE_REGISTRATION_WAREHOUSES ' +
        'for named warehouses',
    );
  }
  const selected = new Set(routes?.split(',').map((route) => route.trim()));
  for (const route of selected) {
    if (!warehouses || !Object.hasOwn(warehouses, route)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'ICEBERG_CROSS_NAMESPACE_REGISTRATION_WAREHOUSES must list names ' +
          'from ICEBERG_WAREHOUSES',
      );
    }
  }
  return {
    allowCrossNamespaceRegistration,
    crossNamespaceRegistrationWarehouses: selected,
  };
}

export function readSettings(environment: NodeJS.ProcessEnv): CliSettings {
  const token = environment.ICEBERG_BEARER_TOKEN;
  const prefix = environment.ICEBERG_CATALOG_PREFIX;
  const host = (environment.ICEBERG_HOST ?? '127.0.0.1').trim();
  const database = environment.ICEBERG_DATABASE ?? './catalog.sqlite';
  const warehouseSettings = readWarehouseSettings(environment, prefix);
  const { warehouse, warehouses, defaultWarehouse } = warehouseSettings;
  const restMaxPageSize = integerSetting(
    environment,
    'ICEBERG_REST_MAX_PAGE_SIZE',
    1000,
    1,
    100_000,
  );
  const restDefaultPageSize = integerSetting(
    environment,
    'ICEBERG_REST_DEFAULT_PAGE_SIZE',
    Math.min(100, restMaxPageSize),
    1,
    100_000,
  );
  const postgresPoolSettings = readPostgreSQLPoolSettings(environment);
  validateSettings(
    environment,
    prefix,
    host,
    database,
    warehouseSettings,
  );
  return {
    token,
    oidcIssuer: environment.ICEBERG_OIDC_ISSUER,
    oidcAudience: environment.ICEBERG_OIDC_AUDIENCE,
    prefix,
    host,
    database,
    sqliteBusyTimeoutMs: readSQLiteBusyTimeoutMs(environment),
    postgresPoolMax: postgresPoolSettings.max,
    postgresPoolIdleTimeoutMs: postgresPoolSettings.idleTimeoutMillis,
    postgresPoolConnectionTimeoutMs:
      postgresPoolSettings.connectionTimeoutMillis,
    warehouse,
    warehouses,
    defaultWarehouse,
    ...crossNamespaceRegistrationSettings(environment, warehouses),
    port: integerSetting(environment, 'ICEBERG_PORT', 8181, 0, 65535),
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
    restDefaultPageSize,
    restMaxPageSize,
    requestTimeoutMs: integerSetting(
      environment,
      'ICEBERG_REQUEST_TIMEOUT_MS',
      120_000,
      1,
      2_147_483_647,
    ),
    shutdownTimeoutMs: integerSetting(
      environment,
      'ICEBERG_SHUTDOWN_TIMEOUT_MS',
      30_000,
      1,
      2_147_483_647,
    ),
    maxValidatedSnapshots: integerSetting(
      environment,
      'ICEBERG_MAX_VALIDATED_SNAPSHOTS',
      100_000,
      1,
      Number.MAX_SAFE_INTEGER,
    ),
    sqlTimeoutMs: integerSetting(
      environment,
      'ICEBERG_SQL_TIMEOUT_MS',
      30_000,
      1,
      2_147_483_647,
    ),
    sqlMaxConcurrentRequests: integerSetting(
      environment,
      'ICEBERG_SQL_MAX_CONCURRENT_REQUESTS',
      8,
      1,
      1024,
    ),
    sqlMaxQueuedRequests: integerSetting(
      environment,
      'ICEBERG_SQL_MAX_QUEUED_REQUESTS',
      32,
      0,
      4096,
    ),
    sqlMaxLength: integerSetting(
      environment,
      'ICEBERG_SQL_MAX_LENGTH',
      undefined,
      1,
      Number.MAX_SAFE_INTEGER,
    ),
    sqlEnabled: environment.ICEBERG_SQL_ENABLED !== 'false',
    sqlWrites: environment.ICEBERG_SQL_WRITES === 'true',
    allowedHosts: environment.ICEBERG_ALLOWED_HOSTS?.split(',')
      .map((host) => host.trim())
      .filter(Boolean),
  };
}

export async function authenticator(
  settings: CliSettings,
  extension: IcebergCatalogCliExtension,
) {
  if (extension.authenticate) {
    return extension.authenticate;
  }
  const issuer = settings.oidcIssuer;
  const audience = settings.oidcAudience;
  const issuerSet = issuer !== undefined;
  const audienceSet = audience !== undefined;
  if (issuerSet || audienceSet) {
    if (!issuerSet || !audienceSet) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Set both ICEBERG_OIDC_ISSUER and ICEBERG_OIDC_AUDIENCE',
      );
    }
    if (settings.token) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Set either OIDC authentication or ICEBERG_BEARER_TOKEN',
      );
    }
    return await createOidcJwtAuthenticator({
      issuer,
      audience,
    });
  }
  if (!settings.token) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Set ICEBERG_BEARER_TOKEN, OIDC issuer and audience, or an ' +
        'authenticator in ICEBERG_CONFIG_MODULE',
    );
  }
  return bearerToken(settings.token);
}

