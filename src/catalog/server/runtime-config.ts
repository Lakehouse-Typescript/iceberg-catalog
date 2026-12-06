import type {
  CatalogSqlLimits,
  IcebergServerOptions,
} from '../types.js';

export const defaultHttpRequestBodyBytes = 4 * 1024 * 1024;
export const defaultSqlRequestBodyBytes = 1024 * 1024;
export const defaultRequestTimeoutMs = 120_000;
export const defaultShutdownTimeoutMs = 30_000;
export const defaultRestPageSize = 100;
export const defaultMaximumRestPageSize = 1_000;
export const defaultMaximumTransactionTables = 100;
export const defaultMaximumSqlRequests = 8;
export const defaultMaximumQueuedSqlRequests = 32;
export const defaultSqlTimeoutMs = 30_000;
export const defaultMaximumValidatedSnapshots = 100_000;

export interface CatalogServerRuntimeConfig {
  http: {
    maxRequestBodyBytes: number;
    requestTimeoutMs: number;
  };
  rest: {
    defaultPageSize: number;
    maxPageSize: number;
    maxTransactionTables: number;
  };
  sql: {
    maxRequestBodyBytes: number;
    maxRequestBytes?: number;
    timeoutMs: number;
    maxConcurrentRequests: number;
    maxQueuedRequests: number;
    query?: CatalogSqlLimits['query'];
  };
  metadata: {
    maxValidatedSnapshots: number;
  };
  shutdownTimeoutMs: number;
}

type RuntimeConfigOptions = Pick<
  IcebergServerOptions,
  'limits' | 'shutdownTimeoutMs'
>;

function resolveHttpRuntimeConfig(
  options: RuntimeConfigOptions,
): CatalogServerRuntimeConfig['http'] {
  const limits = options.limits?.http;
  return {
    maxRequestBodyBytes: limits?.maxRequestBodyBytes ??
      defaultHttpRequestBodyBytes,
    requestTimeoutMs: limits?.requestTimeoutMs ?? defaultRequestTimeoutMs,
  };
}

function resolveRestRuntimeConfig(
  options: RuntimeConfigOptions,
): CatalogServerRuntimeConfig['rest'] {
  const limits = options.limits?.rest;
  return {
    defaultPageSize: limits?.defaultPageSize ?? defaultRestPageSize,
    maxPageSize: limits?.maxPageSize ?? defaultMaximumRestPageSize,
    maxTransactionTables: limits?.maxTransactionTables ??
      defaultMaximumTransactionTables,
  };
}

function resolveSqlRuntimeConfig(
  options: RuntimeConfigOptions,
): CatalogServerRuntimeConfig['sql'] {
  const httpLimits = options.limits?.http;
  const sqlLimits = options.limits?.sql;
  const inheritedSqlRequestLimit = sqlLimits?.maxRequestBodyBytes ??
    httpLimits?.maxRequestBodyBytes;
  return {
    maxRequestBodyBytes: inheritedSqlRequestLimit ??
      defaultSqlRequestBodyBytes,
    ...(inheritedSqlRequestLimit !== undefined && {
      maxRequestBytes: inheritedSqlRequestLimit,
    }),
    timeoutMs: sqlLimits?.timeoutMs ?? defaultSqlTimeoutMs,
    maxConcurrentRequests: sqlLimits?.maxConcurrentRequests ??
      defaultMaximumSqlRequests,
    maxQueuedRequests: sqlLimits?.maxQueuedRequests ??
      defaultMaximumQueuedSqlRequests,
    ...(sqlLimits?.query && { query: sqlLimits.query }),
  };
}

function resolveMetadataRuntimeConfig(
  options: RuntimeConfigOptions,
): CatalogServerRuntimeConfig['metadata'] {
  return {
    maxValidatedSnapshots: options.limits?.metadata?.maxValidatedSnapshots ??
      defaultMaximumValidatedSnapshots,
  };
}

export function resolveCatalogServerRuntimeConfig(
  options: RuntimeConfigOptions,
): CatalogServerRuntimeConfig {
  return {
    http: resolveHttpRuntimeConfig(options),
    rest: resolveRestRuntimeConfig(options),
    sql: resolveSqlRuntimeConfig(options),
    metadata: resolveMetadataRuntimeConfig(options),
    shutdownTimeoutMs: options.shutdownTimeoutMs ??
      defaultShutdownTimeoutMs,
  };
}

export function catalogServerRuntimeConfig(
  options: RuntimeConfigOptions,
  resolved?: CatalogServerRuntimeConfig,
): CatalogServerRuntimeConfig {
  return resolved ?? resolveCatalogServerRuntimeConfig(options);
}
