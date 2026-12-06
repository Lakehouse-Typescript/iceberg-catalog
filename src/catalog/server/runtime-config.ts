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

export function resolveCatalogServerRuntimeConfig(
  options: Pick<IcebergServerOptions, 'limits' | 'shutdownTimeoutMs'>,
): CatalogServerRuntimeConfig {
  const httpLimits = options.limits?.http;
  const sqlLimits = options.limits?.sql;
  const inheritedSqlRequestLimit = sqlLimits?.maxRequestBodyBytes ??
    httpLimits?.maxRequestBodyBytes;
  return {
    http: {
      maxRequestBodyBytes: httpLimits?.maxRequestBodyBytes ??
        defaultHttpRequestBodyBytes,
      requestTimeoutMs: httpLimits?.requestTimeoutMs ??
        defaultRequestTimeoutMs,
    },
    rest: {
      defaultPageSize: options.limits?.rest?.defaultPageSize ??
        defaultRestPageSize,
      maxPageSize: options.limits?.rest?.maxPageSize ??
        defaultMaximumRestPageSize,
      maxTransactionTables: options.limits?.rest?.maxTransactionTables ??
        defaultMaximumTransactionTables,
    },
    sql: {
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
    },
    metadata: {
      maxValidatedSnapshots: options.limits?.metadata?.maxValidatedSnapshots ??
        defaultMaximumValidatedSnapshots,
    },
    shutdownTimeoutMs: options.shutdownTimeoutMs ??
      defaultShutdownTimeoutMs,
  };
}

export function catalogServerRuntimeConfig(
  options: Pick<IcebergServerOptions, 'limits' | 'shutdownTimeoutMs'>,
  resolved?: CatalogServerRuntimeConfig,
): CatalogServerRuntimeConfig {
  return resolved ?? resolveCatalogServerRuntimeConfig(options);
}
