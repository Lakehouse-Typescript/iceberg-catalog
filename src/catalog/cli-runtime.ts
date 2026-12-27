import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { metrics } from '@opentelemetry/api';
import type { MeterProvider as ApiMeterProvider } from '@opentelemetry/api';
import { PrometheusExporter } from '@opentelemetry/exporter-prometheus';
import { MeterProvider } from '@opentelemetry/sdk-metrics';
import { Pool, type PoolClient } from 'pg';
import { IcebergError } from 'iceberg-typescript';
import { createAzureFileIO } from 'iceberg-typescript/azure';
import { createGcsFileIO } from 'iceberg-typescript/gcs';
import { createR2FileIO } from 'iceberg-typescript/r2';
import { createS3FileIO } from 'iceberg-typescript/s3';
import { localFileIO } from 'iceberg-typescript/storage';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type {
  PostgreSQLPool,
} from 'iceberg-typescript/catalog-sql';
import type {
  Authenticate,
  Authorize,
  CatalogFileIO,
  CatalogManagementAuthorizer,
  CatalogMetricsReporter,
  CatalogStorageCredentialVendor,
  CatalogStorageRequestSigner,
  ServerLogger,
} from './types.js';
import { isRecord } from '../shared/value-utils.js';
import { booleanSetting, integerSetting } from './cli-env.js';
import {
  azureTokenProvider,
  gcsAccessTokenProvider,
} from './cli-cloud-credentials.js';

export interface CliWarehouse {
  id: string;
  location: string;
}

export interface IcebergCatalogCliExtension {
  /** Shared FileIO for every configured warehouse. */
  fileIO?: WritableFileIO & CatalogFileIO;
  /** Per-warehouse FileIO factory for custom storage providers. */
  fileIOForWarehouse?: (
    warehouse: CliWarehouse,
  ) => WritableFileIO & CatalogFileIO | Promise<WritableFileIO & CatalogFileIO>;
  authenticate?: Authenticate;
  authorize?: Authorize;
  /** Approves management actions after catalog read/write authorization. */
  authorizationManagement?: {
    authorize: CatalogManagementAuthorizer;
  };
  logger?: ServerLogger;
  loadStorageCredentials?: CatalogStorageCredentialVendor;
  signStorageRequest?: CatalogStorageRequestSigner;
  reportMetrics?: CatalogMetricsReporter;
  meterProvider?: ApiMeterProvider & { shutdown?: () => Promise<void> };
  close?: () => void | Promise<void>;
}

export interface CliExtensionContext {
  environment: NodeJS.ProcessEnv;
  database: string;
  warehouses: readonly CliWarehouse[];
}

type CliExtensionFactory = (
  context: CliExtensionContext,
) => unknown;

export async function loadCliExtension(
  modulePath: string | undefined,
  context: CliExtensionContext,
): Promise<IcebergCatalogCliExtension> {
  if (!modulePath) {
    return {};
  }
  const moduleUrl = pathToFileURL(resolve(modulePath)).href;
  const loaded: unknown = await import(moduleUrl);
  if (!isRecord(loaded)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'CLI config module must export an object',
    );
  }
  const factory = loaded.default ?? loaded.configure;
  if (!isCliExtensionFactory(factory) && !isRecord(factory)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'ICEBERG_CONFIG_MODULE must default-export a config object or factory',
    );
  }
  const configured: unknown = isCliExtensionFactory(factory)
    ? await factory(context)
    : factory;
  if (!isCliExtension(configured)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'CLI config module must return an object',
    );
  }
  return configured;
}

function isCliExtensionFactory(
  value: unknown,
): value is CliExtensionFactory {
  return typeof value === 'function';
}

function isCliExtension(
  value: unknown,
): value is IcebergCatalogCliExtension {
  if (!isRecord(value)) {
    return false;
  }
  const optionalFunctions = [
    'fileIOForWarehouse',
    'authenticate',
    'authorize',
    'logger',
    'loadStorageCredentials',
    'signStorageRequest',
    'reportMetrics',
    'close',
  ];
  const authorizationManagement = value.authorizationManagement;
  const validAuthorizationManagement =
    authorizationManagement === undefined ||
    (isRecord(authorizationManagement) &&
      typeof authorizationManagement.authorize === 'function');
  return optionalFunctions.every((name) =>
    value[name] === undefined || typeof value[name] === 'function'
  ) && (value.fileIO === undefined || isWritableCatalogFileIO(value.fileIO)) &&
    validAuthorizationManagement &&
    (value.meterProvider === undefined || isMeterProvider(value.meterProvider));
}

function isWritableCatalogFileIO(
  value: unknown,
): value is WritableFileIO & CatalogFileIO {
  return isRecord(value) && typeof value.read === 'function' &&
    typeof value.write === 'function' && typeof value.delete === 'function';
}

function isMeterProvider(
  value: unknown,
): value is ApiMeterProvider & { shutdown?: () => Promise<void> } {
  return isRecord(value) && typeof value.getMeter === 'function' &&
    (value.shutdown === undefined || typeof value.shutdown === 'function');
}

export function isPostgreSQLDatabase(database: string): boolean {
  return /^postgres(?:ql)?:\/\//iu.test(database);
}

export function createPostgreSQLPool(
  database: string,
  settings: {
    max?: number | undefined;
    idleTimeoutMillis?: number | null | undefined;
    connectionTimeoutMillis?: number | undefined;
  } = {},
): {
  pool: PostgreSQLPool;
  close: () => Promise<void>;
} {
  const pool = new Pool({ connectionString: database, ...settings });
  const observedClients = new WeakSet<PoolClient>();
  const clientErrors = new WeakMap<PoolClient, Error>();
  const reportedErrors = new WeakSet<Error>();
  const reportClientError = (error: Error) => {
    if (reportedErrors.has(error)) { return; }
    reportedErrors.add(error);
    const code = 'code' in error && typeof error.code === 'string'
      ? ` (${error.code})`
      : '';
    process.stderr.write(`PostgreSQL pool client error${code}\n`);
  };
  const observeClient = (client: PoolClient) => {
    if (observedClients.has(client)) { return; }
    observedClients.add(client);
    client.on('error', (error: Error) => {
      clientErrors.set(client, error);
      reportClientError(error);
    });
  };
  pool.on('connect', observeClient);
  pool.on('error', reportClientError);
  const catalogPool: PostgreSQLPool = {
    query(text, values) {
      return pool.query(text, values);
    },
    queryNamed(name, text, values) {
      return pool.query<Record<string, unknown>, unknown[]>({
        name,
        text,
        ...(values === undefined ? {} : { values }),
      });
    },
    async connect() {
      const client = await pool.connect();
      observeClient(client);
      const query = <T>(operation: () => Promise<T>): Promise<T> => {
        const error = clientErrors.get(client);
        return error ? Promise.reject(error) : operation();
      };
      return {
        query(text, values) {
          return query(() => client.query(text, values));
        },
        queryNamed(name, text, values) {
          return query(() => client.query<Record<string, unknown>, unknown[]>({
            name,
            text,
            ...(values === undefined ? {} : { values }),
          }));
        },
        release(destroy) {
          client.release(clientErrors.has(client) || destroy);
        },
      };
    },
  };
  return {
    pool: catalogPool,
    close: () => pool.end(),
  };
}

export interface CliFileIORuntime {
  forWarehouse(
    warehouse: CliWarehouse,
  ): Promise<WritableFileIO & CatalogFileIO>;
  close(): Promise<void>;
}

export function createCliFileIORuntime(
  environment: NodeJS.ProcessEnv,
  extension: IcebergCatalogCliExtension,
): CliFileIORuntime {
  const adapters = new Map<string, Promise<WritableFileIO & CatalogFileIO>>();
  const closeMethods = new Set<() => void | Promise<void>>();
  if (extension.close) {
    closeMethods.add(extension.close);
  }
  return {
    async forWarehouse(warehouse) {
      if (shouldSkipAdapterCache(warehouse, extension)) {
        return await createCliFileIOAdapter(
          environment,
          extension,
          warehouse,
          closeMethods,
        );
      }
      const key = adapterCacheKey(environment, warehouse.location);
      let adapter = adapters.get(key);
      if (!adapter) {
        adapter = createCliFileIOAdapter(
          environment,
          extension,
          warehouse,
          closeMethods,
        );
        adapters.set(key, adapter);
      }
      return await adapter;
    },
    async close() {
      await closeMethodsAndThrow(closeMethods, 'CLI storage cleanup failed');
    },
  };
}

function shouldSkipAdapterCache(
  warehouse: CliWarehouse,
  extension: IcebergCatalogCliExtension,
): boolean {
  return Boolean(
    extension.fileIO || extension.fileIOForWarehouse ||
    !/^([a-z][a-z\d+.-]*):/iu.test(warehouse.location) ||
    /^file:/iu.test(warehouse.location),
  );
}

function adapterCacheKey(
  environment: NodeJS.ProcessEnv,
  location: string,
): string {
  const scheme = /^([a-z][a-z\d+.-]*):/iu.exec(location)?.[1]
    ?.toLowerCase();
  if (!scheme || !['s3', 's3a', 's3n'].includes(scheme)) {
    return scheme ?? 'local';
  }
  return `s3:${environment.ICEBERG_R2_ACCOUNT_ID ?? ''}:` +
    `${environment.ICEBERG_R2_ENDPOINT ?? ''}:` +
    `${environment.ICEBERG_S3_ENDPOINT ?? ''}`;
}

async function createCliFileIOAdapter(
  environment: NodeJS.ProcessEnv,
  extension: IcebergCatalogCliExtension,
  warehouse: CliWarehouse,
  closeMethods: Set<() => void | Promise<void>>,
): Promise<WritableFileIO & CatalogFileIO> {
  if (extension.fileIOForWarehouse) {
    return await extension.fileIOForWarehouse(warehouse);
  }
  if (extension.fileIO) {
    return extension.fileIO;
  }
  const scheme = /^([a-z][a-z\d+.-]*):/iu.exec(warehouse.location)?.[1]
    ?.toLowerCase();
  if (!scheme || scheme === 'file') {
    return localFileIO;
  }
  if (['s3', 's3a', 's3n'].includes(scheme)) {
    return createS3Adapter(environment, closeMethods);
  }
  if (scheme === 'gs') {
    return createGcsAdapter(environment);
  }
  if (['abfs', 'abfss', 'wasb', 'wasbs'].includes(scheme)) {
    return createAzureAdapter(environment);
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `No CLI storage adapter is configured for warehouse scheme ${scheme}`,
  );
}

function createS3Adapter(
  environment: NodeJS.ProcessEnv,
  closeMethods: Set<() => void | Promise<void>>,
): WritableFileIO & CatalogFileIO {
  const r2AccountId = environment.ICEBERG_R2_ACCOUNT_ID;
  const r2Endpoint = environment.ICEBERG_R2_ENDPOINT;
  const accessKeyId = environment.AWS_ACCESS_KEY_ID ??
    environment.ICEBERG_R2_ACCESS_KEY_ID;
  const secretAccessKey = environment.AWS_SECRET_ACCESS_KEY ??
    environment.ICEBERG_R2_SECRET_ACCESS_KEY;
  if (r2AccountId || r2Endpoint) {
    return createR2Adapter(
      r2AccountId,
      r2Endpoint,
      accessKeyId,
      secretAccessKey,
      environment.AWS_SESSION_TOKEN,
      closeMethods,
    );
  }
  const endpoint = environment.ICEBERG_S3_ENDPOINT;
  const region = environment.AWS_REGION ?? environment.AWS_DEFAULT_REGION;
  const pathStyle = booleanSetting(
    environment,
    'ICEBERG_S3_PATH_STYLE',
    endpoint !== undefined,
  );
  const credentials = accessKeyId && secretAccessKey
    ? {
      accessKeyId,
      secretAccessKey,
      ...(environment.AWS_SESSION_TOKEN && {
        sessionToken: environment.AWS_SESSION_TOKEN,
      }),
    }
    : undefined;
  const io = createS3FileIO({
    ...(region && { region }),
    ...(endpoint && { endpoint }),
    ...(pathStyle && { pathStyle }),
    ...(credentials && { credentials }),
  });
  closeMethods.add(() => io.destroy());
  return io;
}

function createR2Adapter(
  accountId: string | undefined,
  endpoint: string | undefined,
  accessKeyId: string | undefined,
  secretAccessKey: string | undefined,
  sessionToken: string | undefined,
  closeMethods: Set<() => void | Promise<void>>,
): WritableFileIO & CatalogFileIO {
  if (!accessKeyId || !secretAccessKey || (!accountId && !endpoint)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'R2 requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY',
    );
  }
  const credentials = {
    accessKeyId,
    secretAccessKey,
    ...(sessionToken && { sessionToken }),
  };
  let io: ReturnType<typeof createR2FileIO>;
  if (accountId) {
    io = createR2FileIO({ accountId, credentials });
  } else if (endpoint) {
    io = createR2FileIO({ s3Endpoint: endpoint, credentials });
  } else {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'R2 requires an account ID or S3 endpoint',
    );
  }
  closeMethods.add(() => io.destroy());
  return io;
}

function createGcsAdapter(
  environment: NodeJS.ProcessEnv,
): WritableFileIO & CatalogFileIO {
  const token = environment.ICEBERG_GCS_ACCESS_TOKEN;
  return createGcsFileIO({ token: token ?? gcsAccessTokenProvider() });
}

function createAzureAdapter(
  environment: NodeJS.ProcessEnv,
): WritableFileIO & CatalogFileIO {
  const sasToken = environment.ICEBERG_AZURE_SAS_TOKEN ??
    environment.AZURE_STORAGE_SAS_TOKEN;
  return createAzureFileIO({
    credentials: sasToken ? { sasToken } : azureTokenProvider(),
  });
}

/** Close dependent CLI resources in the order supplied by the caller. */
export async function closeResources(
  closers: readonly (() => void | Promise<void>)[],
): Promise<void> {
  const failures: unknown[] = [];
  for (const close of closers) {
    try {
      await close();
    } catch (error) {
      failures.push(error);
    }
  }
  if (failures.length === 1) {
    throw failures[0];
  }
  if (failures.length > 1) {
    throw new AggregateError(failures, 'CLI resource cleanup failed');
  }
}

async function closeMethodsAndThrow(
  closeMethods: Iterable<() => void | Promise<void>, unknown, unknown>,
  message: string,
): Promise<void> {
  const results = await Promise.allSettled(
    [...closeMethods].map(async (close) => close()),
  );
  const failures: unknown[] = [];
  for (const result of results) {
    if (result.status === 'rejected') {
      failures.push(result.reason);
    }
  }
  if (failures.length === 1) {
    throw failures[0];
  }
  if (failures.length > 1) {
    throw new AggregateError(failures, message);
  }
}

export interface CliMetricsRuntime {
  endpoint: string | undefined;
  close(): Promise<void>;
}

export function createCliMetricsRuntime(
  environment: NodeJS.ProcessEnv,
  extension: IcebergCatalogCliExtension,
): CliMetricsRuntime {
  const port = integerSetting(
    environment,
    'ICEBERG_METRICS_PORT',
    undefined,
    1,
    65_535,
  );
  const host = (environment.ICEBERG_METRICS_HOST ?? '127.0.0.1').trim();
  if (!host) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'ICEBERG_METRICS_HOST must be non-empty',
    );
  }
  if (extension.meterProvider) {
    metrics.setGlobalMeterProvider(extension.meterProvider);
    const provider = extension.meterProvider;
    return {
      endpoint: undefined,
      close: async () => await provider.shutdown?.(),
    };
  }
  if (port === undefined) {
    return { endpoint: undefined, close: async () => undefined };
  }
  const exporter = new PrometheusExporter({ port, host });
  const provider = new MeterProvider({ readers: [exporter] });
  metrics.setGlobalMeterProvider(provider);
  return {
    endpoint: `http://${host}:${port}/metrics`,
    close: () => provider.shutdown(),
  };
}

