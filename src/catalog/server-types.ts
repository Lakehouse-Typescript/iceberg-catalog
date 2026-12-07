import type { WritableFileIO } from 'iceberg-typescript';
import type { IcebergRestServerCatalog } from 'iceberg-typescript/server';
import type { SqlLimits } from 'iceberg-sql';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  Authenticate,
  Authorize,
  CatalogFileIO,
  CatalogIdempotencyOptions,
  CatalogLocationLock,
  CatalogLocationLockSet,
  CatalogMetricsReporter,
  CatalogScanPlanningOptions,
  CatalogStorageCredentialVendor,
  CatalogStorageRequestSigner,
  IcebergCatalogBackend,
  SqlServiceOptions,
  ServerLogger,
  SnapshotValidationCache,
} from './types.js';
import type {
  CatalogAuthorizationManagementOptions,
  CatalogTableEnrichmentLoader,
} from './management-types.js';
import type { CatalogSqlCatalog } from './sql/catalog-types.js';

export interface CatalogHttpLimits {
  /** Maximum bytes accepted in a REST request body. Defaults to 4 MiB. */
  maxRequestBodyBytes?: number;
  /** Maximum duration for one HTTP request. Defaults to 120 seconds. */
  requestTimeoutMs?: number;
}

export interface CatalogRestLimits {
  /** Page size used when pagination omits `pageSize`. Defaults to 100. */
  defaultPageSize?: number;
  /** Maximum page size returned by paginated Iceberg REST lists. */
  maxPageSize?: number;
  /** Maximum tables accepted in one atomic transaction. Defaults to 100. */
  maxTransactionTables?: number;
}

export interface CatalogSqlLimits {
  /** Defaults to 1 MiB, or to the HTTP body limit when set. */
  maxRequestBodyBytes?: number;
  /** Maximum duration for one SQL request. Defaults to 30 seconds. */
  timeoutMs?: number;
  /** Maximum SQL requests running at once. Defaults to 8. */
  maxConcurrentRequests?: number;
  /** Maximum SQL requests waiting for a running slot. Defaults to 32. */
  maxQueuedRequests?: number;
  /** SQL execution limits passed to `iceberg-sql`. */
  query?: SqlLimits;
}

export interface CatalogMetadataLimits {
  /** Maximum validated snapshots retained in memory. Defaults to 100,000. */
  maxValidatedSnapshots?: number;
}

/** Storage location coordination hooks for custom backends. */
export interface CatalogLockingOptions {
  catalogLocation?: CatalogLocationLock;
  catalogLocationSet?: CatalogLocationLockSet;
}

/** Resource limits for the HTTP, Iceberg REST, SQL, and metadata layers. */
export interface CatalogServerLimits {
  http?: CatalogHttpLimits;
  rest?: CatalogRestLimits;
  sql?: CatalogSqlLimits;
  metadata?: CatalogMetadataLimits;
}

/** Iceberg REST catalog capability accepted by delegated REST routes. */
export type CatalogDelegatedRestCatalog =
  | IcebergRestServerCatalog
  | (
    Omit<IcebergRestServerCatalog, 'listNamespaces' | 'dropTable'> &
      Pick<IcebergCatalogBackend, 'listNamespaces' | 'dropTable'>
  );

export interface IcebergServerOptions {
  catalog: IcebergCatalogBackend;
  /** Catalog used to delegate REST scan, credential, and signing routes. */
  delegatedRestCatalog?: CatalogDelegatedRestCatalog;
  sqlCatalog?: CatalogSqlCatalog;
  prefix?: string;
  authenticate: Authenticate;
  authorize?: Authorize;
  sql?: SqlServiceOptions;
  /** Resource limits grouped by the layer they protect. */
  limits?: CatalogServerLimits;
  shutdownTimeoutMs?: number;
  /** The server closes this store during shutdown. */
  snapshotValidationCache?: SnapshotValidationCache;
  allowedHosts?: readonly string[];
  fileIO?: CatalogFileIO;
  logger?: ServerLogger;
  locking?: CatalogLockingOptions;
  /** @deprecated Use `locking.catalogLocation`. */
  catalogLocationLock?: CatalogLocationLock;
  /** @deprecated Use `locking.catalogLocationSet`. */
  catalogLocationLockSet?: CatalogLocationLockSet;
  /** Enables REST retries with an atomic idempotency store. */
  idempotency?: CatalogIdempotencyOptions;
  /** Stable secret for encrypted page tokens shared across server instances. */
  pageTokenEncryptionKey?: string;
  /** Receives validated scan and commit reports from REST clients. */
  reportMetrics?: CatalogMetricsReporter;
  /** Vends table-scoped storage credentials when REST clients request them. */
  loadStorageCredentials?: CatalogStorageCredentialVendor;
  /** Signs authorized storage requests on behalf of table clients. */
  signStorageRequest?: CatalogStorageRequestSigner;
  /** Adds request-aware configuration, read restrictions, and labels
   * to table responses. */
  loadTableEnrichment?: CatalogTableEnrichmentLoader;
  /** Enables persistent role, grant, and audit management endpoints. */
  authorizationManagement?: CatalogAuthorizationManagementOptions | false;
  /** Enables REST scan planning for scan-capable table handles. */
  scanPlanning?: CatalogScanPlanningOptions | false;
  /**
   * Sets recovery retention for dropped tables and views. Omit it to keep
   * dropped tables recoverable until they are restored or purged; set false
   * for purge-only table drops.
   */
  softDelete?: { retentionMs: number } | false;
  closeCatalog?: boolean;
}

export type BuiltInCatalogServerOptions = Omit<
  IcebergServerOptions,
  'catalog' | 'closeCatalog' | 'delegatedRestCatalog' | 'sqlCatalog'
>;

export interface SQLiteCatalogServerOptions
  extends BuiltInCatalogServerOptions {
  database?: string | URL;
  warehouse: string | URL;
  fileIO?: WritableFileIO & CatalogFileIO;
  name?: string;
  busyTimeoutMs?: number;
  strictNamespaces?: boolean;
  allowCrossNamespaceRegistration?: boolean;
}

export interface PostgreSQLCatalogServerOptions
  extends BuiltInCatalogServerOptions {
  pool: import('iceberg-typescript/sql').PostgreSQLPool;
  warehouse: string | URL;
  fileIO?: WritableFileIO & CatalogFileIO;
  name?: string;
  strictNamespaces?: boolean;
  allowCrossNamespaceRegistration?: boolean;
  initialize?: boolean;
}

export type CatalogNodeRequestHandler = (
  request: IncomingMessage,
  response: ServerResponse,
) => Promise<void>;

/** Optional host metadata accepted by the Fetch request handler. */
export interface CatalogFetchRequestOptions {
  /** Trusted peer address used to scope failed-authentication limits. */
  clientAddress?: string;
}

export type CatalogFetchRequestHandler = (
  request: Request,
  options?: CatalogFetchRequestOptions,
) => Promise<Response>;

export interface IcebergCatalogServer {
  /** Node HTTP handler for mounting the catalog in an existing server. */
  handler: CatalogNodeRequestHandler;
  /** Fetch handler for Hono and other Fetch-based server frameworks. */
  fetch: CatalogFetchRequestHandler;
  listen(port?: number, host?: string): Promise<{
    address: string;
    family: string;
    port: number;
  }>;
  close(): Promise<void>;
  getMetrics(): {
    readonly requests: number;
    readonly failedRequests: number;
    readonly activeRequests: number;
    readonly activeSqlRequests: number;
  };
}
