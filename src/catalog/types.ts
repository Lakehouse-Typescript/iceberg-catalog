import type {
  CreateMetadataOptions,
  Schema,
  TableMetadata,
} from 'iceberg-typescript/metadata';
import type { DeepReadonly, WritableFileIO } from 'iceberg-typescript';
import type {
  Namespace,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
  MetastoreTableMetadataChange,
  MetastoreViewMetadataChange,
  TableDropOptions,
  TableIdentifier,
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from 'iceberg-typescript/sql';
import type {
  RestMetricsReport,
  StorageCredential,
} from 'iceberg-typescript/rest';
import type {
  IcebergRestServerOptions,
} from 'iceberg-typescript/server';
import type {
  LocalFunctionResponse,
  ViewDefinition,
  ViewMetadata,
} from 'iceberg-typescript/catalog-metadata';
import type { FileIO } from 'iceberg-typescript/storage';
import type { IcebergLocalCatalog, SqlLimits } from 'iceberg-sql';
import type { IncomingMessage } from 'node:http';
import type {
  CatalogAuthorizationManagementOptions,
  CatalogTableEnrichmentLoader,
} from './management-types.js';
export type {
  CatalogAuditPrincipalResolver,
  CatalogAuthorizationManagementOptions,
  CatalogManagementAuthorizer,
  CatalogTableEnrichmentLoader,
} from './management-types.js';

export interface CatalogPageRequest {
  pageToken: string;
  pageSize: number;
  signal?: AbortSignal;
}

export interface CatalogPage<Value> {
  values: readonly Value[];
  nextPageToken: string | null;
}

export type CatalogMaintenancePolicyType =
  | 'system.snapshot-expiry'
  | 'system.orphan-file-removal'
  | 'system.data-compaction';

export type CatalogMaintenancePolicyScope =
  | { type: 'warehouse' }
  | { type: 'namespace'; namespace: Namespace }
  | { type: 'table'; identifier: TableIdentifier };

export type CatalogMaintenancePolicyValue = string | number | boolean;

export interface CatalogMaintenancePolicyContent {
  version: '1';
  enabled: boolean;
  config: Readonly<Record<string, CatalogMaintenancePolicyValue>>;
}

export interface CatalogMaintenancePolicy {
  id: string;
  type: CatalogMaintenancePolicyType;
  scope: CatalogMaintenancePolicyScope;
  content: CatalogMaintenancePolicyContent;
  updatedAt: number;
}

export interface CatalogMaintenancePolicyPage {
  values: readonly CatalogMaintenancePolicy[];
  nextPageToken: string | null;
}

export interface CatalogApplicableMaintenancePolicy {
  type: CatalogMaintenancePolicyType;
  enabled: boolean;
  config: Readonly<Record<string, CatalogMaintenancePolicyValue>>;
  appliedAt: CatalogMaintenancePolicyScope['type'];
  policyId: string;
  updatedAt: number;
}

export interface CatalogTaskQueueTypeStats {
  type: string;
  queued: number;
  ready: number;
  running: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  oldestReadyAt?: number;
}

export interface CatalogTaskQueueStats {
  catalogName: string;
  sampledAt: number;
  queued: number;
  ready: number;
  running: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  oldestReadyAt?: number;
  byType: readonly CatalogTaskQueueTypeStats[];
}

export interface CatalogMaintenancePolicyStore {
  putMaintenancePolicy(
    type: CatalogMaintenancePolicyType,
    scope: CatalogMaintenancePolicyScope,
    content: CatalogMaintenancePolicyContent,
  ): Promise<CatalogMaintenancePolicy>;
  getMaintenancePolicy(
    type: CatalogMaintenancePolicyType,
    scope: CatalogMaintenancePolicyScope,
  ): Promise<CatalogMaintenancePolicy | undefined> |
    CatalogMaintenancePolicy | undefined;
  deleteMaintenancePolicy(
    type: CatalogMaintenancePolicyType,
    scope: CatalogMaintenancePolicyScope,
  ): Promise<boolean> | boolean;
  listMaintenancePoliciesPage(options: {
    pageToken: string;
    pageSize: number;
  }): Promise<CatalogMaintenancePolicyPage> | CatalogMaintenancePolicyPage;
  getApplicableMaintenancePolicies(
    scope: CatalogMaintenancePolicyScope,
  ): Promise<readonly CatalogApplicableMaintenancePolicy[]> |
    readonly CatalogApplicableMaintenancePolicy[];
}

export interface CatalogTaskQueue {
  getTaskQueueStats?(): Promise<CatalogTaskQueueStats> | CatalogTaskQueueStats;
}

export interface CatalogScanPlanStore {
  put(
    planId: string,
    value: string,
    taskIds: readonly string[],
    expiresAt: number,
  ): Promise<void>;
  get(planId: string): Promise<string | undefined>;
  getTask(taskId: string): Promise<{
    planId: string;
    value: string;
  } | undefined>;
  delete(planId: string): Promise<void>;
}

export interface CatalogTableHandle {
  readonly metadata: DeepReadonly<TableMetadata>;
  readonly metadataLocation: string;
}

export interface CatalogTableLocation {
  readonly identifier: TableIdentifier;
  readonly metadataLocation: string | undefined;
  readonly location: string | undefined;
}

export interface CatalogViewHandle {
  readonly metadata: ViewMetadata;
  readonly metadataLocation: string;
}

export interface CatalogViewBackend {
  listViews(
    namespace: Namespace,
  ): readonly TableIdentifier[] | Promise<readonly TableIdentifier[]>;
  /** Return an ordered view page and listing-scoped continuation token. */
  listViewsPage?(
    namespace: Namespace,
    options: CatalogPageRequest,
  ): CatalogPage<TableIdentifier> | Promise<CatalogPage<TableIdentifier>>;
  loadView(
    identifier: TableIdentifier,
  ): CatalogViewHandle | Promise<CatalogViewHandle>;
  createView(
    identifier: TableIdentifier,
    definition: ViewDefinition,
  ): CatalogViewHandle | Promise<CatalogViewHandle>;
  registerView(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
  ): CatalogViewHandle | Promise<CatalogViewHandle>;
  commitViewMetadata(
    change: MetastoreViewMetadataChange,
  ): CatalogViewHandle | Promise<CatalogViewHandle>;
  renameView(
    from: TableIdentifier,
    to: TableIdentifier,
  ): void | Promise<void>;
  dropView(identifier: TableIdentifier): boolean | Promise<boolean>;
}

export interface CatalogFunctionBackend {
  listFunctions(
    namespace: Namespace,
  ): readonly TableIdentifier[] | Promise<readonly TableIdentifier[]>;
  /** Return an ordered function page and listing-scoped continuation token. */
  listFunctionsPage?(
    namespace: Namespace,
    options: CatalogPageRequest,
  ): CatalogPage<TableIdentifier> | Promise<CatalogPage<TableIdentifier>>;
  loadFunction(
    identifier: TableIdentifier,
  ): LocalFunctionResponse | Promise<LocalFunctionResponse>;
}

export interface SnapshotValidationDependency {
  readonly path: string;
  readonly version: string;
  readonly lastModifiedMs: number;
}

export interface FileVersion {
  readonly version: string;
  readonly lastModifiedMs: number;
}

export interface CatalogFileIO extends FileIO {
  /** Return a stable version for one object without listing its directory. */
  getFileVersion?(
    location: string,
    signal?: AbortSignal,
  ): Promise<FileVersion | undefined>;
}

export interface SnapshotValidationCacheEntry {
  readonly key: string;
  readonly dependencies: readonly SnapshotValidationDependency[];
}

export interface SnapshotValidationCache {
  /** Read cached manifest versions for the requested validation batches. */
  load(
    keys: readonly string[],
  ): Promise<ReadonlyMap<string, readonly SnapshotValidationDependency[]>>;
  save(
    entries: readonly SnapshotValidationCacheEntry[],
    maximumEntries: number,
  ): Promise<void>;
  /** Close resources owned by this store when its catalog server closes. */
  close?(): void | Promise<void>;
}

export interface CatalogRestIdempotencyStore {
  /**
   * Coordinate execution and replay for a REST mutation key. Concurrent calls
   * with the same key and fingerprint must execute at most once; a different
   * fingerprint for an unexpired key must be rejected. Persist replayable
   * status, headers, and body for lifetimeMs, and return a fresh Response for
   * each call. Keep timeout, throttling, and server-error responses retryable.
   */
  run(
    request: {
      readonly key: string;
      readonly scope: string;
      readonly fingerprint: string;
      readonly lifetimeMs: number;
    },
    execute: () => Promise<Response>,
  ): Promise<Response>;
}

export interface CatalogIdempotencyOptions {
  /** Store shared by requests that may retry the same mutation. */
  store: CatalogRestIdempotencyStore;
  /** ISO-8601 reuse window advertised through GET /v1/config. */
  keyLifetime?: string;
  /** Stable namespace when one store serves multiple catalogs. */
  scope?: string;
}

export interface CatalogMetricsReportContext {
  readonly request: IncomingMessage;
  readonly identifier: TableIdentifier;
  readonly report: RestMetricsReport;
  readonly signal: AbortSignal;
}

export type CatalogMetricsReporter = (
  context: CatalogMetricsReportContext,
) => void | Promise<void>;

export interface CatalogScanPlanningOptions {
  /** Shared store that enables deferred plan polling and task batches. */
  store?: CatalogScanPlanStore;
  /** Maximum number of file tasks returned in each deferred batch. */
  batchSize?: number;
  /** Deferred plan lifetime in milliseconds. Defaults to 30 minutes. */
  lifetimeMs?: number;
  /**
   * Default convention for incremental scan start snapshots. Defaults to true.
   */
  startSnapshotInclusive?: boolean;
}

export type CatalogStorageCredentialVendor = (context: {
  request: Request;
  identifier: TableIdentifier;
  metadata: DeepReadonly<TableMetadata>;
  access?: 'read-only' | 'read-write';
  planId?: string;
}) => Promise<readonly StorageCredential[]>;

export type CatalogStorageRequestSigner = NonNullable<
  IcebergRestServerOptions['signStorageRequest']
>;

export interface IcebergCatalogBackend
  extends
    Partial<CatalogViewBackend>,
    Partial<CatalogFunctionBackend>,
    Partial<CatalogMaintenancePolicyStore>,
    Partial<CatalogTaskQueue> {
  readonly name: string;
  readonly warehouse: string;
  listNamespaces(
    parent: Namespace,
    options?: { signal?: AbortSignal },
  ): readonly Namespace[] | Promise<readonly Namespace[]>;
  /** Return an ordered namespace page and listing-scoped continuation token. */
  listNamespacesPage?(
    parent: Namespace,
    options: CatalogPageRequest,
  ): CatalogPage<Namespace> | Promise<CatalogPage<Namespace>>;
  createNamespace(
    namespace: Namespace,
    properties?: Readonly<Record<string, string>>,
    options?: { signal?: AbortSignal },
  ): void | Promise<void>;
  loadNamespace(
    namespace: Namespace,
    options?: { signal?: AbortSignal },
  ): Record<string, string> | Promise<Record<string, string>>;
  updateNamespaceProperties(
    namespace: Namespace,
    change: NamespacePropertyUpdate,
    options?: { signal?: AbortSignal },
  ): NamespacePropertyResult | Promise<NamespacePropertyResult>;
  dropNamespace(
    namespace: Namespace,
    options?: { signal?: AbortSignal },
  ): boolean | Promise<boolean>;
  listTables(
    namespace: Namespace,
    options?: { signal?: AbortSignal },
  ): readonly TableIdentifier[] | Promise<readonly TableIdentifier[]>;
  /** Return an ordered table page and listing-scoped continuation token. */
  listTablesPage?(
    namespace: Namespace,
    options: CatalogPageRequest,
  ): CatalogPage<TableIdentifier> | Promise<CatalogPage<TableIdentifier>>;
  /** Required to publish tables with indexed location-overlap checks. */
  listTableLocations?(
    options?: { signal?: AbortSignal; overlappingLocation?: string },
  ): readonly CatalogTableLocation[] | Promise<readonly CatalogTableLocation[]>;
  loadTable(
    identifier: TableIdentifier,
    options?: { signal?: AbortSignal },
  ): Promise<CatalogTableHandle>;
  createTable(
    identifier: TableIdentifier,
    schema: Schema,
    options?: CreateMetadataOptions & {
      location?: string | URL;
      signal?: AbortSignal;
    },
  ): Promise<CatalogTableHandle>;
  registerTable(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
    options?: { signal?: AbortSignal },
  ): Promise<CatalogTableHandle>;
  renameTable(
    from: TableIdentifier,
    to: TableIdentifier,
    options?: { signal?: AbortSignal },
  ): void | Promise<void>;
  dropTable(
    identifier: TableIdentifier,
    options?: TableDropOptions,
    requestOptions?: { signal?: AbortSignal },
  ): boolean | Promise<boolean>;
  /** Detach a table from the catalog while preserving its metadata and data. */
  unregisterTable?(
    identifier: TableIdentifier,
  ): TableMetadataCommitResult | Promise<TableMetadataCommitResult>;
  /** Purge files with reads and deletes restricted to this table location. */
  purgeTableScoped?(
    identifier: TableIdentifier,
    tableLocation: string,
    options?: { signal?: AbortSignal },
  ): boolean | Promise<boolean>;
  commitTableMetadata(
    identifier: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: TableMetadataCommitOptions,
  ): Promise<TableMetadataCommitResult>;
  commitTableMetadataTransaction?(
    changes: readonly MetastoreTableMetadataChange[],
    options?: { signal?: AbortSignal | undefined },
  ): Promise<void>;
  reserveTableLocation?(
    identifier: TableIdentifier,
    metadata: TableMetadata,
  ): void | Promise<void>;
  releaseTableLocationReservation?(
    identifier: TableIdentifier,
    location: string,
  ): void | Promise<void>;
  /** Loads reserved metadata for staged-table credential refresh. */
  loadStagedTableMetadata?(
    identifier: TableIdentifier,
  ): TableMetadata | undefined | Promise<TableMetadata | undefined>;
  close?(): void | Promise<void>;
}

export interface CatalogPrincipal {
  readonly subject: string;
  readonly attributes?: Readonly<Record<string, string>>;
  readonly claims?: Readonly<Record<string, unknown>>;
}

export interface OidcJwtAuthenticatorOptions {
  readonly issuer: string;
  readonly audience: string | readonly string[];
  readonly algorithms?: readonly string[];
  readonly clockToleranceSeconds?: number;
  readonly jwksTimeoutMs?: number;
  /** Maps principal attribute names to verified token claim names. */
  readonly claimMapping?: Readonly<Record<string, string>>;
}

export type CatalogAction = 'read' | 'write';

export type Authenticate = (
  request: IncomingMessage,
) => CatalogPrincipal | undefined | Promise<CatalogPrincipal | undefined>;

export type Authorize = (
  principal: CatalogPrincipal,
  action: CatalogAction,
  request: IncomingMessage,
  resource: CatalogResource,
) => boolean | Promise<boolean>;

export type CatalogResource =
  | { readonly kind: 'catalog' }
  | { readonly kind: 'namespace'; readonly namespace: Namespace }
  | { readonly kind: 'table'; readonly identifier: TableIdentifier }
  | { readonly kind: 'view'; readonly identifier: TableIdentifier }
  | { readonly kind: 'function'; readonly identifier: TableIdentifier }
  | {
      readonly kind: 'sql';
      readonly namespace: Namespace;
      readonly query: string;
      readonly mode: 'query' | 'execute';
    };

export type ResourceAuthorizer = (
  action: CatalogAction,
  resource: CatalogResource,
) => Promise<void>;

export interface ServerLogEntry {
  readonly level: 'info' | 'warn' | 'error';
  readonly requestId: string;
  readonly method: string;
  readonly path: string;
  readonly status?: number;
  readonly durationMs?: number;
  readonly errorName?: string;
  readonly message?: string;
  readonly stack?: string;
}

export type ServerLogger = (entry: ServerLogEntry) => void;

export type CatalogLocationLock = <T>(
  signal: AbortSignal,
  action: () => Promise<T>,
  lockKey?: string | undefined,
) => Promise<T>;

export interface SqlServiceOptions {
  enabled?: boolean;
  writeEnabled?: boolean;
  defaultNamespace?: Namespace;
  limits?: SqlLimits;
  maxRequestBytes?: number;
  timeoutMs?: number;
  maxConcurrentRequests?: number;
  maxQueuedRequests?: number;
}

export interface IcebergServerOptions {
  catalog: IcebergCatalogBackend;
  sqlCatalog?: IcebergLocalCatalog;
  prefix?: string;
  authenticate: Authenticate;
  authorize?: Authorize;
  sql?: SqlServiceOptions;
  maxRequestBytes?: number;
  requestTimeoutMs?: number;
  shutdownTimeoutMs?: number;
  maxValidatedSnapshots?: number;
  /** The server closes this store during shutdown. */
  snapshotValidationCache?: SnapshotValidationCache;
  allowedHosts?: readonly string[];
  fileIO?: CatalogFileIO;
  logger?: ServerLogger;
  catalogLocationLock?: CatalogLocationLock;
  /** Enables REST retries with an atomic idempotency store. */
  idempotency?: CatalogIdempotencyOptions;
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
  closeCatalog?: boolean;
}

export interface SQLiteCatalogServerOptions
  extends Omit<IcebergServerOptions, 'catalog' | 'closeCatalog'> {
  database?: string | URL;
  warehouse: string | URL;
  fileIO?: WritableFileIO & CatalogFileIO;
  name?: string;
  busyTimeoutMs?: number;
  strictNamespaces?: boolean;
}

export interface PostgreSQLCatalogServerOptions
  extends Omit<IcebergServerOptions, 'catalog' | 'closeCatalog'> {
  pool: import('iceberg-typescript/sql').PostgreSQLPool;
  warehouse: string | URL;
  fileIO?: WritableFileIO & CatalogFileIO;
  name?: string;
  strictNamespaces?: boolean;
  initialize?: boolean;
}

export interface IcebergCatalogServer {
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
