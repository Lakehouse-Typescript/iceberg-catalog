import type {
  CreateMetadataOptions,
  Schema,
  TableMetadata,
} from 'iceberg-typescript/metadata';
import type { DeepReadonly } from 'iceberg-typescript';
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
} from 'iceberg-typescript/rest';
import type {
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
} from 'iceberg-typescript/server';
import type {
  LocalFunctionResponse,
  ViewDefinition,
  ViewMetadata,
} from 'iceberg-typescript/catalog-metadata';
import type { FileIO } from 'iceberg-typescript/storage';
import type { IncomingMessage } from 'node:http';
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
  | 'system.data-compaction'
  | 'system.manifest-rewrite'
  | 'system.position-delete-rewrite'
  | 'system.equality-delete-conversion'
  | 'system.dangling-delete-removal';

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

export interface CatalogNamespaceLocation {
  readonly namespace: Namespace;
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
  /** Return every view identifier when the backend can index the catalog. */
  listViewsAcrossCatalog?(
    options?: { signal?: AbortSignal },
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
  /** Canonical storage path used as the validation cache key. */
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

export type CatalogStorageCredentialVendor = NonNullable<
  IcebergRestServerOptions['loadStorageCredentials']
>;

export type CatalogStorageRequestSigner = NonNullable<
  IcebergRestServerOptions['signStorageRequest']
>;

export interface IcebergCatalogBackend
  extends
    Partial<CatalogViewBackend>,
    Partial<CatalogFunctionBackend>,
    Partial<CatalogMaintenancePolicyStore>,
    Partial<CatalogTaskQueue>,
    Partial<Pick<
      IcebergRestServerCatalog,
      | 'softDeleteTabular'
      | 'listDeletedTabularsPage'
      | 'restoreDeletedTabular'
      | 'purgeExpiredDeletedTabulars'
    >> {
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
  listNamespaceLocations?(
    options?: { signal?: AbortSignal; limit?: number },
  ): readonly CatalogNamespaceLocation[] |
    Promise<readonly CatalogNamespaceLocation[]>;
  listNamespaceLocationProperties?(
    options?: { signal?: AbortSignal; limit?: number },
  ): readonly CatalogNamespaceLocation[] |
    Promise<readonly CatalogNamespaceLocation[]>;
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
    options?: {
      signal?: AbortSignal;
      overlappingLocation?: string;
      identifier?: TableIdentifier;
    },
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
    options?: {
      signal?: AbortSignal;
      /** Replace the registered metadata pointer when the table exists. */
      overwrite?: boolean;
      /** Run against the exact metadata read, before it is published. */
      validate?: (
        metadata: TableMetadata,
        metadataLocation: string,
      ) => Promise<void>;
    },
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
  /** Accepted JWT `typ` values, compared without case. Defaults to RFC 9068. */
  readonly acceptedTokenTypes?: readonly string[];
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
  warehouseId?: string,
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

export interface ResourceAuthorizer {
  (action: CatalogAction, resource: CatalogResource): Promise<void>;
  /** Authenticated identity bound to this request's authorizer. */
  readonly principal?: CatalogPrincipal;
}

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
  mode?: 'shared' | 'exclusive',
) => Promise<T>;

export interface CatalogLocationLockRequest {
  readonly key: string;
  readonly mode: 'shared' | 'exclusive';
}

export type CatalogLocationLockSet = <T>(
  signal: AbortSignal,
  action: () => Promise<T>,
  locks: readonly CatalogLocationLockRequest[],
) => Promise<T>;

export interface SqlServiceOptions {
  enabled?: boolean;
  writeEnabled?: boolean;
  defaultNamespace?: Namespace;
}

export type {
  CatalogDelegatedRestCatalog,
  CatalogHttpLimits,
  CatalogMetadataLimits,
  CatalogRestLimits,
  CatalogServerLimits,
  CatalogSqlLimits,
  IcebergCatalogServer,
  IcebergServerOptions,
  PostgreSQLCatalogServerOptions,
  SQLiteCatalogServerOptions,
} from './server-types.js';
