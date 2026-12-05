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
import type { CatalogGrantResource } from './management-types.js';
import type {
  CatalogAction,
  CatalogPrincipal,
  CatalogResource,
} from './auth-types.js';
export type {
  Authenticate,
  Authorize,
  CatalogAction,
  CatalogAuthorizationContext,
  CatalogPrincipal,
  CatalogResource,
  OidcJwtAuthenticatorOptions,
} from './auth-types.js';
export type {
  CatalogLocationLock,
  CatalogLocationLockRequest,
  CatalogLocationLockSet,
  ServerLogEntry,
  ServerLogger,
} from './runtime-types.js';
export type {
  CatalogAuthorizationAuditEvent,
  CatalogAuthorizationAuditStore,
  CatalogAuthorizationPrincipal,
  CatalogAuditPrincipalResolver,
  CatalogAuthorizationManagementOptions,
  CatalogGrant,
  CatalogGrantManagementStore,
  CatalogGrantResource,
  CatalogGrantStore,
  CatalogGrantSubject,
  CatalogManagementAction,
  CatalogManagementAuthorizationContext,
  CatalogManagementAuthorizer,
  CatalogRegistry,
  CatalogRegistryProject,
  CatalogRegistryWarehouse,
  CatalogRole,
  CatalogRoleStore,
  CatalogTableEnrichment,
  CatalogTableResponseContext,
  CatalogTableEnrichmentLoader,
} from './management-types.js';

export type CatalogAwaitable<Value> = Value | Promise<Value>;

export interface CatalogRequestOptions {
  readonly signal?: AbortSignal;
}

export interface CatalogPageRequest extends CatalogRequestOptions {
  pageToken: string;
  pageSize: number;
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
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<CatalogMaintenancePolicy>;
  getMaintenancePolicy(
    type: CatalogMaintenancePolicyType,
    scope: CatalogMaintenancePolicyScope,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<CatalogMaintenancePolicy | undefined>;
  deleteMaintenancePolicy(
    type: CatalogMaintenancePolicyType,
    scope: CatalogMaintenancePolicyScope,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<boolean>;
  listMaintenancePoliciesPage(options: {
    pageToken: string;
    pageSize: number;
  } & CatalogRequestOptions): CatalogAwaitable<CatalogMaintenancePolicyPage>;
  getApplicableMaintenancePolicies(
    scope: CatalogMaintenancePolicyScope,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<readonly CatalogApplicableMaintenancePolicy[]>;
}

export interface CatalogTaskQueue {
  getTaskQueueStats?(
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<CatalogTaskQueueStats>;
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
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<readonly TableIdentifier[]>;
  /** Return every view identifier when the backend can index the catalog. */
  listViewsAcrossCatalog?(
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<readonly TableIdentifier[]>;
  /** Return an ordered view page and listing-scoped continuation token. */
  listViewsPage?(
    namespace: Namespace,
    options: CatalogPageRequest,
  ): CatalogAwaitable<CatalogPage<TableIdentifier>>;
  loadView(
    identifier: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<CatalogViewHandle>;
  createView(
    identifier: TableIdentifier,
    definition: ViewDefinition,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<CatalogViewHandle>;
  registerView(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<CatalogViewHandle>;
  commitViewMetadata(
    change: MetastoreViewMetadataChange,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<CatalogViewHandle>;
  renameView(
    from: TableIdentifier,
    to: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<void>;
  dropView(
    identifier: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<boolean>;
}

export interface CatalogFunctionBackend {
  listFunctions(
    namespace: Namespace,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<readonly TableIdentifier[]>;
  /** Return an ordered function page and listing-scoped continuation token. */
  listFunctionsPage?(
    namespace: Namespace,
    options: CatalogPageRequest,
  ): CatalogAwaitable<CatalogPage<TableIdentifier>>;
  loadFunction(
    identifier: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<LocalFunctionResponse>;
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
  readonly request: Request;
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
      | 'listDeletedTabularsOverlappingLocations'
      | 'restoreDeletedTabular'
      | 'purgeExpiredDeletedTabulars'
    >> {
  readonly name: string;
  readonly warehouse: string;
  listNamespaces(
    parent: Namespace,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<readonly Namespace[]>;
  /** Return an ordered namespace page and listing-scoped continuation token. */
  listNamespacesPage?(
    parent: Namespace,
    options: CatalogPageRequest,
  ): CatalogAwaitable<CatalogPage<Namespace>>;
  listNamespaceLocations?(
    options?: CatalogRequestOptions & { limit?: number },
  ): CatalogAwaitable<readonly CatalogNamespaceLocation[]>;
  listNamespaceLocationProperties?(
    options?: CatalogRequestOptions & { limit?: number },
  ): CatalogAwaitable<readonly CatalogNamespaceLocation[]>;
  createNamespace(
    namespace: Namespace,
    properties?: Readonly<Record<string, string>>,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<void>;
  loadNamespace(
    namespace: Namespace,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<Record<string, string>>;
  updateNamespaceProperties(
    namespace: Namespace,
    change: NamespacePropertyUpdate,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<NamespacePropertyResult>;
  dropNamespace(
    namespace: Namespace,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<boolean>;
  listTables(
    namespace: Namespace,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<readonly TableIdentifier[]>;
  /** Return an ordered table page and listing-scoped continuation token. */
  listTablesPage?(
    namespace: Namespace,
    options: CatalogPageRequest,
  ): CatalogAwaitable<CatalogPage<TableIdentifier>>;
  /** Check table existence without loading its metadata when supported. */
  tableExists?(
    identifier: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<boolean>;
  /** Required to publish tables with indexed location-overlap checks. */
  listTableLocations?(
    options?: CatalogRequestOptions & {
      overlappingLocation?: string;
      identifier?: TableIdentifier;
    },
  ): CatalogAwaitable<readonly CatalogTableLocation[]>;
  loadTable(
    identifier: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<CatalogTableHandle>;
  createTable(
    identifier: TableIdentifier,
    schema: Schema,
    options?: CreateMetadataOptions & CatalogRequestOptions & {
      location?: string | URL;
    },
  ): CatalogAwaitable<CatalogTableHandle>;
  registerTable(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
    options?: CatalogRequestOptions & {
      /** Replace the registered metadata pointer when the table exists. */
      overwrite?: boolean;
      /** Run against the exact metadata read, before it is published. */
      validate?: (
        metadata: TableMetadata,
        metadataLocation: string,
      ) => Promise<void>;
    },
  ): CatalogAwaitable<CatalogTableHandle>;
  renameTable(
    from: TableIdentifier,
    to: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<void>;
  dropTable(
    identifier: TableIdentifier,
    options?: TableDropOptions,
  ): CatalogAwaitable<boolean>;
  /** Detach a table from the catalog while preserving its metadata and data. */
  unregisterTable?(
    identifier: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<TableMetadataCommitResult>;
  /** Purge files with reads and deletes restricted to this table location. */
  purgeTableScoped?(
    identifier: TableIdentifier,
    tableLocation: string,
    options?: CatalogRequestOptions & {
      /** Ensure purge uses the metadata pointer read before acquiring locks. */
      expectedMetadataLocation?: string;
    },
  ): CatalogAwaitable<boolean>;
  commitTableMetadata(
    identifier: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: TableMetadataCommitOptions,
  ): CatalogAwaitable<TableMetadataCommitResult>;
  commitTableMetadataTransaction?(
    changes: readonly MetastoreTableMetadataChange[],
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<void>;
  reserveTableLocation?(
    identifier: TableIdentifier,
    metadata: TableMetadata,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<void>;
  releaseTableLocationReservation?(
    identifier: TableIdentifier,
    location: string,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<void>;
  /** Loads reserved metadata for staged-table credential refresh. */
  loadStagedTableMetadata?(
    identifier: TableIdentifier,
    options?: CatalogRequestOptions,
  ): CatalogAwaitable<TableMetadata | undefined>;
  close?(options?: CatalogRequestOptions): CatalogAwaitable<void>;
}

export interface ResourceAuthorizer {
  (
    action: CatalogAction,
    resource: CatalogResource,
    grantAction?: string,
  ): Promise<void>;
  /** Authenticated identity bound to this request's authorizer. */
  readonly principal?: CatalogPrincipal;
  /** Remove grants after a resource is dropped or detached. */
  removeResourceGrants?(
    resource: CatalogGrantResource,
  ): Promise<void>;
  /** Move grants after a resource is renamed. */
  renameResourceGrants?(
    from: CatalogGrantResource,
    to: CatalogGrantResource,
  ): Promise<void>;
}

export interface SqlServiceOptions {
  enabled?: boolean;
  writeEnabled?: boolean;
  defaultNamespace?: Namespace;
}

export type {
  CatalogDelegatedRestCatalog,
  CatalogFetchRequestHandler,
  CatalogFetchRequestOptions,
  CatalogHttpLimits,
  CatalogLockingOptions,
  CatalogMetadataLimits,
  CatalogRestLimits,
  CatalogServerLimits,
  CatalogSqlLimits,
  CatalogNodeRequestHandler,
  IcebergCatalogServer,
  IcebergServerOptions,
  PostgreSQLCatalogServerOptions,
  SQLiteCatalogServerOptions,
} from './server-types.js';
