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
  TableDropOptions,
  TableIdentifier,
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from 'iceberg-typescript/sql';
import type { WritableFileIO } from 'iceberg-typescript';
import type { FileIO } from 'iceberg-typescript/storage';
import type { IcebergLocalCatalog, SqlLimits } from 'iceberg-sql';
import type { IncomingMessage } from 'node:http';

export interface CatalogTableHandle {
  readonly metadata: DeepReadonly<TableMetadata>;
  readonly metadataLocation: string;
}

export interface IcebergCatalogBackend {
  readonly name: string;
  readonly warehouse: string;
  listNamespaces(
    parent: Namespace,
    options?: { signal?: AbortSignal },
  ): readonly Namespace[] | Promise<readonly Namespace[]>;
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
  commitTableMetadata(
    identifier: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: TableMetadataCommitOptions,
  ): Promise<TableMetadataCommitResult>;
  close?(): void | Promise<void>;
}

export interface CatalogPrincipal {
  readonly subject: string;
  readonly attributes?: Readonly<Record<string, string>>;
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
  | {
      readonly kind: 'sql';
      readonly namespace: Namespace;
      readonly query: string;
      readonly mode: 'query' | 'execute';
    };

export interface ServerLogEntry {
  readonly level: 'info' | 'error';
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
) => Promise<T>;

export interface SqlServiceOptions {
  enabled?: boolean;
  writeEnabled?: boolean;
  defaultNamespace?: Namespace;
  limits?: SqlLimits;
  maxRequestBytes?: number;
  timeoutMs?: number;
  maxConcurrentRequests?: number;
}

export interface IcebergServerOptions {
  catalog: IcebergCatalogBackend;
  sqlCatalog?: IcebergLocalCatalog;
  prefix?: string;
  authenticate: Authenticate;
  authorize?: Authorize;
  sql?: SqlServiceOptions;
  maxRequestBytes?: number;
  allowedHosts?: readonly string[];
  fileIO?: FileIO;
  logger?: ServerLogger;
  catalogLocationLock?: CatalogLocationLock;
  closeCatalog?: boolean;
}

export interface SQLiteCatalogServerOptions
  extends Omit<IcebergServerOptions, 'catalog' | 'closeCatalog'> {
  database?: string | URL;
  warehouse: string | URL;
  fileIO?: WritableFileIO;
  name?: string;
  busyTimeoutMs?: number;
  strictNamespaces?: boolean;
}

export interface PostgreSQLCatalogServerOptions
  extends Omit<IcebergServerOptions, 'catalog' | 'closeCatalog'> {
  pool: import('iceberg-typescript/sql').PostgreSQLPool;
  warehouse: string | URL;
  fileIO?: WritableFileIO;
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
