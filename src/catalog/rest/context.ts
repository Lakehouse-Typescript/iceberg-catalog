import type { IncomingMessage } from 'node:http';
import type { HttpResponseWriter } from '../../shared/http-utils.js';
import type {
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import type { PageSnapshotCache } from './pagination.js';
import type {
  CatalogIdempotencyContext,
  PreparedIdempotencyRequest,
} from './idempotency.js';
import type { CatalogServerRuntimeConfig } from '../server/runtime-config.js';

export type CatalogServerRestHandler = (
  request: Request,
  authorize: ResourceAuthorizer,
  onError: (error: unknown) => void,
) => Promise<Response>;

export interface NamespaceRouteContext {
  request: IncomingMessage;
  response: HttpResponseWriter;
  options: IcebergServerOptions;
  runtimeConfig?: CatalogServerRuntimeConfig;
  pageSnapshots: PageSnapshotCache;
  url: URL;
  path: string[];
  maximumBytes: number;
  signal: AbortSignal;
  authorize: ResourceAuthorizer;
  validateTable: TableMetadataValidator;
  idempotency: CatalogIdempotencyContext | undefined;
  idempotencyRequest: PreparedIdempotencyRequest | undefined;
  serverRestHandler: CatalogServerRestHandler | undefined;
  onError: (error: unknown) => void;
  trackWork: <T>(work: Promise<T>) => Promise<T>;
}

export type TableRegistrationContext = Pick<
  NamespaceRouteContext, 'authorize' | 'validateTable' | 'signal' | 'onError'
> & {
  options: Pick<
    IcebergServerOptions,
    'catalog' | 'fileIO' | 'softDelete' | 'catalogLocationLock' |
      'catalogLocationLockSet'
  >;
};
