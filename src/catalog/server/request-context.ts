import type { IncomingMessage } from 'node:http';
import type {
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { createPageSnapshotCache } from '../rest/handler.js';
import type { PageSnapshotCache } from '../rest/handler.js';
import { createIdempotencyContext } from '../rest/idempotency.js';
import type { CatalogIdempotencyContext } from '../rest/idempotency.js';
import type { ServerRuntimeState } from './state.js';
import type { WarehouseRouteContext } from './warehouse-routing.js';

export interface RequestContext {
  options: IcebergServerOptions;
  healthCatalogs: readonly IcebergServerOptions['catalog'][];
  state: ServerRuntimeState;
  validateTable: TableMetadataValidator;
  pageSnapshots: PageSnapshotCache;
  serverRestHandler: ((
    request: Request,
    authorize: ResourceAuthorizer,
    onError: (error: unknown) => void,
  ) => Promise<Response>) | undefined;
  requestTimeoutMs: number;
  initialRequestTimeoutMs?: number;
  idempotency: CatalogIdempotencyContext | undefined;
  warehouseRoute: WarehouseRouteContext | undefined;
  resolveRuntime?: (
    request: IncomingMessage,
    signal: AbortSignal,
  ) => Promise<RequestContext>;
  onWarehouseManagementAction?: (reference: string) => void;
  releaseRuntimeRequest?: () => void;
}

export function createRequestContext(
  options: IcebergServerOptions,
  state: ServerRuntimeState,
  requestTimeoutMs: number,
  validateTable: TableMetadataValidator,
  serverRestHandler?: RequestContext['serverRestHandler'],
  warehouseRoute?: RequestContext['warehouseRoute'],
  healthCatalogs: RequestContext['healthCatalogs'] = [options.catalog],
  pageSnapshots: PageSnapshotCache = createPageSnapshotCache(
    options.pageTokenEncryptionKey,
  ),
): RequestContext {
  return {
    options,
    healthCatalogs,
    state,
    requestTimeoutMs,
    validateTable,
    pageSnapshots,
    serverRestHandler,
    warehouseRoute,
    idempotency: createIdempotencyContext(
      options.catalog.warehouse,
      options.idempotency,
    ),
  };
}
