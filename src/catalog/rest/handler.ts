import type { IncomingMessage } from 'node:http';
import type { HttpStreamingResponse } from '../../shared/http-utils.js';
import type {
  CatalogPrincipal,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { sendIcebergError } from '../../shared/http-utils.js';
import {
  createPageSnapshotCache,
} from './pagination.js';
import type { PageSnapshotCache } from './pagination.js';
import type {
  CatalogServerRestHandler,
  NamespaceRouteContext,
} from './context.js';
import { namespaceRoute } from './namespace-route.js';
import { hasResourceAuthorization } from '../access-control.js';
import { renameTableRoute } from './rename-table.js';
import { renameViewRoute } from './namespace-views.js';
import { transactionsRoute } from './transactions.js';
import { maintenanceManagementRoute } from './maintenance-management.js';
import { deletedTabularManagementRoute } from
  './deleted-tabular-management.js';
import {
  authorizationManagementRoute,
} from './authorization-management.js';
import { pathSegments, sendConfig, withPrefix } from './route-utils.js';
import type {
  CatalogIdempotencyContext,
  PreparedIdempotencyRequest,
} from './idempotency.js';

export { createPageSnapshotCache };
export type { PageSnapshotCache };

export interface RestRequestContext {
  options: IcebergServerOptions;
  url: URL;
  pageSnapshots: PageSnapshotCache;
  signal: AbortSignal;
  principal: CatalogPrincipal;
  authorize: ResourceAuthorizer;
  validateTable: TableMetadataValidator;
  onError: (error: unknown) => void;
  trackWork: <T>(work: Promise<T>) => Promise<T>;
  onWarehouseManagementAction?: (reference: string) => void;
  idempotency: CatalogIdempotencyContext | undefined;
  idempotencyRequest: PreparedIdempotencyRequest | undefined;
  serverRestHandler: CatalogServerRestHandler | undefined;
}

export async function handleRestRequest(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  context: RestRequestContext,
): Promise<boolean> {
  try {
    if (context.options.authorizationManagement) {
      if (await authorizationManagementRoute({
        request,
        response,
        url: context.url,
        options: context.options,
        principal: context.principal,
        authorize: context.authorize,
        signal: context.signal,
        ...(context.onWarehouseManagementAction && {
          onWarehouseManagementAction: context.onWarehouseManagementAction,
        }),
      })) {
        return true;
      }
    }
    if (context.url.pathname.startsWith('/management/v1/warehouse')) {
      const managementContext = {
        request,
        response,
        url: context.url,
        options: context.options,
        principal: context.principal,
        authorize: context.authorize,
        signal: context.signal,
      };
      if (await deletedTabularManagementRoute(managementContext)) {
        return true;
      }
      if (await maintenanceManagementRoute(managementContext)) {
        return true;
      }
    }
    const parsed = pathSegments(request, context.url);
    return await handleParsedRoute(
      request,
      response,
      context,
      parsed.path,
      parsed.url,
    );
  } catch (error) {
    context.onError(error);
    sendIcebergError(response, error);
    return true;
  }
}

async function handleParsedRoute(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  context: RestRequestContext,
  unprefixedPath: string[],
  url: URL,
): Promise<boolean> {
  const { options } = context;
  if (isConfigRoute(unprefixedPath, request)) {
    if (hasResourceAuthorization(options)) {
      await context.authorize('read', { kind: 'catalog' });
    }
    sendConfig(response, options);
    return true;
  }
  const path = withPrefix(unprefixedPath, options.prefix);
  const maximumBytes = options.limits?.http?.maxRequestBodyBytes ??
    4 * 1024 * 1024;
  if (path[0] === 'sql' && request.method === 'POST') {
    return false;
  }
  const routeContext: NamespaceRouteContext = {
    request,
    response,
    options,
    pageSnapshots: context.pageSnapshots,
    url,
    path,
    maximumBytes,
    signal: context.signal,
    authorize: context.authorize,
    validateTable: context.validateTable,
    idempotency: context.idempotency,
    idempotencyRequest: context.idempotencyRequest,
    serverRestHandler: context.serverRestHandler,
    onError: context.onError,
    trackWork: context.trackWork,
  };
  if (await transactionsRoute(routeContext)) {
    return true;
  }
  if (await renameTableRoute(routeContext)) {
    return true;
  }
  if (await renameViewRoute(routeContext)) {
    return true;
  }
  if (path[0] === 'namespaces') {
    await namespaceRoute(routeContext);
    return true;
  }
  return false;
}

function isConfigRoute(
  path: readonly string[],
  request: IncomingMessage,
): boolean {
  return path.length === 1 && path[0] === 'config' &&
    request.method === 'GET';
}
