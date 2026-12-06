import type { IncomingMessage } from 'node:http';
import type { HttpStreamingResponse } from '../../shared/http-utils.js';
import type { CatalogPrincipal, ResourceAuthorizer } from '../types.js';
import { HttpError } from '../../shared/http-utils.js';
import { handleRestRequest } from '../rest/handler.js';
import { prepareIdempotencyRequest } from '../rest/idempotency.js';
import { trackServerWork } from './state.js';
import type { RequestContext } from './request-context.js';
import { httpRequestBodyLimit } from '../request-limits.js';

export function isSqlRequestPath(
  url: URL,
  prefix: string | undefined,
): boolean {
  const parts = url.pathname.split('/').filter(Boolean);
  if (parts.shift() !== 'v1') {
    return false;
  }
  if (prefix && parts.shift() !== prefix) {
    return false;
  }
  return parts.length === 1 && parts[0] === 'sql';
}

export async function dispatchRestRoute(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  activeContext: RequestContext,
  identity: CatalogPrincipal,
  authorize: ResourceAuthorizer,
  url: URL,
  signal: AbortSignal,
  onError: (error: unknown) => void,
): Promise<void> {
  const activeOptions = activeContext.options;
  const handled = await handleRestRequest(request, response, {
    options: activeOptions,
    runtimeConfig: activeContext.runtimeConfig,
    url,
    pageSnapshots: activeContext.pageSnapshots,
    signal,
    principal: identity,
    authorize,
    validateTable: activeContext.validateTable,
    idempotency: activeContext.idempotency,
    serverRestHandler: activeContext.serverRestHandler,
    idempotencyRequest: await prepareIdempotencyRequest(
      request,
      activeContext.idempotency,
      httpRequestBodyLimit(activeContext.runtimeConfig),
      signal,
      identity.subject,
    ),
    onError,
    trackWork: (work) => trackServerWork(activeContext.state, work),
    ...(activeContext.onWarehouseManagementAction && {
      onWarehouseManagementAction:
        activeContext.onWarehouseManagementAction,
    }),
  });
  if (!handled) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
}
