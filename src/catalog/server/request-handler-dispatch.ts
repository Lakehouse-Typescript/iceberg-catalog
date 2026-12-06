import type { IncomingMessage } from 'node:http';
import type { CatalogPrincipal } from '../types.js';
import { hasResourceAuthorization } from '../access-control.js';
import {
  createAllowAllResourceAuthorizer,
  createResourceAuthorizer,
} from './request-authorization.js';
import { hasSharedBearerAuthorization } from '../auth-policy.js';
import { createServerFetchRequest } from '../rest/server-rest-bridge.js';
import {
  dispatchRestRoute,
  isSqlRequestPath,
} from './request-dispatch.js';
import type { HttpStreamingResponse } from '../../shared/http-utils.js';
import type { RequestContext } from './request-context.js';
import { sendConfig } from '../rest/route-utils.js';
import { validateWarehouseConfigSelection } from './warehouse-routing.js';
import { logError } from './request-logging.js';
import { runWithCatalogChangeEventContext } from './change-event-context.js';
import { handleSqlRoute } from './sql-route.js';

export interface RequestLogContext {
  url: URL | undefined;
  clientDisconnected: boolean;
  updateTimeoutMs: (timeoutMs: number) => void;
}

export async function dispatchActiveRequest(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  controller: AbortController,
  requestId: string,
  activeContext: RequestContext,
  identity: CatalogPrincipal,
  url: URL,
  logContext: RequestLogContext,
): Promise<void> {
  logContext.updateTimeoutMs(activeContext.requestTimeoutMs);
  const activeOptions = activeContext.options;
  validateWarehouseConfigSelection(
    activeContext.warehouseRoute,
    request,
    url,
  );
  if (
    request.method === 'GET' && url.pathname === '/v1/config' &&
    !hasResourceAuthorization(activeOptions)
  ) {
    sendConfig(
      response,
      activeOptions,
      activeContext.runtimeConfig,
    );
    return;
  }
  const authorize = !hasResourceAuthorization(activeOptions) &&
      hasSharedBearerAuthorization(activeOptions.authenticate)
    ? createAllowAllResourceAuthorizer(activeOptions, identity)
    : createResourceAuthorizer(
      activeOptions,
      identity,
      createServerFetchRequest({ request, signal: controller.signal }),
      controller.signal,
      activeContext.warehouseRoute?.id ?? activeOptions.catalog.name,
    );
  await runWithCatalogChangeEventContext({
    principal: { id: identity.subject },
    request: {
      id: requestId,
      method: request.method ?? 'UNKNOWN',
      path: url.pathname,
    },
  }, async () => {
    if (
      isSqlRequestPath(url, activeOptions.prefix) && request.method === 'POST'
    ) {
      await handleSqlRoute(
        request,
        response,
        activeContext,
        controller.signal,
        requestId,
        authorize,
        logContext,
        identity.subject,
      );
      return;
    }
    await dispatchRestRoute(
      request,
      response,
      activeContext,
      identity,
      authorize,
      url,
      controller.signal,
      (error) => {
        if (!logContext.clientDisconnected) {
          logError(activeOptions, requestId, request, url, error);
        }
      },
    );
  });
}
