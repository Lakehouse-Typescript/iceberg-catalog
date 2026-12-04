import { randomUUID } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  CatalogPrincipal,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import {
  HttpError,
  sendIcebergError,
  sendJson,
} from '../../shared/http-utils.js';
import {
  handleRestRequest,
} from '../rest/handler.js';
import { startCatalogRequestMetrics } from './metrics.js';
import { assertAllowedHost } from './host.js';
import { trackServerWork } from './state.js';
import type { ServerRuntimeState } from './state.js';
import { awaitWithSignal } from '../../shared/async-utils.js';
import {
  prepareIdempotencyRequest,
} from '../rest/idempotency.js';
import { assertNoEmptyPathSegments } from '../rest/route-utils.js';
import {
  validateWarehouseConfigSelection,
} from './warehouse-routing.js';
import { logError, logRequest } from './request-logging.js';
import { runWithCatalogChangeEventContext } from './change-event-context.js';
import { waitForResponseCompletion } from './response-lifecycle.js';

import type { RequestContext } from './request-context.js';
import { handleSqlRoute } from './sql-route.js';

const healthProbeSuccessTtlMs = 1_000;
const healthProbeFailureTtlMs = 250;
const healthProbeTimeoutMs = 5_000;

interface RequestLogContext {
  url: URL | undefined;
  clientDisconnected: boolean;
  updateTimeoutMs: (timeoutMs: number) => void;
}

async function healthCheck(
  catalogs: readonly IcebergServerOptions['catalog'][],
  state: ServerRuntimeState,
  response: ServerResponse,
  signal: AbortSignal,
): Promise<boolean> {
  let probe = state.healthProbe;
  if (
    !probe || (
      !state.healthProbePending && Date.now() >= state.healthProbeExpiresAt
    )
  ) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), healthProbeTimeoutMs);
    state.healthProbePending = true;
    probe = (async () => {
      try {
        const results = await Promise.all(catalogs.map(async (catalog) => {
          try {
            if (catalog.listNamespacesPage) {
              await awaitWithSignal(
                Promise.resolve(catalog.listNamespacesPage([], {
                  pageSize: 1,
                  pageToken: '',
                  signal: controller.signal,
                })),
                controller.signal,
              );
            } else {
              await awaitWithSignal(
                Promise.resolve(catalog.listNamespaces([], {
                  signal: controller.signal,
                })),
                controller.signal,
              );
            }
            return true;
          } catch {
            return false;
          }
        }));
        return results.every(Boolean);
      } catch {
        return false;
      } finally {
        clearTimeout(timeout);
      }
    })();
    state.healthProbe = probe;
    void probe.then((ready) => {
      if (state.healthProbe !== probe) {
        return;
      }
      state.healthProbePending = false;
      state.healthProbeExpiresAt = Date.now() + (
        ready ? healthProbeSuccessTtlMs : healthProbeFailureTtlMs
      );
    });
  }
  const ready = await awaitWithSignal(probe, signal);
  if (!ready) {
    throw new HttpError(
      503,
      'Catalog is unavailable',
      'ServiceUnavailableException',
    );
  }
  sendJson(response, 200, { status: 'ok' });
  return true;
}

async function principal(
  request: IncomingMessage,
  response: ServerResponse,
  options: IcebergServerOptions,
  signal: AbortSignal,
): Promise<CatalogPrincipal | undefined> {
  const identity = await awaitWithSignal(
    Promise.resolve(options.authenticate(request)),
    signal,
  );
  if (identity) {
    return identity;
  }
  request.pause();
  sendIcebergError(response, new HttpError(
    401,
    'Authentication is required',
    'NotAuthorizedException',
    undefined,
    true,
  ));
}

function authorizer(
  options: IcebergServerOptions,
  identity: CatalogPrincipal,
  request: IncomingMessage,
  signal: AbortSignal,
  warehouseId: string,
): ResourceAuthorizer {
  const authorize: ResourceAuthorizer = async (action, resource) => {
    const allowed = options.authorize
      ? await awaitWithSignal(
        Promise.resolve(options.authorize(
          identity,
          action,
          request,
          resource,
          warehouseId,
        )),
        signal,
      )
      : true;
    if (!allowed) {
      throw new HttpError(
        403,
        'This request is not allowed',
        'ForbiddenException',
      );
    }
  };
  return Object.assign(authorize, { principal: identity });
}

function sqlPath(url: URL, prefix: string | undefined): boolean {
  const parts = url.pathname.split('/').filter(Boolean);
  if (parts.shift() !== 'v1') {
    return false;
  }
  if (prefix && parts.shift() !== prefix) {
    return false;
  }
  return parts.length === 1 && parts[0] === 'sql';
}

async function dispatchRestRoute(
  request: IncomingMessage,
  response: ServerResponse,
  activeContext: RequestContext,
  requestId: string,
  identity: CatalogPrincipal,
  authorize: ResourceAuthorizer,
  url: URL,
  signal: AbortSignal,
  logContext: RequestLogContext,
): Promise<void> {
  const activeOptions = activeContext.options;
  const handled = await handleRestRequest(request, response, {
    options: activeOptions,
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
      activeOptions.limits?.http?.maxRequestBodyBytes ?? 4 * 1024 * 1024,
      signal,
      identity.subject,
    ),
    onError: (error) => {
      if (!logContext.clientDisconnected) {
        logError(activeOptions, requestId, request, url, error);
      }
    },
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

async function dispatchRequest(
  request: IncomingMessage,
  response: ServerResponse,
  controller: AbortController,
  requestId: string,
  context: RequestContext,
  shuttingDown: boolean,
  logContext: RequestLogContext,
): Promise<void> {
  const { options } = context;
  if (shuttingDown) {
    response.setHeader('Connection', 'close');
    throw new HttpError(
      503,
      'Catalog server is shutting down',
      'ServiceUnavailableException',
    );
  }
  let url: URL;
  try {
    url = new URL(request.url ?? '/', 'http://catalog.local');
  } catch {
    throw new HttpError(400, 'Invalid request URL');
  }
  logContext.url = url;
  assertNoEmptyPathSegments(url.pathname);
  if (url.pathname === '/health' && request.method === 'GET') {
    logContext.updateTimeoutMs(context.requestTimeoutMs);
    await healthCheck(
      context.healthCatalogs,
      context.state,
      response,
      controller.signal,
    );
    return;
  }
  assertAllowedHost(request, options);
  const identity = await principal(
    request,
    response,
    options,
    controller.signal,
  );
  if (!identity) {
    if (!logContext.clientDisconnected) {
      logError(
        options,
        requestId,
        request,
        logContext.url,
        new HttpError(
          401,
          'Authentication is required',
          'NotAuthorizedException',
        ),
      );
    }
    return;
  }
  const activeContext = context.resolveRuntime
    ? await context.resolveRuntime(request, controller.signal)
    : context;
  activeContext.state.activeRequests.add(controller);
  try {
    logContext.updateTimeoutMs(activeContext.requestTimeoutMs);
    const activeOptions = activeContext.options;
    validateWarehouseConfigSelection(
      activeContext.warehouseRoute,
      request,
      url,
    );
    const authorize = authorizer(
      activeOptions,
      identity,
      request,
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
      if (sqlPath(url, activeOptions.prefix) && request.method === 'POST') {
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
        requestId,
        identity,
        authorize,
        url,
        controller.signal,
        logContext,
      );
    });
  } finally {
    activeContext.state.activeRequests.delete(controller);
    activeContext.releaseRuntimeRequest?.();
  }
}

async function handleCatalogRequest(
  request: IncomingMessage,
  response: ServerResponse,
  context: RequestContext,
): Promise<void> {
  const { options, state, requestTimeoutMs } = context;
  const shuttingDown = state.closingOrClosed;
  const controller = new AbortController();
  const startedAt = performance.now();
  let responseTimeout: NodeJS.Timeout | undefined;
  let requestTimeout: NodeJS.Timeout | undefined;
  const abortForTimeout = () => {
    const error = new HttpError(
      504,
      'Request exceeded its time limit',
      'RequestTimeoutException',
    );
    controller.abort(error);
    responseTimeout = setTimeout(() => {
      if (!response.writableFinished && !response.destroyed) {
        response.destroy(error);
      }
    }, 1_000);
    responseTimeout.unref();
  };
  const updateTimeoutMs = (timeoutMs: number) => {
    if (requestTimeout) {
      clearTimeout(requestTimeout);
    }
    const remainingMs = Math.max(
      1,
      timeoutMs - (performance.now() - startedAt),
    );
    requestTimeout = setTimeout(abortForTimeout, remainingMs);
    requestTimeout.unref();
  };
  updateTimeoutMs(context.initialRequestTimeoutMs ?? requestTimeoutMs);
  state.activeRequests.add(controller);
  state.requestCount += 1;
  const requestId = randomUUID();
  const recordRequestMetrics = startCatalogRequestMetrics(request);
  response.setHeader('x-request-id', requestId);
  response.once('finish', () => {
    if (response.statusCode >= 500) {
      state.failedRequestCount += 1;
    }
    const durationMs = performance.now() - startedAt;
    recordRequestMetrics(
      response.statusCode,
      durationMs,
      response.statusCode >= 500,
    );
    logRequest(
      options,
      requestId,
      request.method ?? 'UNKNOWN',
      request.url ?? '/',
      response.statusCode,
      durationMs,
    );
  });
  const onRequestClose = () => {
    if (!request.complete) {
      logContext.clientDisconnected = true;
      controller.abort(new HttpError(400, 'Request body was interrupted'));
    }
  };
  const onResponseClose = () => {
    if (!response.writableFinished) {
      logContext.clientDisconnected = true;
      state.failedRequestCount += 1;
      controller.abort();
      recordRequestMetrics(
        response.headersSent ? response.statusCode : undefined,
        performance.now() - startedAt,
        true,
      );
    }
  };
  request.once('close', onRequestClose);
  response.once('close', onResponseClose);
  const logContext: RequestLogContext = {
    url: undefined,
    clientDisconnected: false,
    updateTimeoutMs,
  };
  try {
    await dispatchRequest(
      request,
      response,
      controller,
      requestId,
      context,
      shuttingDown,
      logContext,
    );
  } catch (error) {
    if (!logContext.clientDisconnected) {
      logError(options, requestId, request, logContext.url, error);
      if (!response.headersSent) {
        sendIcebergError(response, error);
      } else {
        response.destroy(error instanceof Error ? error : undefined);
      }
    }
  } finally {
    await waitForResponseCompletion(response);
    if (requestTimeout) {
      clearTimeout(requestTimeout);
    }
    if (responseTimeout) {
      clearTimeout(responseTimeout);
    }
    state.activeRequests.delete(controller);
    request.off('close', onRequestClose);
    response.off('close', onResponseClose);
  }
}

export function createRequestHandler(
  context: RequestContext,
): (request: IncomingMessage, response: ServerResponse) => Promise<void> {
  return (request, response) =>
    handleCatalogRequest(request, response, context);
}
