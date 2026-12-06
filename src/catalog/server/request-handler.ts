import { randomUUID } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  CatalogPrincipal,
  IcebergServerOptions,
} from '../types.js';
import {
  HttpError,
  icebergStatus,
  sendIcebergError,
  sendJson,
} from '../../shared/http-utils.js';
import type { HttpStreamingResponse } from '../../shared/http-utils.js';
import { hasResourceAuthorization } from '../access-control.js';
import {
  createAllowAllResourceAuthorizer,
  createResourceAuthorizer,
  isPromiseLike,
} from './request-authorization.js';
import {
  authenticateSharedBearerHeader,
  hasSharedBearerAuthorization,
} from '../auth-policy.js';
import { createServerFetchRequest } from '../rest/server-rest-bridge.js';
import {
  dispatchRestRoute,
  isSqlRequestPath,
} from './request-dispatch.js';
import { startCatalogRequestMetrics } from './metrics.js';
import { assertAllowedHost } from './host.js';
import type { ServerRuntimeState } from './state.js';
import { awaitWithSignal } from '../../shared/async-utils.js';
import {
  assertNoEmptyPathSegments,
  sendConfig,
} from '../rest/route-utils.js';
import {
  validateWarehouseConfigSelection,
} from './warehouse-routing.js';
import { logError, logRequest } from './request-logging.js';
import { runWithCatalogChangeEventContext } from './change-event-context.js';
import { waitForResponseCompletion } from './response-lifecycle.js';
import {
  AuthenticationFailureLimiter,
  authenticationCredential,
} from './authentication-failure-limiter.js';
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
  response: HttpStreamingResponse,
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
  response: HttpStreamingResponse,
  options: IcebergServerOptions,
  signal: AbortSignal,
  authenticationFailures: AuthenticationFailureLimiter,
): Promise<CatalogPrincipal> {
  const now = Date.now();
  const credential = authenticationCredential(request);
  if (credential !== undefined) {
    const retryAfter = authenticationFailures.retryAfterSeconds(
      request,
      credential,
      now,
    );
    if (retryAfter !== undefined) {
      request.pause();
      response.setHeader('retry-after', retryAfter);
      throw new HttpError(
        429,
        'Too many failed authentication attempts',
        'TooManyRequestsException',
        undefined,
        true,
      );
    }
  }
  let identity: CatalogPrincipal | undefined;
  try {
    signal.throwIfAborted();
    const authorization = request.headers.authorization;
    const authentication = hasSharedBearerAuthorization(options.authenticate)
      ? authenticateSharedBearerHeader(
        options.authenticate,
        Array.isArray(authorization)
          ? authorization.join(', ')
          : authorization,
      )
      : options.authenticate(createServerFetchRequest({ request, signal }));
    identity = isPromiseLike(authentication)
      ? await awaitWithSignal(Promise.resolve(authentication), signal)
      : authentication;
    signal.throwIfAborted();
  } catch (error) {
    if (credential !== undefined) {
      authenticationFailures.recordAttempt(
        request,
        credential,
        Date.now(),
        icebergStatus(error) === 401,
      );
    }
    throw error;
  }
  if (identity) {
    return identity;
  }
  if (credential !== undefined) {
    authenticationFailures.recordAttempt(
      request,
      credential,
      Date.now(),
      true,
    );
  }
  request.pause();
  throw new HttpError(
    401,
    'Authentication is required',
    'NotAuthorizedException',
    undefined,
    true,
  );
}

async function dispatchRequest(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  controller: AbortController,
  requestId: string,
  context: RequestContext,
  shuttingDown: boolean,
  logContext: RequestLogContext,
  authenticationFailures: AuthenticationFailureLimiter,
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
  assertAllowedHost(request, options);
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
  const identity = await principal(
    request,
    response,
    options,
    controller.signal,
    authenticationFailures,
  );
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
        isSqlRequestPath(url, activeOptions.prefix) &&
        request.method === 'POST'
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
  } finally {
    activeContext.state.activeRequests.delete(controller);
    activeContext.releaseRuntimeRequest?.();
  }
}

function reportRequestFailure(
  options: IcebergServerOptions,
  requestId: string,
  request: IncomingMessage,
  response: HttpStreamingResponse,
  logContext: RequestLogContext,
  error: unknown,
): void {
  if (logContext.clientDisconnected) {
    return;
  }
  logError(options, requestId, request, logContext.url, error);
  if (!response.headersSent) {
    sendIcebergError(response, error);
  } else {
    response.destroy(error instanceof Error ? error : undefined);
  }
}

function createRequestTimeoutManager(
  controller: AbortController,
  response: HttpStreamingResponse,
  startedAt: number,
): {
  updateTimeoutMs(timeoutMs: number): void;
  clear(): void;
} {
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
  return {
    updateTimeoutMs(timeoutMs) {
      if (requestTimeout) {
        clearTimeout(requestTimeout);
      }
      const remainingMs = Math.max(
        1,
        timeoutMs - (performance.now() - startedAt),
      );
      requestTimeout = setTimeout(abortForTimeout, remainingMs);
      requestTimeout.unref();
    },
    clear() {
      if (requestTimeout) {
        clearTimeout(requestTimeout);
      }
      if (responseTimeout) {
        clearTimeout(responseTimeout);
      }
    },
  };
}

async function handleCatalogRequest(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  context: RequestContext,
  authenticationFailures: AuthenticationFailureLimiter,
  onController?: (controller: AbortController) => void,
): Promise<void> {
  const { options, state, requestTimeoutMs } = context;
  const shuttingDown = state.closingOrClosed;
  const controller = new AbortController();
  onController?.(controller);
  const startedAt = performance.now();
  const timeouts = createRequestTimeoutManager(
    controller,
    response,
    startedAt,
  );
  timeouts.updateTimeoutMs(
    context.initialRequestTimeoutMs ?? requestTimeoutMs,
  );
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
      logContext.url ?? request.url ?? '/',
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
    updateTimeoutMs: (timeoutMs) => timeouts.updateTimeoutMs(timeoutMs),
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
      authenticationFailures,
    );
  } catch (error) {
    reportRequestFailure(
      options,
      requestId,
      request,
      response,
      logContext,
      error,
    );
  } finally {
    await waitForResponseCompletion(response);
    timeouts.clear();
    state.activeRequests.delete(controller);
    request.off('close', onRequestClose);
    response.off('close', onResponseClose);
  }
}

export function createRequestHandler(
  context: RequestContext,
  authenticationFailures = new AuthenticationFailureLimiter(),
): (request: IncomingMessage, response: ServerResponse) => Promise<void> {
  return (request, response) =>
    handleCatalogRequest(
      request,
      response,
      context,
      authenticationFailures,
    );
}

export { handleCatalogRequest };
