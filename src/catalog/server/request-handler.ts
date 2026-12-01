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
  createPageSnapshotCache,
  handleRestRequest,
} from '../rest/handler.js';
import type { PageSnapshotCache } from '../rest/handler.js';
import { handleSqlRequest } from '../sql/handler.js';
import { sendSqlError } from '../sql/errors.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { startCatalogRequestMetrics } from './metrics.js';
import { assertAllowedHost } from './host.js';
import { acquireSqlRequest, releaseSqlRequest } from './state.js';
import type { ServerRuntimeState } from './state.js';
import { awaitWithSignal } from '../../shared/async-utils.js';
import {
  createIdempotencyContext,
  prepareIdempotencyRequest,
} from '../rest/idempotency.js';
import type { CatalogIdempotencyContext } from '../rest/idempotency.js';
import {
  validateWarehouseConfigSelection,
} from './warehouse-routing.js';
import type { WarehouseRouteContext } from './warehouse-routing.js';
import { logError, logRequest } from './request-logging.js';
import { runWithCatalogChangeEventContext } from './change-event-context.js';

const healthProbeSuccessTtlMs = 1_000;
const healthProbeFailureTtlMs = 250;
const healthProbeTimeoutMs = 5_000;

interface RequestContext {
  options: IcebergServerOptions;
  state: ServerRuntimeState;
  validateTable: TableMetadataValidator;
  pageSnapshots: PageSnapshotCache;
  serverRestHandler: ((
    request: Request,
    authorize: ResourceAuthorizer,
  ) => Promise<Response>) | undefined;
  requestTimeoutMs: number;
  idempotency: CatalogIdempotencyContext | undefined;
  warehouseRoute: WarehouseRouteContext | undefined;
}

interface RequestLogContext {
  url: URL | undefined;
}

function createSqlWorkCounter(onIdle: () => void): {
  track: <T>(work: Promise<T>) => Promise<T>;
  finish: () => void;
} {
  let pending = 0;
  let finished = false;
  let released = false;
  const releaseWhenIdle = () => {
    if (finished && pending === 0 && !released) {
      released = true;
      onIdle();
    }
  };
  return {
    track<T>(work: Promise<T>): Promise<T> {
      pending += 1;
      void work.then(
        () => {
          pending -= 1;
          releaseWhenIdle();
        },
        () => {
          pending -= 1;
          releaseWhenIdle();
        },
      );
      return work;
    },
    finish() {
      finished = true;
      releaseWhenIdle();
    },
  };
}

async function healthCheck(
  options: IcebergServerOptions,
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
        if (options.catalog.listNamespacesPage) {
          await awaitWithSignal(
            Promise.resolve(options.catalog.listNamespacesPage([], {
              pageSize: 1,
              pageToken: '',
              signal: controller.signal,
            })),
            controller.signal,
          );
        } else {
          await awaitWithSignal(
            Promise.resolve(options.catalog.listNamespaces([], {
              signal: controller.signal,
            })),
            controller.signal,
          );
        }
        return true;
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
  sendIcebergError(response, new HttpError(
    401,
    'Authentication is required',
    'NotAuthorizedException',
  ));
}

function authorizer(
  options: IcebergServerOptions,
  identity: CatalogPrincipal,
  request: IncomingMessage,
  signal: AbortSignal,
): ResourceAuthorizer {
  return async (action, resource) => {
    const allowed = options.authorize
      ? await awaitWithSignal(
        Promise.resolve(options.authorize(identity, action, request, resource)),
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

async function handleSqlRoute(
  request: IncomingMessage,
  response: ServerResponse,
  context: RequestContext,
  signal: AbortSignal,
  requestId: string,
  authorize: ResourceAuthorizer,
  logContext: RequestLogContext,
): Promise<void> {
  const { options, state, validateTable } = context;
  if (options.sql?.enabled === false) {
    throw new HttpError(404, 'SQL endpoint is disabled', 'NotFoundException');
  }
  if (!options.sqlCatalog) {
    throw new HttpError(
      503,
      'A SQL-compatible catalog adapter is required',
      'ServiceUnavailableException',
    );
  }
  const maximumSqlRequests = options.sql?.maxConcurrentRequests ?? 8;
  const maximumQueuedSqlRequests = options.sql?.maxQueuedRequests ?? 32;
  const acquired = await acquireSqlRequest(
    state,
    maximumSqlRequests,
    maximumQueuedSqlRequests,
    signal,
  );
  if (!acquired) {
    response.setHeader('Retry-After', '1');
    sendSqlError(response, new HttpError(
      429,
      'The SQL request queue is full',
      'TooManyRequestsException',
    ));
    return;
  }
  const sqlWork = createSqlWorkCounter(() => releaseSqlRequest(state));
  const sqlOptions = { ...options.sql };
  delete sqlOptions.maxQueuedRequests;
  const inheritedRequestLimit = options.sql?.maxRequestBytes ??
    options.maxRequestBytes;
  const settings = {
    ...sqlOptions,
    timeoutMs: options.sql?.timeoutMs ?? 30_000,
    maxConcurrentRequests: maximumSqlRequests,
    ...(inheritedRequestLimit !== undefined && {
      maxRequestBytes: inheritedRequestLimit,
    }),
  };
  try {
    await handleSqlRequest(request, response, {
      catalog: options.sqlCatalog,
      settings,
      signal,
      authorize,
      backend: options.catalog,
      validateTable,
      catalogLocationLock: options.catalogLocationLock,
      trackWork: sqlWork.track,
      onError: (error) =>
        logError(options, requestId, request, logContext.url, error),
    });
  } finally {
    sqlWork.finish();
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
  const url = new URL(request.url ?? '/', 'http://catalog.local');
  logContext.url = url;
  assertAllowedHost(request, options);
  if (url.pathname === '/health' && request.method === 'GET') {
    await healthCheck(options, context.state, response, controller.signal);
    return;
  }
  const identity = await principal(
    request,
    response,
    options,
    controller.signal,
  );
  if (!identity) {
    return;
  }
  validateWarehouseConfigSelection(context.warehouseRoute, request, url);
  const authorize = authorizer(
    options,
    identity,
    request,
    controller.signal,
  );
  await runWithCatalogChangeEventContext({
    principal: { id: identity.subject },
    request: {
      id: requestId,
      method: request.method ?? 'UNKNOWN',
      path: url.pathname,
    },
  }, async () => {
    if (sqlPath(url, options.prefix) && request.method === 'POST') {
      await handleSqlRoute(
        request,
        response,
        context,
        controller.signal,
        requestId,
        authorize,
        logContext,
      );
      return;
    }
    const handled = await handleRestRequest(request, response, {
      options,
      pageSnapshots: context.pageSnapshots,
      signal: controller.signal,
      principal: identity,
      authorize,
      validateTable: context.validateTable,
      idempotency: context.idempotency,
      serverRestHandler: context.serverRestHandler,
      idempotencyRequest: await prepareIdempotencyRequest(
        request,
        context.idempotency,
        options.maxRequestBytes ?? 4 * 1024 * 1024,
        controller.signal,
      ),
      onError: (error) => logError(options, requestId, request, url, error),
    });
    if (!handled) {
      throw new HttpError(404, 'Route not found', 'NotFoundException');
    }
  });
}

async function handleCatalogRequest(
  request: IncomingMessage,
  response: ServerResponse,
  context: RequestContext,
): Promise<void> {
  const { options, state, requestTimeoutMs } = context;
  const shuttingDown = state.closingOrClosed;
  const controller = new AbortController();
  const requestTimeout = setTimeout(() => controller.abort(new HttpError(
    504,
    'Request exceeded its time limit',
    'RequestTimeoutException',
  )), requestTimeoutMs);
  requestTimeout.unref();
  state.activeRequests.add(controller);
  state.requestCount += 1;
  const requestId = randomUUID();
  const startedAt = performance.now();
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
      controller.abort();
    }
  };
  const onResponseClose = () => {
    if (!response.writableFinished) {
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
  const logContext: RequestLogContext = { url: undefined };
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
    logError(options, requestId, request, logContext.url, error);
    if (!response.headersSent) {
      sendIcebergError(response, error);
    } else {
      response.destroy(error instanceof Error ? error : undefined);
    }
  } finally {
    clearTimeout(requestTimeout);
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

export function createRequestContext(
  options: IcebergServerOptions,
  state: ServerRuntimeState,
  requestTimeoutMs: number,
  validateTable: RequestContext['validateTable'],
  serverRestHandler?: RequestContext['serverRestHandler'],
  warehouseRoute?: RequestContext['warehouseRoute'],
  pageSnapshots: PageSnapshotCache = createPageSnapshotCache(),
): RequestContext {
  return {
    options,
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
