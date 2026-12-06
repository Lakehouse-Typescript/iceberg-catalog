import type { IncomingMessage } from 'node:http';
import type { HttpStreamingResponse } from '../../shared/http-utils.js';
import type {
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import {
  cacheRequestBody,
  HttpError,
  readBody,
} from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import {
  handleSqlRequest,
  type SqlRequestContext,
  type SqlResponse,
} from '../sql/handler.js';
import { sendSqlError, sqlStatus } from '../sql/errors.js';
import { acquireSqlRequest, releaseSqlRequest } from './state.js';
import { logError } from './request-logging.js';
import type { RequestContext } from './request-context.js';
import { createServerFetchRequest } from '../rest/server-rest-bridge.js';
import { prepareIdempotencyRequest } from '../rest/idempotency.js';
import { runIdempotentResponse } from '../rest/response-capture.js';
import type { PreparedIdempotencyRequest } from '../rest/idempotency.js';
import type { SqlReadRestrictionsLoader } from '../sql/sql-table-policy.js';

interface SqlRequestLogContext {
  url: URL | undefined;
  clientDisconnected: boolean;
}

function logSqlServerError(
  context: RequestContext,
  requestId: string,
  request: IncomingMessage,
  url: URL | undefined,
  error: unknown,
): void {
  const status = sqlStatus(error);
  if (status < 500) {
    return;
  }
  logError(context.options, requestId, request, url, error, status);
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

interface SqlRouteConfiguration {
  catalog: NonNullable<IcebergServerOptions['sqlCatalog']>;
  maximumSqlRequests: number;
  maximumQueuedSqlRequests: number;
  maximumRequestBytes: number;
  settings: SqlRequestContext['settings'];
}

function sqlRouteConfiguration(context: RequestContext): SqlRouteConfiguration {
  const { options } = context;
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
  const sqlLimits = options.limits?.sql;
  const inheritedRequestLimit = sqlLimits?.maxRequestBodyBytes ??
    options.limits?.http?.maxRequestBodyBytes;
  return {
    catalog: options.sqlCatalog,
    maximumSqlRequests: sqlLimits?.maxConcurrentRequests ?? 8,
    maximumQueuedSqlRequests: sqlLimits?.maxQueuedRequests ?? 32,
    maximumRequestBytes: inheritedRequestLimit ?? 1024 * 1024,
    settings: {
      ...(options.sql?.writeEnabled !== undefined && {
        writeEnabled: options.sql.writeEnabled,
      }),
      ...(options.sql?.defaultNamespace !== undefined && {
        defaultNamespace: options.sql.defaultNamespace,
      }),
      ...(sqlLimits?.query && { limits: sqlLimits.query }),
      timeoutMs: sqlLimits?.timeoutMs ?? 30_000,
      ...(inheritedRequestLimit !== undefined && {
        maxRequestBytes: inheritedRequestLimit,
      }),
    },
  };
}

function createSqlReadRestrictionsLoader(
  request: IncomingMessage,
  maximumRequestBytes: number,
  loadTableEnrichment: NonNullable<
    RequestContext['options']['loadTableEnrichment']
  >,
): SqlReadRestrictionsLoader {
  return async ({ identifier, metadata, metadataLocation, signal }) => {
    const body = await readBody(request, maximumRequestBytes, signal);
    const enrichment = await loadTableEnrichment({
      request: createServerFetchRequest({ request, signal }, body),
      identifier,
      metadata,
      ...(metadataLocation !== undefined && { metadataLocation }),
    });
    return enrichment.readRestrictions;
  };
}

async function readSqlRequestBody(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  context: RequestContext,
  signal: AbortSignal,
  requestId: string,
  logContext: SqlRequestLogContext,
  maximumRequestBytes: number,
): Promise<boolean> {
  try {
    cacheRequestBody(
      request,
      await readBody(request, maximumRequestBytes, signal),
    );
    return true;
  } catch (error) {
    if (response.destroyed) {
      return false;
    }
    const reason: unknown = signal.reason;
    const abortError = signal.aborted && reason instanceof HttpError
      ? reason
      : undefined;
    const responseError = abortError ?? error;
    if (signal.aborted && !abortError) {
      return false;
    }
    logSqlServerError(
      context,
      requestId,
      request,
      logContext.url,
      responseError,
    );
    sendSqlError(response, responseError);
    return false;
  }
}

interface SqlHandlerRequest {
  readonly signal: AbortSignal;
  readonly requestId: string;
  readonly authorize: ResourceAuthorizer;
  readonly logContext: SqlRequestLogContext;
  readonly track: <T>(work: Promise<T>) => Promise<T>;
}

function sqlHandlerContext(
  request: IncomingMessage,
  context: RequestContext,
  configuration: SqlRouteConfiguration,
  { signal, requestId, authorize, logContext, track }: SqlHandlerRequest,
): Parameters<typeof handleSqlRequest>[2] {
  const loadTableEnrichment = context.options.loadTableEnrichment;
  return {
    catalog: configuration.catalog,
    settings: configuration.settings,
    signal,
    authorize,
    backend: context.options.catalog,
    ...(context.options.fileIO && { fileIO: context.options.fileIO }),
    ...(context.options.softDelete !== undefined && {
      softDelete: context.options.softDelete,
    }),
    validateTable: context.validateTable,
    catalogLocationLock: context.options.catalogLocationLock,
    catalogLocationLockSet: context.options.catalogLocationLockSet,
    ...(loadTableEnrichment && {
      loadReadRestrictions: createSqlReadRestrictionsLoader(
        request,
        configuration.maximumRequestBytes,
        loadTableEnrichment,
      ),
    }),
    trackWork: track,
    onError: (error) => {
      if (!logContext.clientDisconnected) {
        logError(
          context.options,
          requestId,
          request,
          logContext.url,
          error,
          sqlStatus(error),
        );
      }
    },
  };
}

/**
 * SQL mutations answered as one JSON document take part in REST
 * idempotency, so a client that retries a write after a lost response gets
 * the first answer instead of a second write. Queries are safe to rerun.
 */
async function prepareSqlIdempotency(
  request: IncomingMessage,
  idempotencyContext: RequestContext['idempotency'],
  maximumRequestBytes: number,
  signal: AbortSignal,
  principalSubject: string,
): Promise<PreparedIdempotencyRequest | undefined> {
  if (
    !idempotencyContext ||
    request.headers['idempotency-key'] === undefined ||
    (request.headers.accept ?? '').includes('application/x-ndjson')
  ) {
    return undefined;
  }
  let mode: unknown;
  try {
    const body: unknown = JSON.parse(
      (await readBody(request, maximumRequestBytes, signal)).toString('utf8'),
    );
    mode = isRecord(body) ? body['mode'] : undefined;
  } catch {
    return undefined;
  }
  if (mode !== 'execute') {
    return undefined;
  }
  return prepareIdempotencyRequest(
    request,
    idempotencyContext,
    maximumRequestBytes,
    signal,
    principalSubject,
  );
}

interface SqlRoutePreparation {
  configuration: SqlRouteConfiguration;
  idempotencyContext: RequestContext['idempotency'];
  idempotencyRequest: PreparedIdempotencyRequest | undefined;
}

async function prepareSqlRouteRequest(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  context: RequestContext,
  signal: AbortSignal,
  requestId: string,
  logContext: SqlRequestLogContext,
  principalSubject: string,
): Promise<SqlRoutePreparation | undefined> {
  let configuration: SqlRouteConfiguration;
  try {
    configuration = sqlRouteConfiguration(context);
  } catch (error) {
    logSqlServerError(context, requestId, request, logContext.url, error);
    sendSqlError(response, error);
    return;
  }
  if (!await readSqlRequestBody(
    request,
    response,
    context,
    signal,
    requestId,
    logContext,
    configuration.maximumRequestBytes,
  )) {
    return;
  }
  const idempotencyContext = context.idempotency;
  let idempotencyRequest: PreparedIdempotencyRequest | undefined;
  try {
    idempotencyRequest = await prepareSqlIdempotency(
      request,
      idempotencyContext,
      configuration.maximumRequestBytes,
      signal,
      principalSubject,
    );
  } catch (error) {
    sendSqlError(response, error);
    return;
  }
  return { configuration, idempotencyContext, idempotencyRequest };
}

export async function handleSqlRoute(
  request: IncomingMessage,
  response: HttpStreamingResponse,
  context: RequestContext,
  signal: AbortSignal,
  requestId: string,
  authorize: ResourceAuthorizer,
  logContext: SqlRequestLogContext,
  principalSubject: string,
): Promise<void> {
  const prepared = await prepareSqlRouteRequest(
    request,
    response,
    context,
    signal,
    requestId,
    logContext,
    principalSubject,
  );
  if (!prepared) {
    return;
  }
  const { configuration, idempotencyContext, idempotencyRequest } = prepared;
  let acquired: boolean;
  try {
    acquired = await acquireSqlRequest(
      context.state,
      configuration.maximumSqlRequests,
      configuration.maximumQueuedSqlRequests,
      signal,
    );
  } catch (error) {
    if (response.destroyed) {
      return;
    }
    const reason: unknown = signal.reason;
    if (signal.aborted && !(reason instanceof HttpError)) {
      return;
    }
    const responseError = signal.aborted ? reason : error;
    logSqlServerError(
      context,
      requestId,
      request,
      logContext.url,
      responseError,
    );
    sendSqlError(response, responseError);
    return;
  }
  if (!acquired) {
    response.setHeader('Retry-After', '1');
    sendSqlError(response, new HttpError(
      429,
      'The SQL request queue is full',
      'TooManyRequestsException',
    ));
    return;
  }
  const sqlWork = createSqlWorkCounter(() =>
    releaseSqlRequest(context.state));
  const run = (target: SqlResponse) => handleSqlRequest(
    request,
    target,
    sqlHandlerContext(request, context, configuration, {
      signal, requestId, authorize, logContext, track: sqlWork.track,
    }),
  );
  try {
    if (idempotencyRequest) {
      if (!idempotencyContext) {
        throw new HttpError(
          500,
          'SQL idempotency context is unavailable',
          'InternalServerErrorException',
        );
      }
      await runIdempotentResponse(
        idempotencyContext,
        idempotencyRequest,
        response,
        signal,
        run,
      );
    } else {
      await run(response);
    }
  } catch (error) {
    if (signal.aborted || response.headersSent) {
      throw error;
    }
    logError(context.options, requestId, request, logContext.url, error,
      sqlStatus(error));
    sendSqlError(response, error);
  } finally {
    sqlWork.finish();
  }
}
