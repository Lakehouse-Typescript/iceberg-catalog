import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import {
  cacheRequestBody,
  HttpError,
  readBody,
} from '../../shared/http-utils.js';
import {
  handleSqlRequest,
  type SqlRequestContext,
} from '../sql/handler.js';
import { sendSqlError, sqlStatus } from '../sql/errors.js';
import { acquireSqlRequest, releaseSqlRequest } from './state.js';
import { logError } from './request-logging.js';
import type { RequestContext } from './request-context.js';

interface SqlRequestLogContext {
  url: URL | undefined;
  clientDisconnected: boolean;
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

async function readSqlRequestBody(
  request: IncomingMessage,
  response: ServerResponse,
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
    if (sqlStatus(responseError) >= 500) {
      logError(
        context.options,
        requestId,
        request,
        logContext.url,
        responseError,
        sqlStatus(responseError),
      );
    }
    sendSqlError(response, responseError);
    return false;
  }
}

export async function handleSqlRoute(
  request: IncomingMessage,
  response: ServerResponse,
  context: RequestContext,
  signal: AbortSignal,
  requestId: string,
  authorize: ResourceAuthorizer,
  logContext: SqlRequestLogContext,
): Promise<void> {
  let configuration: SqlRouteConfiguration;
  try {
    configuration = sqlRouteConfiguration(context);
  } catch (error) {
    if (sqlStatus(error) >= 500) {
      logError(
        context.options, requestId, request, logContext.url, error,
        sqlStatus(error),
      );
    }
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
    if (sqlStatus(responseError) >= 500) {
      logError(
        context.options,
        requestId,
        request,
        logContext.url,
        responseError,
        sqlStatus(responseError),
      );
    }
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
  try {
    await handleSqlRequest(request, response, {
      catalog: configuration.catalog,
      settings: configuration.settings,
      signal,
      authorize,
      backend: context.options.catalog,
      validateTable: context.validateTable,
      catalogLocationLock: context.options.catalogLocationLock,
      catalogLocationLockSet: context.options.catalogLocationLockSet,
      trackWork: sqlWork.track,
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
    });
  } finally {
    sqlWork.finish();
  }
}
