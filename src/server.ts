import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { randomUUID } from 'node:crypto';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  HttpError,
  icebergStatus,
  sendIcebergError,
  sendJson,
} from './http-utils.js';
import { handleRestRequest } from './rest/handler.js';
import { handleSqlRequest } from './sql/handler.js';
import { createTableMetadataValidator } from './metadata-guard.js';
import type {
  CatalogAction,
  CatalogPrincipal,
  CatalogResource,
  IcebergCatalogServer,
  IcebergServerOptions,
} from './types.js';

function normalizeHost(value: string): string | undefined {
  try {
    const hostname = new URL(`http://${value}`).hostname.toLowerCase();
    return hostname.startsWith('[') && hostname.endsWith(']')
      ? hostname.slice(1, -1)
      : hostname.replace(/\.$/u, '');
  } catch {
    return;
  }
}

function assertAllowedHost(
  request: IncomingMessage,
  options: IcebergServerOptions,
): void {
  const supplied = request.headers.host;
  const hostname = supplied && normalizeHost(supplied);
  const allowed = (options.allowedHosts ?? [
    'localhost',
    '127.0.0.1',
    '::1',
  ]).map(normalizeHost).filter((value): value is string => value !== undefined);
  if (!hostname || !allowed.includes(hostname)) {
    throw new HttpError(421, 'Host is not allowed', 'MisdirectedRequestException');
  }
}

async function principal(
  request: IncomingMessage,
  response: ServerResponse,
  options: IcebergServerOptions,
): Promise<CatalogPrincipal | undefined> {
  const identity = await options.authenticate(request);
  if (!identity) {
    sendIcebergError(response, new HttpError(
      401,
      'Authentication is required',
      'NotAuthorizedException',
    ));
    return;
  }
  return identity;
}

export type ResourceAuthorizer = (
  action: CatalogAction,
  resource: CatalogResource,
) => Promise<void>;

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

export function createIcebergServer(
  options: IcebergServerOptions,
): IcebergCatalogServer {
  if (options.sql?.maxConcurrentRequests !== undefined &&
    (!Number.isSafeInteger(options.sql.maxConcurrentRequests) ||
      options.sql.maxConcurrentRequests < 1 ||
      options.sql.maxConcurrentRequests > 1024)) {
    throw new TypeError('SQL maxConcurrentRequests must be a positive integer');
  }
  if (options.sql?.timeoutMs !== undefined &&
    (!Number.isSafeInteger(options.sql.timeoutMs) || options.sql.timeoutMs < 1 ||
      options.sql.timeoutMs > 2_147_483_647)) {
    throw new TypeError('SQL timeoutMs must be a positive integer');
  }
  for (const [key, value] of Object.entries(options.sql?.limits ?? {})) {
    if (!Number.isSafeInteger(value) || value < 1) {
      throw new TypeError(`SQL ${key} must be a positive integer`);
    }
  }
  for (const [key, value] of Object.entries({
    maxRequestBytes: options.maxRequestBytes,
    sqlMaxRequestBytes: options.sql?.maxRequestBytes,
  })) {
    if (value !== undefined && (!Number.isSafeInteger(value) || value < 1)) {
      throw new TypeError(`${key} must be a positive integer`);
    }
  }
  if (options.allowedHosts !== undefined &&
    (!options.allowedHosts.length ||
      options.allowedHosts.some((host) => normalizeHost(host) === undefined))) {
    throw new TypeError('allowedHosts must contain valid host names');
  }
  const activeRequests = new Set<AbortController>();
  let activeSqlRequests = 0;
  let requestCount = 0;
  let failedRequestCount = 0;
  let closePromise: Promise<void> | undefined;
  const validateTable = createTableMetadataValidator(
    options.catalog.warehouse,
    options.fileIO ?? localFileIO,
  );
  const httpServer = createServer(async (request, response) => {
    const controller = new AbortController();
    activeRequests.add(controller);
    requestCount += 1;
    const requestId = randomUUID();
    const startedAt = performance.now();
    response.setHeader('x-request-id', requestId);
    response.once('finish', () => {
      if (response.statusCode >= 500) {
        failedRequestCount += 1;
      }
      logRequest(
        options,
        requestId,
        request.method ?? 'UNKNOWN',
        request.url ?? '/',
        response.statusCode,
        performance.now() - startedAt,
      );
    });
    const onAborted = () => controller.abort();
    const onResponseClose = () => {
      if (!response.writableEnded) {
        controller.abort();
      }
    };
    request.once('aborted', onAborted);
    response.once('close', onResponseClose);

    let url: URL | undefined;
    try {
      url = new URL(request.url ?? '/', 'http://catalog.local');
      assertAllowedHost(request, options);
      if (url.pathname === '/health' && request.method === 'GET') {
        sendJson(response, 200, { status: 'ok' });
        return;
      }
      const isSql = sqlPath(url, options.prefix);
      const who = await principal(request, response, options);
      if (!who) {
        return;
      }
      const authorize: ResourceAuthorizer = async (action, resource) => {
        if (options.authorize &&
          !(await options.authorize(who, action, request, resource))) {
          throw new HttpError(
            403,
            'This request is not allowed',
            'ForbiddenException',
          );
        }
      };
      if (isSql && request.method === 'POST') {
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
        if (activeSqlRequests >= maximumSqlRequests) {
          sendJson(response, 429, {
            error: {
              code: 'LIMIT_EXCEEDED',
              message: 'The SQL request concurrency limit has been reached',
            },
          });
          return;
        }
        activeSqlRequests += 1;
        const inheritedRequestLimit = options.sql?.maxRequestBytes ??
          options.maxRequestBytes;
        const sqlSettings = {
          ...options.sql,
          timeoutMs: options.sql?.timeoutMs ?? 30_000,
          maxConcurrentRequests: maximumSqlRequests,
          ...(inheritedRequestLimit !== undefined && {
            maxRequestBytes: inheritedRequestLimit,
          }),
        };
        try {
          await handleSqlRequest(
            request,
            response,
            options.sqlCatalog,
            sqlSettings,
            controller.signal,
            authorize,
            options.catalog,
            validateTable,
            options.catalogLocationLock,
            (error) => logError(options, requestId, request, url, error),
          );
        } finally {
          activeSqlRequests -= 1;
        }
        return;
      }
      if (await handleRestRequest(
        request,
        response,
        options,
        controller.signal,
        authorize,
        validateTable,
        (error) => logError(options, requestId, request, url, error),
      )) {
        return;
      }
      throw new HttpError(404, 'Route not found', 'NotFoundException');
    } catch (error) {
      logError(options, requestId, request, url, error);
      if (!response.headersSent) {
        sendIcebergError(response, error);
      } else {
        response.destroy(error instanceof Error ? error : undefined);
      }
    } finally {
      activeRequests.delete(controller);
      request.off('aborted', onAborted);
      response.off('close', onResponseClose);
    }
  });

  return {
    listen(port = 8181, host = '127.0.0.1') {
      return new Promise((resolve, reject) => {
        const onError = (error: Error) => {
          httpServer.off('listening', onListening);
          reject(error);
        };
        const onListening = () => {
          httpServer.off('error', onError);
          const address = httpServer.address() as AddressInfo | null;
          if (!address || typeof address === 'string') {
            reject(new Error('The HTTP server has no network address'));
            return;
          }
          resolve({
            address: address.address,
            family: address.family,
            port: address.port,
          });
        };
        httpServer.once('error', onError);
        httpServer.once('listening', onListening);
        httpServer.listen(port, host);
      });
    },
    close() {
      closePromise ??= (async () => {
        const errors: unknown[] = [];
        if (httpServer.listening) {
          const stopped = new Promise<void>((resolve, reject) => {
            httpServer.close((error) => error ? reject(error) : resolve());
          });
          for (const controller of activeRequests) {
            controller.abort(new Error('Catalog server is closing'));
          }
          httpServer.closeAllConnections();
          try {
            await stopped;
          } catch (error) {
            errors.push(error);
          }
        }
        if (options.closeCatalog) {
          try {
            await options.catalog.close?.();
          } catch (error) {
            errors.push(error);
          }
        }
        if (errors.length === 1) {
          throw errors[0];
        }
        if (errors.length > 1) {
          throw new AggregateError(errors, 'Catalog server shutdown failed');
        }
      })();
      return closePromise;
    },
    getMetrics() {
      return {
        requests: requestCount,
        failedRequests: failedRequestCount,
        activeRequests: activeRequests.size,
        activeSqlRequests,
      };
    },
  };
}

function logRequest(
  options: IcebergServerOptions,
  requestId: string,
  method: string,
  rawPath: string,
  status: number,
  durationMs: number,
): void {
  let path = '/';
  try {
    path = new URL(rawPath, 'http://catalog.local').pathname;
  } catch {
    // Keep malformed paths out of logs while retaining the request ID.
  }
  const entry = {
    level: 'info' as const,
    requestId,
    method,
    path,
    status,
    durationMs: Math.round(durationMs * 100) / 100,
  };
  try {
    if (options.logger) {
      options.logger(entry);
    } else {
      process.stderr.write(JSON.stringify(entry) + '\n');
    }
  } catch {
    // Logging failures must not affect the response lifecycle.
  }
}

function logError(
  options: IcebergServerOptions,
  requestId: string,
  request: IncomingMessage,
  url: URL | undefined,
  error: unknown,
): void {
  const status = icebergStatus(error);
  if (status < 500) {
    return;
  }
  const entry = {
    level: 'error' as const,
    requestId,
    method: request.method ?? 'UNKNOWN',
    path: url?.pathname ?? '/',
    status,
    errorName: error instanceof Error ? error.name : 'UnknownError',
    message: error instanceof Error ? error.message : String(error),
    ...(error instanceof Error && error.stack && { stack: error.stack }),
  };
  try {
    if (options.logger) {
      options.logger(entry);
    } else {
      process.stderr.write(JSON.stringify(entry) + '\n');
    }
  } catch {
    // Logging failures must not affect the response lifecycle.
  }
}
