import type { IncomingMessage } from 'node:http';
import type { IcebergServerOptions, ServerLogEntry } from '../types.js';
import { icebergStatus } from '../../shared/http-utils.js';

export function logRequest(
  options: IcebergServerOptions,
  requestId: string,
  method: string,
  rawPath: string | URL,
  status: number,
  durationMs: number,
): void {
  let path = '/';
  if (rawPath instanceof URL) {
    path = rawPath.pathname;
  } else {
    try {
      path = new URL(rawPath, 'http://catalog.local').pathname;
    } catch {
      // Keep malformed paths out of logs while retaining the request ID.
    }
  }
  const logEntry: ServerLogEntry = {
    level: 'info',
    requestId,
    method,
    path,
    status,
    durationMs: Math.round(durationMs * 100) / 100,
  };
  writeLog(options, logEntry);
}

export function logError(
  options: IcebergServerOptions,
  requestId: string,
  request: IncomingMessage,
  url: URL | undefined,
  error: unknown,
  statusOverride?: number,
): void {
  const status = statusOverride ?? icebergStatus(error);
  let level: ServerLogEntry['level'];
  if (status >= 500 && status !== 501) {
    level = 'error';
  } else if (status === 401 || status === 403 || status === 429) {
    level = 'warn';
  } else {
    level = 'info';
  }
  writeLog(options, {
    level,
    requestId,
    method: request.method ?? 'UNKNOWN',
    path: url?.pathname ?? '/',
    status,
    errorName: error instanceof Error ? error.name : 'UnknownError',
    message: error instanceof Error ? error.message : String(error),
    ...(status >= 500 && error instanceof Error && error.stack && {
      stack: error.stack,
    }),
  });
}

function writeLog(
  options: IcebergServerOptions,
  logEntry: ServerLogEntry,
): void {
  try {
    if (options.logger) {
      options.logger(logEntry);
    } else {
      process.stderr.write(JSON.stringify(logEntry) + '\n');
    }
  } catch {
    // Logging failures must not affect the response lifecycle.
  }
}
