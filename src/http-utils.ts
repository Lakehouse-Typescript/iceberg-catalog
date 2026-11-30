import type { IncomingMessage, ServerResponse } from 'node:http';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';

export class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly errorType = 'BadRequestException',
  ) {
    super(message);
    this.name = 'HttpError';
  }
}

function drainRequest(request: IncomingMessage): void {
  const cleanup = () => {
    request.off('error', onError);
    request.off('end', cleanup);
    request.off('close', cleanup);
  };
  const onError = () => cleanup();
  request.once('error', onError);
  request.once('end', cleanup);
  request.once('close', cleanup);
  request.resume();
}

export async function readBody(
  request: IncomingMessage,
  maximumBytes: number,
  signal?: AbortSignal,
): Promise<Buffer> {
  if (!Number.isSafeInteger(maximumBytes) || maximumBytes < 1) {
    throw new HttpError(500, 'Request size limit is not configured correctly');
  }
  const declaredLength = Number(request.headers['content-length']);
  if (Number.isSafeInteger(declaredLength) && declaredLength > maximumBytes) {
    drainRequest(request);
    throw new HttpError(
      413,
      'Request body is too large',
      'PayloadTooLargeException',
    );
  }
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let length = 0;
    let rejected = false;
    const cleanup = () => {
      request.off('data', onData);
      request.off('end', onEnd);
      request.off('error', onError);
      request.off('aborted', onAborted);
      request.off('close', onClose);
      signal?.removeEventListener('abort', onSignalAbort);
    };
    const rejectAndDrain = (error: Error) => {
      if (rejected) {
        return;
      }
      rejected = true;
      cleanup();
      request.once('error', onDrainError);
      request.once('end', cleanupDrain);
      request.once('close', cleanupDrain);
      request.resume();
      reject(error);
    };
    const cleanupDrain = () => {
      request.off('error', onDrainError);
      request.off('end', cleanupDrain);
      request.off('close', cleanupDrain);
    };
    const onDrainError = () => cleanupDrain();
    const onData = (chunk: Buffer | string) => {
      if (rejected) {
        return;
      }
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      if (length + bytes.byteLength > maximumBytes) {
        rejectAndDrain(new HttpError(
          413,
          'Request body is too large',
          'PayloadTooLargeException',
        ));
        return;
      }
      length += bytes.byteLength;
      chunks.push(bytes);
    };
    const onEnd = () => {
      cleanup();
      resolve(Buffer.concat(chunks, length));
    };
    const onError = (error: Error) => {
      cleanup();
      reject(error);
    };
    const onAborted = () => {
      cleanup();
      reject(new HttpError(400, 'Request body was interrupted'));
    };
    const onSignalAbort = () => {
      rejectAndDrain(
        signal?.reason instanceof Error
          ? signal.reason
          : new HttpError(408, 'Request was cancelled'),
      );
    };
    const onClose = () => {
      if (!request.complete) {
        onAborted();
      }
    };
    request.on('data', onData);
    request.once('end', onEnd);
    request.once('error', onError);
    request.once('aborted', onAborted);
    request.once('close', onClose);
    signal?.addEventListener('abort', onSignalAbort, { once: true });
    if (signal?.aborted) {
      onSignalAbort();
    }
  });
}

export async function readJson(
  request: IncomingMessage,
  maximumBytes: number,
  icebergNumbers = false,
  signal?: AbortSignal,
): Promise<unknown> {
  if (!Number.isSafeInteger(maximumBytes) || maximumBytes < 1) {
    throw new HttpError(500, 'Request size limit is not configured correctly');
  }
  const declaredLength = Number(request.headers['content-length']);
  if (Number.isSafeInteger(declaredLength) && declaredLength > maximumBytes) {
    drainRequest(request);
    throw new HttpError(
      413,
      'Request body is too large',
      'PayloadTooLargeException',
    );
  }
  const contentType = request.headers['content-type']
    ?.split(';', 1)[0]
    ?.trim()
    .toLowerCase();
  if (
    contentType !== 'application/json' &&
    !(contentType?.startsWith('application/') && contentType.endsWith('+json'))
  ) {
    drainRequest(request);
    throw new HttpError(
      415,
      'Request body must use an application/json content type',
      'UnsupportedMediaTypeException',
    );
  }
  const body = await readBody(request, maximumBytes, signal);
  if (!body.byteLength) {
    return {};
  }
  try {
    return icebergNumbers
      ? parseIcebergJson(body.toString('utf8'))
      : JSON.parse(body.toString('utf8'));
  } catch (error) {
    throw new HttpError(
      400,
      error instanceof Error ? error.message : 'Malformed JSON body',
    );
  }
}

export function sendJson(
  response: ServerResponse,
  status: number,
  value: unknown,
  icebergNumbers = false,
): void {
  const body = icebergNumbers
    ? stringifyIcebergJson(value)
    : JSON.stringify(value);
  response.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
  });
  response.end(body);
}

export function icebergStatus(error: unknown): number {
  if (error instanceof HttpError) {
    return error.status;
  }
  if (typeof error !== 'object' || error === null) {
    return 500;
  }
  const code = 'icebergCode' in error ? error.icebergCode : undefined;
  switch (code) {
    case 'INVALID_ARGUMENT':
    case 'INVALID_METADATA':
    case 'INVALID_OPERATION':
      return 400;
    case 'AUTHENTICATION_FAILED':
      return 401;
    case 'ACCESS_DENIED':
      return 403;
    case 'CATALOG_NOT_FOUND':
    case 'FILE_NOT_FOUND':
      return 404;
    case 'CATALOG_ALREADY_EXISTS':
    case 'COMMIT_BASE_REPLACED':
    case 'COMMIT_CONFLICT':
    case 'NAMESPACE_NOT_EMPTY':
      return 409;
    case 'UNSUPPORTED_FEATURE':
      return 406;
    case 'SERVICE_UNAVAILABLE':
    case 'THROTTLED':
      return 503;
    default:
      return 500;
  }
}

export function sendIcebergError(
  response: ServerResponse,
  error: unknown,
): void {
  const status = icebergStatus(error);
  const message = error instanceof HttpError
    ? error.message
    : status >= 500
    ? 'Internal server error'
    : status === 404
    ? 'Resource not found'
    : status === 409
    ? 'Catalog conflict'
    : status === 406
    ? 'Requested operation is not supported'
    : status === 503
    ? 'Service unavailable'
    : status === 401
    ? 'Authentication is required'
    : status === 403
    ? 'Request is not allowed'
    : 'Invalid Iceberg request';
  const type = icebergErrorType(error, status);
  if (status === 401) {
    response.setHeader('www-authenticate', 'Bearer realm="iceberg-catalog"');
  }
  sendJson(response, status, {
    error: { message, type, code: status },
  }, true);
}

function icebergErrorType(error: unknown, status: number): string {
  if (error instanceof HttpError) {
    return error.errorType;
  }
  if (typeof error === 'object' && error !== null) {
    const code = 'icebergCode' in error ? error.icebergCode : undefined;
    switch (code) {
      case 'ACCESS_DENIED':
        return 'ForbiddenException';
      case 'AUTHENTICATION_FAILED':
        return 'NotAuthorizedException';
      case 'CATALOG_ALREADY_EXISTS':
        return 'AlreadyExistsException';
      case 'CATALOG_NOT_FOUND':
        return 'NotFoundException';
      case 'COMMIT_BASE_REPLACED':
      case 'COMMIT_CONFLICT':
        return 'CommitFailedException';
      case 'NAMESPACE_NOT_EMPTY':
        return 'NamespaceNotEmptyException';
      case 'UNSUPPORTED_FEATURE':
        return 'UnsupportedOperationException';
      case 'SERVICE_UNAVAILABLE':
        return 'ServiceUnavailableException';
    }
  }
  if (status === 401) {
    return 'NotAuthorizedException';
  }
  if (status === 403) {
    return 'ForbiddenException';
  }
  if (status === 404) {
    return 'NotFoundException';
  }
  if (status === 409) {
    return 'CommitFailedException';
  }
  if (status === 406) {
    return 'UnsupportedOperationException';
  }
  if (status === 408 || status === 504) {
    return 'RequestTimeoutException';
  }
  if (status === 413) {
    return 'PayloadTooLargeException';
  }
  if (status === 415) {
    return 'UnsupportedMediaTypeException';
  }
  if (status === 421) {
    return 'MisdirectedRequestException';
  }
  if (status === 429) {
    return 'TooManyRequestsException';
  }
  if (status === 503) {
    return 'ServiceUnavailableException';
  }
  return 'BadRequestException';
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function requiredString(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    throw new HttpError(400, `${label} must be a non-empty string`);
  }
  return value;
}

export function stringMap(value: unknown): Record<string, string> {
  if (value === undefined) {
    return {};
  }
  if (!isRecord(value)) {
    throw new HttpError(400, 'Expected an object of string properties');
  }
  const properties: Record<string, string> = {};
  for (const [key, entry] of Object.entries(value)) {
    if (typeof entry !== 'string') {
      throw new HttpError(400, `Property ${key} must be a string`);
    }
    properties[key] = entry;
  }
  return properties;
}
