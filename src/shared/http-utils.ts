import { ServerResponse } from 'node:http';
import type { Writable } from 'node:stream';
import type {
  IncomingMessage,
  OutgoingHttpHeaders,
} from 'node:http';
import {
  getIcebergErrorCode as readIcebergErrorCode,
  parseIcebergJson,
  stringifyIcebergJson,
  type IcebergErrorCode,
} from 'iceberg-typescript';
import { isRecord } from './value-utils.js';
import {
  assertJsonNestingBounded,
  assertValidJsonStrings,
} from './json-safety.js';

const bufferedRequestBodies = new WeakMap<IncomingMessage, Buffer>();

export interface HttpResponseWriter {
  statusCode: number;
  readonly headersSent: boolean;
  shouldKeepAlive: boolean;
  setHeader(name: string, value: string | number | string[]): void;
  writeHead(status: number, headers?: OutgoingHttpHeaders): void;
  end(chunk?: string | Uint8Array | null): void;
}

export type HttpStreamingResponse = HttpResponseWriter & Writable & {
  getHeader(name: string): string | number | string[] | undefined;
};

export function cacheRequestBody(
  request: IncomingMessage,
  body: Uint8Array,
): void {
  bufferedRequestBodies.set(request, Buffer.from(body));
}

export class HttpError extends Error {
  readonly closeConnection: boolean;

  constructor(
    readonly status: number,
    message: string,
    readonly errorType?: string,
    readonly icebergCode?: IcebergErrorCode,
    closeConnection = false,
    readonly sqlMessage?: string,
  ) {
    super(message);
    this.name = 'HttpError';
    this.closeConnection = closeConnection;
  }
}

export function assertLiveResponse(
  response: HttpResponseWriter,
): asserts response is HttpStreamingResponse {
  if (
    !(response instanceof ServerResponse) &&
    !isHttpStreamingResponse(response)
  ) {
    throw new HttpError(500, 'A live HTTP response is required for streaming');
  }
}

function isHttpStreamingResponse(
  response: HttpResponseWriter,
): response is HttpStreamingResponse {
  return 'write' in response && typeof response.write === 'function' &&
    'destroy' in response && typeof response.destroy === 'function' &&
    'writableEnded' in response && 'writableFinished' in response &&
    'writableNeedDrain' in response && 'destroyed' in response &&
    'closed' in response && 'getHeader' in response &&
    typeof response.getHeader === 'function' &&
    'once' in response && typeof response.once === 'function' &&
    'off' in response && typeof response.off === 'function';
}

export function getIcebergErrorCode(error: unknown): string | undefined {
  return readIcebergErrorCode(error);
}

export function isSQLiteBusy(error: unknown): boolean {
  if (
    !error || typeof error !== 'object' || !('errcode' in error) ||
    typeof error.errcode !== 'number'
  ) {
    return false;
  }
  const code = error.errcode & 0xff;
  return code === 5 || code === 6;
}

export function isFilesystemNameTooLong(error: unknown): boolean {
  return error !== null && typeof error === 'object' && 'code' in error &&
    error.code === 'ENAMETOOLONG';
}

export function isFilesystemNotFound(error: unknown): boolean {
  return error !== null && typeof error === 'object' && 'code' in error &&
    (error.code === 'ENOENT' || error.code === 'ENOTDIR');
}

function oversizedRequestError(): HttpError {
  return new HttpError(
    413,
    'Request body is too large',
    'PayloadTooLargeException',
    undefined,
    true,
  );
}

export async function readBody(
  request: IncomingMessage,
  maximumBytes: number,
  signal?: AbortSignal,
): Promise<Buffer> {
  if (!Number.isSafeInteger(maximumBytes) || maximumBytes < 1) {
    throw new HttpError(500, 'Request size limit is not configured correctly');
  }
  assertSupportedContentEncoding(request);
  const bufferedBody = bufferedRequestBodies.get(request);
  if (bufferedBody !== undefined) {
    if (bufferedBody.byteLength > maximumBytes) {
      throw oversizedRequestError();
    }
    if (signal?.aborted) {
      throw signal.reason instanceof Error
        ? signal.reason
        : new HttpError(408, 'Request was cancelled');
    }
    return Buffer.from(bufferedBody);
  }
  const declaredLength = Number(request.headers['content-length']);
  if (Number.isSafeInteger(declaredLength) && declaredLength > maximumBytes) {
    request.pause();
    throw oversizedRequestError();
  }
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let length = 0;
    const cleanup = () => {
      request.off('data', onData);
      request.off('end', onEnd);
      request.off('error', onError);
      request.off('close', onClose);
      signal?.removeEventListener('abort', onSignalAbort);
    };
    const rejectAndDrain = (error: Error) => {
      cleanup();
      request.once('error', onDrainError);
      request.once('end', cleanupDrain);
      request.once('close', cleanupDrain);
      request.resume();
      reject(error);
    };
    const rejectAndClose = (error: Error) => {
      cleanup();
      request.pause();
      reject(error);
    };
    const cleanupDrain = () => {
      request.off('error', onDrainError);
      request.off('end', cleanupDrain);
      request.off('close', cleanupDrain);
    };
    const onDrainError = () => cleanupDrain();
    const onData = (chunk: Buffer | string) => {
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      if (length + bytes.byteLength > maximumBytes) {
        rejectAndClose(oversizedRequestError());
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
    const onInterrupted = () => {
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
        onInterrupted();
      }
    };
    request.on('data', onData);
    request.once('end', onEnd);
    request.once('error', onError);
    request.once('close', onClose);
    signal?.addEventListener('abort', onSignalAbort, { once: true });
    if (signal?.aborted) {
      onSignalAbort();
    }
  });
}

export function assertJsonContentType(request: IncomingMessage): void {
  const contentType = request.headers['content-type']
    ?.split(';', 1)[0]
    ?.trim()
    .toLowerCase();
  if (
    contentType !== 'application/json' &&
    !(contentType?.startsWith('application/') && contentType.endsWith('+json'))
  ) {
    request.pause();
    throw new HttpError(
      415,
      'Request body must use an application/json content type',
      'UnsupportedMediaTypeException',
      undefined,
      true,
    );
  }
}

function assertSupportedContentEncoding(request: IncomingMessage): void {
  const contentEncoding = request.headers['content-encoding']
    ?.trim()
    .toLowerCase();
  if (contentEncoding === undefined || contentEncoding === '' ||
    contentEncoding === 'identity') {
    return;
  }
  request.pause();
  throw new HttpError(
    415,
    'Request body uses an unsupported content encoding',
    'UnsupportedMediaTypeException',
    undefined,
    true,
  );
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
    request.pause();
    throw oversizedRequestError();
  }
  assertJsonContentType(request);
  const body = await readBody(request, maximumBytes, signal);
  if (!body.byteLength) {
    return {};
  }
  const source = body.toString('utf8');
  let parsed: unknown;
  try {
    assertJsonNestingBounded(source);
    parsed = icebergNumbers ? parseIcebergJson(source) : JSON.parse(source);
    assertValidJsonStrings(parsed);
  } catch (error) {
    throw new HttpError(
      400,
      error instanceof Error ? error.message : 'Malformed JSON body',
    );
  }
  return parsed;
}

export async function readJsonObject(
  request: IncomingMessage,
  maximumBytes: number,
  errorMessage: string,
  icebergNumbers = false,
  signal?: AbortSignal,
): Promise<Record<string, unknown>> {
  const value = await readJson(request, maximumBytes, icebergNumbers, signal);
  if (!isRecord(value)) {
    throw new HttpError(400, errorMessage);
  }
  return value;
}

export function sendJson(
  response: HttpResponseWriter,
  status: number,
  payload: unknown,
  icebergNumbers = false,
): void {
  const body = icebergNumbers
    ? stringifyIcebergJson(payload)
    : JSON.stringify(payload);
  const encodedBody = Buffer.from(body);
  response.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': encodedBody.byteLength,
  });
  response.end(encodedBody);
}

export function filesystemErrorStatus(error: unknown): number | undefined {
  if (isSQLiteBusy(error)) {
    return 503;
  }
  if (isFilesystemNameTooLong(error)) {
    return 400;
  }
  if (isFilesystemNotFound(error)) {
    return 404;
  }
}

export function icebergStatus(error: unknown): number {
  if (error instanceof HttpError) {
    return error.status;
  }
  const filesystemStatus = filesystemErrorStatus(error);
  if (filesystemStatus !== undefined) {
    return filesystemStatus;
  }
  switch (getIcebergErrorCode(error)) {
    case 'INVALID_ARGUMENT':
    case 'INVALID_METADATA':
    case 'INVALID_OPERATION':
    case 'IDEMPOTENCY_KEY_REUSED':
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
  response: HttpResponseWriter,
  error: unknown,
): void {
  const status = icebergStatus(error);
  let message: string;
  if (error instanceof HttpError) {
    message = error.message;
  } else if (status >= 500) {
    message = 'Internal server error';
  } else if (
    getIcebergErrorCode(error) !== undefined && error instanceof Error &&
    error.message.trim()
  ) {
    message = error.message;
  } else {
    switch (status) {
      case 404:
        message = 'Resource not found';
        break;
      case 409:
        message = 'Catalog conflict';
        break;
      case 406:
        message = 'Requested operation is not supported';
        break;
      case 503:
        message = 'Service unavailable';
        break;
      case 401:
        message = 'Authentication is required';
        break;
      case 403:
        message = 'Request is not allowed';
        break;
      default:
        message = 'Invalid Iceberg request';
    }
  }
  const type = icebergErrorType(error, status);
  if (status === 401) {
    response.setHeader('www-authenticate', 'Bearer realm="iceberg-catalog"');
  }
  if (error instanceof HttpError && error.closeConnection) {
    response.setHeader('Connection', 'close');
    response.shouldKeepAlive = false;
  }
  sendJson(response, status, {
    error: { message, type, code: status },
  }, true);
}

function icebergErrorType(error: unknown, status: number): string {
  if (error instanceof HttpError && error.errorType !== undefined) {
    return error.errorType;
  }
  return icebergErrorTypeForCode(error) ?? icebergErrorTypeForStatus(status);
}

function icebergErrorTypeForCode(error: unknown): string | undefined {
  switch (getIcebergErrorCode(error)) {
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
    case 'IDEMPOTENCY_KEY_REUSED':
      return 'IdempotencyKeyReused';
    case 'UNSUPPORTED_FEATURE':
      return 'UnsupportedOperationException';
    case 'SERVICE_UNAVAILABLE':
      return 'ServiceUnavailableException';
  }
}

function icebergErrorTypeForStatus(status: number): string {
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
  if (status >= 500 && status < 600) {
    return 'InternalServerError';
  }
  return 'BadRequestException';
}

export function requiredString(candidate: unknown, label: string): string {
  if (typeof candidate !== 'string' || !candidate.trim()) {
    throw new HttpError(400, `${label} must be a non-empty string`);
  }
  return candidate;
}

export function stringMap(candidate: unknown): Record<string, string> {
  if (candidate === undefined) {
    return {};
  }
  if (!isRecord(candidate)) {
    throw new HttpError(400, 'Expected an object of string properties');
  }
  const entries: [string, string][] = [];
  for (const [key, propertyValue] of Object.entries(candidate)) {
    if (typeof propertyValue !== 'string') {
      throw new HttpError(400, `Property ${key} must be a string`);
    }
    entries.push([key, propertyValue]);
  }
  return Object.fromEntries(entries);
}
