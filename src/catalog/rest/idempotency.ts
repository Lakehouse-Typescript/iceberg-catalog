import { createHash } from 'node:crypto';
import type { IncomingMessage, OutgoingHttpHeaders } from 'node:http';
import { IcebergError } from 'iceberg-typescript';
import type {
  CatalogIdempotencyOptions,
  CatalogRestIdempotencyStore,
} from '../types.js';
import {
  cacheRequestBody,
  HttpError,
  type HttpResponseWriter,
  readBody,
  sendIcebergError,
} from '../../shared/http-utils.js';
import type { NamespaceRouteContext } from './context.js';

const uuidV7Pattern =
  /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu;
export interface CatalogIdempotencyContext {
  readonly store: CatalogRestIdempotencyStore;
  readonly keyLifetime: string;
  readonly scope: string;
  readonly lifetimeMs: number;
}

export interface PreparedIdempotencyRequest {
  readonly key: string;
  readonly fingerprint: string;
}

export function createIdempotencyContext(
  warehouse: string,
  options: CatalogIdempotencyOptions | undefined,
): CatalogIdempotencyContext | undefined {
  if (!options) {
    return;
  }
  const scope = options.scope ?? warehouse;
  if (
    !options.store || typeof options.store.run !== 'function' ||
    typeof scope !== 'string' || !scope.trim()
  ) {
    throw new TypeError('Invalid REST idempotency configuration');
  }
  const keyLifetime = options.keyLifetime ?? 'PT30M';
  return {
    store: options.store,
    keyLifetime,
    scope,
    lifetimeMs: parseKeyLifetime(keyLifetime),
  };
}

function parseKeyLifetime(value: string): number {
  if (typeof value !== 'string') {
    throw new TypeError('Invalid idempotency key lifetime');
  }
  const pattern =
    /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)(?:\.(\d{1,9}))?S)?)?$/u;
  const match = pattern.exec(value);
  if (!match) {
    throw new TypeError('Invalid idempotency key lifetime');
  }
  const components = match.slice(1, 6);
  const hasTime = components.slice(1).some((part) => part !== undefined);
  if (
    !components.some((part) => part !== undefined) ||
    (value.includes('T') && !hasTime)
  ) {
    throw new TypeError('Invalid idempotency key lifetime');
  }
  const [days = '0', hours = '0', minutes = '0', seconds = '0', fraction = ''] =
    components;
  const wholeMilliseconds = (
    BigInt(days) * 86_400n + BigInt(hours) * 3_600n +
    BigInt(minutes) * 60n + BigInt(seconds)
  ) * 1_000n;
  const fractionalMilliseconds = BigInt((fraction + '00').slice(0, 3));
  const lifetimeMs = wholeMilliseconds + fractionalMilliseconds;
  if (lifetimeMs <= 0n || lifetimeMs > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new TypeError('Invalid idempotency key lifetime');
  }
  return Number(lifetimeMs);
}

export async function prepareIdempotencyRequest(
  request: IncomingMessage,
  context: CatalogIdempotencyContext | undefined,
  maximumBytes: number,
  signal: AbortSignal,
): Promise<PreparedIdempotencyRequest | undefined> {
  if (
    !context || !['POST', 'DELETE'].includes(
      (request.method ?? 'GET').toUpperCase(),
    )
  ) {
    return;
  }
  const rawKey = request.headers['idempotency-key'];
  if (rawKey === undefined) {
    return;
  }
  const body = await readBody(request, maximumBytes, signal);
  cacheRequestBody(request, body);
  if (typeof rawKey !== 'string' || !uuidV7Pattern.test(rawKey)) {
    throw new HttpError(
      400,
      'Idempotency-Key must be a UUIDv7 value',
      'BadRequestException',
      'INVALID_ARGUMENT',
    );
  }

  const url = new URL(request.url ?? '/', 'http://catalog.local');
  const contentType = request.headers['content-type'];
  const headers = contentType === undefined
    ? []
    : [['content-type', contentType]];
  const hash = createHash('sha256');
  hash.update(JSON.stringify([
    context.scope,
    (request.method ?? 'GET').toUpperCase(),
    url.pathname,
    url.search,
    headers,
  ]));
  hash.update('\0');
  hash.update(body);
  return { key: rawKey.toLowerCase(), fingerprint: hash.digest('hex') };
}

export async function runIdempotentMutation(
  context: NamespaceRouteContext,
  action: (context: NamespaceRouteContext) => Promise<void>,
): Promise<void> {
  const idempotency = context.idempotency;
  const request = context.idempotencyRequest;
  if (!idempotency || !request) {
    await action(context);
    return;
  }
  const response = await idempotency.store.run({
    ...request,
    scope: idempotency.scope,
    lifetimeMs: idempotency.lifetimeMs,
  }, async () => {
    const capture = createResponseCapture();
    try {
      await action({ ...context, response: capture.response });
      if (!capture.ended) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Idempotent mutation did not produce a response',
        );
      }
    } catch (error) {
      context.onError(error);
      if (!capture.ended) {
        sendIcebergError(capture.response, error);
      }
    }
    return capture.toResponse();
  });
  await writeResponse(context.response, response);
}

interface ResponseCapture {
  readonly response: HttpResponseWriter;
  readonly ended: boolean;
  toResponse(): Response;
}

function createResponseCapture(): ResponseCapture {
  const headers = new Map<string, string>();
  const chunks: Buffer[] = [];
  let statusCode = 200;
  let ended = false;
  let shouldKeepAlive = true;
  const response: HttpResponseWriter = {
    get statusCode() {
      return statusCode;
    },
    set statusCode(value: number) {
      statusCode = value;
    },
    get headersSent() {
      return ended;
    },
    get shouldKeepAlive() {
      return shouldKeepAlive;
    },
    set shouldKeepAlive(value: boolean) {
      shouldKeepAlive = value;
    },
    setHeader(name: string, value: string | number | string[]) {
      headers.set(
        name.toLowerCase(),
        Array.isArray(value) ? value.join(', ') : String(value),
      );
    },
    writeHead(status: number, values?: OutgoingHttpHeaders) {
      statusCode = status;
      if (values) {
        for (const [name, value] of Object.entries(values)) {
          if (value !== undefined) {
            headers.set(
              name.toLowerCase(),
              Array.isArray(value) ? value.join(', ') : String(value),
            );
          }
        }
      }
    },
    end(chunk?: string | Uint8Array | null) {
      if (chunk !== undefined && chunk !== null) {
        chunks.push(Buffer.from(chunk));
      }
      ended = true;
    },
  };
  return {
    response,
    get ended() {
      return ended;
    },
    toResponse() {
      const responseHeaders = new Headers();
      for (const [name, value] of headers) {
        responseHeaders.append(name, value);
      }
      const body = Buffer.concat(chunks);
      const bodyAllowed = statusCode !== 204 && statusCode !== 205 &&
        statusCode !== 304;
      return new Response(bodyAllowed && body.byteLength ? body : null, {
        status: statusCode,
        headers: responseHeaders,
      });
    },
  };
}

async function writeResponse(
  response: HttpResponseWriter,
  stored: Response,
): Promise<void> {
  const headers = Object.fromEntries(stored.headers.entries());
  const body = Buffer.from(await stored.arrayBuffer());
  response.writeHead(stored.status, headers);
  if (body.byteLength && stored.status !== 204 && stored.status !== 205 &&
    stored.status !== 304) {
    response.end(body);
  } else {
    response.end();
  }
}
