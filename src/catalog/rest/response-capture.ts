// Captures a handler's response in memory so the idempotency store can save
// it and replay it to a client that retries the same request.
import type { OutgoingHttpHeaders } from 'node:http';
import { IcebergError } from 'iceberg-typescript';
import {
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { HttpResponseWriter } from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import type {
  CatalogIdempotencyContext,
  PreparedIdempotencyRequest,
} from './idempotency.js';
import { internalIdempotencyCredentialHeader } from './storage-vending.js';

/** The response members the SQL handler reads besides the plain writer. */
export interface CapturedResponseWriter extends HttpResponseWriter {
  readonly destroyed: boolean;
  readonly writableEnded: boolean;
  getHeader(name: string): string | undefined;
  destroy(error?: Error): void;
}

interface ResponseCapture {
  readonly response: CapturedResponseWriter;
  readonly ended: boolean;
  readonly destroyed: boolean;
  toResponse(): Response;
}

export function createResponseCapture(): ResponseCapture {
  const headers = new Map<string, string>();
  const chunks: Buffer[] = [];
  let statusCode = 200;
  let ended = false;
  let destroyed = false;
  let shouldKeepAlive = true;
  const response: CapturedResponseWriter = {
    get statusCode() {
      return statusCode;
    },
    set statusCode(value: number) {
      statusCode = value;
    },
    get headersSent() {
      return ended;
    },
    get destroyed() {
      return destroyed;
    },
    get writableEnded() {
      return ended;
    },
    getHeader(name: string) {
      return headers.get(name.toLowerCase());
    },
    destroy() {
      destroyed = true;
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
    get destroyed() {
      return destroyed;
    },
    toResponse() {
      const responseHeaders = new Headers();
      for (const [name, value] of headers) {
        responseHeaders.append(name, value);
      }
      let body = Buffer.concat(chunks);
      if (headers.has(internalIdempotencyCredentialHeader)) {
        try {
          const payload: unknown = parseIcebergJson(body.toString('utf8'));
          if (!isRecord(payload)) {
            throw new IcebergError(
              'INVALID_METADATA',
              'Unexpected credential response body',
            );
          }
          delete payload['storage-credentials'];
          body = Buffer.from(stringifyIcebergJson(payload));
        } catch {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Unable to safely store a vended-credential response',
          );
        }
      }
      responseHeaders.set('content-length', String(body.byteLength));
      const bodyAllowed = statusCode !== 204 && statusCode !== 205 &&
        statusCode !== 304;
      return new Response(bodyAllowed && body.byteLength ? body : null, {
        status: statusCode,
        headers: responseHeaders,
      });
    },
  };
}

/**
 * Runs a non-REST mutation, such as a SQL statement in execute mode, through
 * the idempotency store so that a retried request replays the first answer
 * instead of running again.
 */
export async function runIdempotentResponse(
  idempotency: CatalogIdempotencyContext,
  request: PreparedIdempotencyRequest,
  response: HttpResponseWriter,
  signal: AbortSignal,
  action: (response: CapturedResponseWriter) => Promise<void>,
): Promise<void> {
  const stored = await idempotency.store.run({
    ...request,
    scope: idempotency.scope,
    lifetimeMs: idempotency.lifetimeMs,
  }, async () => {
    const capture = createResponseCapture();
    await action(capture.response);
    if (!capture.ended || capture.destroyed) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        'Idempotent request did not produce a complete response',
      );
    }
    return capture.toResponse();
  });
  if (signal.aborted) {
    return;
  }
  await writeResponse(response, stored);
}

export async function writeResponse(
  response: HttpResponseWriter,
  stored: Response,
): Promise<void> {
  const headers = Object.fromEntries(stored.headers.entries());
  const body = Buffer.from(await stored.arrayBuffer());
  response.writeHead(stored.status, headers);
  if (body.byteLength) {
    response.end(body);
  } else {
    response.end();
  }
}
