import { Writable } from 'node:stream';
import { IncomingMessage } from 'node:http';
import type { OutgoingHttpHeaders } from 'node:http';
import { Socket } from 'node:net';
import { HttpError, sendIcebergError } from '../../shared/http-utils.js';
import type { HttpStreamingResponse } from '../../shared/http-utils.js';
import { setServerRequestUrl } from '../rest/server-rest-bridge.js';
import type {
  CatalogFetchRequestHandler,
  CatalogFetchRequestOptions,
} from '../server-types.js';
import type { RequestContext } from './request-context.js';
import {
  AuthenticationFailureLimiter,
} from './authentication-failure-limiter.js';
import { handleCatalogRequest } from './request-handler.js';
import { trackHandler } from './state.js';

const fetchHopByHopHeaders = new Set([
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
]);

const bodylessStatuses = new Set([204, 205, 304]);

class FetchResponseWriter extends Writable implements HttpStreamingResponse {
  private readonly headers = new Headers();
  private readonly output = new TransformStream<Uint8Array, Uint8Array>();
  private readonly outputWriter = this.output.writable.getWriter();
  private resolveResponse: (response: Response) => void = () => {};
  private rejectResponse: (error: Error) => void = () => {};
  private committed = false;
  private bodyAllowed = true;
  private finalized = false;
  private readonly requestMethod: string;
  readonly response: Promise<Response>;
  statusCode = 200;
  shouldKeepAlive = true;

  constructor(requestMethod: string) {
    super({ autoDestroy: true });
    this.requestMethod = requestMethod.toUpperCase();
    this.response = new Promise<Response>((resolve, reject) => {
      this.resolveResponse = resolve;
      this.rejectResponse = reject;
    });
    this.response.catch(() => {});
    this.on('error', () => {});
  }

  get headersSent(): boolean {
    return this.committed;
  }

  setHeader(name: string, value: string | number | string[]): this {
    if (this.committed) {
      throw new HttpError(
        500,
        'Response headers have already been sent',
        'InternalServerError',
      );
    }
    const normalizedName = name.toLowerCase();
    if (fetchHopByHopHeaders.has(normalizedName)) {
      return this;
    }
    if (Array.isArray(value)) {
      this.headers.delete(name);
      for (const item of value) {
        this.headers.append(name, item);
      }
    } else {
      this.headers.set(name, String(value));
    }
    return this;
  }

  getHeader(name: string): string | undefined {
    return this.headers.get(name) ?? undefined;
  }

  writeHead(status: number, headers?: OutgoingHttpHeaders): this {
    if (this.committed) {
      throw new HttpError(
        500,
        'Response headers have already been sent',
        'InternalServerError',
      );
    }
    this.statusCode = status;
    if (headers) {
      for (const [name, value] of Object.entries(headers)) {
        if (value === undefined) {
          continue;
        }
        this.setHeader(
          name,
          Array.isArray(value) ? value.map(String) : String(value),
        );
      }
    }
    this.commitResponse();
    return this;
  }

  fail(error: unknown): void {
    if (this.destroyed || this.writableEnded) {
      return;
    }
    if (this.headersSent) {
      this.destroy(error instanceof Error ? error : undefined);
      return;
    }
    try {
      sendIcebergError(this, error);
    } catch (writeError) {
      this.destroy(writeError instanceof Error ? writeError : undefined);
    }
  }

  override _write(
    chunk: Buffer | Uint8Array | string,
    encoding: BufferEncoding,
    callback: (error?: Error | null) => void,
  ): void {
    try {
      if (!this.committed) {
        this.commitResponse();
      }
      if (!this.bodyAllowed) {
        callback();
        return;
      }
      const bytes = typeof chunk === 'string'
        ? Buffer.from(chunk, encoding)
        : Buffer.from(chunk);
      void this.outputWriter.write(bytes).then(
        () => callback(),
        (error: unknown) => callback(asError(error)),
      );
    } catch (error) {
      callback(asError(error));
    }
  }

  override _final(callback: (error?: Error | null) => void): void {
    try {
      if (!this.committed) {
        this.commitResponse();
      }
      this.finalized = true;
      if (!this.bodyAllowed) {
        void this.outputWriter.close().then(
          () => callback(),
          (error: unknown) => callback(asError(error)),
        );
        return;
      }
      void this.outputWriter.close().then(
        () => callback(),
        (error: unknown) => callback(asError(error)),
      );
    } catch (error) {
      callback(asError(error));
    }
  }

  override _destroy(
    error: Error | null,
    callback: (error?: Error | null) => void,
  ): void {
    if (!this.finalized) {
      void this.outputWriter.abort(error ?? undefined).catch(() => {});
    }
    if (!this.committed) {
      this.rejectResponse(error ?? new HttpError(
        500,
        'Fetch response was closed',
        'InternalServerError',
      ));
    }
    callback(error);
  }

  private commitResponse(): void {
    if (this.committed) {
      return;
    }
    this.bodyAllowed = this.requestMethod !== 'HEAD' &&
      !bodylessStatuses.has(this.statusCode);
    const body = this.bodyAllowed ? this.output.readable : null;
    const response = new Response(body, {
      status: this.statusCode,
      headers: this.headers,
    });
    this.committed = true;
    this.resolveResponse(response);
  }
}

function asError(error: unknown): Error {
  return error instanceof Error
    ? error
    : new HttpError(500, String(error), 'InternalServerError');
}

class FetchIncomingMessage extends IncomingMessage {
  private readonly bodyReader:
    ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>> | undefined;
  private reading = false;
  private ended = false;

  constructor(request: Request, clientAddress: string | undefined) {
    const url = new URL(request.url);
    const socket = new Socket();
    Object.defineProperties(socket, {
      remoteAddress: { value: clientAddress ?? 'fetch-handler' },
      encrypted: { value: url.protocol === 'https:' },
    });
    super(socket);
    this.method = request.method;
    this.url = `${url.pathname}${url.search}`;
    const headers = Object.fromEntries(request.headers);
    headers.host ??= url.host;
    this.headers = headers;
    this.complete = request.body === null;
    this.bodyReader = request.body?.getReader();
    if (this.bodyReader === undefined) {
      this.ended = true;
      this.push(null);
    }
  }

  override _read(_size: number): void {
    if (this.reading || this.ended) {
      return;
    }
    const reader = this.bodyReader;
    if (!reader) {
      this.complete = true;
      this.ended = true;
      this.push(null);
      return;
    }
    this.reading = true;
    void this.readRequestChunk(reader);
  }

  override _destroy(
    error: Error | null,
    callback: (error?: Error | null) => void,
  ): void {
    if (!this.ended) {
      void this.bodyReader?.cancel(error ?? undefined).catch(() => {});
    }
    super._destroy(error, callback);
  }

  private async readRequestChunk(
    reader: ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>,
  ): Promise<void> {
    try {
      const chunk = await reader.read();
      if (chunk.done) {
        this.complete = true;
        this.ended = true;
        this.push(null);
      } else {
        this.push(chunk.value);
      }
    } catch (error) {
      this.destroy(asError(error));
    } finally {
      this.reading = false;
    }
  }
}

function toIncomingMessage(
  request: Request,
  clientAddress: string | undefined,
): IncomingMessage {
  const incoming = new FetchIncomingMessage(request, clientAddress);
  setServerRequestUrl(incoming, request.url);
  return incoming;
}

export function createFetchRequestHandler(
  context: RequestContext,
  authenticationFailures = new AuthenticationFailureLimiter(),
): CatalogFetchRequestHandler {
  return (request: Request, options?: CatalogFetchRequestOptions) => {
    const incoming = toIncomingMessage(request, options?.clientAddress);
    const response = new FetchResponseWriter(request.method);
    response.once('finish', () => {
      if (!response.shouldKeepAlive) {
        incoming.destroy();
      }
    });
    const pending = handleCatalogRequest(
      incoming,
      response,
      context,
      authenticationFailures,
      (controller) => {
        controller.signal.addEventListener('abort', () => {
          if (context.state.closingOrClosed) {
            response.destroy(asError(controller.signal.reason));
          }
        }, { once: true });
      },
    );
    trackHandler(context.state, pending);
    void pending.catch((error: unknown) => response.fail(error));

    const onAbort = () => {
      const error = asError(request.signal.reason);
      incoming.destroy();
      response.destroy(error);
    };
    const removeAbortListener = () => {
      request.signal.removeEventListener('abort', onAbort);
    };
    response.once('finish', removeAbortListener);
    response.once('close', removeAbortListener);
    if (request.signal.aborted) {
      incoming.destroy();
      response.destroy(asError(request.signal.reason));
    } else {
      request.signal.addEventListener('abort', onAbort, { once: true });
    }
    return response.response;
  };
}
