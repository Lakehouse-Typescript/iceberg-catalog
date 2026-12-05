import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { IncomingMessage } from 'node:http';
import type { NamespaceRouteContext } from './context.js';
import {
  assertLiveResponse,
  HttpError,
} from '../../shared/http-utils.js';

const requestHopByHopHeaders = new Set([
  'connection',
  'content-length',
  'expect',
  'host',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
]);

const responseHopByHopHeaders = new Set([
  'connection',
  'content-length',
  'keep-alive',
  'transfer-encoding',
  'upgrade',
  'x-request-id',
]);

const originalRequestUrls = new WeakMap<IncomingMessage, string>();

export function setServerRequestUrl(
  request: IncomingMessage,
  url: string,
): void {
  originalRequestUrls.set(request, url);
}

function requestHeaders(
  context: Pick<NamespaceRouteContext, 'request'>,
): Headers {
  const headers = new Headers();
  for (const [name, rawValue] of Object.entries(context.request.headers)) {
    if (rawValue === undefined || requestHopByHopHeaders.has(name)) {
      continue;
    }
    headers.set(name, Array.isArray(rawValue) ? rawValue.join(', ') : rawValue);
  }
  return headers;
}

export function createServerFetchRequest(
  context: Pick<NamespaceRouteContext, 'request' | 'signal'>,
  body?: Buffer,
): Request {
  const method = context.request.method ?? 'GET';
  return new Request(
    new URL(
      originalRequestUrls.get(context.request) ?? context.request.url ?? '/',
      'http://catalog.local',
    ),
    {
      method,
      headers: requestHeaders(context),
      ...(body !== undefined && { body: new Uint8Array(body) }),
      signal: context.signal,
    },
  );
}

export async function forwardServerRestRequest(
  context: NamespaceRouteContext,
  body?: Buffer,
): Promise<Response> {
  const handler = context.serverRestHandler;
  if (!handler) {
    throw new HttpError(
      503,
      'The requested server REST feature is unavailable',
      'ServiceUnavailableException',
    );
  }
  const request = createServerFetchRequest(context, body);
  return await handler(request, context.authorize, context.onError);
}

export async function sendServerRestResponse(
  context: Pick<NamespaceRouteContext, 'response' | 'signal'>,
  result: Response,
): Promise<void> {
  const { response, signal } = context;
  response.statusCode = result.status;
  for (const [name, value] of result.headers) {
    if (!responseHopByHopHeaders.has(name.toLowerCase())) {
      response.setHeader(name, value);
    }
  }
  if (!result.body) {
    response.end();
    return;
  }
  assertLiveResponse(response);
  await pipeline(
    Readable.from(result.body, { objectMode: false }),
    response,
    { signal },
  );
}
