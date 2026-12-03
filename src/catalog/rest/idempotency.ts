import { createHash } from 'node:crypto';
import type { IncomingMessage, OutgoingHttpHeaders } from 'node:http';
import { IcebergError } from 'iceberg-typescript';
import {
  parseIcebergJson,
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/sql';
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
import { isRecord, isStringArray } from '../../shared/value-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  commitStateUnknownError,
  internalIdempotencyCredentialHeader,
  tableResponseWithStorageCredentials,
} from './storage-vending.js';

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
  principalSubject: string,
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
  const delegation = request.headers['x-iceberg-access-delegation'];
  const headers = contentType === undefined
    ? []
    : [['content-type', contentType]];
  const delegationHeader = Array.isArray(delegation)
    ? delegation.join(',')
    : delegation ?? null;
  const hash = createHash('sha256');
  hash.update(JSON.stringify([
    context.scope,
    principalSubject,
    (request.method ?? 'GET').toUpperCase(),
    url.pathname,
    url.search,
    headers,
    delegationHeader,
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
      await action({
        ...context,
        response: capture.response,
        signal: context.signal,
      });
      if (!capture.ended) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Idempotent mutation did not produce a response',
        );
      }
    } catch (error) {
      if (context.signal.aborted) {
        throw error;
      }
      context.onError(error);
      if (!capture.ended) {
        sendIcebergError(capture.response, error);
      }
    }
    return capture.toResponse();
  });
  await writeResponse(
    context.response,
    await refreshVendedCredentials(context, response),
  );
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

function withoutCredentialReplay(stored: Response): Response {
  const headers = new Headers(stored.headers);
  headers.delete(internalIdempotencyCredentialHeader);
  const response = stored.clone();
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

async function refreshVendedCredentials(
  context: NamespaceRouteContext,
  stored: Response,
): Promise<Response> {
  const request = credentialReplayRequest(stored);
  if (!request) {
    return stored;
  }
  const saved = await storedTableResponse(stored);
  if (
    saved.metadataLocation === undefined ||
    !await matchesCurrentTable(context, request.identifier, saved.metadata)
  ) {
    return withoutCredentialReplay(stored);
  }
  return await createCredentialReplayResponse(
    context,
    stored,
    request,
    saved,
  );
}

interface CredentialReplayRequest {
  identifier: TableIdentifier;
  access: 'read-only' | 'read-write';
}

interface SavedTableResponse {
  body: Record<string, unknown>;
  metadata: ReturnType<typeof parseMetadata>;
  metadataLocation: string | undefined;
}

function credentialReplayRequest(
  stored: Response,
): CredentialReplayRequest | undefined {
  const encodedIdentifier = stored.headers.get(
    internalIdempotencyCredentialHeader,
  );
  if (!encodedIdentifier) {
    return;
  }
  let credentialRequest: unknown;
  try {
    credentialRequest = JSON.parse(
      Buffer.from(encodedIdentifier, 'base64url').toString('utf8'),
    );
  } catch {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Stored credential response has an invalid table identifier',
    );
  }
  const identifier = isRecord(credentialRequest)
    ? credentialRequest.identifier
    : undefined;
  const access = isRecord(credentialRequest)
    ? credentialRequest.access
    : undefined;
  if (
    !isRecord(identifier) || !isStringArray(identifier.namespace) ||
    typeof identifier.name !== 'string' ||
    (access !== 'read-only' && access !== 'read-write')
  ) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Stored credential response has an invalid table identifier',
    );
  }
  return {
    identifier: {
      namespace: identifier.namespace,
      name: identifier.name,
    },
    access,
  };
}

async function storedTableResponse(
  stored: Response,
): Promise<SavedTableResponse> {
  let storedBody: unknown;
  try {
    storedBody = parseIcebergJson(await stored.clone().text());
  } catch {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Stored credential response has invalid JSON',
    );
  }
  if (!isRecord(storedBody) || !isRecord(storedBody.metadata)) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Stored credential response has invalid table metadata',
    );
  }
  return {
    body: storedBody,
    metadata: parseMetadata(stringifyIcebergJson(storedBody.metadata)),
    metadataLocation: typeof storedBody['metadata-location'] === 'string'
      ? storedBody['metadata-location']
      : undefined,
  };
}

async function matchesCurrentTable(
  context: NamespaceRouteContext,
  identifier: TableIdentifier,
  metadata: ReturnType<typeof parseMetadata>,
): Promise<boolean> {
  try {
    const current = await context.options.catalog.loadTable(identifier, {
      signal: context.signal,
    });
    return current.metadata['table-uuid'] === metadata['table-uuid'] &&
      current.metadata.location === metadata.location;
  } catch (error) {
    if (context.signal.aborted) {
      throw context.signal.reason ?? error;
    }
    return false;
  }
}

async function createCredentialReplayResponse(
  context: NamespaceRouteContext,
  stored: Response,
  request: CredentialReplayRequest,
  saved: SavedTableResponse,
): Promise<Response> {
  const metadataLocation = saved.metadataLocation;
  if (metadataLocation === undefined) {
    return withoutCredentialReplay(stored);
  }
  let responseBody: Awaited<
    ReturnType<typeof tableResponseWithStorageCredentials>
  >;
  try {
    responseBody = await tableResponseWithStorageCredentials(
      context,
      request.identifier,
      saved.metadata,
      metadataLocation,
      true,
      false,
      request.access,
    );
  } catch {
    throw commitStateUnknownError();
  }
  const refreshedConfig = isRecord(responseBody.body.config)
    ? responseBody.body.config
    : {};
  const storedConfig = isRecord(saved.body.config)
    ? { ...saved.body.config }
    : {};
  for (const key of [
    'client.refresh-credentials-endpoint',
    's3.client.refresh-credentials-endpoint',
    'gcs.oauth2.refresh-credentials-endpoint',
    'adls.refresh-credentials-endpoint',
  ]) {
    if (typeof refreshedConfig[key] === 'string') {
      storedConfig[key] = refreshedConfig[key];
    }
  }
  const replayBody = {
    ...saved.body,
    config: storedConfig,
    ...(responseBody.body['storage-credentials'] !== undefined && {
      'storage-credentials': responseBody.body['storage-credentials'],
    }),
  };
  const headers = new Headers(stored.headers);
  headers.delete(internalIdempotencyCredentialHeader);
  headers.delete('content-length');
  if (responseBody.hasVendedCredentials) {
    headers.set('cache-control', 'no-store');
  }
  if (responseBody.etag !== undefined) {
    headers.set('etag', responseBody.etag);
  }
  const body = Buffer.from(stringifyIcebergJson(replayBody));
  headers.set('content-length', String(body.byteLength));
  return new Response(body, { status: stored.status, headers });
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
