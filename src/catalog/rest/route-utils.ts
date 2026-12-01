import { createHash } from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import type { CatalogTableHandle, IcebergServerOptions } from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { compareKeyParts } from '../../shared/key-order.js';
import {
  getIcebergErrorCode,
  HttpError,
  type HttpResponseWriter,
  requiredString,
  sendJson,
} from '../../shared/http-utils.js';
import { isRecord, isStringArray } from '../../shared/value-utils.js';
import { catalogFunctions } from '../function-capability.js';
import { catalogViews } from '../view-capability.js';

export const defaultNamespaceSeparator = '\x1f';

const baseRestEndpoints = [
  'GET /v1/{prefix}/namespaces',
  'POST /v1/{prefix}/namespaces',
  'GET /v1/{prefix}/namespaces/{namespace}',
  'HEAD /v1/{prefix}/namespaces/{namespace}',
  'DELETE /v1/{prefix}/namespaces/{namespace}',
  'POST /v1/{prefix}/namespaces/{namespace}/properties',
  'GET /v1/{prefix}/namespaces/{namespace}/tables',
  'POST /v1/{prefix}/namespaces/{namespace}/tables',
  'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  'HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  'DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  'POST /v1/{prefix}/namespaces/{namespace}/register',
  'POST /v1/{prefix}/tables/rename',
];

function restEndpoints(options: IcebergServerOptions): string[] {
  const scanPlanning = options.scanPlanning || undefined;
  return [
    ...baseRestEndpoints,
    ...(options.reportMetrics
      ? [
          'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics',
        ]
      : []),
    ...(options.loadStorageCredentials
      ? [
          'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials',
        ]
      : []),
    ...(options.signStorageRequest
      ? [
          'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/sign',
        ]
      : []),
    ...(scanPlanning
      ? [
          'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
          ...(scanPlanning.store
            ? [
                'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/' +
                  'plan/{plan-id}',
                'DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/' +
                  'plan/{plan-id}',
                'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks',
              ]
            : []),
        ]
      : []),
    ...(options.catalog.unregisterTable
      ? [
          'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister',
        ]
      : []),
    ...(catalogFunctions(options.catalog)
      ? [
          'GET /v1/{prefix}/namespaces/{namespace}/functions',
          'GET /v1/{prefix}/namespaces/{namespace}/functions/{function}',
        ]
      : []),
    ...(options.catalog.commitTableMetadataTransaction
      ? ['POST /v1/{prefix}/transactions/commit']
      : []),
    ...(catalogViews(options.catalog)
      ? [
          'GET /v1/{prefix}/namespaces/{namespace}/views',
          'POST /v1/{prefix}/namespaces/{namespace}/views',
          'GET /v1/{prefix}/namespaces/{namespace}/views/{view}',
          'HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}',
          'POST /v1/{prefix}/namespaces/{namespace}/views/{view}',
          'DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}',
          'POST /v1/{prefix}/namespaces/{namespace}/register-view',
          'POST /v1/{prefix}/views/rename',
        ]
      : []),
  ];
}

export function decodeSegment(encodedSegment: string): string {
  try {
    return decodeURIComponent(encodedSegment.replaceAll('+', '%20'));
  } catch {
    throw new HttpError(400, 'Invalid URL path encoding');
  }
}

export function namespaceSegment(encodedNamespace: string): string[] {
  const encodedSeparator = encodeURIComponent(defaultNamespaceSeparator);
  return encodedNamespace.split(new RegExp(encodedSeparator, 'iu'))
    .map(decodeSegment);
}

export function namespaceQuery(queryValue: string | null): string[] {
  return queryValue ? queryValue.split(defaultNamespaceSeparator) : [];
}

export function namespaceBody(bodyValue: unknown): string[] {
  if (!isStringArray(bodyValue) || !bodyValue.length ||
    !bodyValue.every((part) => part.length > 0)) {
    throw new HttpError(400, 'namespace must be a non-empty string array');
  }
  return bodyValue;
}

export function tableResponse(
  metadata: { readonly location: string },
  metadataLocation?: string,
): {
  'metadata-location'?: string;
  metadata: unknown;
  config: { 'table-location': string };
} {
  return {
    ...(metadataLocation !== undefined && {
      'metadata-location': metadataLocation,
    }),
    metadata,
    config: { 'table-location': metadata.location },
  };
}

export function identifierKey(identifier: {
  namespace: readonly string[];
  name: string;
}): string[] {
  return [...identifier.namespace, identifier.name];
}

export function noSuchResource(
  error: unknown,
  type: string,
  label: string,
): never {
  const code = getIcebergErrorCode(error);
  if (code === 'CATALOG_NOT_FOUND' || code === 'FILE_NOT_FOUND' ||
    (error !== null && typeof error === 'object' && 'code' in error &&
      error.code === 'ENOENT')) {
    throw new HttpError(404, `${label} not found`, type);
  }
  throw error;
}

export async function loadValidatedTable(
  catalog: IcebergServerOptions['catalog'],
  id: TableIdentifier,
  signal: AbortSignal,
  validateTable: TableMetadataValidator,
): Promise<CatalogTableHandle> {
  const table = await loadTableHandle(catalog, id, signal);
  await validateTable(id, table, { signal });
  return table;
}

export async function loadTableHandle(
  catalog: IcebergServerOptions['catalog'],
  id: TableIdentifier,
  signal: AbortSignal,
): Promise<CatalogTableHandle> {
  try {
    return await catalog.loadTable(id, { signal });
  } catch (error) {
    noSuchResource(error, 'NoSuchTableException', 'Table');
  }
}

export function pathSegments(request: IncomingMessage): {
  url: URL;
  path: string[];
} {
  const url = new URL(request.url ?? '/', 'http://catalog.local');
  const path = url.pathname.split('/').filter(Boolean);
  if (path.shift() !== 'v1') {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  return { url, path };
}

export function withPrefix(
  path: string[],
  prefix: string | undefined,
): string[] {
  if (prefix && path.shift() !== prefix) {
    throw new HttpError(404, 'Catalog prefix not found', 'NotFoundException');
  }
  return path;
}

export function identifier(
  namespace: readonly string[],
  name: unknown,
): TableIdentifier {
  return { namespace, name: requiredString(name, 'name') };
}

export function bodyIdentifier(
  bodyValue: unknown,
  label: string,
): TableIdentifier {
  if (!isRecord(bodyValue)) {
    throw new HttpError(400, `${label} must be an object`);
  }
  return {
    namespace: namespaceBody(bodyValue.namespace),
    name: requiredString(bodyValue.name, `${label}.name`),
  };
}

export function empty(response: HttpResponseWriter, status = 204): void {
  response.writeHead(status);
  response.end();
}

export function tableEtag(metadataLocation: string, url: URL): string {
  const query = [...url.searchParams.entries()].sort((left, right) =>
    compareKeyParts(left, right));
  const opaqueTag = createHash('sha256')
    .update(metadataLocation)
    .update('\0')
    .update(JSON.stringify(query))
    .digest('base64url');
  return `"${opaqueTag}"`;
}

function etagMatches(headerValue: string, etag: string): boolean {
  const candidate = headerValue.trim();
  if (candidate === '*') {
    return true;
  }
  const comparable = candidate.startsWith('W/')
    ? candidate.slice(2).trim()
    : candidate;
  return comparable === etag;
}

export function matchesIfNoneMatch(
  header: string | undefined,
  etag: string,
): boolean {
  if (header === undefined) {
    return false;
  }
  let start = 0;
  let quoted = false;
  for (let index = 0; index <= header.length; index += 1) {
    if (index < header.length && header[index] === '"') {
      quoted = !quoted;
    }
    if (index === header.length || (header[index] === ',' && !quoted)) {
      if (etagMatches(header.slice(start, index), etag)) {
        return true;
      }
      start = index + 1;
    }
  }
  return false;
}

export function sendConfig(
  response: HttpResponseWriter,
  options: IcebergServerOptions,
): void {
  sendJson(response, 200, {
    ...(options.prefix && { overrides: { prefix: options.prefix } }),
    ...(options.idempotency && {
      'idempotency-key-lifetime': options.idempotency.keyLifetime ?? 'PT30M',
    }),
    defaults: {
      'namespace-separator': encodeURIComponent(defaultNamespaceSeparator),
      ...(options.scanPlanning && {
        'rest-scan-planning.start-snapshot-inclusive': String(
          options.scanPlanning.startSnapshotInclusive ?? true,
        ),
      }),
      ...(options.signStorageRequest && {
        's3.remote-signing-enabled': 'true',
      }),
    },
    endpoints: restEndpoints(options),
  });
}
