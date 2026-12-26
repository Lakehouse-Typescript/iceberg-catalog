import type { IncomingMessage } from 'node:http';
import { icebergRestEndpointList } from 'iceberg-typescript/server';
import type { Namespace, TableIdentifier } from
  'iceberg-typescript/catalog-sql';
import type { CatalogTableHandle, IcebergServerOptions } from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { validateLatestTable } from '../../metadata/latest-validation.js';
import {
  getIcebergErrorCode,
  HttpError,
  isFilesystemNotFound,
  type HttpResponseWriter,
  requiredString,
} from '../../shared/http-utils.js';
import { isRecord, isStringArray } from '../../shared/value-utils.js';
import { assertSafeIdentifier } from '../locations.js';
import { sameIdentifier } from '../identifier-utils.js';
import { catalogFunctions } from '../function-capability.js';
import { catalogViews } from '../view-capability.js';
import { catalogTableCapabilities } from '../table-capability.js';
import type { CatalogServerRuntimeConfig } from
  '../server/runtime-config.js';
import {
  catalogServerRuntimeConfig,
} from '../server/runtime-config.js';
export { sameIdentifier, sameNamespace } from '../identifier-utils.js';

export const defaultNamespaceSeparator = '\x1f';
const defaultManagementPageSize = 100;
export const maximumManagementPageSize = 1000;

export function matchesIfNoneMatch(
  header: string | readonly string[] | undefined,
  etag: string,
): boolean {
  if (header === undefined) {
    return false;
  }
  const value = typeof header === 'string' ? header : header.join(',');
  let start = 0;
  let quoted = false;
  for (let index = 0; index <= value.length; index += 1) {
    if (index < value.length && value[index] === '"') {
      quoted = !quoted;
    }
    if (index === value.length || (value[index] === ',' && !quoted)) {
      const candidate = value.slice(start, index).trim();
      const comparable = candidate.startsWith('W/')
        ? candidate.slice(2).trim()
        : candidate;
      if (candidate === '*' || comparable === etag) {
        return true;
      }
      start = index + 1;
    }
  }
  return false;
}

interface CachedConfigResponse {
  signature: ConfigResponseSignature;
  body: Buffer;
}

interface ConfigResponseSignature {
  prefix: string;
  hasIdempotency: boolean;
  idempotencyLifetime: string;
  pageSize: number;
  hasScanPlanning: boolean;
  startSnapshotInclusive: boolean;
  hasPlanStore: boolean;
  remoteSigningEnabled: boolean;
  reportsMetrics: boolean;
  loadsStorageCredentials: boolean;
  createsTables: boolean;
  registersTables: boolean;
  unregistersTables: boolean;
  commitsMetadataTransactions: boolean;
  hasFunctions: boolean;
  hasViews: boolean;
}

const cachedConfigResponses = new WeakMap<
  IcebergServerOptions,
  CachedConfigResponse
>();

// Reserve room for route prefixes, headers and credentials in HTTP requests.
export function assertAddressableName(
  namespace: readonly string[],
  name?: string,
): void {
  const parts = name === undefined ? namespace : [...namespace, name];
  let length = 0;
  for (const part of parts) {
    if (!part.isWellFormed()) {
      throw new HttpError(400, 'Catalog names must contain valid Unicode');
    }
    length += (length ? 3 : 0) + encodeURIComponent(part).length;
    if (length > 8192) {
      throw new HttpError(400, 'Encoded catalog identifier exceeds 8192 bytes');
    }
  }
}

export function decodeSegment(encodedSegment: string): string {
  try {
    return decodeURIComponent(encodedSegment);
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

export function readManagementPageSize(url: URL): number {
  const pageSizeValue = url.searchParams.get('pageSize');
  const pageSize = pageSizeValue === null
    ? defaultManagementPageSize
    : Number(pageSizeValue);
  if (
    !Number.isSafeInteger(pageSize) || pageSize < 1 ||
    pageSize > maximumManagementPageSize
  ) {
    throw new HttpError(
      400,
      `pageSize must be from 1 to ${maximumManagementPageSize}`,
    );
  }
  return pageSize;
}

export function nextPageTokenProperty(
  token: string | null,
): { 'next-page-token'?: string } {
  return token === null ? {} : { 'next-page-token': token };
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
    isFilesystemNotFound(error)) {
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
  try {
    return await validateLatestTable(
      table,
      (candidate) => validateTable(id, candidate, { signal }),
      () => loadTableHandle(catalog, id, signal),
    );
  } catch (error) {
    throw storedMetadataFailure(error);
  }
}

export async function loadTableHandle(
  catalog: IcebergServerOptions['catalog'],
  id: TableIdentifier,
  signal: AbortSignal,
): Promise<CatalogTableHandle> {
  try {
    return await catalog.loadTable(id, { signal });
  } catch (error) {
    const failure = storedMetadataFailure(error);
    if (failure !== error) {
      throw failure;
    }
    noSuchResource(error, 'NoSuchTableException', 'Table');
  }
}

export function storedMetadataFailure(error: unknown): unknown {
  const code = getIcebergErrorCode(error);
  if (code === 'CORRUPT_DATA' || code === 'INVALID_METADATA') {
    return new HttpError(
      500,
      'Stored table metadata is invalid',
      'InternalServerError',
      'INVALID_METADATA',
    );
  }
  return error;
}

export function clientMetadataValidationFailure(error: unknown): unknown {
  const code = getIcebergErrorCode(error);
  if (code !== 'CORRUPT_DATA' && code !== 'INVALID_METADATA') {
    return error;
  }
  return new HttpError(
    400,
    error instanceof Error ? error.message : 'Client table metadata is corrupt',
    'BadRequestException',
    'INVALID_METADATA',
  );
}

export function pathSegments(request: IncomingMessage, parsedUrl?: URL): {
  url: URL;
  path: string[];
} {
  const url = parsedUrl ?? new URL(request.url ?? '/', 'http://catalog.local');
  assertNoEmptyPathSegments(url.pathname);
  const path = url.pathname.split('/').filter(Boolean);
  if (path.shift() !== 'v1') {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  return { url, path };
}

export function assertNoEmptyPathSegments(pathname: string): void {
  if (pathname.includes('//')) {
    throw new HttpError(
      400,
      'URL paths cannot contain empty segments',
      'BadRequestException',
    );
  }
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

export function identifierFromPath(
  namespace: Namespace,
  encodedName: string | undefined,
): TableIdentifier {
  if (encodedName === undefined) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  const id = identifier(namespace, decodeSegment(encodedName));
  assertSafeIdentifier(id);
  return id;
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

export function assertCommitIdentifier(
  value: unknown,
  target: TableIdentifier,
): void {
  if (value === undefined) {
    return;
  }
  if (!sameIdentifier(bodyIdentifier(value, 'identifier'), target)) {
    throw new HttpError(400, 'Commit identifier must match the request path');
  }
}

export function empty(response: HttpResponseWriter, status = 204): void {
  response.writeHead(status);
  response.end();
}

export function sendConfig(
  response: HttpResponseWriter,
  options: IcebergServerOptions,
  resolvedConfig?: CatalogServerRuntimeConfig,
): void {
  const runtimeConfig = catalogServerRuntimeConfig(options, resolvedConfig);
  let cached = cachedConfigResponses.get(options);
  if (!cached || !matchesConfigResponseSignature(
    cached.signature,
    options,
    runtimeConfig,
  )) {
    const signature = configResponseSignature(options, runtimeConfig);
    const payload = {
      overrides: options.prefix ? { prefix: options.prefix } : {},
      ...(options.idempotency && {
        'idempotency-key-lifetime':
          options.idempotency.keyLifetime ?? 'PT30M',
      }),
      defaults: {
        'namespace-separator': encodeURIComponent(defaultNamespaceSeparator),
        'rest-page-size': String(Math.min(
          runtimeConfig.rest.defaultPageSize,
          runtimeConfig.rest.maxPageSize,
        )),
        ...(options.scanPlanning && {
          'rest-scan-planning.start-snapshot-inclusive': String(
            options.scanPlanning.startSnapshotInclusive ?? true,
          ),
        }),
        ...(options.signStorageRequest && {
          's3.remote-signing-enabled': 'true',
        }),
      },
      endpoints: icebergRestEndpointList({
        createTable: signature.createsTables,
        registerTable: signature.registersTables,
        unregisterTable: signature.unregistersTables,
        views: signature.hasViews,
        functions: signature.hasFunctions,
        multiTableCommit: signature.commitsMetadataTransactions,
        scanPlanning: signature.hasScanPlanning,
        deferredScanPlanning: signature.hasPlanStore,
        metricsReporting: signature.reportsMetrics,
        credentialVending: signature.loadsStorageCredentials,
        remoteSigning: signature.remoteSigningEnabled,
      }),
    };
    cached = {
      signature,
      body: Buffer.from(JSON.stringify(payload)),
    };
    cachedConfigResponses.set(options, cached);
  }
  response.writeHead(200, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': cached.body.byteLength,
  });
  response.end(cached.body);
}

function configResponseSignature(
  options: IcebergServerOptions,
  runtimeConfig: CatalogServerRuntimeConfig,
): ConfigResponseSignature {
  const scanPlanning = options.scanPlanning || undefined;
  return {
    prefix: options.prefix ?? '',
    hasIdempotency: options.idempotency !== undefined,
    idempotencyLifetime: options.idempotency?.keyLifetime ?? 'PT30M',
    pageSize: Math.min(
      runtimeConfig.rest.defaultPageSize,
      runtimeConfig.rest.maxPageSize,
    ),
    hasScanPlanning: scanPlanning !== undefined,
    startSnapshotInclusive: scanPlanning?.startSnapshotInclusive ?? true,
    hasPlanStore: Boolean(scanPlanning?.store),
    remoteSigningEnabled: Boolean(options.signStorageRequest),
    reportsMetrics: Boolean(options.reportMetrics),
    loadsStorageCredentials: Boolean(options.loadStorageCredentials),
    ...catalogTableCapabilities(options),
    unregistersTables: Boolean(options.catalog.unregisterTable),
    commitsMetadataTransactions: Boolean(
      options.catalog.commitTableMetadataTransaction,
    ),
    hasFunctions: Boolean(catalogFunctions(options.catalog)),
    hasViews: Boolean(catalogViews(options.catalog)),
  };
}

function matchesConfigResponseSignature(
  signature: ConfigResponseSignature,
  options: IcebergServerOptions,
  runtimeConfig: CatalogServerRuntimeConfig,
): boolean {
  const scanPlanning = options.scanPlanning || undefined;
  return matchesConfigRequestSettings(signature, options, scanPlanning) &&
    signature.pageSize === Math.min(
      runtimeConfig.rest.defaultPageSize,
      runtimeConfig.rest.maxPageSize,
    ) &&
    matchesConfigServiceFeatures(signature, options) &&
    matchesConfigCatalogCapabilities(signature, options);
}

function matchesConfigRequestSettings(
  signature: ConfigResponseSignature,
  options: IcebergServerOptions,
  scanPlanning: Exclude<
    IcebergServerOptions['scanPlanning'],
    false | undefined
  > | undefined,
): boolean {
  return signature.prefix === (options.prefix ?? '') &&
    signature.hasIdempotency === (options.idempotency !== undefined) &&
    signature.idempotencyLifetime ===
      (options.idempotency?.keyLifetime ?? 'PT30M') &&
    signature.hasScanPlanning === (scanPlanning !== undefined) &&
    signature.startSnapshotInclusive ===
      (scanPlanning?.startSnapshotInclusive ?? true) &&
    signature.hasPlanStore === Boolean(scanPlanning?.store);
}

function matchesConfigServiceFeatures(
  signature: ConfigResponseSignature,
  options: IcebergServerOptions,
): boolean {
  return signature.remoteSigningEnabled === Boolean(
    options.signStorageRequest,
  ) &&
    signature.reportsMetrics === Boolean(options.reportMetrics) &&
    signature.loadsStorageCredentials ===
      Boolean(options.loadStorageCredentials);
}

function matchesConfigCatalogCapabilities(
  signature: ConfigResponseSignature,
  options: IcebergServerOptions,
): boolean {
  const { createsTables, registersTables } = catalogTableCapabilities(options);
  return signature.createsTables === createsTables &&
    signature.registersTables === registersTables &&
    signature.unregistersTables ===
      Boolean(options.catalog.unregisterTable) &&
    signature.commitsMetadataTransactions ===
      Boolean(options.catalog.commitTableMetadataTransaction) &&
    signature.hasFunctions === Boolean(catalogFunctions(options.catalog)) &&
    signature.hasViews === Boolean(catalogViews(options.catalog));
}
