import type { DeepReadonly } from 'iceberg-typescript';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import {
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import {
  loadTableStorageCredentials,
  parseStorageDelegationHeader,
  storageCredentialRefreshEndpoint,
  tableEtag,
  tableResponse,
  withStorageCredentialRefreshEndpoint,
} from 'iceberg-typescript/server';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type { CatalogTableEnrichment } from '../management-types.js';
import type { NamespaceRouteContext } from './context.js';
import { HttpError, sendJson } from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import { createServerFetchRequest } from './server-rest-bridge.js';

export const internalIdempotencyCredentialHeader =
  'x-iceberg-internal-idempotency-vended-table';

export function requestedVendedCredentials(
  context: NamespaceRouteContext,
): boolean {
  const delegation = parseStorageDelegationHeader(
    context.request.headers['x-iceberg-access-delegation'],
  );
  return delegation.vended && !delegation.none;
}

export interface BuiltTableResponse {
  readonly body: Record<string, unknown>;
  readonly etag?: string;
  readonly hasVendedCredentials: boolean;
}

export type VendedStorageAccess = 'read-only' | 'read-write';

export function commitStateUnknownError(): HttpError {
  return new HttpError(
    500,
    'Commit state is unknown',
    'CommitStateUnknownException',
  );
}

export function committedTableResponseWithoutCredentials(
  context: NamespaceRouteContext,
  metadata: DeepReadonly<TableMetadata>,
  metadataLocation?: string,
): BuiltTableResponse {
  const etag = metadataLocation === undefined
    ? undefined
    : tableEtag(metadataLocation, context.url, {});
  if (etag !== undefined) {
    context.response.setHeader('ETag', etag);
  }
  return {
    body: tableResponse(
      metadata,
      metadataLocation,
      [],
      { config: { 'table-location': metadata.location } },
      { includeEmptyStorageCredentials: false },
    ),
    ...(etag !== undefined && { etag }),
    hasVendedCredentials: false,
  };
}

function idempotentCredentialResponse(
  context: NamespaceRouteContext,
  identifier: TableIdentifier,
  response: Record<string, unknown>,
  etag: string | undefined,
  access: VendedStorageAccess,
): BuiltTableResponse {
  context.response.setHeader('Cache-Control', 'no-store');
  context.response.setHeader(
    internalIdempotencyCredentialHeader,
    Buffer.from(JSON.stringify({ identifier, access }))
      .toString('base64url'),
  );
  return {
    body: response,
    ...(etag !== undefined && { etag }),
    hasVendedCredentials: true,
  };
}

function credentialEnrichment(
  context: NamespaceRouteContext,
  identifier: TableIdentifier,
  enrichment: CatalogTableEnrichment,
  credentials: Parameters<typeof withStorageCredentialRefreshEndpoint>[1],
  advertiseWithoutCredentials = false,
): CatalogTableEnrichment {
  const endpoint = storageCredentialRefreshEndpoint(identifier, {
    ...(context.options.prefix !== undefined && {
      prefix: context.options.prefix,
    }),
  });
  return withStorageCredentialRefreshEndpoint(
    enrichment,
    credentials,
    endpoint,
    {},
    advertiseWithoutCredentials,
  );
}

export async function tableResponseWithStorageCredentials(
  context: NamespaceRouteContext,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  metadataLocation?: string,
  includeStorageCredentials = true,
  markForIdempotency = true,
  access: VendedStorageAccess = 'read-only',
): Promise<BuiltTableResponse> {
  const enrichment = await context.options.loadTableEnrichment?.({
    request: createServerFetchRequest(context),
    identifier,
    metadata,
    ...(metadataLocation !== undefined && { metadataLocation }),
  }) ?? {};
  const hasReadRestrictions = !emptyReadRestrictions(
    enrichment.readRestrictions,
  );
  const responseEnrichment: CatalogTableEnrichment = {
    ...enrichment,
    config: {
      ...enrichment.config,
      'table-location': metadata.location,
      ...(context.options.signStorageRequest && !hasReadRestrictions && {
        's3.remote-signing-enabled': 'true',
      }),
    },
  };
  const etag = metadataLocation === undefined
    ? undefined
    : tableEtag(metadataLocation, context.url, enrichment);
  if (etag !== undefined) {
    context.response.setHeader('ETag', etag);
  }
  const response = tableResponse(
    metadata,
    metadataLocation,
    [],
    responseEnrichment,
    { includeEmptyStorageCredentials: false },
  );
  const vendor = context.options.loadStorageCredentials;
  if (
    hasReadRestrictions || !includeStorageCredentials || !vendor ||
    !requestedVendedCredentials(context)
  ) {
    return {
      body: response,
      ...(etag !== undefined && { etag }),
      hasVendedCredentials: false,
    };
  }
  if (
    markForIdempotency && context.idempotency &&
    context.idempotencyRequest
  ) {
    return idempotentCredentialResponse(
      context,
      identifier,
      response,
      etag,
      access,
    );
  }
  try {
    const credentials = await loadTableStorageCredentials(vendor, {
      request: createServerFetchRequest(context),
      identifier,
      metadata: parseMetadata(stringifyIcebergJson(metadata)),
      access,
    });
    if (credentials.length === 0) {
      throw new HttpError(
        501,
        'Storage credential vending did not return table credentials',
        'UnsupportedOperationException',
      );
    }
    const credentialResponse = credentialEnrichment(
      context,
      identifier,
      responseEnrichment,
      credentials,
    );
    context.response.setHeader('Cache-Control', 'no-store');
    return {
      body: tableResponse(
        metadata,
        metadataLocation,
        credentials,
        credentialResponse,
        { includeEmptyStorageCredentials: false },
      ),
      ...(etag !== undefined && { etag }),
      hasVendedCredentials: credentials.length > 0,
    };
  } catch (error) {
    return credentialFailureResponse(
      context,
      identifier,
      metadata,
      metadataLocation,
      responseEnrichment,
      etag,
      error,
    );
  }
}

export async function sendTableResponseWithStorageCredentials(
  context: NamespaceRouteContext,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  metadataLocation: string | undefined,
): Promise<void> {
  const response = await tableResponseWithStorageCredentials(
    context,
    identifier,
    metadata,
    metadataLocation,
    true,
    true,
    'read-write',
  );
  sendJson(context.response, 200, response.body, true);
}

function credentialFailureResponse(
  context: NamespaceRouteContext,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  metadataLocation: string | undefined,
  enrichment: CatalogTableEnrichment,
  etag: string | undefined,
  error: unknown,
): BuiltTableResponse {
  try {
    context.onError(error);
  } catch {
    // A logging failure must not turn a saved mutation into an error.
  }
  const credentialResponse = credentialEnrichment(
    context,
    identifier,
    enrichment,
    [],
    true,
  );
  return {
    body: tableResponse(
      metadata,
      metadataLocation,
      [],
      credentialResponse,
      { includeEmptyStorageCredentials: false },
    ),
    ...(etag !== undefined && { etag }),
    hasVendedCredentials: false,
  };
}

function emptyReadRestrictions(value: unknown): boolean {
  if (value === undefined) {
    return true;
  }
  if (!isRecord(value)) {
    return false;
  }
  const rowFilterKey = 'required-row-filter';
  const projectionsKey = 'required-column-projections';
  if (Object.keys(value).some((key) =>
    key !== rowFilterKey && key !== projectionsKey
  )) {
    return false;
  }
  const columns = value[projectionsKey];
  const filter = value[rowFilterKey];
  const alwaysTrue = filter === true ||
    (isRecord(filter) && Object.keys(filter).length === 1 &&
      filter.type === 'true');
  return (columns === undefined ||
      (Array.isArray(columns) && columns.length === 0)) &&
    (filter == null || alwaysTrue);
}
