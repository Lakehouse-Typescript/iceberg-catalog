import type { TableMetadataCommitResult } from 'iceberg-typescript/sql';
import { withCatalogLocationLockRequests } from '../security.js';
import {
  assertSafeIdentifier,
  tableLocationLockRequests,
} from '../locations.js';
import {
  HttpError,
  sendJson,
} from '../../shared/http-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  empty,
  decodeSegment,
  identifier,
  loadTableHandle,
  loadValidatedTable,
  matchesIfNoneMatch,
  noSuchResource,
  storedMetadataFailure,
} from './route-utils.js';
import { commitTable } from './namespace-table-commit.js';
import { validateLatestTable } from '../../metadata/latest-validation.js';
import type {
  CatalogLocationLockRequest,
  CatalogTableHandle,
} from '../types.js';
import { runIdempotentMutation } from './idempotency.js';
import { tableResponseWithStorageCredentials } from './storage-vending.js';

function metadataForSnapshotMode(
  url: URL,
  metadata: CatalogTableHandle['metadata'],
): CatalogTableHandle['metadata'] {
  const mode = url.searchParams.get('snapshots')?.toLowerCase();
  if (mode === undefined || mode === 'all') {
    return metadata;
  }
  if (mode !== 'refs') {
    throw new HttpError(
      400,
      `Invalid snapshots mode: ${mode}`,
      'BadRequestException',
      'INVALID_ARGUMENT',
    );
  }
  const referencedIds = new Set(
    Object.values(metadata.refs ?? {}).map((reference) =>
      reference['snapshot-id']),
  );
  const currentSnapshotId = metadata['current-snapshot-id'];
  if (currentSnapshotId != null && currentSnapshotId !== -1n) {
    referencedIds.add(currentSnapshotId);
  }
  return {
    ...metadata,
    snapshots: (metadata.snapshots ?? []).filter((snapshot) =>
      referencedIds.has(snapshot['snapshot-id']),
    ),
  };
}

export async function namespaceTableRoute(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<void> {
  const { request, path } = context;
  const unregisterPath = path.length === 5 && path[4] === 'unregister';
  if (path[2] !== 'tables' || (!unregisterPath && path.length !== 4)) {
    return;
  }
  const tableName = path[3];
  if (tableName === undefined) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  const id = identifier(namespace, decodeSegment(tableName));
  assertSafeIdentifier(id);
  if (unregisterPath) {
    await unregisterTable(context, id);
    return;
  }
  switch (request.method) {
    case 'GET':
    case 'HEAD':
      await getTable(context, id);
      return;
    case 'POST':
      await commitTable(context, id);
      return;
    case 'DELETE':
      await deleteTable(context, id);
  }
}

async function unregisterTable(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
): Promise<void> {
  const { authorize, options } = context;
  await authorize('write', { kind: 'table', identifier: id });
  await authorize('read', { kind: 'table', identifier: id });
  const unregister = options.catalog.unregisterTable;
  if (!unregister) {
    throw new HttpError(
      406,
      'This catalog backend does not support table unregistration',
      'UnsupportedOperationException',
    );
  }
  await runIdempotentMutation(context, async (mutationContext) => {
    let result: TableMetadataCommitResult;
    try {
      result = await unregister.call(options.catalog, id);
    } catch (error) {
      noSuchResource(error, 'NoSuchTableException', 'Table');
    }
    mutationContext.signal.throwIfAborted();
    sendJson(mutationContext.response, 200, {
      metadata: result.metadata,
      'metadata-location': result.metadataLocation,
    }, true);
  });
}

async function getTable(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
): Promise<void> {
  const { request, response, options, url, signal, authorize, validateTable } =
    context;
  await authorize('read', { kind: 'table', identifier: id });
  let table = await loadTableHandle(options.catalog, id, signal);
  try {
    const validate = (candidate: CatalogTableHandle) => {
      const view = metadataForSnapshotMode(url, candidate.metadata);
      return validateTable(id, view === candidate.metadata
        ? candidate
        : { ...candidate, metadata: view },
      { signal });
    };
    table = await validateLatestTable(
      table,
      validate,
      () => loadTableHandle(options.catalog, id, signal),
    );
  } catch (error) {
    throw storedMetadataFailure(error);
  }
  const metadata = metadataForSnapshotMode(url, table.metadata);
  const builtResponse = await tableResponseWithStorageCredentials(
    context,
    id,
    metadata,
    table.metadataLocation,
    request.method !== 'HEAD',
  );
  if (request.method === 'HEAD') {
    empty(response);
    return;
  }
  if (
    builtResponse.etag !== undefined &&
    !builtResponse.hasVendedCredentials &&
    matchesIfNoneMatch(
      request.headers['if-none-match'],
      builtResponse.etag,
    )
  ) {
    response.writeHead(304, { ETag: builtResponse.etag });
    response.end();
    return;
  }
  sendJson(response, 200, builtResponse.body, true);
}

export { assertExpectedMetadataLocation } from './namespace-table-commit.js';

async function deleteTable(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
): Promise<void> {
  const { authorize } = context;
  await authorize('write', { kind: 'table', identifier: id });
  await runIdempotentMutation(context, async (mutationContext) => {
    const { response, options, url, signal } = mutationContext;
    const catalog = options.catalog;
    const purgeValue = url.searchParams.get('purgeRequested') ?? 'false';
    if (purgeValue !== 'true' && purgeValue !== 'false') {
      throw new HttpError(400, 'Invalid purgeRequested value');
    }
    const purge = purgeValue === 'true';
    const retentionMs = options.softDelete === false
      ? undefined
      : options.softDelete?.retentionMs;
    const softDelete = catalog.softDeleteTabular;
    if (
      !purge && retentionMs !== undefined &&
      (softDelete !== undefined || options.softDelete !== undefined)
    ) {
      if (!softDelete) {
        throw new HttpError(
          406,
          'This catalog backend does not support recoverable table deletion',
          'UnsupportedOperationException',
        );
      }
      const expiresAt = Date.now() + retentionMs;
      if (!Number.isSafeInteger(expiresAt)) {
        throw new HttpError(400, 'Invalid deletion expiry');
      }
      signal.throwIfAborted();
      const deleted = await softDeleteTableWithLocationLock(
        mutationContext,
        id,
        expiresAt,
        softDelete,
      );
      if (!deleted) {
        throw new HttpError(404, 'Table not found', 'NoSuchTableException');
      }
      signal.throwIfAborted();
      empty(response);
      return;
    }
    const purgeDetails = purge
      ? await preparePurge(mutationContext, id)
      : undefined;
    const dropped = purgeDetails
      ? await purgeWithLocationLock(mutationContext, id, purgeDetails)
      : await catalog.dropTable(id, false, { signal });
    if (!dropped) {
      throw new HttpError(404, 'Table not found', 'NoSuchTableException');
    }
    empty(response);
  });
}

async function softDeleteTableWithLocationLock(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
  expiresAt: number,
  softDelete: NonNullable<
    NamespaceRouteContext['options']['catalog']['softDeleteTabular']
  >,
): Promise<boolean> {
  const { options, signal } = context;
  const catalog = options.catalog;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const table = await loadTableHandle(catalog, id, signal);
    const lockRequests = await tableLocationLockRequests(
      catalog.warehouse,
      table.metadata.location,
    );
    const outcome = await withCatalogLocationLockRequests<
      SoftDeleteTableLocationOutcome
    >(
      catalog,
      signal,
      async () => {
        const current = await loadTableHandle(catalog, id, signal);
        if (current.metadata.location !== table.metadata.location) {
          return { retry: true };
        }
        return {
          retry: false,
          deleted: (await softDelete.call(
            catalog,
            id,
            'table',
            expiresAt,
            undefined,
            current.metadata.location,
          )) !== undefined,
        };
      },
      options.catalogLocationLock,
      options.catalogLocationLockSet,
      lockRequests,
    );
    if (!outcome.retry) {
      return outcome.deleted;
    }
  }
  throw new HttpError(
    409,
    'Table storage location changed during deletion',
    'ConflictException',
  );
}

type SoftDeleteTableLocationOutcome =
  | { retry: true }
  | { retry: false; deleted: boolean };

interface PurgeDetails {
  location: string;
  purgeTable: NonNullable<
    NamespaceRouteContext['options']['catalog']['purgeTableScoped']
  >;
  lockRequests: CatalogLocationLockRequest[];
}

async function preparePurge(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
): Promise<PurgeDetails> {
  const { options, signal, validateTable } = context;
  const catalog = options.catalog;
  const purgeTable = catalog.purgeTableScoped;
  if (!purgeTable) {
    throw new HttpError(
      406,
      'This catalog backend does not provide scoped table purge',
      'UnsupportedOperationException',
    );
  }
  const table = await loadValidatedTable(catalog, id, signal, validateTable);
  const location = table.metadata.location;
  const lockRequests = catalog.listTableLocations
    ? await tableLocationLockRequests(catalog.warehouse, location)
    : [];
  return { location, purgeTable, lockRequests };
}

async function purgeWithLocationLock(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
  details: PurgeDetails,
): Promise<boolean> {
  const { options, signal } = context;
  return withCatalogLocationLockRequests(
    options.catalog,
    signal,
    async () => await details.purgeTable.call(
      options.catalog,
      id,
      details.location,
      { signal },
    ),
    options.catalogLocationLock,
    options.catalogLocationLockSet,
    details.lockRequests,
  );
}
