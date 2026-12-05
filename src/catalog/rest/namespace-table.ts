import type { TableMetadataCommitResult } from 'iceberg-typescript/sql';
import { withCatalogLocationLockRequests } from '../security.js';
import {
  assertSafeIdentifier,
  loadNamespaceLocation,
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
import { validateIndexedTableStorageLocation } from '../../metadata/guard.js';

const indefiniteDeletionExpiry = Date.UTC(9999, 11, 31, 23, 59, 59, 999);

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
      await getTable(context, id);
      return;
    case 'HEAD':
      await headTable(context, id);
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
      result = await unregister.call(options.catalog, id, {
        signal: mutationContext.signal,
      });
    } catch (error) {
      noSuchResource(error, 'NoSuchTableException', 'Table');
    }
    await mutationContext.authorize.removeResourceGrants?.({
      type: 'table',
      identifier: id,
    });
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

async function headTable(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
): Promise<void> {
  const { response, options, signal, authorize } = context;
  await authorize('read', { kind: 'table', identifier: id });
  if (options.catalog.tableExists) {
    let exists: boolean;
    try {
      exists = await options.catalog.tableExists(id, { signal });
    } catch (error) {
      noSuchResource(error, 'NoSuchTableException', 'Table');
    }
    if (!exists) {
      throw new HttpError(
        404,
        'Table does not exist',
        'NoSuchTableException',
      );
    }
  } else {
    await loadTableHandle(options.catalog, id, signal);
  }
  empty(response);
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
    const softDelete = catalog.softDeleteTabular;
    if (!purge) {
      await assertTableExistsBeforeDrop(catalog, id, signal);
      if (options.softDelete === false) {
        throw new HttpError(
          406,
          'Non-purge table deletion requires location reservation',
          'UnsupportedOperationException',
        );
      }
      if (!softDelete) {
        throw new HttpError(
          406,
          'This catalog backend cannot reserve dropped table locations',
          'UnsupportedOperationException',
        );
      }
      const retentionMs = options.softDelete?.retentionMs;
      const expiresAt = retentionMs === undefined
        ? indefiniteDeletionExpiry
        : Date.now() + retentionMs;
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
      await mutationContext.authorize.removeResourceGrants?.({
        type: 'table',
        identifier: id,
      });
      signal.throwIfAborted();
      empty(response);
      return;
    }
    const purgeDetails = purge
      ? await preparePurge(mutationContext, id)
      : undefined;
    const dropped = purgeDetails
      ? await purgeWithLocationLock(mutationContext, id, purgeDetails)
      : await catalog.dropTable(id, { purge: false, signal });
    if (!dropped) {
      throw new HttpError(404, 'Table not found', 'NoSuchTableException');
    }
    await mutationContext.authorize.removeResourceGrants?.({
      type: 'table',
      identifier: id,
    });
    empty(response);
  });
}

async function assertTableExistsBeforeDrop(
  catalog: NamespaceRouteContext['options']['catalog'],
  id: ReturnType<typeof identifier>,
  signal: AbortSignal,
): Promise<void> {
  if (!catalog.tableExists) {
    return;
  }
  let exists: boolean;
  try {
    exists = await catalog.tableExists(id, { signal });
  } catch (error) {
    noSuchResource(error, 'NoSuchTableException', 'Table');
  }
  if (!exists) {
    throw new HttpError(404, 'Table not found', 'NoSuchTableException');
  }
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
    const tableLocation = await loadTableStorageLocation(
      catalog,
      id,
      signal,
    );
    const lockRequests = await tableLocationLockRequests(
      catalog.warehouse,
      tableLocation,
    );
    const outcome = await withCatalogLocationLockRequests<
      SoftDeleteTableLocationOutcome
    >(
      catalog,
      signal,
      async () => {
        const currentLocation = await loadTableStorageLocation(
          catalog,
          id,
          signal,
        );
        if (currentLocation !== tableLocation) {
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
            currentLocation,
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

async function loadTableStorageLocation(
  catalog: NamespaceRouteContext['options']['catalog'],
  id: ReturnType<typeof identifier>,
  signal: AbortSignal,
): Promise<string> {
  if (catalog.listTableLocations) {
    const [table] = await catalog.listTableLocations({
      identifier: id,
      signal,
    });
    if (
      table?.identifier.name === id.name &&
      table.identifier.namespace.length === id.namespace.length &&
      table.identifier.namespace.every((part, index) =>
        part === id.namespace[index]
      ) &&
      table.location !== undefined
    ) {
      return table.location;
    }
  }
  const table = await loadTableHandle(catalog, id, signal);
  return table.metadata.location;
}

type SoftDeleteTableLocationOutcome =
  | { retry: true }
  | { retry: false; deleted: boolean };

interface PurgeDetails {
  location: string;
  metadataLocation: string;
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
  if (catalog.listTableLocations) {
    const [indexed] = await catalog.listTableLocations({
      identifier: id,
      signal,
    });
    if (
      indexed?.identifier.name === id.name &&
      indexed.identifier.namespace.length === id.namespace.length &&
      indexed.identifier.namespace.every((part, index) =>
        part === id.namespace[index]
      ) &&
      typeof indexed.location === 'string' &&
      typeof indexed.metadataLocation === 'string'
    ) {
      const namespaceLocation = await loadNamespaceLocation(
        catalog,
        catalog.warehouse,
        id.namespace,
        signal,
      );
      await validateIndexedTableStorageLocation(
        catalog.warehouse,
        indexed,
        namespaceLocation,
      );
      const lockRequests = await tableLocationLockRequests(
        catalog.warehouse,
        indexed.location,
      );
      return {
        location: indexed.location,
        metadataLocation: indexed.metadataLocation,
        purgeTable,
        lockRequests,
      };
    }
  }
  const table = await loadValidatedTable(catalog, id, signal, validateTable);
  const location = table.metadata.location;
  const metadataLocation = table.metadataLocation;
  const lockRequests = catalog.listTableLocations
    ? await tableLocationLockRequests(catalog.warehouse, location)
    : [];
  return { location, metadataLocation, purgeTable, lockRequests };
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
      {
        signal,
        expectedMetadataLocation: details.metadataLocation,
      },
    ),
    options.catalogLocationLock,
    options.catalogLocationLockSet,
    details.lockRequests,
  );
}
