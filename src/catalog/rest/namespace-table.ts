import { applyTableCommit } from 'iceberg-typescript/rest';
import type { TableMetadataCommitResult } from 'iceberg-typescript/sql';
import {
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import {
  failInvalidPublication,
  withCatalogLocationLock,
  withUniqueTableLocation,
} from '../security.js';
import {
  assertWritePathsWithin,
  resolveWritePathProperties,
} from '../../metadata/guard.js';
import {
  assertSafeIdentifier,
  assertTableLocationWithinNamespace,
  loadNamespaceLocation,
  tableLocationLockKey,
} from '../locations.js';
import {
  HttpError,
  readJson,
  sendJson,
} from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import {
  parseCommitRequirements,
  parseTableUpdates,
} from './commit-request.js';
import type { NamespaceRouteContext } from './context.js';
import {
  empty,
  decodeSegment,
  identifier,
  loadTableHandle,
  loadValidatedTable,
  matchesIfNoneMatch,
  noSuchResource,
  tableEtag,
  tableResponse,
} from './route-utils.js';
import type { CatalogTableHandle } from '../types.js';
import { runIdempotentMutation } from './idempotency.js';
import { tableResponseWithStorageCredentials } from './storage-vending.js';
import { applyTableCreateCommit } from './create-table-commit.js';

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
  const table = await loadTableHandle(options.catalog, id, signal);
  const metadata = metadataForSnapshotMode(url, table.metadata);
  const etag = tableEtag(table.metadataLocation, url);
  response.setHeader('ETag', etag);
  if (request.method === 'HEAD') {
    empty(response);
    return;
  }
  if (matchesIfNoneMatch(request.headers['if-none-match'], etag)) {
    response.writeHead(304, { ETag: etag });
    response.end();
    return;
  }
  await validateTable(
    id,
    metadata === table.metadata ? table : { ...table, metadata },
    { signal },
  );
  sendJson(
    response,
    200,
    tableResponse(metadata, table.metadataLocation),
    true,
  );
}

async function commitTable(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
): Promise<void> {
  const { request, maximumBytes, signal, authorize } = context;
  await authorize('write', { kind: 'table', identifier: id });
  const body = await readJson(request, maximumBytes, true, signal);
  if (!isRecord(body) || !Array.isArray(body.requirements) ||
    !Array.isArray(body.updates)) {
    throw new HttpError(400, 'Commit requires requirements and updates');
  }
  const requirements = parseCommitRequirements(body.requirements);
  const updates = parseTableUpdates(body.updates);
  if (!requirements.some(({ type }) => type === 'assert-create')) {
    await authorize('read', { kind: 'table', identifier: id });
  }
  await runIdempotentMutation(context, async (mutationContext) => {
    const {
      response,
      options,
      url,
      signal,
      validateTable,
    } = mutationContext;
    const catalog = options.catalog;
    if (requirements.some(({ type }) => type === 'assert-create')) {
      const committed = await commitCreatedTable(
        mutationContext,
        id,
        requirements,
        updates,
      );
      const responseBody = await tableResponseWithStorageCredentials(
        mutationContext,
        id,
        committed.metadata,
        committed.metadataLocation,
      );
      response.setHeader('ETag', tableEtag(committed.metadataLocation, url));
      sendJson(
        response,
        200,
        responseBody,
        true,
      );
      return;
    }
    const table = await loadValidatedTable(catalog, id, signal, validateTable);
    const base = parseMetadata(stringifyIcebergJson(table.metadata));
    assertExpectedMetadataLocation(body, table.metadataLocation);
    const metadata = applyTableCommit(base, requirements, updates);
    if (!updates.length) {
      const responseBody = await tableResponseWithStorageCredentials(
        mutationContext,
        id,
        table.metadata,
        table.metadataLocation,
      );
      response.setHeader('ETag', tableEtag(table.metadataLocation, url));
      sendJson(
        response,
        200,
        responseBody,
        true,
      );
      return;
    }
    if (metadata.location !== base.location) {
      throw new HttpError(
        406,
        'Changing table locations is not supported by this catalog',
        'UnsupportedOperationException',
      );
    }
    await assertWritePathsWithin(metadata.location, metadata.properties);
    const properties = resolveWritePathProperties(
      metadata.location,
      metadata.properties,
    );
    if (properties !== undefined) {
      metadata.properties = properties;
    }
    await validateTable(id, {
      metadata,
      metadataLocation: table.metadataLocation,
    }, { signal });
    const committed = await catalog.commitTableMetadata(
      id,
      table.metadataLocation,
      metadata,
      { signal },
    );
    const responseBody = await tableResponseWithStorageCredentials(
      mutationContext,
      id,
      committed.metadata,
      committed.metadataLocation,
    );
    response.setHeader('ETag', tableEtag(committed.metadataLocation, url));
    sendJson(
      response,
      200,
      responseBody,
      true,
    );
  });
}

async function commitCreatedTable(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
  requirements: ReturnType<typeof parseCommitRequirements>,
  updates: ReturnType<typeof parseTableUpdates>,
): Promise<CatalogTableHandle> {
  const { options, signal, authorize, validateTable } = context;
  const catalog = options.catalog;
  const metadata = applyTableCreateCommit(requirements, updates);
  await authorize('write', { kind: 'namespace', namespace: id.namespace });
  const namespaceLocation = await loadNamespaceLocation(
    catalog,
    catalog.warehouse,
    id.namespace,
    signal,
  );
  await assertTableLocationWithinNamespace(
    catalog.warehouse,
    namespaceLocation,
    metadata.location,
  );
  await assertWritePathsWithin(metadata.location, metadata.properties);
  const properties = resolveWritePathProperties(
    metadata.location,
    metadata.properties,
  );
  if (properties !== undefined) {
    metadata.properties = properties;
  }
  const commitTransaction = catalog.commitTableMetadataTransaction;
  if (!commitTransaction) {
    throw new HttpError(
      406,
      'Atomic table creation is not supported by this catalog backend',
      'UnsupportedOperationException',
    );
  }
  return await withUniqueTableLocation(
    catalog,
    id,
    metadata.location,
    signal,
    async (location) => {
      await assertTableLocationWithinNamespace(
        catalog.warehouse,
        namespaceLocation,
        location,
      );
      await assertWritePathsWithin(location, metadata.properties);
      await commitTransaction.call(
        catalog,
        [{ identifier: id, metadata }],
        { signal },
      );
      const published = await catalog.loadTable(id, { signal });
      try {
        await validateTable(id, published, { signal });
      } catch (error) {
        return await failInvalidPublication(
          catalog,
          id,
          published.metadataLocation,
          error,
        );
      }
      return published;
    },
    options.catalogLocationLock,
  );
}

export function assertExpectedMetadataLocation(
  body: Record<string, unknown>,
  metadataLocation: string,
): void {
  const expected = body['expected-metadata-location'];
  if (expected !== undefined && typeof expected !== 'string') {
    throw new HttpError(400, 'expected-metadata-location must be a string');
  }
  if (typeof expected === 'string' && expected !== metadataLocation) {
    throw new HttpError(
      409,
      'Table metadata changed',
      'CommitFailedException',
    );
  }
}

async function deleteTable(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
): Promise<void> {
  const { authorize } = context;
  await authorize('write', { kind: 'table', identifier: id });
  await runIdempotentMutation(context, async (mutationContext) => {
    const { response, options, url, signal } = mutationContext;
    const catalog = options.catalog;
    const purge = url.searchParams.get('purgeRequested') === 'true';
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

interface PurgeDetails {
  location: string;
  purgeTable: NonNullable<
    NamespaceRouteContext['options']['catalog']['purgeTableScoped']
  >;
  lockKey: string | undefined;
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
  const lockKey = catalog.listTableLocations
    ? await tableLocationLockKey(catalog.warehouse, location)
    : undefined;
  return { location, purgeTable, lockKey };
}

async function purgeWithLocationLock(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
  details: PurgeDetails,
): Promise<boolean> {
  const { options, signal } = context;
  return withCatalogLocationLock(
    options.catalog,
    signal,
    async () => await details.purgeTable.call(
      options.catalog,
      id,
      details.location,
      { signal },
    ),
    options.catalogLocationLock,
    details.lockKey,
  );
}
