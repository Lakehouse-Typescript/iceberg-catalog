import { validateTableUpdate } from '../../metadata/validation.js';
import { setTimeout as delay } from 'node:timers/promises';
import {
  applyTableCommit,
  validateTableCommitRequirements,
} from 'iceberg-typescript/rest';
import {
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/sql';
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
  assertTableLocationWithinNamespace,
  loadNamespaceLocation,
} from '../locations.js';
import {
  icebergStatus,
  HttpError,
  getIcebergErrorCode,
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
  clientMetadataValidationFailure,
  loadValidatedTable,
  noSuchResource,
} from './route-utils.js';
import type {
  CatalogTableHandle,
} from '../types.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  committedTableResponseWithoutCredentials,
  tableResponseWithStorageCredentials,
} from './storage-vending.js';
import { applyTableCreateCommit } from './create-table-commit.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';
import { assertNoRequiredFieldTightening } from './schema-evolution.js';

const maximumTableCommitRetries = 4;
const minimumTableCommitRetryWaitMs = 5;
const maximumTableCommitRetryWaitMs = 40;

function tableCommitRetryWaitMs(attempt: number): number {
  const backoff = Math.min(
    minimumTableCommitRetryWaitMs * 2 ** attempt,
    maximumTableCommitRetryWaitMs,
  );
  const jitter = Math.floor(
    Math.random() * Math.max(1, Math.floor(backoff * 0.1)),
  );
  return Math.min(backoff + jitter, maximumTableCommitRetryWaitMs);
}

function tableMetadataCommitLockKey(id: TableIdentifier): string {
  return `table-metadata:${JSON.stringify([id.namespace, id.name])}`;
}

export async function commitTable(
  context: NamespaceRouteContext,
  id: TableIdentifier,
): Promise<void> {
  const { request, maximumBytes, signal, authorize } = context;
  await authorize('write', { kind: 'table', identifier: id });
  const body = await readJson(request, maximumBytes, true, signal);
  if (!isRecord(body) || !Array.isArray(body.requirements) ||
    !Array.isArray(body.updates)) {
    throw new HttpError(400, 'Commit requires requirements and updates');
  }
  const requirements = parseCommitRequirements(
    body.requirements,
    body['expected-metadata-location'],
  );
  const updates = parseTableUpdates(body.updates);
  const create = requirements.some(({ type }) => type === 'assert-create');
  if (create) {
    await authorize('write', { kind: 'namespace', namespace: id.namespace });
  } else {
    await authorize('read', { kind: 'table', identifier: id });
  }
  await runIdempotentMutation(context, (mutationContext) =>
    commitTableMutation(mutationContext, id, body, requirements, updates));
}

async function commitTableMutation(
  context: NamespaceRouteContext,
  id: TableIdentifier,
  body: Record<string, unknown>,
  requirements: ReturnType<typeof parseCommitRequirements>,
  updates: ReturnType<typeof parseTableUpdates>,
): Promise<void> {
  if (requirements.some(({ type }) => type === 'assert-create')) {
    const created = await commitCreatedTable(
      context,
      id,
      requirements,
      updates,
    );
    await sendCommittedTable(context, id, created, true);
    return;
  }
  if (!updates.length) {
    const table = await loadValidatedTable(
      context.options.catalog,
      id,
      context.signal,
      context.validateTable,
    );
    assertExpectedMetadataLocation(body, table.metadataLocation);
    applyTableCommit(table.metadata, requirements, updates);
    await sendCommittedTable(context, id, table);
    return;
  }
  const committed = await commitExistingTable(
    context,
    id,
    body,
    requirements,
    updates,
  );
  await sendCommittedTable(context, id, committed, true);
}

async function sendCommittedTable(
  context: NamespaceRouteContext,
  id: TableIdentifier,
  table: CatalogTableHandle,
  commitCompleted = false,
): Promise<void> {
  try {
    const responseBody = await tableResponseWithStorageCredentials(
      context,
      id,
      table.metadata,
      table.metadataLocation,
      true,
      true,
      'read-write',
    );
    sendJson(context.response, 200, responseBody.body, true);
  } catch (error) {
    if (commitCompleted) {
      try {
        context.onError(error);
      } catch {}
      const responseBody = committedTableResponseWithoutCredentials(
        context,
        table.metadata,
        table.metadataLocation,
      );
      sendJson(context.response, 200, responseBody.body, true);
      return;
    }
    throw error;
  }
}

async function commitExistingTable(
  context: NamespaceRouteContext,
  id: TableIdentifier,
  body: Record<string, unknown>,
  requirements: ReturnType<typeof parseCommitRequirements>,
  updates: ReturnType<typeof parseTableUpdates>,
): Promise<CatalogTableHandle> {
  const { options, signal } = context;
  const propertiesOnly = updates.every(({ action }) =>
    action === 'set-properties' || action === 'remove-properties');
  return await withCatalogLocationLock(
    options.catalog,
    signal,
    () => retryTableCommit(
      context,
      id,
      body,
      requirements,
      updates,
      propertiesOnly,
    ),
    options.catalogLocationLock,
    tableMetadataCommitLockKey(id),
    'exclusive',
    { finishStartedAction: true },
  );
}

async function retryTableCommit(
  context: NamespaceRouteContext,
  id: TableIdentifier,
  body: Record<string, unknown>,
  requirements: ReturnType<typeof parseCommitRequirements>,
  updates: ReturnType<typeof parseTableUpdates>,
  propertiesOnly: boolean,
): Promise<CatalogTableHandle> {
  const { options, signal, validateTable } = context;
  const catalog = options.catalog;
  let table = await loadValidatedTable(
    catalog, id, signal, validateTable,
  );
  const tableUuid = table.metadata['table-uuid'];
  for (let attempt = 0; ; attempt += 1) {
    signal.throwIfAborted();
    const base = parseMetadata(stringifyIcebergJson(table.metadata));
    assertExpectedMetadataLocation(body, table.metadataLocation);
    validateTableCommitRequirements(base, requirements);
    const metadata = applyRequestedTableUpdates(base, updates);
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
    if (!propertiesOnly) {
      try {
        await validateTableUpdate(validateTable, id, {
          metadata,
          metadataLocation: table.metadataLocation,
        }, base, signal);
      } catch (error) {
        throw clientMetadataValidationFailure(error);
      }
    }
    try {
      signal.throwIfAborted();
      return await context.trackWork(Promise.resolve(
        catalog.commitTableMetadata(
          id,
          table.metadataLocation,
          metadata,
        ),
      ));
    } catch (error) {
      if (!isRetryableCommitConflict(error, attempt)) {
        throwCommitError(error);
      }
      await delay(tableCommitRetryWaitMs(attempt), undefined, { signal });
      table = await loadValidatedTable(
        catalog, id, signal, validateTable,
      );
      if (table.metadata['table-uuid'] !== tableUuid) {
        throw new HttpError(
          409,
          'Table UUID changed during commit',
          'CommitFailedException',
        );
      }
    }
  }
}

function applyRequestedTableUpdates(
  base: ReturnType<typeof parseMetadata>,
  updates: ReturnType<typeof parseTableUpdates>,
): ReturnType<typeof applyTableCommit> {
  try {
    const metadata = applyTableCommit(base, [], updates);
    assertNoRequiredFieldTightening(base, metadata);
    return metadata;
  } catch (error) {
    const clientFailure = clientMetadataValidationFailure(error);
    if (clientFailure !== error) {
      throw clientFailure;
    }
    if (getIcebergErrorCode(error) === 'COMMIT_CONFLICT') {
      throw new HttpError(
        409,
        error instanceof Error ? error.message : 'Invalid table update',
        'CommitFailedException',
      );
    }
    throw error;
  }
}

function isRetryableCommitConflict(error: unknown, attempt: number): boolean {
  if (
    getIcebergErrorCode(error) !== 'COMMIT_CONFLICT' ||
    attempt >= maximumTableCommitRetries
  ) {
    return false;
  }
  return true;
}

function throwCommitError(error: unknown): never {
  if (icebergStatus(error) === 500) {
    throw new HttpError(
      500,
      'Commit state is unknown',
      'CommitStateUnknownException',
    );
  }
  throw error;
}

async function commitCreatedTable(
  context: NamespaceRouteContext,
  id: TableIdentifier,
  requirements: ReturnType<typeof parseCommitRequirements>,
  updates: ReturnType<typeof parseTableUpdates>,
): Promise<CatalogTableHandle> {
  const { options, signal, validateTable } = context;
  const catalog = options.catalog;
  const metadata = applyTableCreateCommit(requirements, updates);
  const stagedMetadata = await catalog.loadStagedTableMetadata?.(id);
  if (
    stagedMetadata && (
      stagedMetadata.location !== metadata.location ||
      typeof metadata['table-uuid'] !== 'string' ||
      stagedMetadata['table-uuid'] !== metadata['table-uuid']
    )
  ) {
    throw new HttpError(
      409,
      'Staged table metadata changed before commit',
      'CommitFailedException',
    );
  }
  let namespaceLocation: string;
  try {
    namespaceLocation = await loadNamespaceLocation(
      catalog,
      catalog.warehouse,
      id.namespace,
      signal,
    );
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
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
      const currentNamespaceLocation = await loadNamespaceLocation(
        catalog,
        catalog.warehouse,
        id.namespace,
        signal,
      );
      await assertTableLocationWithinNamespace(
        catalog.warehouse,
        currentNamespaceLocation,
        location,
      );
      await assertWritePathsWithin(location, metadata.properties);
      await context.trackWork(Promise.resolve(commitTransaction.call(
        catalog,
        [{ identifier: id, metadata }],
        { signal },
      )));
      const published = await catalog.loadTable(id, { signal });
      const backendValidatedSameMetadata =
        backendValidatesTableMetadata(catalog) &&
        stringifyIcebergJson(published.metadata) ===
          stringifyIcebergJson(metadata);
      if (!backendValidatedSameMetadata) {
        try {
          await validateTable(id, published, { signal });
        } catch (error) {
          return await failInvalidPublication(
            catalog,
            id,
            published.metadataLocation,
            clientMetadataValidationFailure(error),
          );
        }
      }
      return published;
    },
    options.catalogLocationLock,
    false,
    metadata.location,
    options.catalogLocationLockSet,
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

