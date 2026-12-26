import { validateTableUpdate } from '../../metadata/validation.js';
import { setTimeout as delay } from 'node:timers/promises';
import { applyTableCommit } from 'iceberg-typescript/rest';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import { withCatalogLocationLock } from '../security.js';
import {
  validateAndResolveWritePathProperties,
} from '../../metadata/guard.js';
import {
  icebergStatus,
  HttpError,
  getIcebergErrorCode,
  readJsonObject,
  sendJson,
} from '../../shared/http-utils.js';
import {
  parseCommitRequirements,
  parseTableUpdates,
} from './commit-request.js';
import type { NamespaceRouteContext } from './context.js';
import {
  assertCommitIdentifier,
  clientMetadataValidationFailure,
  loadTableHandle,
  loadValidatedTable,
} from './route-utils.js';
import type {
  CatalogTableHandle,
} from '../types.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  committedTableResponseWithoutCredentials,
  sendTableResponseWithStorageCredentials,
} from './storage-vending.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';
import { assertNoRequiredFieldTightening } from './schema-evolution.js';
import { commitCreatedTable } from './namespace-table-create-commit.js';
import {
  applyTableCommitIfChanged,
  sameProperties,
} from './commit-properties.js';
import { validateLatestTable } from '../../metadata/latest-validation.js';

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
  const body = await readJsonObject(
    request,
    maximumBytes,
    'Commit requires requirements and updates',
    true,
    signal,
  );
  assertCommitIdentifier(body.identifier, id);
  if (!Array.isArray(body.requirements) || !Array.isArray(body.updates)) {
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
    let table: CatalogTableHandle;
    try {
      table = await loadValidatedTable(
        context.options.catalog,
        id,
        context.signal,
        context.validateTable,
      );
    } catch (error) {
      throwBeforeCommitFailure(error, context.signal);
    }
    assertExpectedMetadataLocation(body, table.metadataLocation);
    try {
      applyTableCommitIfChanged(table.metadata, requirements, updates);
    } catch (error) {
      throwBeforeCommitFailure(error, context.signal);
    }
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
    await sendTableResponseWithStorageCredentials(
      context,
      id,
      table.metadata,
      table.metadataLocation,
    );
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
  const propertiesOnly = updates.every(({ action }) =>
    action === 'set-properties' || action === 'remove-properties');
  if (propertiesOnly) {
    return await withCatalogLocationLock(
      context.options.catalog,
      context.signal,
      () => retryTableCommit(context, id, body, requirements, updates, true),
      undefined,
      `rest-properties:${tableMetadataCommitLockKey(id)}`,
      'exclusive',
      { finishStartedAction: true },
    );
  }
  return await retryTableCommit(
    context,
    id,
    body,
    requirements,
    updates,
    propertiesOnly,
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
  const loadBaseTable = () => loadCommitBaseTable(context, id, propertiesOnly);
  let table = await loadBaseTable();
  const tableUuid = table.metadata['table-uuid'];
  for (let attempt = 0; ; attempt += 1) {
    try {
      signal.throwIfAborted();
    } catch (error) {
      throwBeforeCommitFailure(error, signal);
    }
    const base = table.metadata;
    assertExpectedMetadataLocation(body, table.metadataLocation);
    let metadata = applyRequestedTableUpdates(
      base,
      requirements,
      updates,
      signal,
    );
    if (metadata && metadata.location !== base.location) {
      throw new HttpError(
        406,
        'Changing table locations is not supported by this catalog',
        'UnsupportedOperationException',
      );
    }
    let properties: Record<string, string> | undefined;
    try {
      properties = await validateAndResolveWritePathProperties(
        (metadata ?? base).location,
        (metadata ?? base).properties,
      );
    } catch (error) {
      throwBeforeCommitFailure(error, signal);
    }
    if (!metadata && sameProperties(base.properties, properties)) {
      const validated = await validateUnchangedTableCommit(
        context, id, table, loadBaseTable, tableUuid, attempt,
      );
      if (validated.metadataLocation === table.metadataLocation) {
        return validated;
      }
      table = validated;
      continue;
    }
    metadata ??= applyTableCommit(base, requirements, updates);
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
        if (signal.aborted) {
          throwBeforeCommitFailure(error, signal);
        }
        const clientFailure = clientMetadataValidationFailure(error);
        if (clientFailure !== error) {
          throw clientFailure;
        }
        throwBeforeCommitFailure(error, signal);
      }
    }
    try {
      signal.throwIfAborted();
    } catch (error) {
      throwBeforeCommitFailure(error, signal);
    }
    try {
      return await withCatalogLocationLock(
        catalog,
        signal,
        () => context.trackWork(Promise.resolve(
          catalog.commitTableMetadata(
            id,
            table.metadataLocation,
            metadata,
          ),
        )),
        options.catalogLocationLock,
        tableMetadataCommitLockKey(id),
        'exclusive',
        { finishStartedAction: true },
      );
    } catch (error) {
      if (!isRetryableCommitConflict(error, attempt)) {
        throwCommitError(error);
      }
      try {
        await delay(tableCommitRetryWaitMs(attempt), undefined, { signal });
      } catch (retryWaitError) {
        throwBeforeCommitFailure(retryWaitError, signal);
      }
      try {
        table = await loadBaseTable();
      } catch (loadError) {
        throwBeforeCommitFailure(loadError, signal);
      }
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

async function validateUnchangedTableCommit(
  context: NamespaceRouteContext,
  id: TableIdentifier,
  table: CatalogTableHandle,
  reload: () => Promise<CatalogTableHandle>,
  tableUuid: CatalogTableHandle['metadata']['table-uuid'],
  attempt: number,
): Promise<CatalogTableHandle> {
  const { signal, validateTable } = context;
  let validated: CatalogTableHandle;
  try {
    validated = await validateLatestTable(
      table,
      (candidate) => validateTable(id, candidate, { signal }),
      reload,
    );
  } catch (error) {
    throwBeforeCommitFailure(error, signal);
  }
  if (validated.metadataLocation !== table.metadataLocation &&
    (validated.metadata['table-uuid'] !== tableUuid ||
      attempt >= maximumTableCommitRetries)) {
    throw new HttpError(
      409,
      'Table metadata changed during commit',
      'CommitFailedException',
    );
  }
  return validated;
}

async function loadCommitBaseTable(
  context: NamespaceRouteContext,
  id: TableIdentifier,
  propertiesOnly: boolean,
): Promise<CatalogTableHandle> {
  const { options, signal, validateTable } = context;
  const catalog = options.catalog;
  try {
    return await (propertiesOnly && backendValidatesTableMetadata(catalog)
      ? loadTableHandle(catalog, id, signal)
      : loadValidatedTable(catalog, id, signal, validateTable));
  } catch (error) {
    throwBeforeCommitFailure(error, signal);
  }
}

function throwBeforeCommitFailure(
  error: unknown,
  signal: AbortSignal,
): never {
  if (signal.aborted) {
    throw signal.reason ?? error;
  }
  const errorCode = getIcebergErrorCode(error);
  if (errorCode === 'INVALID_METADATA' || errorCode === 'CORRUPT_DATA') {
    throw new HttpError(
      409,
      'Table commit failed before publication',
      'CommitFailedException',
    );
  }
  throw error;
}

function applyRequestedTableUpdates(
  base: CatalogTableHandle['metadata'],
  requirements: ReturnType<typeof parseCommitRequirements>,
  updates: ReturnType<typeof parseTableUpdates>,
  signal: AbortSignal,
): ReturnType<typeof applyTableCommitIfChanged> {
  try {
    const metadata = applyTableCommitIfChanged(base, requirements, updates);
    if (metadata) {
      assertNoRequiredFieldTightening(base, metadata);
    }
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
    throwBeforeCommitFailure(error, signal);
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

