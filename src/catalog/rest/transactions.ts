import { validateTableUpdate } from '../../metadata/validation.js';
import { applyTableCommit } from 'iceberg-typescript/rest';
import type {
  MetastoreTableMetadataChange,
  MetastoreTableMetadataCheck,
  MetastoreTableMetadataTransactionEntry,
} from 'iceberg-typescript/catalog-sql';
import {
  validateAndResolveWritePathProperties,
} from '../../metadata/guard.js';
import {
  assertSafeIdentifier,
} from '../locations.js';
import {
  getIcebergErrorCode,
  HttpError,
  readJsonObject,
} from '../../shared/http-utils.js';
import { isRecord, isUnknownArray } from '../../shared/value-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  assertExpectedMetadataLocation,
} from './namespace-table.js';
import {
  bodyIdentifier,
  clientMetadataValidationFailure,
  empty,
  identifierKey,
  loadValidatedTable,
} from './route-utils.js';
import {
  catalogServerRuntimeConfig,
} from '../server/runtime-config.js';
import {
  parseCommitRequirements,
  parseTableUpdates,
} from './commit-request.js';
import { runIdempotentMutation } from './idempotency.js';
import { commitStateUnknownError } from './storage-vending.js';
import { assertNoRequiredFieldTightening } from './schema-evolution.js';
import {
  applyTableCommitIfChanged,
  sameProperties,
} from './commit-properties.js';

interface ParsedTableChange {
  readonly identifier: ReturnType<typeof bodyIdentifier>;
  readonly body: Record<string, unknown>;
  readonly requirements: ReturnType<typeof parseCommitRequirements>;
  readonly updates: ReturnType<typeof parseTableUpdates>;
}

async function mapBounded<T, Result>(
  values: readonly T[],
  maximumConcurrent: number,
  map: (value: T) => Promise<Result>,
): Promise<Result[]> {
  const results = new Array<Result>(values.length);
  let nextIndex = 0;
  let failed = false;
  let failure: unknown;
  const worker = async () => {
    while (!failed) {
      const index = nextIndex;
      nextIndex += 1;
      const value = values[index];
      if (index >= values.length || value === undefined) {
        return;
      }
      try {
        results[index] = await map(value);
      } catch (error) {
        failed = true;
        failure = error;
        return;
      }
    }
  };
  await Promise.all(
    Array.from(
      { length: Math.min(maximumConcurrent, values.length) },
      worker,
    ),
  );
  if (failed) {
    throw failure;
  }
  return results;
}

const maximumConcurrentTransactionTableLoads = 8;

export async function transactionsRoute(
  context: NamespaceRouteContext,
): Promise<boolean> {
  const { path, request } = context;
  if (
    path.length !== 2 || path[0] !== 'transactions' ||
    path[1] !== 'commit' || request.method !== 'POST'
  ) {
    return false;
  }
  await commitTransaction(context);
  return true;
}

async function commitTransaction(
  context: NamespaceRouteContext,
): Promise<void> {
  const { options, request, maximumBytes, signal, authorize } =
    context;
  const catalog = options.catalog;
  const commitTableMetadataTransaction =
    catalog.commitTableMetadataTransaction;
  if (!commitTableMetadataTransaction) {
    throw new HttpError(
      406,
      'Atomic multi-table commits are not supported by this catalog backend',
      'UnsupportedOperationException',
    );
  }
  const body = await readJsonObject(
    request,
    maximumBytes,
    'table-changes must be a non-empty array',
    true,
    signal,
  );
  const maximumTables = catalogServerRuntimeConfig(
    options,
    context.runtimeConfig,
  ).rest.maxTransactionTables;
  const tableChanges = parseTableChanges(body, maximumTables);
  for (const { identifier } of tableChanges) {
    await authorize('read', { kind: 'table', identifier });
    await authorize('write', { kind: 'table', identifier });
  }
  await runIdempotentMutation(context, async (mutationContext) => {
    const { signal, validateTable, response } = mutationContext;
    const preparedChanges: MetastoreTableMetadataTransactionEntry[] =
      await mapBounded(
        tableChanges,
        maximumConcurrentTransactionTableLoads,
        async (change) => {
          const table = await loadValidatedTable(
            catalog,
            change.identifier,
            signal,
            validateTable,
          );
          assertExpectedMetadataLocation(change.body, table.metadataLocation);
          const base = table.metadata;
          let metadata: ReturnType<typeof applyTableCommitIfChanged>;
          try {
            metadata = applyTableCommitIfChanged(
              base,
              change.requirements,
              change.updates,
            );
          } catch (error) {
            throw clientMetadataValidationFailure(error);
          }
          if (!change.updates.length) {
            return {
              identifier: change.identifier,
              expectedMetadataLocation: table.metadataLocation,
            } satisfies MetastoreTableMetadataCheck;
          }
          if (metadata) {
            assertNoRequiredFieldTightening(base, metadata);
          }
          if (metadata && metadata.location !== base.location) {
            throw new HttpError(
              406,
              'Changing table locations is not supported by this catalog',
              'UnsupportedOperationException',
            );
          }
          const properties = await validateAndResolveWritePathProperties(
            (metadata ?? base).location,
            (metadata ?? base).properties,
          );
          if (!metadata && sameProperties(base.properties, properties)) {
            return {
              identifier: change.identifier,
              expectedMetadataLocation: table.metadataLocation,
            } satisfies MetastoreTableMetadataCheck;
          }
          if (!metadata) {
            metadata = applyTableCommit(
              base, change.requirements, change.updates,
            );
          }
          if (properties !== undefined) {
            metadata.properties = properties;
          }
          try {
            await validateTableUpdate(validateTable, change.identifier, {
              metadata,
              metadataLocation: table.metadataLocation,
            }, base, signal);
          } catch (error) {
            throw clientMetadataValidationFailure(error);
          }
          const result: MetastoreTableMetadataChange = {
            identifier: change.identifier,
            expectedMetadataLocation: table.metadataLocation,
            metadata,
          };
          return result;
        },
      );
    try {
      await mutationContext.trackWork(Promise.resolve(
        commitTableMetadataTransaction.call(
          catalog,
          preparedChanges,
          { signal },
        ),
      ));
    } catch (error) {
      throwTransactionCommitError(error);
    }
    empty(response);
  });
}

function parseTableChanges(
  body: Record<string, unknown>,
  maximumTables: number,
): ParsedTableChange[] {
  const rawChanges = body['table-changes'];
  if (!isUnknownArray(rawChanges) || rawChanges.length === 0) {
    throw new HttpError(400, 'table-changes must be a non-empty array');
  }
  if (rawChanges.length > maximumTables) {
    throw new HttpError(
      413,
      `Transactions may contain at most ${maximumTables} tables`,
      'PayloadTooLargeException',
    );
  }
  const tableChanges: ParsedTableChange[] = rawChanges.map(
    (change) => {
      if (!isRecord(change)) {
        throw new HttpError(400, 'Each table change must be an object');
      }
      const identifier = bodyIdentifier(change.identifier, 'identifier');
      assertSafeIdentifier(identifier);
      return {
        identifier,
        body: change,
        requirements: parseCommitRequirements(
          change.requirements,
          change['expected-metadata-location'],
        ),
        updates: parseTableUpdates(change.updates),
      };
    },
  );
  const keys = tableChanges.map(({ identifier }) =>
    JSON.stringify(identifierKey(identifier)));
  if (new Set(keys).size !== keys.length) {
    throw new HttpError(
      400,
      'A table cannot be declared twice in a transaction',
    );
  }
  return tableChanges;
}

function throwTransactionCommitError(error: unknown): never {
  if (getIcebergErrorCode(error) === 'COMMIT_STATE_UNKNOWN') {
    throw commitStateUnknownError();
  }
  throw error;
}
