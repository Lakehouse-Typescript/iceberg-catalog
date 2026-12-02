import {
  applyTableCommit,
} from 'iceberg-typescript/rest';
import {
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { MetastoreTableMetadataChange } from 'iceberg-typescript/sql';
import {
  assertWritePathsWithin,
  resolveWritePathProperties,
} from '../../metadata/guard.js';
import {
  assertSafeIdentifier,
} from '../locations.js';
import {
  getIcebergErrorCode,
  HttpError,
  readJson,
} from '../../shared/http-utils.js';
import { isRecord, isUnknownArray } from '../../shared/value-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  assertExpectedMetadataLocation,
} from './namespace-table.js';
import {
  bodyIdentifier,
  empty,
  identifierKey,
  loadValidatedTable,
} from './route-utils.js';
import {
  parseCommitRequirements,
  parseTableUpdates,
} from './commit-request.js';
import { runIdempotentMutation } from './idempotency.js';
import { commitStateUnknownError } from './storage-vending.js';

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
  const body = await readJson(request, maximumBytes, true, signal);
  if (!isRecord(body) || !isUnknownArray(body['table-changes']) ||
    body['table-changes'].length === 0) {
    throw new HttpError(400, 'table-changes must be a non-empty array');
  }
  const maximumTables = options.limits?.rest?.maxTransactionTables ?? 100;
  if (body['table-changes'].length > maximumTables) {
    throw new HttpError(
      413,
      `Transactions may contain at most ${maximumTables} tables`,
      'PayloadTooLargeException',
    );
  }
  const tableChanges: ParsedTableChange[] = body['table-changes'].map(
    (change) => {
      if (!isRecord(change)) {
        throw new HttpError(400, 'Each table change must be an object');
      }
      const identifier = bodyIdentifier(change.identifier, 'identifier');
      assertSafeIdentifier(identifier);
      return {
        identifier,
        body: change,
        requirements: parseCommitRequirements(change.requirements),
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
  for (const { identifier } of tableChanges) {
    await authorize('read', { kind: 'table', identifier });
    await authorize('write', { kind: 'table', identifier });
  }
  await runIdempotentMutation(context, async (mutationContext) => {
    const { signal, validateTable, response } = mutationContext;
    const changes = await mapBounded(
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
        const base = parseMetadata(stringifyIcebergJson(table.metadata));
        const metadata = applyTableCommit(
          base,
          change.requirements,
          change.updates,
        );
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
        await validateTable(change.identifier, {
          metadata,
          metadataLocation: table.metadataLocation,
        }, { signal });
        const result: MetastoreTableMetadataChange = {
          identifier: change.identifier,
          expectedMetadataLocation: table.metadataLocation,
          metadata,
        };
        return result;
      },
    );
    try {
      await commitTableMetadataTransaction.call(catalog, changes, { signal });
    } catch (error) {
      if (getIcebergErrorCode(error) === 'COMMIT_STATE_UNKNOWN') {
        throw commitStateUnknownError();
      }
      throw error;
    }
    empty(response);
  });
}
