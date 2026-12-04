import type { IcebergLocalCatalog } from 'iceberg-sql';
import { IcebergError } from 'iceberg-typescript';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import type { CatalogResource, ResourceAuthorizer } from '../types.js';
import { HttpError } from '../../shared/http-utils.js';
import { isRecord, isUnknownArray } from '../../shared/value-utils.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { validateTableUpdate } from '../../metadata/validation.js';

type SqlCatalogTable = Awaited<ReturnType<IcebergLocalCatalog['loadTable']>>;
export type MetadataSqlCatalogTable = SqlCatalogTable & {
  readonly metadata: TableMetadata;
  readonly metadataLocation: string;
};

const metadataTableNames = new Set([
  'all_data_files',
  'all_delete_files',
  'all_entries',
  'all_files',
  'all_manifests',
  'data_files',
  'delete_files',
  'entries',
  'files',
  'history',
  'manifests',
  'metadata_log_entries',
  'partitions',
  'position_deletes',
  'refs',
  'snapshots',
]);

export function isSqlMetadataTableCandidate(
  identifier: TableIdentifier,
  defaultNamespace?: readonly string[],
): boolean {
  return metadataTableBase(identifier, defaultNamespace) !== undefined;
}

export function sqlTableAccessIdentifier(
  identifier: TableIdentifier,
  defaultNamespace?: readonly string[],
): TableIdentifier {
  return metadataTableBase(identifier, defaultNamespace) ?? identifier;
}

function metadataTableBase(
  identifier: TableIdentifier,
  defaultNamespace?: readonly string[],
): TableIdentifier | undefined {
  for (const name of metadataTableNames) {
    const suffix = `.${name}`;
    if (identifier.name.endsWith(suffix)) {
      return {
        ...identifier,
        name: identifier.name.slice(0, -suffix.length),
      };
    }
  }
  if (!metadataTableNames.has(identifier.name)) {
    return;
  }
  const namespace = identifier.namespace;
  if (
    defaultNamespace && namespace.length === defaultNamespace.length &&
    namespace.every((level, index) => level === defaultNamespace[index])
  ) {
    return;
  }
  const tableName = namespace.at(-1);
  if (tableName === undefined) {
    return;
  }
  if (defaultNamespace && namespace.length === 1) {
    return { ...identifier, namespace: defaultNamespace, name: tableName };
  }
  if (namespace.length > 1) {
    return {
      ...identifier,
      namespace: namespace.slice(0, -1),
      name: tableName,
    };
  }
}

export function isTableMetadata(
  candidate: unknown,
): candidate is TableMetadata {
  return isRecord(candidate) && typeof candidate.location === 'string' &&
    typeof candidate['format-version'] === 'number' &&
    Array.isArray(candidate.snapshots ?? []);
}

export function isSqlCatalogTable(
  candidate: unknown,
): candidate is MetadataSqlCatalogTable {
  return isRecord(candidate) && typeof candidate.scanColumns === 'function' &&
    isTableMetadata(candidate.metadata) &&
    typeof candidate.metadataLocation === 'string';
}

export function tableResource(identifier: TableIdentifier): CatalogResource {
  return { kind: 'table', identifier };
}

export async function authorizeSqlTableRead(
  identifier: TableIdentifier,
  authorize: ResourceAuthorizer,
  defaultNamespace?: readonly string[],
): Promise<void> {
  const metadataBase = metadataTableBase(
    identifier,
    defaultNamespace,
  );
  const resourceIdentifier = metadataBase ?? identifier;
  try {
    await authorize('read', tableResource(resourceIdentifier));
  } catch (error) {
    if (!metadataBase &&
      metadataTableNames.has(identifier.name) &&
      error instanceof HttpError && error.status === 403) {
      throw new IcebergError(
        'CATALOG_NOT_FOUND',
        'The metadata table lookup does not name a physical table',
      );
    }
    throw error;
  }
}

const readOnlySqlTableMethods = new Set([
  'scanColumns',
  'runLocalColumnPartitions',
  'countRows',
  'scanAppends',
  'scanChanges',
  'scanMetadata',
]);

// Keep aligned with iceberg-sql's WriteMethod union.
const writableSqlTableMethods = new Set([
  'append',
  'replacePartitions',
  'deleteWhere',
  'updateWhere',
  'mergeInto',
  'updateSchema',
  'updateProperties',
  'updateConstraints',
  'validateConstraints',
  'upgrade',
  'updatePartitionSpec',
  'createRef',
  'removeRef',
  'fastForwardBranch',
  'rollback',
  'rollbackToTime',
  'compact',
  'rewriteManifests',
  'expireSnapshots',
  'removeOrphanFiles',
]);

function isAbortSignal(candidate: unknown): candidate is AbortSignal {
  return isRecord(candidate) && typeof candidate.aborted === 'boolean' &&
    typeof candidate.throwIfAborted === 'function' &&
    typeof candidate.addEventListener === 'function' &&
    typeof candidate.removeEventListener === 'function' &&
    typeof candidate.dispatchEvent === 'function';
}

function abortSignalFrom(
  args: readonly unknown[],
  fallback: AbortSignal,
): AbortSignal {
  for (let index = args.length - 1; index >= 0; index -= 1) {
    const argument = args[index];
    if (!isRecord(argument)) {
      continue;
    }
    if (isAbortSignal(argument.signal)) {
      return argument.signal;
    }
  }
  return fallback;
}

export async function validatePublishedTable(
  identifier: TableIdentifier,
  published: {
    metadata?: unknown;
    metadataLocation?: string | undefined;
  },
  signal: AbortSignal | undefined,
  validateTable: TableMetadataValidator,
  alreadyValidatedByBackend = false,
): Promise<void> {
  if (!isTableMetadata(published.metadata) ||
    typeof published.metadataLocation !== 'string') {
    throw new HttpError(
      503,
      'The SQL catalog must expose complete table metadata',
      'ServiceUnavailableException',
    );
  }
  if (!alreadyValidatedByBackend) {
    await validateTable(identifier, {
      metadata: published.metadata,
      metadataLocation: published.metadataLocation,
    }, { signal });
  }
}

async function validatePropertyUpdate(
  table: MetadataSqlCatalogTable,
  identifier: TableIdentifier,
  args: readonly unknown[],
  signal: AbortSignal | undefined,
  validateTable: TableMetadataValidator,
): Promise<void> {
  const updates = args[0];
  const removals = args[1];
  if (!isRecord(updates) || !isUnknownArray(removals)) {
    return;
  }
  const properties = { ...table.metadata.properties };
  for (const [key, value] of Object.entries(updates)) {
    if (typeof value !== 'string') {
      return;
    }
    properties[key] = value;
  }
  for (const removal of removals) {
    if (typeof removal !== 'string') {
      return;
    }
    delete properties[removal];
  }
  await validateTableUpdate(validateTable, identifier, {
    metadata: { ...table.metadata, properties },
    metadataLocation: table.metadataLocation,
  }, table.metadata, signal);
}

export function guardWritableSqlTable(
  table: MetadataSqlCatalogTable,
  identifier: TableIdentifier,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  fallbackSignal: AbortSignal,
  loadLatest: (signal: AbortSignal) => Promise<unknown>,
): MetadataSqlCatalogTable {
  return new Proxy(table, {
    get(target, property): unknown {
      const propertyValue: unknown = Reflect.get(target, property, target);
      if (
        typeof property === 'string' && typeof propertyValue === 'function' &&
        writableSqlTableMethods.has(property)
      ) {
        return async (...args: unknown[]) => {
          const signal = abortSignalFrom(args, fallbackSignal);
          await authorize('write', identifier.namespace.length
            ? { kind: 'namespace', namespace: identifier.namespace }
            : { kind: 'catalog' });
          await authorize('write', tableResource(identifier));
          await validatePublishedTable(
            identifier,
            target,
            signal,
            validateTable,
            false,
          );
          if (property === 'updateProperties') {
            await validatePropertyUpdate(
              target,
              identifier,
              args,
              signal,
              validateTable,
            );
          }
          const writeResult: unknown = await propertyValue.apply(target, args);
          const updatedTable = isSqlCatalogTable(writeResult)
            ? writeResult
            : await loadLatest(signal);
          if (!isSqlCatalogTable(updatedTable)) {
            throw new HttpError(
              503,
              'The SQL catalog must expose complete table metadata ' +
                'after writes',
              'ServiceUnavailableException',
            );
          }
          const guarded = guardWritableSqlTable(
            updatedTable,
            identifier,
            authorize,
            validateTable,
            signal,
            loadLatest,
          );
          return isSqlCatalogTable(writeResult) ? guarded : writeResult;
        };
      }
      if (
        typeof property === 'string' && typeof propertyValue === 'function' &&
        !readOnlySqlTableMethods.has(property)
      ) {
        return async () => {
          throw new HttpError(
            501,
            'This SQL table operation is not supported',
            'UnsupportedOperationException',
          );
        };
      }
      return typeof propertyValue === 'function'
        ? propertyValue.bind(target)
        : propertyValue;
    },
  });
}

