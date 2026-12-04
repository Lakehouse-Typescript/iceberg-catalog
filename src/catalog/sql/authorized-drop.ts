import type { IcebergLocalCatalog } from 'iceberg-sql';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import { HttpError } from '../../shared/http-utils.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import {
  assertSafeIdentifier,
  tableLocationLockRequests,
} from '../locations.js';
import type {
  CatalogLocationLock,
  CatalogLocationLockSet,
  IcebergCatalogBackend,
  ResourceAuthorizer,
} from '../types.js';
import { withCatalogLocationLockRequests } from '../security.js';
import type { IcebergServerOptions } from '../server-types.js';
import type { CatalogSqlCatalog } from './catalog-types.js';
import { isSqlCatalogTable, tableResource } from './table-access.js';

type DropTableOptions = Parameters<
  NonNullable<CatalogSqlCatalog['dropTable']>
>[1];
type SqlDropMethod = NonNullable<CatalogSqlCatalog['dropTable']>;

interface AuthorizedSqlDropContext {
  catalog: IcebergLocalCatalog;
  dropTable: SqlDropMethod;
  backend: IcebergCatalogBackend;
  validateTable: TableMetadataValidator;
  catalogLocationLock: CatalogLocationLock | undefined;
  catalogLocationLockSet: CatalogLocationLockSet | undefined;
  signal: AbortSignal;
  identifier: TableIdentifier;
  options: DropTableOptions;
}

async function loadValidatedSqlTable(
  catalog: IcebergLocalCatalog,
  identifier: TableIdentifier,
  signal: AbortSignal,
  validateTable: TableMetadataValidator,
) {
  const table = await catalog.loadTable(identifier, { signal });
  if (!isSqlCatalogTable(table)) {
    throw new HttpError(
      503,
      'The SQL catalog must expose complete table metadata',
      'ServiceUnavailableException',
    );
  }
  await validateTable(identifier, {
    metadata: table.metadata,
    metadataLocation: table.metadataLocation,
  }, { signal });
  return table;
}

function dropTableSignal(
  options: DropTableOptions,
  fallback: AbortSignal,
): AbortSignal {
  return typeof options === 'object' && options !== null
    ? options.signal ?? fallback
    : fallback;
}

function purgeRequested(options: DropTableOptions): boolean {
  return typeof options === 'boolean'
    ? options
    : options?.purge ?? false;
}

async function purgeSqlTable(
  context: AuthorizedSqlDropContext,
): Promise<boolean> {
  const {
    catalog,
    backend,
    validateTable,
    catalogLocationLock,
    catalogLocationLockSet,
    signal,
    identifier,
  } = context;
  const purgeTable = backend.purgeTableScoped;
  if (!purgeTable) {
    throw new HttpError(
      406,
      'This catalog backend does not provide scoped table purge',
      'UnsupportedOperationException',
    );
  }
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const table = await loadValidatedSqlTable(
      catalog,
      identifier,
      signal,
      validateTable,
    );
    const location = table.metadata.location;
    const lockRequests = await tableLocationLockRequests(
      backend.warehouse,
      location,
    );
    const outcome = await withCatalogLocationLockRequests(
      backend,
      signal,
      async (): Promise<
        { retry: true } | { retry: false; dropped: boolean }
      > => {
        const current = await loadValidatedSqlTable(
          catalog,
          identifier,
          signal,
          validateTable,
        );
        if (current.metadata.location !== location) {
          return { retry: true };
        }
        return {
          retry: false,
          dropped: await purgeTable.call(
            backend,
            identifier,
            location,
            { signal },
          ),
        };
      },
      catalogLocationLock,
      catalogLocationLockSet,
      lockRequests,
    );
    if (outcome.retry) {
      continue;
    }
    signal.throwIfAborted();
    return outcome.dropped;
  }
  throw new HttpError(
    409,
    'Table storage location changed during purge',
    'ConflictException',
  );
}

async function softDeleteSqlTable(
  context: AuthorizedSqlDropContext,
  softDelete: IcebergServerOptions['softDelete'],
): Promise<boolean | undefined> {
  const retentionMs = softDelete === false
    ? undefined
    : softDelete?.retentionMs;
  const softDeleteTabular = context.backend.softDeleteTabular;
  if (retentionMs === undefined ||
    (softDeleteTabular === undefined && softDelete === undefined)) {
    return undefined;
  }
  if (!softDeleteTabular) {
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
  const {
    catalog,
    backend,
    validateTable,
    catalogLocationLock,
    catalogLocationLockSet,
    signal,
    identifier,
  } = context;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const table = await loadValidatedSqlTable(
      catalog,
      identifier,
      signal,
      validateTable,
    );
    const location = table.metadata.location;
    const lockRequests = await tableLocationLockRequests(
      backend.warehouse,
      location,
    );
    const outcome = await withCatalogLocationLockRequests(
      backend,
      signal,
      async (): Promise<
        { retry: true } | { retry: false; deleted: boolean }
      > => {
        const current = await loadValidatedSqlTable(
          catalog,
          identifier,
          signal,
          validateTable,
        );
        if (current.metadata.location !== location) {
          return { retry: true };
        }
        return {
          retry: false,
          deleted: (await softDeleteTabular.call(
            backend,
            identifier,
            'table',
            expiresAt,
            undefined,
            location,
          )) !== undefined,
        };
      },
      catalogLocationLock,
      catalogLocationLockSet,
      lockRequests,
    );
    if (outcome.retry) {
      continue;
    }
    signal.throwIfAborted();
    return outcome.deleted;
  }
  throw new HttpError(
    409,
    'Table storage location changed during deletion',
    'ConflictException',
  );
}

export async function dropAuthorizedSqlTable(
  catalog: IcebergLocalCatalog,
  dropTable: SqlDropMethod,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
  softDelete: IcebergServerOptions['softDelete'],
  defaultSignal: AbortSignal,
  identifier: TableIdentifier,
  options: DropTableOptions,
): Promise<boolean> {
  assertSafeIdentifier(identifier);
  await authorize('write', tableResource(identifier));
  const context: AuthorizedSqlDropContext = {
    catalog,
    dropTable,
    backend,
    validateTable,
    catalogLocationLock,
    catalogLocationLockSet,
    signal: dropTableSignal(options, defaultSignal),
    identifier,
    options,
  };
  if (purgeRequested(options)) {
    return await purgeSqlTable(context);
  }
  const deleted = await softDeleteSqlTable(context, softDelete);
  if (deleted !== undefined) {
    return deleted;
  }
  context.signal.throwIfAborted();
  const dropped = await dropTable.call(catalog, identifier, options);
  context.signal.throwIfAborted();
  return dropped;
}
