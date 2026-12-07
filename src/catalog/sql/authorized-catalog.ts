import type { IcebergLocalCatalog } from 'iceberg-sql';
import type { CatalogSqlCatalog } from './catalog-types.js';
import { IcebergError } from 'iceberg-typescript';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import { canAuthorize, filterAuthorized } from '../access-control.js';
import type {
  CatalogFileIO,
  CatalogLocationLock,
  CatalogLocationLockSet,
  IcebergCatalogBackend,
  ResourceAuthorizer,
} from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { validateLatestTable } from '../../metadata/latest-validation.js';
import { storedMetadataFailure } from '../rest/route-utils.js';
import {
  assertSafeIdentifier,
  assertSafeNamespace,
} from '../locations.js';
import {
  getIcebergErrorCode,
  HttpError,
} from '../../shared/http-utils.js';
import {
  authorizeSqlTableRead,
  guardWritableSqlTable,
  isSqlCatalogTable,
  isSqlMetadataTableCandidate,
  sqlTableAccessIdentifier,
} from './table-access.js';
import type { MetadataSqlCatalogTable } from './table-access.js';
import { createAuthorizedNamespace } from './authorized-namespace.js';
import { createAuthorizedSqlView, loadAuthorizedSqlView } from
  './authorized-views.js';
import { createAuthorizedTransaction } from
  './authorized-transactions.js';
import { createAuthorizedTable } from
  './authorized-table-create.js';
import { dropAuthorizedSqlTable } from './authorized-drop.js';
import type { IcebergServerOptions } from '../server-types.js';
import { emptyReadRestrictions, isMissingSqlTable } from
  './sql-table-policy.js';
import type { SqlReadRestrictionsLoader } from './sql-table-policy.js';
import {
  inheritBackendTableMetadataValidation,
} from '../backend-validation.js';

async function rejectSqlViewTable(
  catalog: IcebergLocalCatalog,
  identifier: TableIdentifier,
  metadataCandidate: boolean,
  options: Parameters<IcebergLocalCatalog['loadTable']>[1],
  authorize: ResourceAuthorizer,
): Promise<void> {
  if (metadataCandidate || !catalog.loadView) {
    return;
  }
  try {
    await catalog.loadView(identifier, options);
  } catch (error) {
    if (isMissingSqlTable(error)) {
      return;
    }
    throw error;
  }
  await authorize('read', { kind: 'view', identifier });
  throw new IcebergError(
    'CATALOG_NOT_FOUND',
    'SQL views resolve through the view catalog',
  );
}

async function iterableToArray<T>(
  values:
    | Iterable<T, unknown, unknown>
    | AsyncIterable<T, unknown, unknown>,
): Promise<T[]> {
  const collectedValues: T[] = [];
  for await (const item of values) {
    collectedValues.push(item);
  }
  return collectedValues;
}

async function visibleNamespaces(
  catalog: IcebergLocalCatalog,
  authorize: ResourceAuthorizer,
  parent: Parameters<IcebergLocalCatalog['listNamespaces']>[0],
  options: Parameters<IcebergLocalCatalog['listNamespaces']>[1],
) {
  if (parent.length) {
    await authorize('read', { kind: 'namespace', namespace: parent });
  }
  const namespaces = await iterableToArray(
    await catalog.listNamespaces(parent, options),
  );
  const visible = await filterAuthorized(
    namespaces,
    (namespace) => canAuthorize(authorize, { kind: 'namespace', namespace }),
  );
  if (!visible.length) {
    await authorize(
      'read',
      parent.length
        ? { kind: 'namespace', namespace: parent }
        : { kind: 'catalog' },
    );
  }
  return visible;
}

async function visibleTables(
  catalog: IcebergLocalCatalog,
  authorize: ResourceAuthorizer,
  namespace: Parameters<IcebergLocalCatalog['listTables']>[0],
  options: Parameters<IcebergLocalCatalog['listTables']>[1],
) {
  let tables: TableIdentifier[];
  try {
    tables = await iterableToArray(
      await catalog.listTables(namespace, options),
    );
  } catch (error) {
    if (
      getIcebergErrorCode(error) === 'CATALOG_NOT_FOUND' ||
      (error instanceof HttpError && error.status === 404)
    ) {
      await authorize('read', { kind: 'namespace', namespace });
    }
    throw error;
  }
  const visible = await filterAuthorized(
    tables,
    (table) => canAuthorize(authorize, {
      kind: 'table',
      identifier: table,
    }),
  );
  if (!visible.length) {
    await authorize('read', { kind: 'namespace', namespace });
  }
  return visible;
}

async function loadAuthorizedSqlTable(
  catalog: IcebergLocalCatalog,
  identifier: TableIdentifier,
  defaultNamespace: readonly string[],
  options: Parameters<IcebergLocalCatalog['loadTable']>[1],
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  loadReadRestrictions: SqlReadRestrictionsLoader | undefined,
  defaultSignal: AbortSignal,
): Promise<MetadataSqlCatalogTable> {
  assertSafeIdentifier(identifier);
  const metadataCandidate = isSqlMetadataTableCandidate(
    identifier,
    defaultNamespace,
  );
  const accessIdentifier = sqlTableAccessIdentifier(
    identifier,
    defaultNamespace,
  );
  await authorize(
    'read',
    accessIdentifier.namespace.length
      ? { kind: 'namespace', namespace: accessIdentifier.namespace }
      : { kind: 'catalog' },
  );
  await rejectSqlViewTable(
    catalog,
    identifier,
    metadataCandidate,
    options,
    authorize,
  );
  await authorizeSqlTableRead(identifier, authorize, defaultNamespace);
  let table: Awaited<ReturnType<IcebergLocalCatalog['loadTable']>>;
  try {
    table = await catalog.loadTable(identifier, options);
  } catch (error) {
    if (metadataCandidate && isMissingSqlTable(error)) {
      throw new IcebergError(
        'CATALOG_NOT_FOUND',
        'SQL metadata tables resolve through their parent table',
      );
    }
    throw storedMetadataFailure(error);
  }
  const sqlTable = (
    candidate: typeof table,
  ): MetadataSqlCatalogTable => {
    if (!isSqlCatalogTable(candidate)) {
      throw new HttpError(
        503,
        'The SQL catalog must expose complete table metadata',
        'ServiceUnavailableException',
      );
    }
    return candidate;
  };
  let loaded = sqlTable(table);
  try {
    loaded = await validateLatestTable(
      loaded,
      (candidate) => validateTable(identifier, {
        metadata: candidate.metadata,
        metadataLocation: candidate.metadataLocation,
      }, options),
      async () => sqlTable(await catalog.loadTable(identifier, options)),
    );
  } catch (error) {
    throw storedMetadataFailure(error);
  }
  const signal = options?.signal ?? defaultSignal;
  if (loadReadRestrictions) {
    const restrictions = await loadReadRestrictions({
      identifier,
      metadata: loaded.metadata,
      ...(loaded.metadataLocation !== undefined && {
        metadataLocation: loaded.metadataLocation,
      }),
      signal,
    });
    if (!emptyReadRestrictions(restrictions)) {
      throw new HttpError(
        403,
        'SQL access is unavailable for a table with active read restrictions',
        'NotAuthorizedException',
        'ACCESS_DENIED',
      );
    }
  }
  return guardWritableSqlTable(
    loaded,
    identifier,
    authorize,
    validateTable,
    signal,
    (signal) => catalog.loadTable(identifier, { signal }),
  );
}

export function authorizedSqlCatalog(
  catalog: CatalogSqlCatalog,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
  defaultNamespace: readonly string[] = [],
  loadReadRestrictions?: SqlReadRestrictionsLoader,
  fileIO?: CatalogFileIO,
  softDelete?: IcebergServerOptions['softDelete'],
  registerTable?: CatalogSqlCatalog['registerTable'],
): CatalogSqlCatalog {
  const defaultSignal = new AbortController().signal;
  const { dropTable, createTransaction, createNamespace } = catalog;
  const authorized: CatalogSqlCatalog = {
    async listNamespaces(parent, options) {
      return visibleNamespaces(catalog, authorize, parent, options);
    },
    async listTables(namespace, options) {
      return visibleTables(catalog, authorize, namespace, options);
    },
    async loadTable(identifier, options) {
      return loadAuthorizedSqlTable(
        catalog,
        identifier,
        defaultNamespace,
        options,
        authorize,
        validateTable,
        loadReadRestrictions,
        defaultSignal,
      );
    },
    ...(dropTable && {
      async dropTable(identifier, options) {
        return await dropAuthorizedSqlTable(
          catalog,
          dropTable,
          backend,
          authorize,
          validateTable,
          catalogLocationLock,
          catalogLocationLockSet,
          softDelete,
          defaultSignal,
          identifier,
          options,
        );
      },
    }),
    ...authorizedSqlViewMethods(
      catalog,
      backend,
      authorize,
      catalogLocationLock,
      defaultNamespace,
      defaultSignal,
    ),
    ...(registerTable && { registerTable }),
    async createNamespace(namespace, properties, options) {
      assertSafeNamespace(namespace);
      await authorize('write', { kind: 'namespace', namespace });
      if (!createNamespace) {
        throw new HttpError(
          501,
          'Namespace creation is not supported by the SQL catalog',
          'UnsupportedOperationException',
        );
      }
      return await createAuthorizedNamespace(
        createNamespace,
        catalog,
        backend,
        namespace,
        properties,
        options,
        defaultSignal,
        catalogLocationLock,
      );
    },
    async createTable(identifier, schema, definition) {
      return createAuthorizedTable(
        catalog,
        backend,
        fileIO,
        authorize,
        validateTable,
        catalogLocationLock,
        catalogLocationLockSet,
        defaultSignal,
        identifier,
        schema,
        definition,
      );
    },
    ...(createTransaction && {
      createTransaction(identifier, schema, work, definition, options) {
        return createAuthorizedTransaction(
          catalog,
          createTransaction,
          backend,
          fileIO,
          authorize,
          validateTable,
          catalogLocationLock,
          catalogLocationLockSet,
          defaultSignal,
          identifier,
          schema,
          work,
          definition,
          options,
        );
      },
    }),
  };
  return inheritBackendTableMetadataValidation(catalog, authorized);
}

function authorizedSqlViewMethods(
  catalog: CatalogSqlCatalog,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  catalogLocationLock: CatalogLocationLock | undefined,
  defaultNamespace: readonly string[],
  defaultSignal: AbortSignal,
): Pick<CatalogSqlCatalog, 'loadView' | 'createView'> {
  const loadView = catalog.loadView;
  const createView = catalog.createView;
  return {
    ...(loadView && {
      async loadView(identifier, options) {
        if (isSqlMetadataTableCandidate(identifier, defaultNamespace)) {
          throw new IcebergError(
            'CATALOG_NOT_FOUND',
            'SQL metadata tables resolve through their parent table',
          );
        }
        return loadAuthorizedSqlView(
          catalog,
          backend,
          identifier,
          options,
          authorize,
          defaultSignal,
        );
      },
    }),
    ...(createView && {
      createView(identifier, definition, options) {
        return createAuthorizedSqlView(
          catalog,
          backend,
          authorize,
          catalogLocationLock,
          identifier,
          definition,
          options,
          defaultSignal,
        );
      },
    }),
  };
}
