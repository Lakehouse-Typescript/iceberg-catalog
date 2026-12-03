import type { IcebergLocalCatalog } from 'iceberg-sql';
import type { CatalogSqlCatalog } from './catalog-types.js';
import { IcebergError } from 'iceberg-typescript';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import { canAuthorize, filterAuthorized } from '../access-control.js';
import type {
  CatalogLocationLock,
  CatalogLocationLockSet,
  IcebergCatalogBackend,
  ResourceAuthorizer,
} from '../types.js';
import {
  assertWritePathsWithin,
  type TableMetadataValidator,
} from '../../metadata/guard.js';
import { failInvalidPublication, withUniqueTableLocation } from
  '../security.js';
import {
  assertTableLocationWithinNamespace,
  assertSafeIdentifier,
  assertSafeNamespace,
  loadNamespaceLocation,
  resolveTableLocation,
  tableLocationForNamespace,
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
  tableResource,
  validatePublishedTable,
} from './table-access.js';
import type { MetadataSqlCatalogTable } from './table-access.js';
import { createAuthorizedNamespace } from './authorized-namespace.js';
import { createAuthorizedSqlView, loadAuthorizedSqlView } from
  './authorized-views.js';
import { createAuthorizedTransaction } from
  './authorized-transactions.js';
import { ensureSelectedLocation } from './authorized-locations.js';
import {
  backendValidatesTableMetadata,
  inheritBackendTableMetadataValidation,
} from '../backend-validation.js';

type CreateTableArguments = Parameters<IcebergLocalCatalog['createTable']>;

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
  defaultSignal: AbortSignal,
): Promise<MetadataSqlCatalogTable> {
  assertSafeIdentifier(identifier);
  if (!isSqlMetadataTableCandidate(identifier, defaultNamespace)) {
    await authorize(
      'read',
      identifier.namespace.length
        ? { kind: 'namespace', namespace: identifier.namespace }
        : { kind: 'catalog' },
    );
  }
  if (
    !isSqlMetadataTableCandidate(identifier, defaultNamespace) &&
    catalog.loadView
  ) {
    let viewExists = false;
    try {
      await catalog.loadView(identifier, options);
      viewExists = true;
    } catch (error) {
      const code = getIcebergErrorCode(error);
      if (
        code !== 'CATALOG_NOT_FOUND' && code !== 'FILE_NOT_FOUND' &&
        !(error instanceof HttpError && error.status === 404)
      ) {
        throw error;
      }
    }
    if (viewExists) {
      await authorize('read', { kind: 'view', identifier });
      throw new IcebergError(
        'CATALOG_NOT_FOUND',
        'SQL views resolve through the view catalog',
      );
    }
  }
  await authorizeSqlTableRead(identifier, authorize, defaultNamespace);
  if (isSqlMetadataTableCandidate(identifier, defaultNamespace)) {
    throw new IcebergError(
      'CATALOG_NOT_FOUND',
      'SQL metadata tables resolve through their parent table',
    );
  }
  let table: Awaited<ReturnType<IcebergLocalCatalog['loadTable']>>;
  try {
    table = await catalog.loadTable(identifier, options);
  } catch (error) {
    if (getIcebergErrorCode(error) === 'INVALID_METADATA') {
      throw new HttpError(
        500,
        'Stored table metadata is invalid',
        'InternalServerError',
      );
    }
    throw error;
  }
  if (!isSqlCatalogTable(table)) {
    throw new HttpError(
      503,
      'The SQL catalog must expose complete table metadata',
      'ServiceUnavailableException',
    );
  }
  try {
    await validateTable(identifier, {
      metadata: table.metadata,
      metadataLocation: table.metadataLocation,
    }, options);
  } catch (error) {
    if (getIcebergErrorCode(error) === 'INVALID_METADATA') {
      throw new HttpError(
        500,
        'Stored table metadata is invalid',
        'InternalServerError',
      );
    }
    throw error;
  }
  return guardWritableSqlTable(
    table,
    identifier,
    authorize,
    validateTable,
    options?.signal ?? defaultSignal,
    (signal) => catalog.loadTable(identifier, { signal }),
  );
}

async function createAuthorizedTable(
  catalog: IcebergLocalCatalog,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
  defaultSignal: AbortSignal,
  identifier: CreateTableArguments[0],
  schema: CreateTableArguments[1],
  definition: CreateTableArguments[2],
) {
  assertSafeIdentifier(identifier);
  await authorize('write', {
    kind: 'namespace',
    namespace: identifier.namespace,
  });
  await authorize('write', tableResource(identifier));
  const signal = definition?.signal ?? defaultSignal;
  const namespaceLocation = await loadNamespaceLocation(
    backend,
    backend.warehouse,
    identifier.namespace,
    signal,
  );
  const location = resolveTableLocation(
    backend.warehouse,
    definition?.location ??
      tableLocationForNamespace(
        backend.warehouse,
        identifier.namespace,
        namespaceLocation,
        identifier.name,
      ),
  );
  await assertTableLocationWithinNamespace(
    backend.warehouse,
    namespaceLocation,
    location,
  );
  await assertWritePathsWithin(location, definition?.properties);
  return withUniqueTableLocation(
    backend,
    identifier,
    location,
    signal,
    async (selectedLocation) => {
      const currentNamespaceLocation = await loadNamespaceLocation(
        backend,
        backend.warehouse,
        identifier.namespace,
        signal,
      );
      await assertTableLocationWithinNamespace(
        backend.warehouse,
        currentNamespaceLocation,
        selectedLocation,
      );
      await ensureSelectedLocation(
        backend,
        currentNamespaceLocation,
        selectedLocation,
        location,
        definition?.properties,
      );
      const published = await catalog.createTable(identifier, schema, {
        ...definition,
        location: selectedLocation,
      });
      try {
        await validatePublishedTable(
          identifier,
          published,
          definition?.signal,
          validateTable,
          backendValidatesTableMetadata(catalog),
        );
      } catch (error) {
        return await failInvalidPublication(
          backend,
          identifier,
          published.metadataLocation,
          error,
        );
      }
      return published;
    },
    catalogLocationLock,
    definition?.location === undefined,
    location,
    catalogLocationLockSet,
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
): CatalogSqlCatalog {
  const defaultSignal = new AbortController().signal;
  const dropTable = catalog.dropTable;
  const createTransaction = catalog.createTransaction;
  const createNamespace = catalog.createNamespace;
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
        defaultSignal,
      );
    },
    ...(dropTable && {
      async dropTable(identifier, options) {
        assertSafeIdentifier(identifier);
        await authorize('write', { kind: 'table', identifier });
        const signal = typeof options === 'object' && options !== null
          ? options.signal
          : undefined;
        signal?.throwIfAborted();
        const dropped = await dropTable.call(catalog, identifier, options);
        signal?.throwIfAborted();
        return dropped;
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
