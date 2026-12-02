import type { IcebergLocalCatalog } from 'iceberg-sql';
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
import {
  failInvalidPublication,
  withUniqueTableLocation,
} from '../security.js';
import {
  assertTableLocationWithinNamespace,
  assertSafeIdentifier,
  assertSafeNamespace,
  loadNamespaceLocation,
  resolveTableLocation,
  tableLocationFor,
} from '../locations.js';
import {
  getIcebergErrorCode,
  HttpError,
} from '../../shared/http-utils.js';
import {
  authorizeSqlTableRead,
  guardWritableSqlTable,
  isSqlCatalogTable,
  isTableMetadata,
  tableResource,
  validatePublishedTable,
} from './table-access.js';
import type { MetadataSqlCatalogTable } from './table-access.js';
import { createAuthorizedNamespace } from './authorized-namespace.js';

type CreateTableArguments = Parameters<IcebergLocalCatalog['createTable']>;
type TransactionCreator = NonNullable<IcebergLocalCatalog['createTransaction']>;
type TransactionArguments = Parameters<TransactionCreator>;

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
  options: Parameters<IcebergLocalCatalog['loadTable']>[1],
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  defaultSignal: AbortSignal,
): Promise<MetadataSqlCatalogTable> {
  assertSafeIdentifier(identifier);
  await authorize(
    'read',
    identifier.namespace.length
      ? { kind: 'namespace', namespace: identifier.namespace }
      : { kind: 'catalog' },
  );
  await authorizeSqlTableRead(identifier, authorize);
  const table = await catalog.loadTable(identifier, options);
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
  }, options);
  return guardWritableSqlTable(
    table,
    identifier,
    authorize,
    validateTable,
    options?.signal ?? defaultSignal,
    (signal) => catalog.loadTable(identifier, { signal }),
  );
}

async function ensureSelectedLocation(
  backend: IcebergCatalogBackend,
  namespaceLocation: string,
  selectedLocation: string,
  expectedLocation: string,
  properties: Record<string, string> | undefined,
): Promise<void> {
  if (selectedLocation === expectedLocation) {
    return;
  }
  await assertTableLocationWithinNamespace(
    backend.warehouse,
    namespaceLocation,
    selectedLocation,
  );
  await assertWritePathsWithin(selectedLocation, properties);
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
      tableLocationFor(namespaceLocation, identifier.name),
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

async function validateExistingTransactionTable(
  catalog: IcebergLocalCatalog,
  identifier: TableIdentifier,
  signal: AbortSignal,
  validateTable: TableMetadataValidator,
): Promise<void> {
  try {
    const existingTable = await catalog.loadTable(identifier, { signal });
    if (!isTableMetadata(existingTable.metadata) ||
      typeof existingTable.metadataLocation !== 'string') {
      throw new HttpError(
        503,
        'The SQL catalog must expose complete table metadata',
        'ServiceUnavailableException',
      );
    }
    await validateTable(identifier, {
      metadata: existingTable.metadata,
      metadataLocation: existingTable.metadataLocation,
    }, { signal });
  } catch (error) {
    if (getIcebergErrorCode(error) !== 'CATALOG_NOT_FOUND') {
      throw error;
    }
  }
}

async function publishTransactionTable(
  catalog: IcebergLocalCatalog,
  createTransaction: TransactionCreator,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
  identifier: TransactionArguments[0],
  schema: TransactionArguments[1],
  work: TransactionArguments[2],
  definition: TransactionArguments[3],
  options: TransactionArguments[4],
  signal: AbortSignal,
  location: string,
) {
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
      const published = await createTransaction.call(
        catalog,
        identifier,
        schema,
        async (transaction) => {
          await authorize('write', tableResource(identifier));
          await work(transaction);
        },
        { ...definition, location: selectedLocation },
        options,
      );
      try {
        await validatePublishedTable(
          identifier,
          published,
          signal,
          validateTable,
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

async function createAuthorizedTransaction(
  catalog: IcebergLocalCatalog,
  createTransaction: TransactionCreator,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
  defaultSignal: AbortSignal,
  identifier: TransactionArguments[0],
  schema: TransactionArguments[1],
  work: TransactionArguments[2],
  definition: TransactionArguments[3],
  options: TransactionArguments[4],
) {
  assertSafeIdentifier(identifier);
  await authorize('write', {
    kind: 'namespace',
    namespace: identifier.namespace,
  });
  await authorize('write', tableResource(identifier));
  const signal = options?.signal ?? defaultSignal;
  const namespaceLocation = await loadNamespaceLocation(
    backend,
    backend.warehouse,
    identifier.namespace,
    signal,
  );
  const location = resolveTableLocation(
    backend.warehouse,
    definition?.location ??
      tableLocationFor(namespaceLocation, identifier.name),
  );
  await assertTableLocationWithinNamespace(
    backend.warehouse,
    namespaceLocation,
    location,
  );
  await assertWritePathsWithin(location, definition?.properties);
  await validateExistingTransactionTable(
    catalog,
    identifier,
    signal,
    validateTable,
  );
  return publishTransactionTable(
    catalog,
    createTransaction,
    backend,
    authorize,
    validateTable,
    catalogLocationLock,
    catalogLocationLockSet,
    identifier,
    schema,
    work,
    definition,
    options,
    signal,
    location,
  );
}

export function authorizedSqlCatalog(
  catalog: IcebergLocalCatalog,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
): IcebergLocalCatalog {
  const defaultSignal = new AbortController().signal;
  const createTransaction = catalog.createTransaction;
  const createNamespace = catalog.createNamespace;
  return {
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
        options,
        authorize,
        validateTable,
        defaultSignal,
      );
    },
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
}
