import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/sql';
import type {
  LocalTableInstance,
  PostgreSQLPool,
} from 'iceberg-typescript/sql';
import type {
  IcebergLocalCatalog,
  IcebergScanOptions,
  SqlOperationOptions,
} from 'iceberg-sql';
import type {
  CatalogLocationLock,
  PostgreSQLCatalogServerOptions,
  SQLiteCatalogServerOptions,
} from './types.js';
import { createIcebergServer } from './server.js';

type LocalCatalog = SQLiteCatalog | PostgreSQLCatalog;
type LocalDefinition = NonNullable<
  Parameters<NonNullable<IcebergLocalCatalog['createTransaction']>>[3]
>;

function waitForLock(signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, 25);
    const onAbort = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new Error('Catalog request aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) {
      onAbort();
    }
  });
}

function postgreSQLLocationLock(
  pool: PostgreSQLPool,
  catalogName: string,
): CatalogLocationLock {
  const namespace = 'iceberg-catalog-table-locations';
  return async (signal, action) => {
    const client = await pool.connect();
    let locked = false;
    let destroy = false;
    try {
      while (!locked) {
        signal.throwIfAborted();
        try {
          const result = await client.query(
            'SELECT pg_try_advisory_lock(hashtext($1), hashtext($2)) AS locked',
            [namespace, catalogName],
          );
          locked = result.rows[0]?.locked === true;
        } catch (error) {
          destroy = true;
          throw error;
        }
        if (!locked) {
          await waitForLock(signal);
        }
      }
      return await action();
    } finally {
      if (locked) {
        try {
          await client.query(
            'SELECT pg_advisory_unlock(hashtext($1), hashtext($2))',
            [namespace, catalogName],
          );
        } catch {
          destroy = true;
        }
      }
      client.release(destroy);
    }
  };
}

function writeOptions(
  options?: SqlOperationOptions,
): { signal?: AbortSignal } | undefined {
  return options?.signal === undefined
    ? undefined
    : { signal: options.signal };
}

function localDefinition(definition?: LocalDefinition) {
  if (!definition) {
    return {};
  }
  const {
    constraints,
    formatVersion,
    location,
    partitionSpec,
    properties,
  } = definition;
  return {
    ...(constraints !== undefined && { constraints }),
    ...(formatVersion !== undefined && { formatVersion }),
    ...(location !== undefined && { location }),
    ...(partitionSpec !== undefined && { partitionSpec }),
    ...(properties !== undefined && { properties }),
  };
}

function sqlTable(table: LocalTableInstance) {
  return {
    schema: table.schema,
    metadata: table.metadata,
    metadataLocation: String(table.metadataLocation),
    exactColumnPredicates: false,
    async *scanColumns(options: IcebergScanOptions) {
      const scanOptions = {
        columns: options.columns,
        ...(options.signal !== undefined && { signal: options.signal }),
        ...(options.snapshotId !== undefined && {
          snapshotId: options.snapshotId,
        }),
        ...(options.ref !== undefined && { ref: options.ref }),
        ...(options.asOf !== undefined && { asOf: options.asOf }),
        ...(options.decimalRepresentation !== undefined && {
          decimalRepresentation: options.decimalRepresentation,
        }),
      };
      yield* table.scanColumns(scanOptions);
    },
    async append(rows: AsyncIterable<Record<string, unknown>>, options?: SqlOperationOptions) {
      return sqlTable(await table.append(rows, writeOptions(options)));
    },
  };
}

function sqlCatalogAdapter(catalog: LocalCatalog): IcebergLocalCatalog {
  return {
    listNamespaces: (parent, options) =>
      catalog.listNamespaces(parent, writeOptions(options)),
    listTables: (namespace, options) =>
      catalog.listTables(namespace, writeOptions(options)),
    loadTable: async (id, options) =>
      sqlTable(await catalog.loadTable(id, writeOptions(options))),
    createNamespace: (namespace, properties, options) =>
      catalog.createNamespace(namespace, properties, writeOptions(options)),
    createTable(id, schema, definition) {
      const { signal, ...details } = definition ?? {};
      return catalog.createTable(id, schema, {
        ...localDefinition(details),
        ...(signal !== undefined && { signal }),
      });
    },
    createTransaction(id, schema, work, definition, options) {
      return catalog.createTransaction(
        id,
        schema,
        async (transaction) => {
          await work({
            table: {
              append: (rows, appendOptions) =>
                transaction.table.append(rows, writeOptions(appendOptions)),
            },
          });
        },
        localDefinition(definition),
        writeOptions(options),
      );
    },
  };
}

export async function createSQLiteCatalogServer(
  options: SQLiteCatalogServerOptions,
): Promise<ReturnType<typeof createIcebergServer>> {
  const {
    database = './catalog.sqlite',
    warehouse,
    fileIO,
    name,
    busyTimeoutMs,
    strictNamespaces,
    ...serverOptions
  } = options;
  const catalog = await SQLiteCatalog.open(database, {
    warehouse,
    ...(fileIO && { fileIO }),
    ...(name && { name }),
    ...(busyTimeoutMs !== undefined && { busyTimeoutMs }),
    ...(strictNamespaces !== undefined && { strictNamespaces }),
  });
  try {
    return createIcebergServer({
      ...serverOptions,
      catalog,
      ...(fileIO && { fileIO }),
      sqlCatalog: sqlCatalogAdapter(catalog),
      closeCatalog: true,
    });
  } catch (error) {
    catalog.close();
    throw error;
  }
}

export async function createPostgreSQLCatalogServer(
  options: PostgreSQLCatalogServerOptions,
): Promise<ReturnType<typeof createIcebergServer>> {
  const {
    pool,
    warehouse,
    fileIO,
    name,
    strictNamespaces,
    initialize,
    ...serverOptions
  } = options;
  const catalog = await PostgreSQLCatalog.open(pool, {
    warehouse,
    ...(fileIO && { fileIO }),
    ...(name && { name }),
    ...(strictNamespaces !== undefined && { strictNamespaces }),
    ...(initialize !== undefined && { initialize }),
  });
  const postgresLock = postgreSQLLocationLock(pool, name ?? 'iceberg');
  const suppliedLock = serverOptions.catalogLocationLock;
  const catalogLocationLock: CatalogLocationLock = suppliedLock
    ? async (signal, action) =>
      suppliedLock(signal, () => postgresLock(signal, action))
    : postgresLock;
  return createIcebergServer({
    ...serverOptions,
    catalog,
    ...(fileIO && { fileIO }),
    catalogLocationLock,
    sqlCatalog: sqlCatalogAdapter(catalog),
  });
}
