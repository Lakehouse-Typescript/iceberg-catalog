import type { AsyncLocalStorage } from 'node:async_hooks';
import type {
  LocalTableInstance,
  PostgreSQLCatalog,
  PostgreSQLClient,
  PostgreSQLPool,
  SQLiteCatalog,
  TableIdentifier,
} from 'iceberg-typescript/sql';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type {
  IcebergLocalCatalog,
  IcebergCountOptions,
  IcebergMetadataTable,
  IcebergScanOptions,
  IcebergSnapshotSelection,
  SqlOperationOptions,
} from 'iceberg-sql';
import type {
  CatalogLocationLock,
  IcebergCatalogBackend,
} from './types.js';
import {
  assertTableFilesWithin,
  scopedTableReadFileIO,
  scopedPurgeFileIO,
} from '../metadata/guard.js';
import { createLocationChecker } from './locations.js';
import { awaitWithSignal } from '../shared/async-utils.js';

export type LocalCatalog = SQLiteCatalog | PostgreSQLCatalog;
type LocalDefinition = NonNullable<
  Parameters<NonNullable<IcebergLocalCatalog['createTransaction']>>[3]
>;

export function scopedPurgeBackend(
  catalog: LocalCatalog,
  fileIO: WritableFileIO,
): IcebergCatalogBackend {
  return new Proxy(catalog, {
    get(target, property): unknown {
      if (property === 'purgeTableScoped') {
        return async (
          identifier: TableIdentifier,
          tableLocation: string,
          options?: { signal?: AbortSignal },
        ) => {
          const signal = options?.signal;
          signal?.throwIfAborted();
          const withinRoot = createLocationChecker(tableLocation);
          return await target.dropTable(identifier, {
            purge: true,
            fileIO: scopedPurgeFileIO(fileIO, tableLocation, withinRoot),
            ...(signal && { signal }),
            validateFiles: async (files) => {
              signal?.throwIfAborted();
              await assertTableFilesWithin(
                tableLocation,
                files,
                withinRoot,
                signal,
              );
              signal?.throwIfAborted();
            },
          });
        };
      }
      const propertyValue: unknown = Reflect.get(target, property, target);
      return typeof propertyValue === 'function'
        ? propertyValue.bind(target)
        : propertyValue;
    },
  });
}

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
      reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) {
      onAbort();
    }
  });
}

export interface PostgreSQLLockScope {
  readonly client: PostgreSQLClient;
  markDestroy(): void;
}

export function scopedPostgreSQLPool(
  pool: PostgreSQLPool,
  scope: AsyncLocalStorage<PostgreSQLLockScope>,
): PostgreSQLPool {
  return {
    query(text, values) {
      const lockScope = scope.getStore();
      return (lockScope?.client ?? pool).query(text, values);
    },
    async connect() {
      const lockScope = scope.getStore();
      if (!lockScope) {
        return await pool.connect();
      }
      return {
        query: (text, values) => lockScope.client.query(text, values),
        release: (destroy = false) => {
          if (destroy) {
            lockScope.markDestroy();
          }
        },
      };
    },
  };
}

export function postgreSQLLocationLock(
  pool: PostgreSQLPool,
  scope: AsyncLocalStorage<PostgreSQLLockScope>,
  catalogName: string,
): CatalogLocationLock {
  const namespace = 'iceberg-catalog-table-locations';
  return async (signal, action, lockKey) => {
    signal.throwIfAborted();
    const client = await awaitWithSignal(
      pool.connect(),
      signal,
      (lateClient) => lateClient.release(),
    );
    let locked = false;
    let destroy = false;
    try {
      while (!locked) {
        signal.throwIfAborted();
        try {
          const lockResult = await client.query(
            'SELECT pg_try_advisory_lock(hashtext($1), hashtext($2)) AS locked',
            [namespace, JSON.stringify([catalogName, lockKey ?? 'catalog'])],
          );
          locked = lockResult.rows[0]?.locked === true;
        } catch (error) {
          destroy = true;
          throw error;
        }
        if (!locked) {
          await waitForLock(signal);
        }
      }
      return await scope.run({
        client,
        markDestroy: () => {
          destroy = true;
        },
      }, action);
    } finally {
      if (locked) {
        try {
          await client.query(
            'SELECT pg_advisory_unlock(hashtext($1), hashtext($2))',
            [namespace, JSON.stringify([catalogName, lockKey ?? 'catalog'])],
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

function tableScanOptions(options: IcebergScanOptions) {
  return {
    columns: options.columns,
    ...(options.where !== undefined && { where: options.where }),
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
}

function tableCountOptions(options?: IcebergCountOptions) {
  const { where, signal, ...selection } = options ?? {};
  return {
    ...selection,
    ...(where !== undefined && { where }),
    ...(signal !== undefined && { signal }),
  };
}

function sqlTable(table: LocalTableInstance, fileIO: WritableFileIO) {
  const tableReadIO = scopedTableReadFileIO(fileIO, table.metadata.location);
  const readTable = new Proxy(table, {
    get(target, property, receiver: unknown): unknown {
      return property === 'io'
        ? tableReadIO
        : Reflect.get(target, property, receiver);
    },
  });
  return {
    schema: table.schema,
    metadata: table.metadata,
    metadataLocation: String(table.metadataLocation),
    exactColumnPredicates: table.exactColumnPredicates,
    supportsUnmatchedNullMergeKeys: table.supportsUnmatchedNullMergeKeys,
    async *scanColumns(options: IcebergScanOptions) {
      yield* readTable.scanColumns(tableScanOptions(options));
    },
    async countRows(options?: IcebergCountOptions) {
      return await readTable.countRows(tableCountOptions(options));
    },
    async *scanMetadata(
      name: IcebergMetadataTable,
      options?: IcebergSnapshotSelection & SqlOperationOptions,
    ) {
      const { signal, ...selection } = options ?? {};
      yield* readTable.scanMetadata(name, {
        ...selection,
        ...(signal !== undefined && { signal }),
      });
    },
    async append(
      rows: AsyncIterable<Record<string, unknown>, unknown, unknown>,
      options?: SqlOperationOptions,
    ) {
      return sqlTable(await table.append(rows, writeOptions(options)), fileIO);
    },
    async replacePartitions(
      ...args: Parameters<LocalTableInstance['replacePartitions']>
    ) {
      return sqlTable(await table.replacePartitions(...args), fileIO);
    },
    async deleteWhere(
      ...args: Parameters<LocalTableInstance['deleteWhere']>
    ) {
      return sqlTable(await table.deleteWhere(...args), fileIO);
    },
    async updateWhere(
      ...args: Parameters<LocalTableInstance['updateWhere']>
    ) {
      return sqlTable(await table.updateWhere(...args), fileIO);
    },
    async mergeInto(...args: Parameters<LocalTableInstance['mergeInto']>) {
      return sqlTable(await table.mergeInto(...args), fileIO);
    },
    async updateSchema(
      ...args: Parameters<LocalTableInstance['updateSchema']>
    ) {
      return sqlTable(await table.updateSchema(...args), fileIO);
    },
    async updateProperties(
      ...args: Parameters<LocalTableInstance['updateProperties']>
    ) {
      return sqlTable(await table.updateProperties(...args), fileIO);
    },
    async updateConstraints(
      edits: Parameters<LocalTableInstance['updateConstraints']>[0],
      options?: SqlOperationOptions,
    ) {
      options?.signal?.throwIfAborted();
      return sqlTable(await table.updateConstraints(edits), fileIO);
    },
    async validateConstraints(
      ...args: Parameters<LocalTableInstance['validateConstraints']>
    ) {
      return sqlTable(await table.validateConstraints(...args), fileIO);
    },
    async upgrade(
      version: Parameters<LocalTableInstance['upgrade']>[0],
      options?: SqlOperationOptions,
    ) {
      options?.signal?.throwIfAborted();
      return sqlTable(await table.upgrade(version), fileIO);
    },
    async updatePartitionSpec(
      ...args: Parameters<LocalTableInstance['updatePartitionSpec']>
    ) {
      return sqlTable(await table.updatePartitionSpec(...args), fileIO);
    },
    async createRef(...args: Parameters<LocalTableInstance['createRef']>) {
      return sqlTable(await table.createRef(...args), fileIO);
    },
    async fastForwardBranch(
      ...args: Parameters<LocalTableInstance['fastForwardBranch']>
    ) {
      return sqlTable(await table.fastForwardBranch(...args), fileIO);
    },
    async rollback(...args: Parameters<LocalTableInstance['rollback']>) {
      return sqlTable(await table.rollback(...args), fileIO);
    },
    async rollbackToTime(
      ...args: Parameters<LocalTableInstance['rollbackToTime']>
    ) {
      return sqlTable(await table.rollbackToTime(...args), fileIO);
    },
    async compact(...args: Parameters<LocalTableInstance['compact']>) {
      return sqlTable(await table.compact(...args), fileIO);
    },
    async rewriteManifests(
      ...args: Parameters<LocalTableInstance['rewriteManifests']>
    ) {
      return sqlTable(await table.rewriteManifests(...args), fileIO);
    },
    async expireSnapshots(
      ...args: Parameters<LocalTableInstance['expireSnapshots']>
    ) {
      return sqlTable(await table.expireSnapshots(...args), fileIO);
    },
  };
}

export function sqlCatalogAdapter(
  catalog: LocalCatalog,
  fileIO: WritableFileIO,
): IcebergLocalCatalog {
  return {
    listNamespaces: (parent, options) =>
      catalog.listNamespaces(parent, writeOptions(options)),
    listTables: (namespace, options) =>
      catalog.listTables(namespace, writeOptions(options)),
    loadTable: async (id, options) =>
      sqlTable(await catalog.loadTable(id, writeOptions(options)), fileIO),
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
