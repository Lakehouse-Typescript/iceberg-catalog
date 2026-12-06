import type {
  LocalTableInstance,
  PostgreSQLCatalog,
  SQLiteCatalog,
  TableIdentifier,
} from 'iceberg-typescript/sql';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type {
  IcebergLocalCatalog,
  IcebergCountOptions,
  IcebergRangeScanOptions,
  IcebergMetadataTable,
  IcebergSnapshotMetadata,
  IcebergScanOptions,
  IcebergSnapshotSelection,
  SqlOperationOptions,
  SqlWriteOptions,
} from 'iceberg-sql';
import type {
  IcebergCatalogBackend,
} from './types.js';
import type {
  CatalogSqlCatalogWithViews,
} from './sql/catalog-types.js';
import type { CatalogTableHandle } from './types.js';
import {
  markBackendTableLocationOverlapValidation,
  markBackendTableMetadataValidation,
} from './backend-validation.js';
import {
  assertTableFilesWithin,
  scopedTableReadFileIO,
  scopedPurgeFileIO,
} from '../metadata/guard.js';
import { createLocationChecker } from './locations.js';
import { isRecord, isUnknownArray } from '../shared/value-utils.js';
export type LocalCatalog = SQLiteCatalog | PostgreSQLCatalog;
type LocalDefinition = NonNullable<
  Parameters<NonNullable<IcebergLocalCatalog['createTransaction']>>[3]
>;
type RemoveOrphanFilesOptions = NonNullable<
  Parameters<LocalTableInstance['removeOrphanFiles']>[0]
>;

export function scopedPurgeBackend(
  catalog: LocalCatalog,
  fileIO: WritableFileIO,
): IcebergCatalogBackend {
  const backend = markBackendTableMetadataValidation(new Proxy(catalog, {
    get(target, property): unknown {
      if (property === 'purgeTableScoped') {
        return async (
          identifier: TableIdentifier,
          tableLocation: string,
          options?: {
            signal?: AbortSignal;
            expectedMetadataLocation?: string;
          },
        ) => {
          const signal = options?.signal;
          signal?.throwIfAborted();
          const withinRoot = createLocationChecker(tableLocation);
          return await target.dropTable(identifier, {
            purge: true,
            fileIO: scopedPurgeFileIO(fileIO, tableLocation, withinRoot),
            ...(signal && { signal }),
            ...(options?.expectedMetadataLocation !== undefined && {
              expectedMetadataLocation: options.expectedMetadataLocation,
            }),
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
  }));
  return markBackendTableLocationOverlapValidation(backend);
}

function writeOptions(
  options?: SqlOperationOptions,
): { signal?: AbortSignal } | undefined {
  return options?.signal === undefined
    ? undefined
    : { signal: options.signal };
}

function appendOptions(
  options?: SqlWriteOptions,
): { branch?: string; signal?: AbortSignal } | undefined {
  if (
    !options ||
    (options.branch === undefined && options.signal === undefined)
  ) {
    return;
  }
  return {
    ...(options.branch !== undefined && { branch: options.branch }),
    ...(options.signal !== undefined && { signal: options.signal }),
  };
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
    ...(options.readObserver !== undefined && {
      readObserver: options.readObserver,
    }),
    ...(options.dataFileObserver !== undefined && {
      dataFileObserver: options.dataFileObserver,
    }),
    ...(options.metricsReporter !== undefined && {
      metricsReporter: options.metricsReporter,
    }),
    ...(options.partitionRows !== undefined && {
      partitionRows: options.partitionRows,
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

function tableRangeScanOptions(options: IcebergRangeScanOptions) {
  const { signal, ...selection } = options;
  return {
    ...selection,
    ...(signal !== undefined && { signal }),
  };
}

function isReadableMetadataTable(
  name: IcebergMetadataTable,
): name is Parameters<LocalTableInstance['scanMetadata']>[0] {
  return String(name) !== 'properties';
}

function sqlTableReaders(
  table: LocalTableInstance,
  readTable: LocalTableInstance,
) {
  return {
    schema: table.schema,
    metadata: sqlMetadata(table.metadata),
    metadataLocation: String(table.metadataLocation),
    async *scanColumns(options: IcebergScanOptions) {
      yield* readTable.scanColumns(tableScanOptions(options));
    },
    async countRows(options?: IcebergCountOptions) {
      return await readTable.countRows(tableCountOptions(options));
    },
    async *scanAppends(options: IcebergRangeScanOptions) {
      yield* readTable.scanAppends(tableRangeScanOptions(options));
    },
    async *scanChanges(options: IcebergRangeScanOptions) {
      for await (const change of readTable.scanChanges(
        tableRangeScanOptions(options),
      )) {
        yield {
          row: change.row,
          type: change.type,
          snapshotId: change.snapshotId,
          ordinal: change.ordinal,
        };
      }
    },
    async *scanMetadata(
      name: IcebergMetadataTable,
      options?: IcebergSnapshotSelection & SqlOperationOptions,
    ) {
      if (!isReadableMetadataTable(name)) {
        return;
      }
      const { signal, ...selection } = options ?? {};
      yield* readTable.scanMetadata(name, {
        ...selection,
        ...(signal !== undefined && { signal }),
      });
    },
  };
}

function sqlTableMutations(table: LocalTableInstance, fileIO: WritableFileIO) {
  return {
    async append(
      rows: AsyncIterable<Record<string, unknown>, unknown, unknown>,
      options?: SqlWriteOptions,
    ) {
      return sqlTable(await table.append(rows, appendOptions(options)), fileIO);
    },
    async replacePartitions(
      ...args: Parameters<LocalTableInstance['replacePartitions']>
    ) {
      return sqlTable(await table.replacePartitions(...args), fileIO);
    },
    async deleteWhere(...args: Parameters<LocalTableInstance['deleteWhere']>) {
      return sqlTable(await table.deleteWhere(...args), fileIO);
    },
    async deletePositions(
      ...args: Parameters<LocalTableInstance['deletePositions']>
    ) {
      return sqlTable(await table.deletePositions(...args), fileIO);
    },
    async updateWhere(...args: Parameters<LocalTableInstance['updateWhere']>) {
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
    async removeRef(...args: Parameters<LocalTableInstance['removeRef']>) {
      return sqlTable(await table.removeRef(...args), fileIO);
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
    async removeOrphanFiles(options?: RemoveOrphanFilesOptions) {
      const olderThan = options?.olderThan === undefined
        ? undefined
        : Number(options.olderThan);
      if (olderThan !== undefined && !Number.isSafeInteger(olderThan)) {
        throw new RangeError('Orphan file cutoff must be a safe integer');
      }
      options?.signal?.throwIfAborted();
      await table.removeOrphanFiles({
        ...(olderThan !== undefined && { olderThan }),
        ...(options?.location !== undefined && {
          location: options.location,
        }),
        ...(options?.dryRun !== undefined && { dryRun: options.dryRun }),
        trustedLocation: table.metadata.location,
        ...(options?.signal !== undefined && { signal: options.signal }),
      });
      options?.signal?.throwIfAborted();
      return sqlTable(table, fileIO);
    },
  };
}

function sqlTable(
  table: LocalTableInstance,
  fileIO: WritableFileIO,
) {
  const tableReadIO = scopedTableReadFileIO(fileIO, table.metadata.location);
  const readTable = new Proxy(table, {
    get(target, property, receiver: unknown): unknown {
      return property === 'io'
        ? tableReadIO
        : Reflect.get(target, property, receiver);
    },
  });
  return {
    ...sqlTableReaders(table, readTable),
    ...sqlTableMutations(table, fileIO),
  };
}

function publishedTable(
  table: LocalTableInstance,
): CatalogTableHandle {
  return {
    metadata: sqlMetadata(table.metadata),
    metadataLocation: String(table.metadataLocation),
  };
}

function sqlMetadata(
  metadata: LocalTableInstance['metadata'],
): CatalogTableHandle['metadata'] {
  const { statistics: rawStatistics, ...metadataWithoutStatistics } = metadata;
  const statistics = isUnknownArray(rawStatistics)
    ? rawStatistics.filter(isSqlStatisticsFile)
    : undefined;
  return {
    ...metadataWithoutStatistics,
    ...(statistics !== undefined && { statistics }),
  };
}

function isSqlStatisticsFile(
  value: unknown,
): value is NonNullable<IcebergSnapshotMetadata['statistics']>[number] {
  if (!isRecord(value)) {
    return false;
  }
  const snapshotId = value['snapshot-id'];
  const blobs = value['blob-metadata'];
  return (snapshotId === undefined || isLong(snapshotId)) &&
    (blobs === undefined || isUnknownArray(blobs) && blobs.every(
      isSqlStatisticsBlob,
    ));
}

function isSqlStatisticsBlob(
  value: unknown,
): value is NonNullable<
  NonNullable<IcebergSnapshotMetadata['statistics']>[number]['blob-metadata']
>[number] {
  if (!isRecord(value)) {
    return false;
  }
  const snapshotId = value['snapshot-id'];
  const sequenceNumber = value['sequence-number'];
  const fields = value.fields;
  const properties = value.properties;
  return (value.type === undefined || typeof value.type === 'string') &&
    (fields === undefined || isUnknownArray(fields) && fields.every(
      (field) => typeof field === 'number',
    )) &&
    (snapshotId === undefined || isLong(snapshotId)) &&
    (sequenceNumber === undefined || isLong(sequenceNumber)) &&
    (properties === undefined || isRecord(properties) &&
      Object.values(properties).every((property) =>
        typeof property === 'string'
      ));
}

function isLong(value: unknown): value is number | bigint {
  return typeof value === 'bigint' ||
    typeof value === 'number' && Number.isSafeInteger(value);
}

export function sqlCatalogAdapter(
  catalog: LocalCatalog,
  fileIO: WritableFileIO,
): CatalogSqlCatalogWithViews {
  const dropTable = catalog.dropTable.bind(catalog);
  const adapter: CatalogSqlCatalogWithViews = {
    listNamespaces: (parent, options) =>
      catalog.iterateNamespaces(parent, writeOptions(options)),
    iterateNamespaces: (parent, options) =>
      catalog.iterateNamespaces(parent, writeOptions(options)),
    listTables: (namespace, options) =>
      catalog.iterateTables(namespace, writeOptions(options)),
    iterateTables: (namespace, options) =>
      catalog.iterateTables(namespace, writeOptions(options)),
    loadTable: async (id, options) =>
      sqlTable(
        await catalog.loadTable(id, writeOptions(options)),
        fileIO,
      ),
    async dropTable(id, options) {
      const signal = options?.signal;
      const purge = options?.purge ?? false;
      signal?.throwIfAborted();
      const dropOptions: NonNullable<Parameters<typeof dropTable>[1]> = purge
        ? {
            purge: true,
            fileIO,
            ...(signal !== undefined && { signal }),
          }
        : {
            purge: false,
            ...(signal !== undefined && { signal }),
          };
      const dropped = await dropTable(id, dropOptions);
      signal?.throwIfAborted();
      return dropped;
    },
    async loadView(id, options) {
      options?.signal?.throwIfAborted();
      const view = await catalog.loadView(id, writeOptions(options));
      options?.signal?.throwIfAborted();
      return view;
    },
    async createView(id, definition, options) {
      options?.signal?.throwIfAborted();
      const view = await catalog.createView(
        id,
        definition,
        writeOptions(options),
      );
      options?.signal?.throwIfAborted();
      return view;
    },
    createNamespace: (namespace, properties, options) =>
      catalog.createNamespace(namespace, properties, writeOptions(options)),
    async createTable(id, schema, definition) {
      const { signal, ...details } = definition ?? {};
      return publishedTable(await catalog.createTable(id, schema, {
        ...localDefinition(details),
        ...(signal !== undefined && { signal }),
      }));
    },
    async createTransaction(id, schema, work, definition, options) {
      return publishedTable(await catalog.createTransaction(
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
      ));
    },
  };
  return markBackendTableLocationOverlapValidation(
    markBackendTableMetadataValidation(adapter),
  );
}
