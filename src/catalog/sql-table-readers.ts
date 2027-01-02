import type { LocalTableInstance } from 'iceberg-typescript/catalog-sql';
import type {
  IcebergCountOptions,
  IcebergRangeScanOptions,
  IcebergMetadataTable,
  IcebergSnapshotMetadata,
  IcebergScanOptions,
  IcebergScanTable,
  IcebergSnapshotSelection,
  SqlOperationOptions,
} from 'iceberg-sql';
import type { CatalogTableHandle } from './types.js';
import { isRecord, isUnknownArray } from '../shared/value-utils.js';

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

type TableReaders = CatalogTableHandle & Required<Pick<
  IcebergScanTable,
  'schema' | 'scanColumns' | 'countRows' | 'scanAppends' | 'scanChanges' |
  'scanMetadata'
>>;

export function sqlTableReaders(
  table: LocalTableInstance,
  readTable: LocalTableInstance,
): TableReaders {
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

export function sqlMetadata(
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
