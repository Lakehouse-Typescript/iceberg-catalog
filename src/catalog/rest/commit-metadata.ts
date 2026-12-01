import { indexSchema } from 'iceberg-typescript/metadata';
import type {
  EncryptedKey,
  LongLike,
  PartitionSpec,
  PartitionStatisticsFile,
  Schema,
  Snapshot,
  SortOrder,
  StatisticsBlobMetadata,
  TableStatisticsFile,
} from 'iceberg-typescript/metadata';
import {
  HttpError,
  requiredString,
  stringMap,
} from '../../shared/http-utils.js';
import {
  isRecord,
  isStringArray,
  isUnknownArray,
} from '../../shared/value-utils.js';

type PartitionFieldSource =
  | { 'source-id': number; 'source-ids'?: never }
  | { 'source-id'?: never; 'source-ids': readonly number[] };

type PartitionFieldDraft = {
  name: string;
  transform: string;
  'field-id'?: number | null;
} & PartitionFieldSource;

function validateSchema(
  schemaCandidate: unknown,
): asserts schemaCandidate is Schema {
  indexSchema(schemaCandidate);
}

function safeInteger(candidate: unknown): candidate is number {
  return typeof candidate === 'number' && Number.isSafeInteger(candidate);
}

export function longLike(candidate: unknown): candidate is LongLike {
  return typeof candidate === 'bigint' || safeInteger(candidate);
}

export function parseInteger(candidate: unknown, label: string): number {
  if (!safeInteger(candidate)) {
    throw new HttpError(400, `${label} must be an integer`);
  }
  return candidate;
}

export function parseLong(candidate: unknown, label: string): LongLike {
  if (!longLike(candidate)) {
    throw new HttpError(400, `${label} must be an integer`);
  }
  return candidate;
}

export function integerArray(candidate: unknown): candidate is number[] {
  return isUnknownArray(candidate) && candidate.every(safeInteger);
}

function isPartitionFieldDraft(
  candidate: unknown,
): candidate is PartitionFieldDraft {
  if (!isRecord(candidate) || typeof candidate.name !== 'string' ||
    typeof candidate.transform !== 'string' ||
    !(safeInteger(candidate['field-id']) ||
      candidate['field-id'] === undefined || candidate['field-id'] === null)) {
    return false;
  }
  const singleSource = safeInteger(candidate['source-id']) &&
    candidate['source-ids'] === undefined;
  const multipleSources = candidate['source-id'] === undefined &&
    integerArray(candidate['source-ids']) && candidate['source-ids'].length > 0;
  return singleSource || multipleSources;
}

function isPartitionField(
  candidate: unknown,
): candidate is PartitionSpec['fields'][number] {
  return isPartitionFieldDraft(candidate) && safeInteger(candidate['field-id']);
}

export function isPartitionSpec(
  candidate: unknown,
): candidate is PartitionSpec {
  return isRecord(candidate) && safeInteger(candidate['spec-id']) &&
    isUnknownArray(candidate.fields) &&
    candidate.fields.every(isPartitionField);
}

export function isSortOrder(candidate: unknown): candidate is SortOrder {
  return isRecord(candidate) && safeInteger(candidate['order-id']) &&
    isUnknownArray(candidate.fields) && candidate.fields.every((field) =>
      isRecord(field) && typeof field.transform === 'string' &&
      (safeInteger(field['source-id']) ||
        integerArray(field['source-ids'])) &&
      (field.direction === 'asc' || field.direction === 'desc') &&
      (field['null-order'] === 'nulls-first' ||
        field['null-order'] === 'nulls-last'));
}

export function isSnapshot(
  candidate: unknown,
): candidate is Snapshot<LongLike> {
  if (!isRecord(candidate) || !longLike(candidate['snapshot-id']) ||
    !longLike(candidate['timestamp-ms'])) {
    return false;
  }
  const manifestReferences = [
    typeof candidate['root-manifest'] === 'string',
    typeof candidate['manifest-list'] === 'string',
    isStringArray(candidate.manifests),
  ].filter(Boolean).length;
  return manifestReferences === 1 &&
    (candidate['parent-snapshot-id'] === undefined ||
      longLike(candidate['parent-snapshot-id'])) &&
    (candidate['sequence-number'] === undefined ||
      longLike(candidate['sequence-number'])) &&
    (candidate['first-row-id'] === undefined ||
      longLike(candidate['first-row-id'])) &&
    (candidate['added-rows'] === undefined ||
      longLike(candidate['added-rows'])) &&
    (candidate['schema-id'] === undefined ||
      safeInteger(candidate['schema-id'])) &&
    (candidate.summary === undefined || isRecord(candidate.summary) &&
      Object.values(candidate.summary).every(
        (summaryValue) => typeof summaryValue === 'string',
      ));
}

function bigintLong(candidate: unknown, label: string): bigint {
  return BigInt(parseLong(candidate, label));
}

export function parsePartitionStatisticsFile(
  statisticsFileInput: unknown,
): PartitionStatisticsFile {
  if (!isRecord(statisticsFileInput)) {
    throw new HttpError(400, 'partition-statistics must be an object');
  }
  return {
    'snapshot-id': bigintLong(
      statisticsFileInput['snapshot-id'],
      'snapshot-id',
    ),
    'statistics-path': requiredString(
      statisticsFileInput['statistics-path'],
      'statistics-path',
    ),
    'file-size-in-bytes': bigintLong(
      statisticsFileInput['file-size-in-bytes'],
      'file-size-in-bytes',
    ),
  };
}

function parseStatisticsBlob(statisticsBlob: unknown): StatisticsBlobMetadata {
  if (!isRecord(statisticsBlob) || !integerArray(statisticsBlob.fields)) {
    throw new HttpError(400, 'blob-metadata entry is invalid');
  }
  return {
    type: requiredString(statisticsBlob.type, 'blob-metadata.type'),
    fields: statisticsBlob.fields,
    'snapshot-id': bigintLong(
      statisticsBlob['snapshot-id'],
      'blob-metadata.snapshot-id',
    ),
    'sequence-number': bigintLong(
      statisticsBlob['sequence-number'],
      'blob-metadata.sequence-number',
    ),
    ...(statisticsBlob.properties !== undefined && {
      properties: stringMap(statisticsBlob.properties),
    }),
  };
}

export function parseTableStatisticsFile(
  statisticsFileInput: unknown,
): TableStatisticsFile {
  if (!isRecord(statisticsFileInput) ||
    !Array.isArray(statisticsFileInput['blob-metadata'])) {
    throw new HttpError(400, 'statistics must be an Iceberg statistics file');
  }
  const partition = parsePartitionStatisticsFile(statisticsFileInput);
  return {
    ...partition,
    'file-footer-size-in-bytes': bigintLong(
      statisticsFileInput['file-footer-size-in-bytes'],
      'file-footer-size-in-bytes',
    ),
    'blob-metadata': statisticsFileInput['blob-metadata'].map(
      parseStatisticsBlob,
    ),
    ...(statisticsFileInput['key-metadata'] !== undefined && {
      'key-metadata': requiredString(
        statisticsFileInput['key-metadata'],
        'key-metadata',
      ),
    }),
  };
}

export function isEncryptedKey(candidate: unknown): candidate is EncryptedKey {
  return isRecord(candidate) && typeof candidate['key-id'] === 'string' &&
    typeof candidate['encrypted-key-metadata'] === 'string' &&
    (candidate['encrypted-by-id'] === undefined ||
      typeof candidate['encrypted-by-id'] === 'string') &&
    (candidate.properties === undefined || isRecord(candidate.properties) &&
      Object.values(candidate.properties).every((entry) =>
        typeof entry === 'string'));
}

export function parseCreateSchema(schemaInput: unknown): Schema {
  validateSchema(schemaInput);
  return schemaInput;
}

export function parseCreatePartitionSpec(
  partitionSpecInput: unknown,
): PartitionSpec | undefined {
  if (partitionSpecInput === undefined || partitionSpecInput === null) {
    return;
  }
  if (!isRecord(partitionSpecInput) ||
    !(partitionSpecInput['spec-id'] === undefined ||
      partitionSpecInput['spec-id'] === null ||
      safeInteger(partitionSpecInput['spec-id'])) ||
    !isUnknownArray(partitionSpecInput.fields) ||
    !partitionSpecInput.fields.every((field) => isPartitionFieldDraft(field))) {
    throw new HttpError(
      400,
      'partition-spec must be an Iceberg partition spec',
    );
  }
  const fields: PartitionSpec['fields'] = [];
  const fieldDrafts: PartitionFieldDraft[] = [];
  const usedIds = new Set<number>();
  for (const field of partitionSpecInput.fields) {
    if (!isPartitionFieldDraft(field)) {
      throw new HttpError(400, 'partition-spec contains an invalid field');
    }
    if (safeInteger(field['field-id'])) {
      usedIds.add(field['field-id']);
    }
    fieldDrafts.push(field);
  }
  let nextFieldId = 1000;
  for (const field of fieldDrafts) {
    let fieldId = field['field-id'];
    if (!safeInteger(fieldId)) {
      while (usedIds.has(nextFieldId)) {
        nextFieldId += 1;
      }
      usedIds.add(nextFieldId);
      fieldId = nextFieldId;
      nextFieldId += 1;
    }
    if (field['source-id'] !== undefined) {
      fields.push({
        'field-id': fieldId,
        name: field.name,
        transform: field.transform,
        'source-id': field['source-id'],
      });
    } else {
      fields.push({
        'field-id': fieldId,
        name: field.name,
        transform: field.transform,
        'source-ids': field['source-ids'],
      });
    }
  }
  return {
    'spec-id': safeInteger(partitionSpecInput['spec-id'])
      ? partitionSpecInput['spec-id']
      : 0,
    fields,
  };
}

export function parseCreateSortOrder(
  sortOrderInput: unknown,
): SortOrder | undefined {
  if (sortOrderInput === undefined || sortOrderInput === null) {
    return;
  }
  if (!isSortOrder(sortOrderInput)) {
    throw new HttpError(400, 'write-order must be an Iceberg sort order');
  }
  return sortOrderInput;
}
