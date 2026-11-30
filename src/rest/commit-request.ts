import type {
  CommitRequirement,
  TableUpdate,
} from 'iceberg-typescript/rest';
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
import { HttpError, isRecord, requiredString, stringMap } from '../http-utils.js';

function safeInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value);
}

function longLike(value: unknown): value is LongLike {
  return typeof value === 'bigint' || safeInteger(value);
}

function parseInteger(value: unknown, label: string): number {
  if (!safeInteger(value)) {
    throw new HttpError(400, `${label} must be an integer`);
  }
  return value;
}

function parseLong(value: unknown, label: string): LongLike {
  if (!longLike(value)) {
    throw new HttpError(400, `${label} must be an integer`);
  }
  return value;
}

function integerArray(value: unknown): value is number[] {
  return Array.isArray(value) && value.every(safeInteger);
}

function isPartitionSpec(value: unknown): value is PartitionSpec {
  return isRecord(value) && safeInteger(value['spec-id']) &&
    Array.isArray(value.fields) && value.fields.every((field) =>
      isRecord(field) && safeInteger(field['field-id']) &&
      typeof field.name === 'string' && typeof field.transform === 'string' &&
      (safeInteger(field['source-id']) ||
        (Array.isArray(field['source-ids']) &&
          field['source-ids'].every(safeInteger))));
}

function isSortOrder(value: unknown): value is SortOrder {
  return isRecord(value) && safeInteger(value['order-id']) &&
    Array.isArray(value.fields) && value.fields.every((field) =>
      isRecord(field) && typeof field.transform === 'string' &&
      (safeInteger(field['source-id']) ||
        (Array.isArray(field['source-ids']) &&
          field['source-ids'].every(safeInteger))) &&
      (field.direction === 'asc' || field.direction === 'desc') &&
      (field['null-order'] === 'nulls-first' ||
        field['null-order'] === 'nulls-last'));
}

function isSnapshot(value: unknown): value is Snapshot<LongLike> {
  if (!isRecord(value) || !longLike(value['snapshot-id']) ||
    !longLike(value['timestamp-ms'])) {
    return false;
  }
  const manifestReferences = [
    typeof value['root-manifest'] === 'string',
    typeof value['manifest-list'] === 'string',
    Array.isArray(value.manifests) &&
      value.manifests.every((path) => typeof path === 'string'),
  ].filter(Boolean).length;
  return manifestReferences === 1 &&
    (value['parent-snapshot-id'] === undefined ||
      longLike(value['parent-snapshot-id'])) &&
    (value['sequence-number'] === undefined ||
      longLike(value['sequence-number'])) &&
    (value['first-row-id'] === undefined || longLike(value['first-row-id'])) &&
    (value['added-rows'] === undefined || longLike(value['added-rows'])) &&
    (value['schema-id'] === undefined || safeInteger(value['schema-id'])) &&
    (value.summary === undefined || isRecord(value.summary) &&
      Object.values(value.summary).every((entry) => typeof entry === 'string'));
}

function bigintLong(value: unknown, label: string): bigint {
  return BigInt(parseLong(value, label));
}

function parsePartitionStatisticsFile(
  value: unknown,
): PartitionStatisticsFile {
  if (!isRecord(value)) {
    throw new HttpError(400, 'partition-statistics must be an object');
  }
  return {
    'snapshot-id': bigintLong(value['snapshot-id'], 'snapshot-id'),
    'statistics-path': requiredString(
      value['statistics-path'],
      'statistics-path',
    ),
    'file-size-in-bytes': bigintLong(
      value['file-size-in-bytes'],
      'file-size-in-bytes',
    ),
  };
}

function parseStatisticsBlob(value: unknown): StatisticsBlobMetadata {
  if (!isRecord(value) || !integerArray(value.fields)) {
    throw new HttpError(400, 'blob-metadata entry is invalid');
  }
  return {
    type: requiredString(value.type, 'blob-metadata.type'),
    fields: value.fields,
    'snapshot-id': bigintLong(
      value['snapshot-id'],
      'blob-metadata.snapshot-id',
    ),
    'sequence-number': bigintLong(
      value['sequence-number'],
      'blob-metadata.sequence-number',
    ),
    ...(value.properties !== undefined && {
      properties: stringMap(value.properties),
    }),
  };
}

function parseTableStatisticsFile(value: unknown): TableStatisticsFile {
  if (!isRecord(value) || !Array.isArray(value['blob-metadata'])) {
    throw new HttpError(400, 'statistics must be an Iceberg statistics file');
  }
  const partition = parsePartitionStatisticsFile(value);
  return {
    ...partition,
    'file-footer-size-in-bytes': bigintLong(
      value['file-footer-size-in-bytes'],
      'file-footer-size-in-bytes',
    ),
    'blob-metadata': value['blob-metadata'].map(parseStatisticsBlob),
    ...(value['key-metadata'] !== undefined && {
      'key-metadata': requiredString(value['key-metadata'], 'key-metadata'),
    }),
  };
}

function isEncryptedKey(value: unknown): value is EncryptedKey {
  return isRecord(value) && typeof value['key-id'] === 'string' &&
    typeof value['encrypted-key-metadata'] === 'string' &&
    (value['encrypted-by-id'] === undefined ||
      typeof value['encrypted-by-id'] === 'string') &&
    (value.properties === undefined || isRecord(value.properties) &&
      Object.values(value.properties).every((entry) =>
        typeof entry === 'string'));
}

function parseCommitRequirement(value: unknown): CommitRequirement {
  if (!isRecord(value) || typeof value.type !== 'string') {
    throw new HttpError(400, 'Each commit requirement must have a type');
  }
  switch (value.type) {
    case 'assert-create':
      return { type: 'assert-create' };
    case 'assert-table-uuid':
      return {
        type: 'assert-table-uuid',
        uuid: requiredString(value.uuid, 'uuid'),
      };
    case 'assert-ref-snapshot-id':
      return {
        type: 'assert-ref-snapshot-id',
        ref: requiredString(value.ref, 'ref'),
        'snapshot-id': value['snapshot-id'] === null
          ? null
          : parseLong(value['snapshot-id'], 'snapshot-id'),
      };
    case 'assert-last-assigned-field-id':
      return {
        type: value.type,
        'last-assigned-field-id': parseInteger(
          value['last-assigned-field-id'],
          'last-assigned-field-id',
        ),
      };
    case 'assert-current-schema-id':
      return {
        type: value.type,
        'current-schema-id': parseInteger(
          value['current-schema-id'],
          'current-schema-id',
        ),
      };
    case 'assert-last-assigned-partition-id':
      return {
        type: value.type,
        'last-assigned-partition-id': parseInteger(
          value['last-assigned-partition-id'],
          'last-assigned-partition-id',
        ),
      };
    case 'assert-default-spec-id':
      return {
        type: value.type,
        'default-spec-id': parseInteger(value['default-spec-id'], 'default-spec-id'),
      };
    case 'assert-default-sort-order-id':
      return {
        type: value.type,
        'default-sort-order-id': parseInteger(
          value['default-sort-order-id'],
          'default-sort-order-id',
        ),
      };
    default:
      throw new HttpError(
        406,
        `Unsupported commit requirement: ${value.type}`,
        'UnsupportedOperationException',
      );
  }
}

function parseTableUpdate(value: unknown): TableUpdate {
  if (!isRecord(value) || typeof value.action !== 'string') {
    throw new HttpError(400, 'Each table update must have an action');
  }
  switch (value.action) {
    case 'assign-uuid':
      return { action: value.action, uuid: requiredString(value.uuid, 'uuid') };
    case 'upgrade-format-version':
      if (value['format-version'] !== 2 && value['format-version'] !== 3 &&
        value['format-version'] !== 4) {
        throw new HttpError(400, 'format-version must be 2, 3, or 4');
      }
      return {
        action: value.action,
        'format-version': value['format-version'],
      };
    case 'add-schema':
      return { action: value.action, schema: parseCreateSchema(value.schema) };
    case 'set-location':
      return {
        action: value.action,
        location: requiredString(value.location, 'location'),
      };
    case 'set-properties':
      return { action: value.action, updates: stringMap(value.updates) };
    case 'remove-properties':
      if (!Array.isArray(value.removals) ||
        !value.removals.every((entry) => typeof entry === 'string')) {
        throw new HttpError(400, 'removals must be an array of strings');
      }
      return { action: value.action, removals: value.removals };
    case 'set-current-schema':
      return {
        action: value.action,
        'schema-id': parseInteger(value['schema-id'], 'schema-id'),
      };
    case 'remove-schemas':
      if (!integerArray(value['schema-ids'])) {
        throw new HttpError(400, 'schema-ids must be an array of integers');
      }
      return { action: value.action, 'schema-ids': value['schema-ids'] };
    case 'add-spec':
      if (!isPartitionSpec(value.spec)) {
        throw new HttpError(400, 'spec must be an Iceberg partition spec');
      }
      return { action: value.action, spec: value.spec };
    case 'set-default-spec':
      return {
        action: value.action,
        'spec-id': parseInteger(value['spec-id'], 'spec-id'),
      };
    case 'remove-partition-specs':
      if (!integerArray(value['spec-ids'])) {
        throw new HttpError(400, 'spec-ids must be an array of integers');
      }
      return { action: value.action, 'spec-ids': value['spec-ids'] };
    case 'add-sort-order':
      if (!isSortOrder(value['sort-order'])) {
        throw new HttpError(400, 'sort-order must be an Iceberg sort order');
      }
      return { action: value.action, 'sort-order': value['sort-order'] };
    case 'set-default-sort-order':
      return {
        action: value.action,
        'sort-order-id': parseInteger(
          value['sort-order-id'],
          'sort-order-id',
        ),
      };
    case 'set-snapshot-ref': {
      if (value.type !== 'branch' && value.type !== 'tag') {
        throw new HttpError(400, 'snapshot reference type must be branch or tag');
      }
      const reference = {
        action: value.action,
        'ref-name': requiredString(value['ref-name'], 'ref-name'),
        type: value.type,
        'snapshot-id': parseLong(value['snapshot-id'], 'snapshot-id'),
      } as const;
      if (value['min-snapshots-to-keep'] !== undefined) {
        return {
          ...reference,
          'min-snapshots-to-keep': parseInteger(
            value['min-snapshots-to-keep'],
            'min-snapshots-to-keep',
          ),
          ...(value['max-snapshot-age-ms'] !== undefined && {
            'max-snapshot-age-ms': parseLong(
              value['max-snapshot-age-ms'],
              'max-snapshot-age-ms',
            ),
          }),
          ...(value['max-ref-age-ms'] !== undefined && {
            'max-ref-age-ms': parseLong(
              value['max-ref-age-ms'],
              'max-ref-age-ms',
            ),
          }),
        };
      }
      return {
        ...reference,
        ...(value['max-snapshot-age-ms'] !== undefined && {
          'max-snapshot-age-ms': parseLong(
            value['max-snapshot-age-ms'],
            'max-snapshot-age-ms',
          ),
        }),
        ...(value['max-ref-age-ms'] !== undefined && {
          'max-ref-age-ms': parseLong(
            value['max-ref-age-ms'],
            'max-ref-age-ms',
          ),
        }),
      };
    }
    case 'remove-snapshot-ref':
      return {
        action: value.action,
        'ref-name': requiredString(value['ref-name'], 'ref-name'),
      };
    case 'add-snapshot':
      if (!isSnapshot(value.snapshot)) {
        throw new HttpError(400, 'snapshot must be an Iceberg snapshot');
      }
      return { action: value.action, snapshot: value.snapshot };
    case 'remove-snapshots':
      if (!Array.isArray(value['snapshot-ids']) ||
        !value['snapshot-ids'].every(longLike)) {
        throw new HttpError(400, 'snapshot-ids must be an array of integers');
      }
      return { action: value.action, 'snapshot-ids': value['snapshot-ids'] };
    case 'set-statistics':
      return {
        action: value.action,
        statistics: parseTableStatisticsFile(value.statistics),
      };
    case 'remove-statistics':
      return {
        action: value.action,
        'snapshot-id': parseLong(value['snapshot-id'], 'snapshot-id'),
      };
    case 'set-partition-statistics':
      return {
        action: value.action,
        'partition-statistics': parsePartitionStatisticsFile(
          value['partition-statistics'],
        ),
      };
    case 'remove-partition-statistics':
      return {
        action: value.action,
        'snapshot-id': parseLong(value['snapshot-id'], 'snapshot-id'),
      };
    case 'add-encryption-key':
      if (!isEncryptedKey(value['encryption-key'])) {
        throw new HttpError(400, 'encryption-key is invalid');
      }
      return { action: value.action, 'encryption-key': value['encryption-key'] };
    case 'remove-encryption-key':
      return {
        action: value.action,
        'key-id': requiredString(value['key-id'], 'key-id'),
      };
    default:
      throw new HttpError(
        406,
        `Unsupported table update: ${value.action}`,
        'UnsupportedOperationException',
      );
  }
}

export function parseCreateSchema(value: unknown): Schema {
  indexSchema(value);
  return value as Schema;
}

export function parseCreatePartitionSpec(
  value: unknown,
): PartitionSpec | undefined {
  if (value === undefined) {
    return;
  }
  if (!isPartitionSpec(value)) {
    throw new HttpError(400, 'partition-spec must be an Iceberg partition spec');
  }
  return value;
}

export function parseCreateSortOrder(value: unknown): SortOrder | undefined {
  if (value === undefined) {
    return;
  }
  if (!isSortOrder(value)) {
    throw new HttpError(400, 'write-order must be an Iceberg sort order');
  }
  return value;
}

export function parseCommitRequirements(value: unknown): CommitRequirement[] {
  if (!Array.isArray(value)) {
    throw new HttpError(400, 'requirements must be an array');
  }
  return value.map(parseCommitRequirement);
}

export function parseTableUpdates(value: unknown): TableUpdate[] {
  if (!Array.isArray(value)) {
    throw new HttpError(400, 'updates must be an array');
  }
  return value.map(parseTableUpdate);
}
