import type {
  CommitRequirement,
  TableUpdate,
} from 'iceberg-typescript/rest';
import {
  HttpError,
  requiredString,
  stringMap,
} from '../../shared/http-utils.js';
import { isRecord, isUnknownArray } from '../../shared/value-utils.js';
import {
  integerArray,
  isEncryptedKey,
  isPartitionSpec,
  isSnapshot,
  isSortOrder,
  longLike,
  parseInteger,
  parseLong,
  parsePartitionStatisticsFile,
  parseTableStatisticsFile,
  parseCreateSchema,
} from './commit-metadata.js';
export {
  parseCreatePartitionSpec,
  parseCreateSchema,
  parseCreateTableSchema,
  parseCreateSortOrder,
  reassignCreatePartitionSpec,
  reassignCreateSortOrder,
} from './commit-metadata.js';

function parseCommitRequirement(
  requirementInput: unknown,
  expectedMetadataLocation?: unknown,
): CommitRequirement | undefined {
  if (!isRecord(requirementInput) ||
    typeof requirementInput.type !== 'string') {
    throw new HttpError(400, 'Each commit requirement must have a type');
  }
  switch (requirementInput.type) {
    case 'assert-create':
      return { type: 'assert-create' };
    case 'assert-table-uuid':
      return {
        type: 'assert-table-uuid',
        uuid: requiredString(requirementInput.uuid, 'uuid'),
      };
    case 'assert-metadata-location': {
      const metadataLocation = requiredString(
        requirementInput['metadata-location'],
        'metadata-location',
      );
      if (
        typeof expectedMetadataLocation !== 'string' ||
        metadataLocation !== expectedMetadataLocation
      ) {
        throw new HttpError(
          400,
          'assert-metadata-location must match expected-metadata-location',
        );
      }
      // The location guard is enforced against the current catalog pointer
      // by assertExpectedMetadataLocation before applying the commit.
      return;
    }
    case 'assert-ref-snapshot-id':
      return {
        type: 'assert-ref-snapshot-id',
        ref: requiredString(requirementInput.ref, 'ref'),
        'snapshot-id': requirementInput['snapshot-id'] === null
          ? null
          : parseLong(requirementInput['snapshot-id'], 'snapshot-id'),
      };
    case 'assert-last-assigned-field-id':
      return {
        type: requirementInput.type,
        'last-assigned-field-id': parseInteger(
          requirementInput['last-assigned-field-id'],
          'last-assigned-field-id',
        ),
      };
    case 'assert-current-schema-id':
      return {
        type: requirementInput.type,
        'current-schema-id': parseInteger(
          requirementInput['current-schema-id'],
          'current-schema-id',
        ),
      };
    case 'assert-last-assigned-partition-id':
      return {
        type: requirementInput.type,
        'last-assigned-partition-id': parseInteger(
          requirementInput['last-assigned-partition-id'],
          'last-assigned-partition-id',
        ),
      };
    case 'assert-default-spec-id':
      return {
        type: requirementInput.type,
        'default-spec-id': parseInteger(
          requirementInput['default-spec-id'],
          'default-spec-id',
        ),
      };
    case 'assert-default-sort-order-id':
      return {
        type: requirementInput.type,
        'default-sort-order-id': parseInteger(
          requirementInput['default-sort-order-id'],
          'default-sort-order-id',
        ),
      };
    default:
      throw new HttpError(
        400,
        `Unsupported commit requirement: ${requirementInput.type}`,
        'BadRequestException',
      );
  }
}

type TableUpdateInput = Record<string, unknown> & { action: string };

function isTableUpdateInput(candidate: unknown): candidate is TableUpdateInput {
  return isRecord(candidate) && typeof candidate.action === 'string';
}

function parseBasicTableUpdate(
  updateInput: TableUpdateInput,
): TableUpdate | undefined {
  switch (updateInput.action) {
    case 'assign-uuid':
      return {
        action: updateInput.action,
        uuid: requiredString(updateInput.uuid, 'uuid'),
      };
    case 'upgrade-format-version':
      if (updateInput['format-version'] !== 1 &&
        updateInput['format-version'] !== 2 &&
        updateInput['format-version'] !== 3 &&
        updateInput['format-version'] !== 4) {
        throw new HttpError(400, 'format-version must be 1, 2, 3, or 4');
      }
      return {
        action: updateInput.action,
        'format-version': updateInput['format-version'],
      };
    case 'add-schema':
      return {
        action: updateInput.action,
        schema: parseCreateSchema(updateInput.schema),
      };
    case 'set-location':
      return {
        action: updateInput.action,
        location: requiredString(updateInput.location, 'location'),
      };
    case 'set-properties':
      return {
        action: updateInput.action,
        updates: stringMap(updateInput.updates),
      };
    case 'remove-properties':
      if (!isUnknownArray(updateInput.removals) ||
        !updateInput.removals.every((entry) => typeof entry === 'string')) {
        throw new HttpError(400, 'removals must be an array of strings');
      }
      return { action: updateInput.action, removals: updateInput.removals };
    case 'set-current-schema':
      return {
        action: updateInput.action,
        'schema-id': parseInteger(updateInput['schema-id'], 'schema-id'),
      };
    case 'remove-schemas':
      if (!integerArray(updateInput['schema-ids'])) {
        throw new HttpError(400, 'schema-ids must be an array of integers');
      }
      return {
        action: updateInput.action,
        'schema-ids': updateInput['schema-ids'],
      };
  }
}

function parsePartitionTableUpdate(
  updateInput: TableUpdateInput,
): TableUpdate | undefined {
  switch (updateInput.action) {
    case 'add-spec':
      if (!isPartitionSpec(updateInput.spec)) {
        throw new HttpError(400, 'spec must be an Iceberg partition spec');
      }
      return { action: updateInput.action, spec: updateInput.spec };
    case 'set-default-spec':
      return {
        action: updateInput.action,
        'spec-id': parseInteger(updateInput['spec-id'], 'spec-id'),
      };
    case 'remove-partition-specs':
      if (!integerArray(updateInput['spec-ids'])) {
        throw new HttpError(400, 'spec-ids must be an array of integers');
      }
      return {
        action: updateInput.action,
        'spec-ids': updateInput['spec-ids'],
      };
  }
}

function parseSortOrderTableUpdate(
  updateInput: TableUpdateInput,
): TableUpdate | undefined {
  switch (updateInput.action) {
    case 'add-sort-order':
      if (!isSortOrder(updateInput['sort-order'])) {
        throw new HttpError(400, 'sort-order must be an Iceberg sort order');
      }
      return {
        action: updateInput.action,
        'sort-order': updateInput['sort-order'],
      };
    case 'set-default-sort-order':
      return {
        action: updateInput.action,
        'sort-order-id': parseInteger(
          updateInput['sort-order-id'],
          'sort-order-id',
        ),
      };
  }
}

function parseSnapshotTableUpdate(
  updateInput: TableUpdateInput,
): TableUpdate | undefined {
  switch (updateInput.action) {
    case 'set-snapshot-ref': {
      if (updateInput.type !== 'branch' && updateInput.type !== 'tag') {
        throw new HttpError(
          400,
          'snapshot reference type must be branch or tag',
        );
      }
      const reference: Extract<TableUpdate, { action: 'set-snapshot-ref' }> = {
        action: updateInput.action,
        'ref-name': requiredString(updateInput['ref-name'], 'ref-name'),
        type: updateInput.type,
        'snapshot-id': parseLong(updateInput['snapshot-id'], 'snapshot-id'),
      };
      return {
        ...reference,
        ...(updateInput['min-snapshots-to-keep'] !== undefined && {
          'min-snapshots-to-keep': parseInteger(
            updateInput['min-snapshots-to-keep'],
            'min-snapshots-to-keep',
          ),
        }),
        ...(updateInput['max-snapshot-age-ms'] !== undefined && {
          'max-snapshot-age-ms': parseLong(
            updateInput['max-snapshot-age-ms'],
            'max-snapshot-age-ms',
          ),
        }),
        ...(updateInput['max-ref-age-ms'] !== undefined && {
          'max-ref-age-ms': parseLong(
            updateInput['max-ref-age-ms'],
            'max-ref-age-ms',
          ),
        }),
      };
    }
    case 'remove-snapshot-ref':
      return {
        action: updateInput.action,
        'ref-name': requiredString(updateInput['ref-name'], 'ref-name'),
      };
    case 'add-snapshot':
      if (!isSnapshot(updateInput.snapshot)) {
        throw new HttpError(400, 'snapshot must be an Iceberg snapshot');
      }
      return { action: updateInput.action, snapshot: updateInput.snapshot };
    case 'remove-snapshots':
      if (!Array.isArray(updateInput['snapshot-ids']) ||
        !updateInput['snapshot-ids'].every(longLike)) {
        throw new HttpError(400, 'snapshot-ids must be an array of integers');
      }
      return {
        action: updateInput.action,
        'snapshot-ids': updateInput['snapshot-ids'],
      };
  }
}

function parseStatisticsTableUpdate(
  updateInput: TableUpdateInput,
): TableUpdate | undefined {
  switch (updateInput.action) {
    case 'set-statistics':
      return {
        action: updateInput.action,
        statistics: parseTableStatisticsFile(updateInput.statistics),
      };
    case 'remove-statistics':
      return {
        action: updateInput.action,
        'snapshot-id': parseLong(updateInput['snapshot-id'], 'snapshot-id'),
      };
    case 'set-partition-statistics':
      return {
        action: updateInput.action,
        'partition-statistics': parsePartitionStatisticsFile(
          updateInput['partition-statistics'],
        ),
      };
    case 'remove-partition-statistics':
      return {
        action: updateInput.action,
        'snapshot-id': parseLong(updateInput['snapshot-id'], 'snapshot-id'),
      };
  }
}

function parseEncryptionTableUpdate(
  updateInput: TableUpdateInput,
): TableUpdate | undefined {
  switch (updateInput.action) {
    case 'add-encryption-key':
      if (!isEncryptedKey(updateInput['encryption-key'])) {
        throw new HttpError(400, 'encryption-key is invalid');
      }
      return {
        action: updateInput.action,
        'encryption-key': updateInput['encryption-key'],
      };
    case 'remove-encryption-key':
      return {
        action: updateInput.action,
        'key-id': requiredString(updateInput['key-id'], 'key-id'),
      };
  }
}

function parseTableUpdate(updateCandidate: unknown): TableUpdate {
  if (!isTableUpdateInput(updateCandidate)) {
    throw new HttpError(400, 'Each table update must have an action');
  }
  const update = parseBasicTableUpdate(updateCandidate) ??
    parsePartitionTableUpdate(updateCandidate) ??
    parseSortOrderTableUpdate(updateCandidate) ??
    parseSnapshotTableUpdate(updateCandidate) ??
    parseStatisticsTableUpdate(updateCandidate) ??
    parseEncryptionTableUpdate(updateCandidate);
  if (update) {
    return update;
  }
  throw new HttpError(
    400,
    `Unsupported table update: ${updateCandidate.action}`,
    'BadRequestException',
  );
}

export function parseCommitRequirements(
  rawRequirements: unknown,
  expectedMetadataLocation?: unknown,
): CommitRequirement[] {
  if (!isUnknownArray(rawRequirements)) {
    throw new HttpError(400, 'requirements must be an array');
  }
  return rawRequirements.flatMap((requirement: unknown) => {
    const parsed = parseCommitRequirement(
      requirement,
      expectedMetadataLocation,
    );
    return parsed ? [parsed] : [];
  });
}

export function parseTableUpdates(rawUpdates: unknown): TableUpdate[] {
  if (!isUnknownArray(rawUpdates)) {
    throw new HttpError(400, 'updates must be an array');
  }
  return rawUpdates.map(parseTableUpdate);
}
