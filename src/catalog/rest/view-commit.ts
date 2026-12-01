import { IcebergError } from 'iceberg-typescript';
import { parseViewMetadata } from 'iceberg-typescript/catalog-metadata';
import type {
  ViewDefinition,
  ViewMetadata,
  ViewRepresentation,
  ViewVersion,
  SqlViewRepresentation,
} from 'iceberg-typescript/catalog-metadata';
import { stringifyIcebergJson } from 'iceberg-typescript/metadata';
import type { Schema } from 'iceberg-typescript/metadata';
import type {
  ViewRequirement,
  ViewUpdate,
} from 'iceberg-typescript/rest';
import { stringMap } from '../../shared/http-utils.js';
import {
  isRecord,
  isStringArray,
  isUnknownArray,
} from '../../shared/value-utils.js';

interface ViewCommitState {
  lastAddedSchema?: number;
  lastAddedVersion?: number;
}

function invalid(message: string): never {
  throw new IcebergError('INVALID_ARGUMENT', message);
}

function record(value: unknown, label: string): Record<string, unknown> {
  if (!isRecord(value)) {
    return invalid(`${label} must be an object`);
  }
  return value;
}

function text(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    return invalid(`${label} must be a non-empty string`);
  }
  return value;
}

function integer(
  value: unknown,
  label: string,
  allowLastAdded = false,
): number {
  if (
    typeof value !== 'number' || !Number.isSafeInteger(value) ||
    (allowLastAdded && value === -1)
  ) {
    if (allowLastAdded && value === -1) {
      return -1;
    }
    return invalid(`${label} must be an integer`);
  }
  if (value < 0 || value > 2_147_483_647) {
    return invalid(`${label} is out of range`);
  }
  return value;
}

function longValue(value: unknown, label: string): bigint {
  if (typeof value === 'bigint') {
    return value;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return BigInt(value);
  }
  if (typeof value === 'string' && /^-?\d+$/u.test(value)) {
    try {
      return BigInt(value);
    } catch {
      return invalid(`${label} must be an integer`);
    }
  }
  return invalid(`${label} must be an integer`);
}

function stringArray(value: unknown, label: string): string[] {
  if (!isStringArray(value) || value.some((part) => !part.trim())) {
    return invalid(`${label} must be an array of non-empty strings`);
  }
  return [...value];
}

function schema(value: unknown): Schema {
  const parsed = record(value, 'view schema');
  if (parsed.type !== 'struct') {
    return invalid('View schema must be a struct');
  }
  const schemaId = parsed['schema-id'] === undefined
    ? 0
    : integer(parsed['schema-id'], 'view schema ID');
  const metadata = parseViewMetadata(stringifyIcebergJson({
    'view-uuid': '00000000-0000-0000-0000-000000000000',
    'format-version': 1,
    location: 'view',
    schemas: [{ ...parsed, 'schema-id': schemaId }],
    'current-version-id': 0,
    versions: [{
      'version-id': 0,
      'schema-id': schemaId,
      'timestamp-ms': 0,
      summary: {},
      representations: [{ type: 'sql', dialect: 'ansi', sql: 'SELECT 1' }],
      'default-namespace': [],
    }],
    'version-log': [],
  }));
  const validatedSchema = metadata.schemas[0];
  return validatedSchema ?? invalid('View schema is missing');
}

function representations(
  value: unknown,
  writing: true,
): SqlViewRepresentation[];
function representations(
  value: unknown,
  writing?: false,
): ViewRepresentation[];
function representations(
  value: unknown,
  writing = false,
): ViewRepresentation[] | SqlViewRepresentation[] {
  if (!isUnknownArray(value) || value.length === 0) {
    return invalid('A view version requires at least one representation');
  }
  const dialects = new Set<string>();
  return value.map((raw) => {
    const entry = record(raw, 'view representation');
    const type = text(entry.type, 'view representation type');
    if (type.toLowerCase() !== 'sql') {
      if (writing) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Unsupported view representation ${type}`,
        );
      }
      return { ...entry, type };
    }
    const dialect = text(entry.dialect, 'view SQL dialect');
    const dialectKey = dialect.toLowerCase();
    if (dialects.has(dialectKey)) {
      return invalid(`Duplicate view SQL dialect ${dialect}`);
    }
    dialects.add(dialectKey);
    return {
      type: 'sql',
      dialect,
      sql: text(entry.sql, 'view SQL'),
    };
  });
}

function viewVersion(value: unknown): ViewVersion {
  const entry = record(value, 'view version');
  const catalog = entry['default-catalog'];
  if (catalog != null && typeof catalog !== 'string') {
    return invalid('default-catalog must be a string');
  }
  return {
    'version-id': integer(entry['version-id'], 'view version ID'),
    'schema-id': integer(entry['schema-id'], 'view schema ID', true),
    'timestamp-ms': longValue(entry['timestamp-ms'], 'view timestamp'),
    summary: stringMap(entry.summary),
    representations: representations(entry.representations),
    ...(catalog != null && {
      'default-catalog': text(catalog, 'default catalog'),
    }),
    'default-namespace': stringArray(
      entry['default-namespace'],
      'default namespace',
    ),
  };
}

export function viewDefinition(
  input: Record<string, unknown>,
): ViewDefinition {
  const version = record(input['view-version'], 'view version');
  const catalog = version['default-catalog'];
  if (catalog != null && typeof catalog !== 'string') {
    return invalid('default-catalog must be a string');
  }
  const location = input.location;
  if (location != null && typeof location !== 'string') {
    return invalid('view location must be a string');
  }
  return {
    schema: schema(input.schema),
    representations: representations(version.representations, true),
    defaultNamespace: stringArray(
      version['default-namespace'],
      'default namespace',
    ),
    ...(catalog != null && {
      defaultCatalog: text(catalog, 'default catalog'),
    }),
    summary: stringMap(version.summary),
    properties: stringMap(input.properties),
    ...(location != null && {
      location: text(location, 'view location'),
    }),
  };
}

export function viewRequirements(value: unknown): ViewRequirement[] {
  if (!isUnknownArray(value)) {
    return invalid('Expected view requirements');
  }
  return value.map((raw) => {
    const requirement = record(raw, 'view requirement');
    if (requirement.type !== 'assert-view-uuid') {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported view requirement ${String(requirement.type)}`,
      );
    }
    return {
      type: 'assert-view-uuid',
      uuid: text(requirement.uuid, 'view UUID'),
    };
  });
}

export function viewUpdates(value: unknown): ViewUpdate[] {
  if (!isUnknownArray(value)) {
    return invalid('Expected view updates');
  }
  return value.map((raw) => {
    const update = record(raw, 'view update');
    switch (update.action) {
      case 'assign-uuid':
        return { action: 'assign-uuid', uuid: text(update.uuid, 'view UUID') };
      case 'upgrade-format-version':
        if (update['format-version'] !== 1) {
          return invalid('Expected view format version 1');
        }
        return { action: 'upgrade-format-version', 'format-version': 1 };
      case 'add-schema':
        return { action: 'add-schema', schema: schema(update.schema) };
      case 'set-location':
        return {
          action: 'set-location',
          location: text(update.location, 'view location'),
        };
      case 'set-properties':
        return {
          action: 'set-properties',
          updates: stringMap(update.updates),
        };
      case 'remove-properties':
        return {
          action: 'remove-properties',
          removals: stringArray(update.removals, 'view property removals'),
        };
      case 'add-view-version':
        return {
          action: 'add-view-version',
          'view-version': viewVersion(update['view-version']),
        };
      case 'set-current-view-version':
        return {
          action: 'set-current-view-version',
          'view-version-id': integer(
            update['view-version-id'],
            'view version ID',
            true,
          ),
        };
      default:
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Unsupported view update ${String(update.action)}`,
        );
    }
  });
}

function conflict(message: string): never {
  throw new IcebergError('COMMIT_CONFLICT', message);
}

function isSqlViewRepresentation(
  representation: ViewRepresentation,
): representation is SqlViewRepresentation {
  return representation.type === 'sql' &&
    'dialect' in representation &&
    typeof representation.dialect === 'string';
}

function checkRequirements(
  metadata: ViewMetadata,
  requirements: readonly ViewRequirement[],
): void {
  for (const requirement of requirements) {
    if (requirement.type !== 'assert-view-uuid') {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported view requirement ${requirement.type}`,
      );
    }
    if (
      requirement.uuid.toLowerCase() !== metadata['view-uuid'].toLowerCase()
    ) {
      throw new IcebergError(
        'COMMIT_BASE_REPLACED',
        'View UUID changed during the commit',
      );
    }
  }
}

function nextTimestamp(metadata: ViewMetadata): bigint {
  return metadata['version-log'].reduce(
    (latest, entry) =>
      latest < entry['timestamp-ms'] ? entry['timestamp-ms'] : latest,
    BigInt(Date.now()),
  );
}

function activateVersion(
  metadata: ViewMetadata,
  versionId: number,
  addedVersionId: number | undefined,
): boolean {
  if (metadata['current-version-id'] === versionId) {
    return false;
  }
  const previous = metadata.versions.find(
    (version) => version['version-id'] === metadata['current-version-id'],
  );
  const next = metadata.versions.find(
    (version) => version['version-id'] === versionId,
  );
  if (!next) {
    conflict(`View version does not exist: ${versionId}`);
  }
  if (
    previous &&
    metadata.properties?.['replace.drop-dialect.allowed']?.toLowerCase() !==
      'true'
  ) {
    const nextDialects = new Set(
      next.representations
        .filter(isSqlViewRepresentation)
        .map((representation) =>
          representation.dialect.toLowerCase(),
        ),
    );
    const missing = previous.representations
      .filter(isSqlViewRepresentation)
      .map((representation) => representation.dialect)
      .filter((dialect) => !nextDialects.has(dialect.toLowerCase()));
    if (missing.length) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot replace view due to loss of SQL dialects: ' +
          [...new Set(missing)].join(', '),
      );
    }
  }
  metadata['current-version-id'] = versionId;
  metadata['version-log'] = [
    ...metadata['version-log'],
    {
      'timestamp-ms': addedVersionId === versionId
        ? next['timestamp-ms']
        : nextTimestamp(metadata),
      'version-id': versionId,
    },
  ];
  return true;
}

function addSchema(
  metadata: ViewMetadata,
  schemaValue: Schema,
  state: ViewCommitState,
): boolean {
  const schema = structuredClone(schemaValue);
  const nextSchemaId = metadata.schemas.reduce(
    (max, item) => Math.max(max, item['schema-id']),
    -1,
  ) + 1;
  schema['schema-id'] = integer(nextSchemaId, 'view schema ID');
  metadata.schemas.push(schema);
  state.lastAddedSchema = schema['schema-id'];
  return true;
}

function addVersion(
  metadata: ViewMetadata,
  update: Extract<ViewUpdate, { action: 'add-view-version' }>,
  state: ViewCommitState,
): boolean {
  const version = structuredClone(update['view-version']);
  const versionId = integer(version['version-id'], 'view version ID');
  const schemaId = version['schema-id'] === -1
    ? state.lastAddedSchema
    : integer(version['schema-id'], 'view schema ID');
  if (schemaId === undefined) {
    conflict('Cannot set the last added schema: no schema was added');
  }
  version['schema-id'] = schemaId;
  if (metadata.versions.some((item) => item['version-id'] === versionId)) {
    conflict(`View version ID already exists: ${versionId}`);
  }
  if (!metadata.schemas.some((item) => item['schema-id'] === schemaId)) {
    conflict(`View schema ID does not exist: ${schemaId}`);
  }
  metadata.versions.push(version);
  state.lastAddedVersion = versionId;
  return true;
}

function setCurrentVersion(
  metadata: ViewMetadata,
  update: Extract<ViewUpdate, { action: 'set-current-view-version' }>,
  state: ViewCommitState,
): boolean {
  const versionId = update['view-version-id'] === -1
    ? state.lastAddedVersion
    : update['view-version-id'];
  if (versionId === undefined) {
    conflict('Cannot select the last added view version');
  }
  return activateVersion(metadata, versionId, state.lastAddedVersion);
}

function applyUpdate(
  metadata: ViewMetadata,
  update: ViewUpdate,
  state: ViewCommitState,
): boolean {
  switch (update.action) {
    case 'assign-uuid':
      if (update.uuid.toLowerCase() !== metadata['view-uuid'].toLowerCase()) {
        conflict('View UUID cannot be reassigned');
      }
      return false;
    case 'upgrade-format-version':
      if (update['format-version'] !== 1) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Unsupported view format version ${update['format-version']}`,
        );
      }
      return false;
    case 'add-schema':
      return addSchema(metadata, update.schema, state);
    case 'set-location':
      if (metadata.location === update.location) {
        return false;
      }
      metadata.location = update.location;
      return true;
    case 'set-properties': {
      const additions = Object.fromEntries(
        Object.entries(update.updates).filter(([key, value]) =>
          metadata.properties?.[key] !== value,
        ),
      );
      if (!Object.keys(additions).length) {
        return false;
      }
      metadata.properties = { ...metadata.properties, ...additions };
      return true;
    }
    case 'remove-properties': {
      const properties = { ...metadata.properties };
      let changed = false;
      for (const property of update.removals) {
        if (Object.hasOwn(properties, property)) {
          delete properties[property];
          changed = true;
        }
      }
      if (changed) {
        metadata.properties = properties;
      }
      return changed;
    }
    case 'add-view-version':
      return addVersion(metadata, update, state);
    case 'set-current-view-version':
      return setCurrentVersion(metadata, update, state);
  }
}

export function applyViewCommit(
  base: ViewMetadata,
  requirements: readonly ViewRequirement[],
  updates: readonly ViewUpdate[],
): ViewMetadata {
  checkRequirements(base, requirements);
  const metadata = structuredClone(base);
  const state: ViewCommitState = {};
  let changed = false;
  for (const update of updates) {
    changed = applyUpdate(metadata, update, state) || changed;
  }
  return changed
    ? parseViewMetadata(stringifyIcebergJson(metadata))
    : base;
}
