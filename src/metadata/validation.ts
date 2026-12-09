import type { FSWatcher } from 'node:fs';
import { createHash } from 'node:crypto';
import type { FileIO } from 'iceberg-typescript/storage';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type {
  CatalogFileIO,
  CatalogTableHandle,
  IcebergCatalogBackend,
  SnapshotValidationCache,
  SnapshotValidationDependency,
} from '../catalog/types.js';
import {
  defaultMaximumValidatedSnapshots,
} from '../catalog/server/runtime-config.js';
import {
  assertPathsWithin,
  validateTableStorageLocations,
} from './path-guard.js';
import {
  assertSafeIdentifier,
  loadNamespaceLocation,
  resolveTableLocation,
} from '../catalog/locations.js';
import type { LocationChecker } from '../catalog/locations.js';
import { LruMap } from '../shared/lru-map.js';
import {
  hasValidMetadataCache,
  loadValidSnapshotBatches,
  metadataCacheFreshness,
} from './cache-lookups.js';
import type {
  InFlightMetadataValidation,
  ValidationContext,
} from './validation-context.js';
import {
  canonicalStoragePath,
  createMetadataCacheKey,
  createSnapshotBatches,
  parentStoragePath,
  referencedMetadataPaths,
  snapshotValidationBatchSize,
} from './validation-support.js';
import type {
  MetadataValidationRecord,
  SnapshotValidationBatch,
  SnapshotValidationRecord,
} from './validation-support.js';
import { isMissingFileError } from './latest-validation.js';
import {
  namespaceBoundaryForTable,
  validatedIndexedTableLocation,
} from './validation-location-fallback.js';
import { localFileVersion } from './local-file-version.js';
import { assertMetadataSnapshotLimit } from './snapshot-limits.js';
import { coalesceMetadataValidation } from './validation-flight.js';
import { validatePendingBatches } from './validation-pending.js';
import {
  disposeValidationWatchers,
  settleValidationWatchEvents,
  watchValidationDependencies,
} from './validation-watch.js';

const maximumCachedMetadataEntries = 10_000;
const maximumSnapshotValidationCacheBytes = 32 * 1024 * 1024;
const maximumMetadataValidationCacheBytes = 16 * 1024 * 1024;

function estimatedDependencyBytes(
  dependencies: readonly SnapshotValidationDependency[] | undefined,
): number {
  let bytes = 64 + (dependencies?.length ?? 0) * 64;
  for (const dependency of dependencies ?? []) {
    bytes += (dependency.path.length + dependency.version.length) * 2;
  }
  return bytes;
}

function estimatedSnapshotRecordBytes(
  record: SnapshotValidationRecord,
  key: string,
): number {
  return 64 + key.length * 2 + (record.root?.length ?? 0) * 2 +
    record.snapshotCount * 8 +
    64 + (record.dependencies?.length ?? 0) * 8;
}

function estimatedMetadataRecordBytes(
  record: MetadataValidationRecord,
  key: string,
): number {
  return 64 + key.length * 2 + record.root.length * 2 +
    estimatedDependencyBytes(record.dependencies) +
    record.guardedPaths.reduce((bytes, path) => bytes + path.length * 2, 0) +
    record.snapshotKeys.reduce((bytes, snapshotKey) =>
      bytes + snapshotKey.length * 2, 0);
}

export type MissingSnapshotPolicy = boolean | ReadonlySet<bigint>;

export interface TableMetadataValidator {
  (
    identifier: TableIdentifier,
    table: CatalogTableHandle,
    options?: {
      signal?: AbortSignal | undefined;
      allowMissingSnapshotFiles?: MissingSnapshotPolicy;
    },
  ): Promise<void>;
  dispose?(): void;
}

export function createTableMetadataValidator(
  warehouse: string,
  fileIO: FileIO,
  maximumValidatedSnapshots = defaultMaximumValidatedSnapshots,
  persistentCache?: SnapshotValidationCache,
  catalog?: Pick<
    IcebergCatalogBackend,
    'loadNamespace' | 'listTableLocations' | 'listTables' | 'loadTable' |
      'hasApprovedTableStorage'
  >,
): TableMetadataValidator {
  const maximumSnapshots = Number.isSafeInteger(maximumValidatedSnapshots) &&
      maximumValidatedSnapshots > 0
    ? maximumValidatedSnapshots
    : defaultMaximumValidatedSnapshots;
  const validationFileIO: CatalogFileIO = fileIO === localFileIO
    ? { ...fileIO, getFileVersion: localFileVersion }
    : fileIO;
  const context: ValidationContext = {
    warehouse,
    fileIO: validationFileIO,
    catalog,
    maximumSnapshots,
    batchSize: Math.min(snapshotValidationBatchSize, maximumSnapshots),
    persistentCache,
    validated: new LruMap<string, SnapshotValidationRecord>(
      maximumSnapshots,
      maximumSnapshots,
      (record) => record.snapshotCount,
      maximumSnapshotValidationCacheBytes,
      estimatedSnapshotRecordBytes,
    ),
    validatedMetadata: new LruMap<string, MetadataValidationRecord>(
      maximumCachedMetadataEntries,
      maximumSnapshots,
      (record) => Math.max(1, record.dependencies.length),
      maximumMetadataValidationCacheBytes,
      estimatedMetadataRecordBytes,
    ),
    latestMetadataCacheKeys: new Map<string, string>(),
    inFlight: new Map<string, InFlightMetadataValidation>(),
    validationDependencyPool: new Map<string, SnapshotValidationDependency>(),
    watchLocalFiles: fileIO === localFileIO,
    fileWatchers: new Map<string, FSWatcher>(),
    failedWatchDirectories: new Set<string>(),
    watchedDependencies: new Map<string, Set<string>>(),
    dirtyDependencies: new Set<string>(),
    unwatchedDependencies: new Set<string>(),
  };
  const validate: TableMetadataValidator = (identifier, table, options = {}) =>
    validateTableMetadata(
      context, identifier, table, options.signal,
      options.allowMissingSnapshotFiles ?? false,
    );
  validate.dispose = () => disposeValidationWatchers(context);
  return validate;
}

async function validateTableMetadata(
  context: ValidationContext,
  identifier: TableIdentifier,
  table: CatalogTableHandle,
  signal: AbortSignal | undefined,
  allowMissing: MissingSnapshotPolicy,
): Promise<void> {
  const inputMetadata = assertMetadataValidationInput(
    context,
    identifier,
    table,
    signal,
  );
  const serializedMetadata = stringifyIcebergJson(inputMetadata);
  assertMetadataSnapshotLimit(context.maximumSnapshots, inputMetadata);
  const metadataFingerprint = createHash('sha256')
    .update(serializedMetadata)
    .digest('base64url');
  const stableTable: CatalogTableHandle = {
    metadata: parseMetadata(serializedMetadata),
    metadataLocation: table.metadataLocation,
  };
  const tableMetadata = stableTable.metadata;
  assertMetadataSnapshotLimit(context.maximumSnapshots, tableMetadata);
  const metadataCacheKey = createMetadataCacheKey(
    stableTable.metadataLocation,
    tableMetadata.location,
  ) + `\0${metadataFingerprint}`;
  const flightKey = JSON.stringify([
    identifier.namespace,
    identifier.name,
    typeof allowMissing === 'boolean'
      ? allowMissing
      : [...allowMissing].map(String).sort(),
    metadataCacheKey,
  ]);
  await coalesceMetadataValidation(
    context.inFlight,
    flightKey,
    (validationSignal) => validateTableMetadataUnshared(
      context,
      identifier,
      stableTable,
      tableMetadata,
      metadataCacheKey,
      serializedMetadata,
      validationSignal,
      allowMissing,
    ),
    signal,
  );
}

async function validateTableMetadataUnshared(
  context: ValidationContext,
  identifier: TableIdentifier,
  table: CatalogTableHandle,
  tableMetadata: CatalogTableHandle['metadata'],
  metadataCacheKey: string,
  serializedMetadata: string,
  signal: AbortSignal | undefined,
  allowMissing: MissingSnapshotPolicy,
): Promise<void> {
  signal?.throwIfAborted();
  const root = tableMetadata.location;
  const [namespaceLocationResult, indexedTableLocationResult] =
    await Promise.allSettled([
      context.catalog
        ? loadNamespaceLocation(
          context.catalog,
          context.warehouse,
          identifier.namespace,
          signal,
        )
        : Promise.resolve(undefined),
      validatedIndexedTableLocation(
        context.catalog,
        identifier,
        root,
        signal,
      ),
    ]);
  if (namespaceLocationResult.status === 'rejected') {
    throw namespaceLocationResult.reason;
  }
  const namespaceLocation = await namespaceBoundaryForTable(
    context.catalog, identifier, tableMetadata, namespaceLocationResult.value,
  );
  const baseWithinRoot = await validateTableStorageLocations(
    context.warehouse,
    table,
    namespaceLocation,
  );
  if (indexedTableLocationResult.status === 'rejected') {
    throw indexedTableLocationResult.reason;
  }
  const indexedTableLocation = indexedTableLocationResult.value;
  const withinRoot = indexedTableLocation === undefined
    ? baseWithinRoot
    : await validateTableStorageLocations(
      context.warehouse,
      table,
      namespaceLocation,
      indexedTableLocation,
    );
  const referencedPaths = referencedMetadataPaths(tableMetadata);
  const guardedPaths = [
    ...[...referencedPaths].map((path) =>
      canonicalStoragePath(resolveTableLocation(root, path))
    ),
    canonicalStoragePath(table.metadataLocation),
  ];
  const metadataDirectory = parentStoragePath(table.metadataLocation);
  const directDirectories = new Set(
    metadataDirectory ? [metadataDirectory] : [],
  );
  await settleValidationWatchEvents(context, context.warehouse);
  if (await hasValidMetadataCache(
    context,
    metadataCacheKey,
    root,
  )) {
    return;
  }
  await assertPathsWithin(root, referencedPaths, withinRoot, signal);
  for (const path of guardedPaths) {
    context.dirtyDependencies.delete(path);
  }
  signal?.throwIfAborted();
  await validateSnapshotMetadata(
    context,
    serializedMetadata,
    metadataCacheKey,
    root,
    directDirectories,
    withinRoot,
    signal,
    guardedPaths,
    allowMissing,
  );
}

function assertMetadataValidationInput(
  context: ValidationContext,
  identifier: TableIdentifier,
  table: CatalogTableHandle,
  signal: AbortSignal | undefined,
): CatalogTableHandle['metadata'] {
  assertSafeIdentifier(identifier);
  signal?.throwIfAborted();
  const metadata = table.metadata;
  assertMetadataSnapshotLimit(context.maximumSnapshots, metadata);
  return metadata;
}

async function validateSnapshotMetadata(
  context: ValidationContext,
  serializedMetadata: string,
  metadataCacheKey: string,
  root: string,
  directDirectories: ReadonlySet<string>,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
  guardedPaths: readonly string[],
  allowMissing: MissingSnapshotPolicy,
): Promise<void> {
  const metadata = parseMetadata(serializedMetadata);
  const batches = createSnapshotBatches(metadata, root);
  const previousMetadata = findReusableMetadataRecord(
    context,
    canonicalStoragePath(root),
    batches,
  );
  const previousSnapshotKeys = new Set(
    previousMetadata?.snapshotKeys ?? [],
  );
  const batchesToValidate = previousMetadata
    ? batches.filter((batch) => !previousSnapshotKeys.has(batch.key))
    : batches;
  const cachedBatches = await loadValidSnapshotBatches(
    context,
    batchesToValidate,
    root,
    withinRoot,
    signal,
    directDirectories,
  );
  const knownVersions = new Map(
    previousMetadata?.dependencies.map((dependency) => [
      dependency.path,
      dependency,
    ]) ?? [],
  );
  for (const [path, version] of cachedBatches.versions) {
    knownVersions.set(path, version);
  }
  const pendingBatches = batchesToValidate.filter(
    (batch) => !cachedBatches.keys.has(batch.key),
  );
  let pendingValidated = new Set<string>();
  if (pendingBatches.length) {
    pendingValidated = await validatePendingBatches({
      context,
      metadata,
      pendingBatches,
      root,
      directDirectories,
      withinRoot,
      signal,
      knownVersions,
      allowMissing,
    });
  }
  const validatedKeys = new Set([
    ...previousSnapshotKeys,
    ...cachedBatches.keys,
    ...pendingValidated,
  ]);
  if (batches.every((batch) => validatedKeys.has(batch.key))) {
    await cacheValidatedMetadata(
      context,
      metadataCacheKey,
      root,
      batches.map((batch) => batch.key),
      previousMetadata?.validatedAt,
      knownVersions,
      guardedPaths,
    );
  }
}

function findReusableMetadataRecord(
  context: ValidationContext,
  root: string,
  batches: readonly SnapshotValidationBatch[],
): MetadataValidationRecord | undefined {
  const key = context.latestMetadataCacheKeys.get(root);
  if (!key) {
    return;
  }
  const record = context.validatedMetadata.get(key);
  if (!record) {
    context.latestMetadataCacheKeys.delete(root);
    return;
  }
  context.latestMetadataCacheKeys.delete(root);
  context.latestMetadataCacheKeys.set(root, key);
  const currentKeys = new Set(batches.map((batch) => batch.key));
  const now = performance.now();
  if (
    record.root !== root ||
    now - record.validatedAt >= metadataCacheFreshness(context, record) ||
    record.dependencies.some((dependency) =>
      context.dirtyDependencies.has(dependency.path)
    ) ||
    record.guardedPaths.some((path) => context.dirtyDependencies.has(path)) ||
    !record.snapshotKeys.every((snapshotKey) => currentKeys.has(snapshotKey))
  ) {
    return;
  }
  return record;
}

async function cacheValidatedMetadata(
  context: ValidationContext,
  metadataCacheKey: string,
  root: string,
  snapshotKeys: readonly string[],
  previousValidatedAt: number | undefined,
  knownVersions: ReadonlyMap<string, SnapshotValidationDependency>,
  guardedPaths: readonly string[],
): Promise<void> {
  const completeDependencies = [...knownVersions.values()];
  const now = performance.now();
  context.validatedMetadata.set(metadataCacheKey, {
    root: canonicalStoragePath(root),
    dependencies: completeDependencies,
    guardedPaths,
    snapshotKeys,
    validatedAt: previousValidatedAt === undefined
      ? now
      : Math.min(previousValidatedAt, now),
  });
  const canonicalRoot = canonicalStoragePath(root);
  if (context.validatedMetadata.has(metadataCacheKey)) {
    context.latestMetadataCacheKeys.delete(canonicalRoot);
    context.latestMetadataCacheKeys.set(canonicalRoot, metadataCacheKey);
    while (
      context.latestMetadataCacheKeys.size > maximumCachedMetadataEntries
    ) {
      const oldestRoot = context.latestMetadataCacheKeys.keys().next().value;
      if (oldestRoot === undefined) {
        break;
      }
      context.latestMetadataCacheKeys.delete(oldestRoot);
    }
  }
  await watchValidationDependencies(
    context,
    completeDependencies,
    guardedPaths,
  );
}

/** Validate new snapshots and a changed head strictly during publication. */
export async function validateTableUpdate(
  validate: TableMetadataValidator,
  identifier: TableIdentifier,
  table: CatalogTableHandle,
  previous: CatalogTableHandle['metadata'],
  signal: AbortSignal | undefined,
): Promise<void> {
  try {
    await validate(identifier, table, { signal });
  } catch (error) {
    if (!isMissingFileError(error)) {
      throw error;
    }
    const metadata = table.metadata;
    const current = metadata['current-snapshot-id'];
    const changedHead = current !== previous['current-snapshot-id'];
    const prior = new Map((previous.snapshots ?? []).map((snapshot) =>
      [snapshot['snapshot-id'], stringifyIcebergJson(snapshot)]
    ));
    const retained = new Set((metadata.snapshots ?? [])
      .filter((snapshot) =>
        !(changedHead && snapshot['snapshot-id'] === current) &&
        prior.get(snapshot['snapshot-id']) === stringifyIcebergJson(snapshot))
      .map((snapshot) => snapshot['snapshot-id']));
    if (!retained.size) {
      throw error;
    }
    await validate(identifier, table, {
      signal,
      allowMissingSnapshotFiles: retained,
    });
  }
}
