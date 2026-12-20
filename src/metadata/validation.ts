import type { FSWatcher } from 'node:fs';
import { createHash } from 'node:crypto';
import type { FileIO } from 'iceberg-typescript/storage';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type { TableMetadata } from 'iceberg-typescript/metadata';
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
  recordMetadataValidationCacheLookup,
  withMetadataValidationMetrics,
} from './validation-metrics.js';
import {
  estimatedMetadataRecordBytes,
  estimatedSnapshotRecordBytes,
} from './validation-cache-sizing.js';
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
} from './validation-watch.js';
import {
  cacheValidatedMetadata,
  maximumCachedMetadataEntries,
} from './validation-cache-write.js';

const maximumSnapshotValidationCacheBytes = 32 * 1024 * 1024;
const maximumMetadataValidationCacheBytes = 16 * 1024 * 1024;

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
  return withMetadataValidationMetrics(() =>
    validateTableMetadataRequest(
      context,
      identifier,
      table,
      signal,
      allowMissing,
    ),
  );
}

async function validateTableMetadataRequest(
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
  const metadataLocation = table.metadataLocation;
  const root = typeof inputMetadata.location === 'string'
    ? inputMetadata.location
    : parseMetadata(serializedMetadata).location;
  const metadataCacheKey = createMetadataCacheKey(
    metadataLocation,
    root,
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
      metadataLocation,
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
  metadataLocation: string,
  metadataCacheKey: string,
  serializedMetadata: string,
  signal: AbortSignal | undefined,
  allowMissing: MissingSnapshotPolicy,
): Promise<void> {
  signal?.throwIfAborted();
  // The cache key includes the full metadata fingerprint.
  const cachedPlacement = context.validatedMetadata.get(metadataCacheKey)
    ?.placement;
  let parsedMetadata: TableMetadata | undefined;
  const metadata = cachedPlacement ?? (parsedMetadata = parseMetadata(
    serializedMetadata,
  ));
  if (parsedMetadata) {
    assertMetadataSnapshotLimit(context.maximumSnapshots, parsedMetadata);
  }
  const table = { metadata, metadataLocation };
  const root = metadata.location;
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
    context.catalog, identifier, metadata, namespaceLocationResult.value,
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
  const metadataDirectory = parentStoragePath(table.metadataLocation);
  const directDirectories = new Set(
    metadataDirectory ? [metadataDirectory] : [],
  );
  await settleValidationWatchEvents(context, context.warehouse);
  const metadataCacheHit = await hasValidMetadataCache(
    context,
    metadataCacheKey,
    root,
  );
  recordMetadataValidationCacheLookup(metadataCacheHit);
  if (metadataCacheHit) {
    return;
  }
  const tableMetadata = parsedMetadata ?? parseMetadata(serializedMetadata);
  assertMetadataSnapshotLimit(context.maximumSnapshots, tableMetadata);
  const referencedPaths = referencedMetadataPaths(tableMetadata);
  const guardedPaths = [
    ...[...referencedPaths].map((path) =>
      canonicalStoragePath(resolveTableLocation(root, path))
    ),
    canonicalStoragePath(table.metadataLocation),
  ];
  await assertPathsWithin(root, referencedPaths, withinRoot, signal);
  for (const path of guardedPaths) {
    context.dirtyDependencies.delete(path);
  }
  signal?.throwIfAborted();
  await validateSnapshotMetadata(
    context,
    tableMetadata,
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
  metadata: TableMetadata,
  metadataCacheKey: string,
  root: string,
  directDirectories: ReadonlySet<string>,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
  guardedPaths: readonly string[],
  allowMissing: MissingSnapshotPolicy,
): Promise<void> {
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
      metadata,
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
