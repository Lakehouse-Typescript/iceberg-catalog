import type { FileIO } from 'iceberg-typescript/storage';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type {
  CatalogFileIO,
  CatalogTableHandle,
  IcebergCatalogBackend,
  SnapshotValidationCache,
  SnapshotValidationCacheEntry,
  SnapshotValidationDependency,
} from '../catalog/types.js';
import {
  assertPathsWithin,
  validateTableStorageLocations,
} from './path-guard.js';
import {
  assertSafeIdentifier,
  loadNamespaceLocation,
} from '../catalog/locations.js';
import type { LocationChecker } from '../catalog/locations.js';
import { LruMap } from '../shared/lru-map.js';
import {
  hasValidMetadataCache,
  loadValidSnapshotBatches,
} from './cache-lookups.js';
import type {
  InFlightMetadataValidation,
  ValidationContext,
} from './validation-context.js';
import {
  canonicalStoragePath,
  createMetadataCacheKey,
  createSnapshotBatches,
  currentFileVersions,
  parentStoragePath,
  referencedMetadataPaths,
  snapshotValidationBatchSize,
  snapshotManifestRoots,
} from './validation-support.js';
import type {
  MetadataValidationRecord,
  SnapshotValidationBatch,
  SnapshotValidationRecord,
} from './validation-support.js';
import { validateSnapshotBatch } from './validation-batch.js';
import { HttpError } from '../shared/http-utils.js';
import { localFileVersion } from './local-file-version.js';
import { stableBatchDependencies } from './validation-stability.js';
import { coalesceMetadataValidation } from './validation-flight.js';

const defaultMaximumValidatedSnapshots = 100_000;
const maximumSnapshotValidationEntries = 10_000_000;
const defaultMaximumPersistedSnapshots = 1_000_000;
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
  return 64 + key.length * 2 + record.snapshotCount * 8 +
    estimatedDependencyBytes(record.dependencies);
}

function estimatedMetadataRecordBytes(
  record: MetadataValidationRecord,
  key: string,
): number {
  return 64 + key.length * 2 + record.root.length * 2 +
    estimatedDependencyBytes(record.dependencies);
}

export interface TableMetadataValidator {
  (
    identifier: TableIdentifier,
    table: CatalogTableHandle,
    options?: { signal?: AbortSignal | undefined },
  ): Promise<void>;
}

interface PendingValidationContext {
  readonly context: ValidationContext;
  readonly metadata: TableMetadata;
  readonly batches: readonly SnapshotValidationBatch[];
  readonly pendingBatches: readonly SnapshotValidationBatch[];
  readonly root: string;
  readonly directDirectories: ReadonlySet<string>;
  readonly withinRoot: LocationChecker;
  readonly signal: AbortSignal | undefined;
}

export function createTableMetadataValidator(
  warehouse: string,
  fileIO: FileIO,
  maximumValidatedSnapshots = defaultMaximumValidatedSnapshots,
  persistentCache?: SnapshotValidationCache,
  catalog?: Pick<IcebergCatalogBackend, 'loadNamespace'>,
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
    inFlight: new Map<string, InFlightMetadataValidation>(),
  };
  return (identifier, table, options = {}) =>
    validateTableMetadata(context, identifier, table, options.signal);
}

async function validateTableMetadata(
  context: ValidationContext,
  identifier: TableIdentifier,
  table: CatalogTableHandle,
  signal: AbortSignal | undefined,
): Promise<void> {
  assertSafeIdentifier(identifier);
  signal?.throwIfAborted();
  if ((table.metadata.snapshots?.length ?? 0) > context.maximumSnapshots) {
    throw new HttpError(
      413,
      'Table snapshot count exceeds the validation limit',
      'PayloadTooLargeException',
    );
  }
  const flightKey = JSON.stringify([
    identifier.namespace,
    identifier.name,
    createMetadataCacheKey(
      table.metadataLocation,
      table.metadata.location,
      stringifyIcebergJson(table.metadata),
    ),
  ]);
  await coalesceMetadataValidation(
    context.inFlight,
    flightKey,
    (validationSignal) => validateTableMetadataUnshared(
      context,
      identifier,
      table,
      validationSignal,
    ),
    signal,
  );
}

async function validateTableMetadataUnshared(
  context: ValidationContext,
  identifier: TableIdentifier,
  table: CatalogTableHandle,
  signal: AbortSignal | undefined,
): Promise<void> {
  assertSafeIdentifier(identifier);
  signal?.throwIfAborted();
  const tableMetadata = table.metadata;
  if ((tableMetadata.snapshots?.length ?? 0) > context.maximumSnapshots) {
    throw new HttpError(
      413,
      'Table snapshot count exceeds the validation limit',
      'PayloadTooLargeException',
    );
  }
  const root = tableMetadata.location;
  const namespaceLocation = context.catalog
    ? await loadNamespaceLocation(
      context.catalog,
      context.warehouse,
      identifier.namespace,
      signal,
    )
    : undefined;
  const withinRoot = await validateTableStorageLocations(
    context.warehouse,
    table,
    namespaceLocation,
  );
  await assertPathsWithin(
    root,
    referencedMetadataPaths(tableMetadata),
    withinRoot,
    signal,
  );
  const serializedMetadata = stringifyIcebergJson(tableMetadata);
  const metadataCacheKey = createMetadataCacheKey(
    table.metadataLocation,
    root,
    serializedMetadata,
  );
  const metadataDirectory = parentStoragePath(table.metadataLocation);
  const directDirectories = new Set(
    metadataDirectory ? [metadataDirectory] : [],
  );
  if (await hasValidMetadataCache(
    context,
    metadataCacheKey,
    root,
    withinRoot,
    signal,
    directDirectories,
  )) {
    return;
  }
  const metadata = parseMetadata(serializedMetadata);
  const batches = createSnapshotBatches(metadata, root);
  const validBatches = await loadValidSnapshotBatches(
    context,
    batches,
    root,
    withinRoot,
    signal,
    directDirectories,
  );
  const pendingBatches = batches.filter(
    (batch) => !validBatches.has(batch.key),
  );
  if (pendingBatches.length) {
    await validatePendingBatches({
      context,
      metadata,
      batches,
      pendingBatches,
      root,
      directDirectories,
      withinRoot,
      signal,
    });
  }
  await cacheValidatedMetadata(
    context,
    metadataCacheKey,
    batches,
    root,
    directDirectories,
    withinRoot,
    signal,
  );
}

async function validatePendingBatches(
  details: PendingValidationContext,
): Promise<void> {
  const {
    context,
    pendingBatches,
    metadata,
    root,
    withinRoot,
    signal,
  } = details;
  const snapshotMetadata = {
    ...metadata,
    statistics: [],
    'partition-statistics': [],
    'metadata-log': [],
  };
  const observedVersions = new Map<string, SnapshotValidationDependency>();
  const readManifests = new Set<string>();
  const workBudget = {
    maximum: maximumSnapshotValidationEntries,
    count: 0,
  };
  const versionedBefore = await readVersionedManifestRoots(details);
  for (const batch of pendingBatches) {
    const dependencies = await validateSnapshotBatch(
      context.fileIO,
      snapshotMetadata,
      batch,
      root,
      withinRoot,
      signal,
      observedVersions,
      workBudget,
      readManifests,
    );
    if (dependencies) {
      await cacheStableSnapshotBatch(
        details,
        batch,
        dependencies,
        observedVersions,
        versionedBefore,
      );
    }
  }
}

async function readVersionedManifestRoots(
  details: PendingValidationContext,
): Promise<ReadonlyMap<string, SnapshotValidationDependency> | undefined> {
  return currentFileVersions(
    details.context.fileIO,
    details.root,
    versionedManifestPaths(details),
    details.signal,
    details.withinRoot,
    details.directDirectories,
  );
}

function* versionedManifestPaths(
  details: PendingValidationContext,
): Generator<string, void, unknown> {
  for (const batch of details.pendingBatches) {
    yield* snapshotManifestRoots(batch, details.root);
  }
}

async function cacheStableSnapshotBatch(
  details: PendingValidationContext,
  batch: SnapshotValidationBatch,
  paths: ReadonlySet<string>,
  observedVersions: ReadonlyMap<string, SnapshotValidationDependency>,
  versionedBefore:
    ReadonlyMap<string, SnapshotValidationDependency> | undefined,
): Promise<void> {
  const {
    context,
    root,
    signal,
    withinRoot,
    directDirectories,
  } = details;
  const versions = await currentFileVersions(
    context.fileIO,
    root,
    paths,
    signal,
    withinRoot,
    directDirectories,
  );
  const stable = stableBatchDependencies(
    paths,
    versions,
    versionedBefore,
    observedVersions,
  );
  if (!stable) {
    return;
  }
  context.validated.set(batch.key, {
    snapshotCount: batch.snapshots.length,
    dependencies: stable,
  });
  await savePersistentBatchEntries(
    context,
    [{ key: batch.key, dependencies: stable }],
    signal,
  );
}

async function savePersistentBatchEntries(
  context: ValidationContext,
  entries: readonly SnapshotValidationCacheEntry[],
  signal: AbortSignal | undefined,
): Promise<void> {
  if (!context.persistentCache || !entries.length) {
    return;
  }
  try {
    const maximumEntries = Math.ceil(
      Math.max(context.maximumSnapshots, defaultMaximumPersistedSnapshots) /
        context.batchSize,
    );
    await context.persistentCache.save(entries, maximumEntries);
  } catch (error) {
    if (signal?.aborted) {
      throw signal.reason ?? error;
    }
  }
}

async function cacheValidatedMetadata(
  context: ValidationContext,
  metadataCacheKey: string,
  batches: readonly SnapshotValidationBatch[],
  root: string,
  directDirectories: ReadonlySet<string>,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
): Promise<void> {
  const allDependencies = collectAllBatchDependencies(context, batches);
  if (!allDependencies) {
    return;
  }
  const currentVersions = await currentFileVersions(
    context.fileIO,
    root,
    allDependencies.keys(),
    signal,
    withinRoot,
    directDirectories,
  );
  if (!currentVersions) {
    return;
  }
  const completeDependencies: SnapshotValidationDependency[] = [];
  for (const dependency of allDependencies.values()) {
    const currentDependency = dependency.version
      ? dependency
      : currentVersions.get(canonicalStoragePath(dependency.path));
    if (!currentDependency) {
      return;
    }
    completeDependencies.push(currentDependency);
  }
  if (!metadataVersionsMatch(allDependencies, currentVersions)) {
    return;
  }
  context.validatedMetadata.set(metadataCacheKey, {
    root: canonicalStoragePath(root),
    dependencies: completeDependencies,
  });
}

function collectAllBatchDependencies(
  context: ValidationContext,
  batches: readonly SnapshotValidationBatch[],
): Map<string, SnapshotValidationDependency> | undefined {
  const dependencies = new Map<string, SnapshotValidationDependency>();
  for (const batch of batches) {
    const record = context.validated.get(batch.key);
    if (!record?.dependencies?.length) {
      return;
    }
    for (const dependency of record.dependencies) {
      dependencies.set(canonicalStoragePath(dependency.path), dependency);
    }
  }
  return dependencies;
}

function metadataVersionsMatch(
  allDependencies: ReadonlyMap<string, SnapshotValidationDependency>,
  currentByPath: ReadonlyMap<string, SnapshotValidationDependency>,
): boolean {
  for (const dependency of allDependencies.values()) {
    if (!dependency.version) {
      continue;
    }
    const now = currentByPath.get(canonicalStoragePath(dependency.path));
    if (now?.version !== dependency.version ||
      now.lastModifiedMs !== dependency.lastModifiedMs) {
      return false;
    }
  }
  return true;
}
