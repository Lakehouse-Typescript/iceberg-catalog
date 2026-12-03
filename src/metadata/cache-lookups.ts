import type { LocationChecker } from '../catalog/locations.js';
import type { SnapshotValidationDependency } from '../catalog/types.js';
import {
  canonicalStoragePath,
  localValidationCacheFreshnessMs,
  remoteValidationCacheFreshnessMs,
  unwatchedValidationCacheFreshnessMs,
} from './validation-support.js';
import {
  internSnapshotDependencies,
  matchingValidationRecords,
} from './validation-records.js';
import type {
  MetadataValidationRecord,
  SnapshotValidationBatch,
  SnapshotValidationRecord,
} from './validation-support.js';
import type { ValidationContext } from './validation-context.js';

export interface ValidSnapshotBatches {
  readonly keys: Set<string>;
  readonly versions: ReadonlyMap<string, SnapshotValidationDependency>;
}

export function hasValidMetadataCache(
  context: ValidationContext,
  key: string,
  root: string,
): boolean {
  const record = context.validatedMetadata.get(key);
  if (!record || record.root !== canonicalStoragePath(root)) {
    return false;
  }
  const dependenciesDirty = record.dependencies.some((dependency) =>
    context.dirtyDependencies.has(dependency.path)
  );
  const guardedPathDirty = record.guardedPaths.some((path) =>
    context.dirtyDependencies.has(path)
  );
  const expired = performance.now() - record.validatedAt >=
    metadataCacheFreshness(context, record);
  if (!dependenciesDirty && !guardedPathDirty && !expired) {
    return true;
  }
  invalidateMetadataCacheRoot(context, record.root);
  return false;
}

function invalidateMetadataCacheRoot(
  context: ValidationContext,
  root: string,
): void {
  for (const [key, record] of context.validatedMetadata) {
    if (record.root === root) {
      context.validatedMetadata.delete(key);
    }
  }
  context.latestMetadataCacheKeys.delete(root);
}

export async function loadValidSnapshotBatches(
  context: ValidationContext,
  batches: readonly SnapshotValidationBatch[],
  root: string,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
  directDirectories: ReadonlySet<string>,
): Promise<ValidSnapshotBatches> {
  const memoryRecords = readMemoryRecords(context, batches);
  const now = performance.now();
  const valid = new Set<string>();
  const versions = new Map<string, SnapshotValidationDependency>();
  const recordsToCheck = new Map<string, SnapshotValidationRecord>();
  const dirtyRecords = new Set<string>();
  for (const [key, record] of memoryRecords) {
    if (isFresh(context, record, now)) {
      valid.add(key);
      addRecordVersions(versions, record);
    } else {
      recordsToCheck.set(key, record);
      if (recordHasDirtyDependency(context, record)) {
        dirtyRecords.add(key);
      }
    }
  }
  const uncachedBatches = batches.filter(
    (batch) => !memoryRecords.has(batch.key),
  );
  const storedRecords = await loadPersistentRecords(
    context,
    uncachedBatches,
    root,
    signal,
  );
  for (const [key, record] of storedRecords) {
    recordsToCheck.set(key, record);
    if (recordHasDirtyDependency(context, record)) {
      dirtyRecords.add(key);
    }
  }
  const recordsToVersionCheck = new Map(
    [...recordsToCheck].filter(([key]) => !dirtyRecords.has(key)),
  );
  const matches = await matchingValidationRecords(
    context.fileIO,
    root,
    recordsToVersionCheck,
    signal,
    withinRoot,
    directDirectories,
  );
  const validatedAt = performance.now();
  for (const key of matches.keys) {
    const record = recordsToCheck.get(key);
    if (!record) {
      continue;
    }
    context.validated.set(key, {
      ...record,
      dependencies: internSnapshotDependencies(
        context,
        record.dependencies ?? [],
      ),
      validatedAt,
    });
    valid.add(key);
    addRecordVersions(versions, record);
    for (const dependency of record.dependencies ?? []) {
      context.dirtyDependencies.delete(dependency.path);
    }
  }
  return { keys: valid, versions };
}

function recordHasDirtyDependency(
  context: ValidationContext,
  record: SnapshotValidationRecord,
): boolean {
  return (record.dependencies ?? []).some((dependency) =>
    context.dirtyDependencies.has(dependency.path)
  );
}

function isFresh(
  context: ValidationContext,
  record: SnapshotValidationRecord,
  now: number,
): boolean {
  return record.validatedAt !== undefined &&
    now - record.validatedAt < snapshotCacheFreshness(context, record) &&
    !(record.dependencies ?? []).some((dependency) =>
      context.dirtyDependencies.has(dependency.path)
    );
}

function cacheFreshness(context: ValidationContext): number {
  return context.watchLocalFiles
    ? localValidationCacheFreshnessMs
    : remoteValidationCacheFreshnessMs;
}

export function metadataCacheFreshness(
  context: ValidationContext,
  record: MetadataValidationRecord,
): number {
  const hasUnwatchedDependency = record.dependencies.some((dependency) =>
    context.unwatchedDependencies.has(dependency.path)
  ) || record.guardedPaths.some((path) =>
    context.unwatchedDependencies.has(path)
  );
  return hasUnwatchedDependency
    ? unwatchedValidationCacheFreshnessMs
    : cacheFreshness(context);
}

function snapshotCacheFreshness(
  context: ValidationContext,
  record: SnapshotValidationRecord,
): number {
  const hasUnwatchedDependency = (record.dependencies ?? []).some(
    (dependency) => context.unwatchedDependencies.has(dependency.path),
  );
  return hasUnwatchedDependency
    ? unwatchedValidationCacheFreshnessMs
    : cacheFreshness(context);
}

function addRecordVersions(
  versions: Map<string, SnapshotValidationDependency>,
  record: SnapshotValidationRecord,
): void {
  for (const dependency of record.dependencies ?? []) {
    versions.set(dependency.path, dependency);
  }
}

function readMemoryRecords(
  context: ValidationContext,
  batches: readonly SnapshotValidationBatch[],
): Map<string, SnapshotValidationRecord> {
  const records = new Map<string, SnapshotValidationRecord>();
  for (const batch of batches) {
    const record = context.validated.get(batch.key);
    if (record) {
      records.set(batch.key, record);
    }
  }
  return records;
}

async function loadPersistentRecords(
  context: ValidationContext,
  batches: readonly SnapshotValidationBatch[],
  root: string,
  signal: AbortSignal | undefined,
): Promise<Map<string, SnapshotValidationRecord>> {
  const records = new Map<string, SnapshotValidationRecord>();
  if (!context.persistentCache || !batches.length) {
    return records;
  }
  try {
    const stored = await context.persistentCache.load(
      batches.map((batch) => batch.key),
    );
    for (const batch of batches) {
      const dependencies = stored.get(batch.key);
      if (dependencies) {
        records.set(batch.key, {
          root: canonicalStoragePath(root),
          snapshotCount: batch.snapshots.length,
          dependencies: dependencies.map((dependency) => ({
            ...dependency,
            path: canonicalStoragePath(dependency.path),
          })),
        });
      }
    }
  } catch (error) {
    if (signal?.aborted) {
      throw signal.reason ?? error;
    }
  }
  return records;
}
