import type { LocationChecker } from '../catalog/locations.js';
import {
  canonicalStoragePath,
  currentFileVersions,
} from './validation-support.js';
import { matchingValidationRecords } from './validation-records.js';
import type {
  MetadataValidationRecord,
  SnapshotValidationBatch,
  SnapshotValidationRecord,
} from './validation-support.js';
import type { ValidationContext } from './validation-context.js';

export async function hasValidMetadataCache(
  context: ValidationContext,
  key: string,
  root: string,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
  directDirectories: ReadonlySet<string>,
): Promise<boolean> {
  const record = context.validatedMetadata.get(key);
  if (!record || record.root !== canonicalStoragePath(root)) {
    return false;
  }
  const currentVersions = await currentFileVersions(
    context.fileIO,
    root,
    metadataDependencyPaths(record),
    signal,
    withinRoot,
    directDirectories,
  );
  return currentVersions !== undefined &&
    dependenciesMatch(record, currentVersions);
}

function dependenciesMatch(
  record: MetadataValidationRecord,
  currentVersions: ReadonlyMap<string, SnapshotValidationRecordDependency>,
): boolean {
  return record.dependencies.every((dependency) => {
    const currentVersion = currentVersions.get(
      canonicalStoragePath(dependency.path),
    );
    return currentVersion?.version === dependency.version &&
      currentVersion.lastModifiedMs === dependency.lastModifiedMs;
  });
}

type SnapshotValidationRecordDependency =
  MetadataValidationRecord['dependencies'][number];

function* metadataDependencyPaths(
  record: MetadataValidationRecord,
): Generator<string, void, unknown> {
  for (const dependency of record.dependencies) {
    yield dependency.path;
  }
}

export async function loadValidSnapshotBatches(
  context: ValidationContext,
  batches: readonly SnapshotValidationBatch[],
  root: string,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
  directDirectories: ReadonlySet<string>,
): Promise<Set<string>> {
  const memoryRecords = readMemoryRecords(context, batches);
  const valid = await matchingValidationRecords(
    context.fileIO,
    root,
    memoryRecords,
    signal,
    withinRoot,
    directDirectories,
  );
  const uncachedBatches = batches.filter((batch) => !valid.has(batch.key));
  const storedRecords = await loadPersistentRecords(
    context,
    uncachedBatches,
    signal,
  );
  const storedHits = await matchingValidationRecords(
    context.fileIO,
    root,
    storedRecords,
    signal,
    withinRoot,
    directDirectories,
  );
  rememberPersistentHits(
    context,
    uncachedBatches,
    storedHits,
    storedRecords,
    valid,
  );
  return valid;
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
          snapshotCount: batch.snapshots.length,
          dependencies,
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

function rememberPersistentHits(
  context: ValidationContext,
  batches: readonly SnapshotValidationBatch[],
  hits: ReadonlySet<string>,
  records: ReadonlyMap<string, SnapshotValidationRecord>,
  valid: Set<string>,
): void {
  for (const batch of batches) {
    if (!hits.has(batch.key)) {
      continue;
    }
    const record = records.get(batch.key);
    if (!record) {
      continue;
    }
    context.validated.set(batch.key, record);
    valid.add(batch.key);
  }
}
