import type {
  SnapshotValidationCacheEntry,
  SnapshotValidationDependency,
} from '../catalog/types.js';
import type { LocationChecker } from '../catalog/locations.js';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { ValidationContext } from './validation-context.js';
import type { SnapshotValidationBatch } from './validation-support.js';
import {
  canonicalStoragePath,
  currentFileVersions,
  snapshotManifestRoots,
} from './validation-support.js';
import { validateSnapshotBatch } from './validation-batch.js';
import { stableBatchDependencies } from './validation-stability.js';
import { internSnapshotDependencies } from './validation-records.js';

const maximumSnapshotValidationEntries = 10_000_000;
const defaultMaximumPersistedSnapshots = 1_000_000;
const snapshotValidationConcurrency = 4;
const maximumManifestReadCacheBytes = 16 * 1024 * 1024;

interface CachedManifestRead {
  readonly promise: Promise<Uint8Array>;
  byteLength?: number;
}

function sharedManifestFileIO(
  fileIO: ValidationContext['fileIO'],
): ValidationContext['fileIO'] {
  const manifestReads = new Map<string, CachedManifestRead>();
  let cachedManifestReadBytes = 0;
  const trimManifestReads = (): void => {
    for (const [key, entry] of manifestReads) {
      if (cachedManifestReadBytes <= maximumManifestReadCacheBytes) {
        return;
      }
      if (entry.byteLength === undefined) {
        continue;
      }
      cachedManifestReadBytes -= entry.byteLength;
      manifestReads.delete(key);
    }
  };
  return {
    ...fileIO,
    read(path, signal): Promise<Uint8Array> {
      const key = canonicalStoragePath(path);
      let cached = manifestReads.get(key);
      if (cached) {
        manifestReads.delete(key);
        manifestReads.set(key, cached);
      } else {
        const entry: CachedManifestRead = {
          promise: fileIO.read(path, signal),
        };
        cached = entry;
        manifestReads.set(key, entry);
        void entry.promise.then(
          (bytes) => {
            if (manifestReads.get(key) === entry) {
              entry.byteLength = bytes.byteLength;
              cachedManifestReadBytes += bytes.byteLength;
              trimManifestReads();
            }
          },
          () => {
            if (manifestReads.get(key) === entry) {
              manifestReads.delete(key);
            }
          },
        );
      }
      return cached.promise.then((bytes) => bytes.slice());
    },
  };
}

interface PendingValidationContext {
  readonly context: ValidationContext;
  readonly metadata: TableMetadata;
  readonly pendingBatches: readonly SnapshotValidationBatch[];
  readonly root: string;
  readonly directDirectories: ReadonlySet<string>;
  readonly withinRoot: LocationChecker;
  readonly signal: AbortSignal | undefined;
  readonly knownVersions: Map<string, SnapshotValidationDependency>;
}

export async function validatePendingBatches(
  details: PendingValidationContext,
): Promise<Set<string>> {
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
  const validatedKeys = new Set<string>();
  const validatedBatches: {
    batch: SnapshotValidationBatch;
    dependencies: ReadonlySet<string>;
    observedVersions: Map<string, SnapshotValidationDependency>;
  }[] = [];
  const workBudget = {
    maximum: maximumSnapshotValidationEntries,
    count: 0,
  };
  const sharedFileIO = sharedManifestFileIO(context.fileIO);
  const versionedBefore = await readVersionedManifestRoots(details);
  let nextBatchIndex = 0;
  let failed = false;
  let failure: unknown;
  const validateNextBatch = async (): Promise<void> => {
    while (!failed) {
      const batch = pendingBatches[nextBatchIndex];
      if (!batch) {
        return;
      }
      nextBatchIndex += 1;
      try {
        const observedVersions = new Map<
          string,
          SnapshotValidationDependency
        >();
        const dependencies = await validateSnapshotBatch(
          sharedFileIO,
          snapshotMetadata,
          batch,
          root,
          withinRoot,
          signal,
          observedVersions,
          workBudget,
          new Set<string>(),
        );
        if (dependencies) {
          validatedBatches.push({ batch, dependencies, observedVersions });
        }
      } catch (error) {
        failed = true;
        failure = error;
        return;
      }
    }
  };
  await Promise.all(Array.from({
    length: Math.min(snapshotValidationConcurrency, pendingBatches.length),
  }, () => validateNextBatch()));
  if (failed) {
    throw failure;
  }
  for (const { batch, dependencies, observedVersions } of validatedBatches) {
    if (await cacheStableSnapshotBatch(
      details,
      batch,
      dependencies,
      observedVersions,
      versionedBefore,
    )) {
      validatedKeys.add(batch.key);
    }
  }
  return validatedKeys;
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
): Promise<boolean> {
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
    return false;
  }
  for (const dependency of stable) {
    details.knownVersions.set(dependency.path, dependency);
  }
  context.validated.set(batch.key, {
    root: canonicalStoragePath(root),
    snapshotCount: batch.snapshots.length,
    dependencies: internSnapshotDependencies(context, stable),
    validatedAt: performance.now(),
  });
  for (const dependency of stable) {
    context.dirtyDependencies.delete(dependency.path);
  }
  await savePersistentBatchEntries(
    context,
    [{ key: batch.key, dependencies: stable }],
    signal,
  );
  return true;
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
