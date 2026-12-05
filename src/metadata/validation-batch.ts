import { createHash } from 'node:crypto';
import { withReadSignal } from 'iceberg-typescript/storage';
import { readManifestList } from 'iceberg-typescript/manifests';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { LocationChecker } from '../catalog/locations.js';
import { resolveTableLocation } from '../catalog/locations.js';
import type {
  CatalogFileIO,
  FileVersion,
  SnapshotValidationDependency,
} from '../catalog/types.js';
import { fileIOWithin } from './path-guard.js';
import { isMissingFileError } from './latest-validation.js';
import type { MissingSnapshotPolicy } from './validation.js';
import {
  canonicalStoragePath,
  parentStoragePath,
  validateSnapshot,
} from './validation-support.js';
import type { SnapshotValidationBatch } from './validation-support.js';

const snapshotValidationConcurrency = 4;

export async function validateSnapshotBatch(
  fileIO: CatalogFileIO,
  metadata: TableMetadata,
  batch: SnapshotValidationBatch,
  root: string,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
  observedVersions?: Map<string, SnapshotValidationDependency>,
  workBudget?: { maximum: number; count: number },
  readManifests = new Set<string>(),
  allowMissing: MissingSnapshotPolicy = false,
  versionedBefore?: ReadonlyMap<string, SnapshotValidationDependency>,
): Promise<Set<string> | undefined> {
  const readPaths = new Set<string>();
  const manifestListPaths = getManifestListPaths(batch, root);
  const manifestListBytes = new Map<string, Uint8Array>();
  const batchVersionedBefore = batch.snapshots.every((snapshot) =>
    snapshot['root-manifest'] === undefined && snapshot['key-id'] === undefined
  )
    ? versionedBefore
    : undefined;
  let missingFile = false;
  const observedIO = allowMissing
    ? observeMissingFiles(fileIO, () => { missingFile = true; })
    : fileIO;
  const guardedIO = createSnapshotValidationIO(
    observedIO,
    root,
    withinRoot,
    signal,
    readPaths,
    manifestListPaths,
    manifestListBytes,
    observedVersions,
    batchVersionedBefore,
  );
  let nextSnapshotIndex = 0;
  let failed = false;
  let failure: unknown;
  async function validateNextSnapshot(): Promise<void> {
    while (!failed) {
      const snapshot = batch.snapshots[nextSnapshotIndex];
      if (!snapshot) {
        return;
      }
      nextSnapshotIndex += 1;
      try {
        signal?.throwIfAborted();
        await validateSnapshot(
          guardedIO,
          metadata,
          snapshot,
          root,
          withinRoot,
          signal,
          readManifests,
          workBudget,
          allowMissing === true || (
            allowMissing !== false && allowMissing.has(snapshot['snapshot-id'])
          ),
        );
      } catch (error) {
        if (!failed) {
          failed = true;
          failure = error;
        }
        return;
      }
    }
  }
  await Promise.all(Array.from({
    length: Math.min(snapshotValidationConcurrency, batch.snapshots.length),
  }, () => validateNextSnapshot()));
  if (failed) {
    throw failure;
  }
  if (missingFile) {
    return;
  }
  return getCompleteBatchDependencies(
    batch,
    root,
    readPaths,
    manifestListBytes,
  );
}

function observeMissingFiles(
  io: CatalogFileIO,
  onMissing: () => void,
): CatalogFileIO {
  const { readRange, size } = io;
  async function observe<T>(read: Promise<T>): Promise<T> {
    try {
      return await read;
    } catch (error) {
      if (isMissingFileError(error)) {
        onMissing();
      }
      throw error;
    }
  }
  return {
    ...io,
    read: (...args) => observe(io.read(...args)),
    ...(readRange && { readRange: (...args: Parameters<typeof readRange>) =>
      observe(readRange.call(io, ...args)) }),
    ...(size && { size: (...args: Parameters<typeof size>) =>
      observe(size.call(io, ...args)) }),
  };
}

function createSnapshotValidationIO(
  fileIO: CatalogFileIO,
  root: string,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
  readPaths: Set<string>,
  manifestListPaths: ReadonlySet<string>,
  manifestListBytes: Map<string, Uint8Array>,
  observedVersions: Map<string, SnapshotValidationDependency> | undefined,
  versionedBefore:
    ReadonlyMap<string, SnapshotValidationDependency> | undefined,
): CatalogFileIO {
  const storageProvidesVersions = Boolean(
    fileIO.getFileVersion || fileIO.listFiles,
  );
  const scopedIO = fileIOWithin(fileIO, root, (path, bytes) => {
    readPaths.add(path);
    const canonical = canonicalStoragePath(path);
    if (bytes && observedVersions && !storageProvidesVersions) {
      observedVersions.set(canonical, {
        path: canonical,
        version: `content:${createHash('sha256')
          .update(bytes)
          .digest('base64url')}`,
        lastModifiedMs: 0,
      });
    }
    if (bytes && manifestListPaths.has(canonical)) {
      manifestListBytes.set(canonical, bytes);
    }
  }, withinRoot);
  const readRange = scopedIO.readRange;
  const versionedRead = observedVersions
    ? createVersionedRead(
        scopedIO,
        root,
        observedVersions,
        signal,
        manifestListPaths,
        versionedBefore,
      )
    : undefined;
  const versionedIO = versionedRead &&
      (scopedIO.getFileVersion || scopedIO.listFiles)
    ? {
        ...scopedIO,
        read: (path: string, requestSignal?: AbortSignal) =>
          versionedRead(
            path,
            requestSignal,
            () => scopedIO.read(path, requestSignal),
          ),
        ...(readRange && {
          readRange: (
            path: string,
            offset: bigint,
            length: number,
            expectedSize?: bigint,
            requestSignal?: AbortSignal,
          ) => versionedRead(
            path,
            requestSignal,
            () => readRange.call(
              scopedIO,
              path,
              offset,
              length,
              expectedSize,
              requestSignal,
            ),
          ),
        }),
      }
    : scopedIO;
  return withReadSignal(versionedIO, signal);
}

function createVersionedRead(
  scopedIO: CatalogFileIO,
  root: string,
  observedVersions: Map<string, SnapshotValidationDependency>,
  signal: AbortSignal | undefined,
  manifestListPaths: ReadonlySet<string>,
  versionedBefore:
    ReadonlyMap<string, SnapshotValidationDependency> | undefined,
) {
  const listedVersion = createListedVersionReader(scopedIO, root, signal);
  return async <Value>(
    path: string,
    requestSignal: AbortSignal | undefined,
    read: () => Promise<Value>,
  ): Promise<Value> => {
    const getFileVersion = scopedIO.getFileVersion;
    const canonical = canonicalStoragePath(resolveTableLocation(root, path));
    const isBatchCoveredManifestList = manifestListPaths.has(canonical) &&
      versionedBefore?.has(canonical) === true;
    if (isBatchCoveredManifestList) {
      // The batch brackets manifest-list reads with version checks already.
      return await read();
    }
    let before: FileVersion | SnapshotValidationDependency | undefined;
    try {
      before = getFileVersion
        ? await getFileVersion.call(scopedIO, path, requestSignal)
        : await listedVersion(path, requestSignal);
    } catch (error) {
      if (requestSignal?.aborted) {
        throw requestSignal.reason ?? error;
      }
    }
    const value = await read();
    if (getFileVersion) {
      let after: FileVersion | undefined;
      try {
        after = await getFileVersion.call(scopedIO, path, requestSignal);
      } catch (error) {
        if (requestSignal?.aborted) {
          throw requestSignal.reason ?? error;
        }
      }
      const beforeVersion = before?.version;
      const beforeModified = before?.lastModifiedMs;
      if (
        beforeVersion !== undefined && beforeModified !== undefined && after &&
        beforeVersion === after.version &&
        beforeModified === after.lastModifiedMs
      ) {
        observedVersions.set(canonical, {
          path: canonical,
          version: beforeVersion,
          lastModifiedMs: beforeModified,
        });
      } else {
        observedVersions.set(canonical, {
          path: canonical,
          version: 'unstable-during-validation',
          lastModifiedMs: Number.NaN,
        });
      }
    } else {
      observedVersions.set(canonical, {
        path: canonical,
        version: before?.version ?? 'unstable-during-validation',
        lastModifiedMs: before?.lastModifiedMs ?? Number.NaN,
      });
    }
    return value;
  };
}

function createListedVersionReader(
  scopedIO: CatalogFileIO,
  root: string,
  signal: AbortSignal | undefined,
) {
  const listFiles = scopedIO.listFiles;
  if (!listFiles) {
    return async (): Promise<SnapshotValidationDependency | undefined> =>
      undefined;
  }
  const versionedDirectories = new Map<
    string,
    Promise<ReadonlyMap<string, SnapshotValidationDependency> | undefined>
  >();
  return async (
    path: string,
    requestSignal: AbortSignal | undefined,
  ): Promise<SnapshotValidationDependency | undefined> => {
    const canonical = canonicalStoragePath(resolveTableLocation(root, path));
    const directory = parentStoragePath(canonical);
    if (!directory) {
      return;
    }
    let versions = versionedDirectories.get(directory);
    if (!versions) {
      versions = (async () => {
        const found = new Map<string, SnapshotValidationDependency>();
        try {
          for await (const file of listFiles.call(
            scopedIO,
            directory,
            requestSignal ?? signal,
          )) {
            const filePath = canonicalStoragePath(file.path);
            if (
              typeof file.version !== 'string' || !file.version ||
              !Number.isFinite(file.lastModifiedMs)
            ) {
              continue;
            }
            found.set(filePath, {
              path: filePath,
              version: file.version,
              lastModifiedMs: file.lastModifiedMs,
            });
          }
        } catch (error) {
          if (requestSignal?.aborted || signal?.aborted) {
            throw requestSignal?.reason ?? signal?.reason ?? error;
          }
          return;
        }
        return found;
      })();
      versionedDirectories.set(directory, versions);
    }
    return (await versions)?.get(canonical);
  };
}

function getManifestListPaths(
  batch: SnapshotValidationBatch,
  root: string,
): Set<string> {
  const paths = new Set<string>();
  for (const snapshot of batch.snapshots) {
    const manifestList = snapshot['manifest-list'];
    if (typeof manifestList === 'string') {
      paths.add(canonicalStoragePath(resolveTableLocation(root, manifestList)));
    }
  }
  return paths;
}

function getCompleteBatchDependencies(
  batch: SnapshotValidationBatch,
  root: string,
  readPaths: Set<string>,
  manifestListBytes: ReadonlyMap<string, Uint8Array>,
): Set<string> | undefined {
  for (const snapshot of batch.snapshots) {
    if (snapshot['root-manifest'] !== undefined ||
      snapshot['key-id'] !== undefined) {
      return;
    }
    const manifestList = snapshot['manifest-list'];
    if (typeof manifestList === 'string') {
      if (!addManifestListDependencies(
        readPaths,
        root,
        manifestList,
        manifestListBytes,
      )) {
        return;
      }
    } else {
      for (const path of snapshot.manifests ?? []) {
        readPaths.add(resolveTableLocation(root, path));
      }
    }
  }
  return readPaths;
}

function addManifestListDependencies(
  paths: Set<string>,
  root: string,
  manifestList: string,
  bytesByPath: ReadonlyMap<string, Uint8Array>,
): boolean {
  const key = canonicalStoragePath(resolveTableLocation(root, manifestList));
  const bytes = bytesByPath.get(key);
  if (!bytes) {
    return false;
  }
  try {
    for (const manifest of readManifestList(bytes)) {
      paths.add(resolveTableLocation(root, manifest.path));
    }
  } catch {
    return false;
  }
  return true;
}
