import { createHash } from 'node:crypto';
import { withReadSignal } from 'iceberg-typescript/storage';
import type { FileIO } from 'iceberg-typescript/storage';
import { readManifestList } from 'iceberg-typescript/manifests';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { LocationChecker } from '../catalog/locations.js';
import { resolveTableLocation } from '../catalog/locations.js';
import { fileIOWithin } from './path-guard.js';
import {
  canonicalStoragePath,
  validateSnapshot,
} from './validation-support.js';
import type { SnapshotValidationDependency } from '../catalog/types.js';
import type { SnapshotValidationBatch } from './validation-support.js';

const snapshotValidationConcurrency = 4;

export async function validateSnapshotBatch(
  fileIO: FileIO,
  metadata: TableMetadata,
  batch: SnapshotValidationBatch,
  root: string,
  withinRoot: LocationChecker,
  signal: AbortSignal | undefined,
  observedVersions?: Map<string, SnapshotValidationDependency>,
  workBudget?: { maximum: number; count: number },
  readManifests = new Set<string>(),
): Promise<Set<string> | undefined> {
  const readPaths = new Set<string>();
  const manifestListPaths = getManifestListPaths(batch, root);
  const manifestListBytes = new Map<string, Uint8Array>();
  const guardedIO = withReadSignal(
    fileIOWithin(fileIO, root, (path, bytes) => {
      readPaths.add(path);
      const canonical = canonicalStoragePath(path);
      if (bytes && observedVersions) {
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
    }, withinRoot),
    signal,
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
  const workerCount = Math.min(
    snapshotValidationConcurrency,
    batch.snapshots.length,
  );
  await Promise.all(
    Array.from({ length: workerCount }, () => validateNextSnapshot()),
  );
  if (failed) {
    throw failure;
  }
  return getCompleteBatchDependencies(
    batch,
    root,
    readPaths,
    manifestListBytes,
  );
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
