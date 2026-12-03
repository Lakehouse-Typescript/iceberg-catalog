import {
  canonicalStorageLocation,
  parentStorageLocation,
  resolveTableLocation,
} from '../catalog/locations.js';
import type { SnapshotValidationBatch } from './validation-support.js';

export function canonicalStoragePath(path: string): string {
  return canonicalStorageLocation(path);
}

export function parentStoragePath(path: string): string | undefined {
  return parentStorageLocation(path);
}

export function* snapshotManifestRoots(
  batch: SnapshotValidationBatch,
  root: string,
): Generator<string, void, unknown> {
  for (const snapshot of batch.snapshots) {
    const manifestList = snapshot['manifest-list'];
    const rootManifest = snapshot['root-manifest'];
    if (typeof manifestList === 'string') {
      yield resolveTableLocation(root, manifestList);
    }
    if (typeof rootManifest === 'string') {
      yield resolveTableLocation(root, rootManifest);
    }
    for (const path of snapshot.manifests ?? []) {
      if (typeof path === 'string') {
        yield resolveTableLocation(root, path);
      }
    }
  }
}
