import type { FileIO } from 'iceberg-typescript/storage';
import type { LocationChecker } from '../catalog/locations.js';
import {
  canonicalStoragePath,
  currentFileVersions,
} from './validation-support.js';
import type { SnapshotValidationRecord } from './validation-support.js';

export async function matchingValidationRecords(
  fileIO: FileIO,
  root: string,
  records: ReadonlyMap<string, SnapshotValidationRecord>,
  signal?: AbortSignal,
  withinRoot?: LocationChecker,
  directDirectories: ReadonlySet<string> = new Set(),
): Promise<Set<string>> {
  const currentVersions = await currentFileVersions(
    fileIO,
    root,
    snapshotDependencyPaths(records),
    signal,
    withinRoot,
    directDirectories,
  );
  return currentVersions
    ? findMatchingRecords(records, currentVersions)
    : new Set();
}

function* snapshotDependencyPaths(
  records: ReadonlyMap<string, SnapshotValidationRecord>,
): Generator<string, void, unknown> {
  for (const record of records.values()) {
    for (const dependency of record.dependencies ?? []) {
      yield dependency.path;
    }
  }
}

function findMatchingRecords(
  records: ReadonlyMap<string, SnapshotValidationRecord>,
  currentVersions: ReadonlyMap<string, {
    readonly version: string;
    readonly lastModifiedMs: number;
  }>,
): Set<string> {
  const matching = new Set<string>();
  for (const [key, record] of records) {
    if (!record.dependencies?.length) {
      continue;
    }
    if (record.dependencies.every((dependency) => {
      const currentVersion = currentVersions.get(
        canonicalStoragePath(dependency.path),
      );
      return currentVersion?.version === dependency.version &&
        currentVersion.lastModifiedMs === dependency.lastModifiedMs;
    })) {
      matching.add(key);
    }
  }
  return matching;
}
