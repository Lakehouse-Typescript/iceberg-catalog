import type { FileIO } from 'iceberg-typescript/storage';
import type { LocationChecker } from '../catalog/locations.js';
import type { SnapshotValidationDependency } from '../catalog/types.js';
import type { ValidationContext } from './validation-context.js';
import {
  currentFileVersions,
} from './validation-support.js';
import type { SnapshotValidationRecord } from './validation-support.js';

const maximumInternedValidationDependencies = 32_768;

export function internSnapshotDependencies(
  context: ValidationContext,
  dependencies: readonly SnapshotValidationDependency[],
): readonly SnapshotValidationDependency[] {
  return dependencies.map((dependency) => {
    const cached = context.validationDependencyPool.get(dependency.path);
    if (
      cached && cached.version === dependency.version &&
      cached.lastModifiedMs === dependency.lastModifiedMs
    ) {
      return cached;
    }
    if (cached ||
      context.validationDependencyPool.size <
        maximumInternedValidationDependencies) {
      context.validationDependencyPool.set(dependency.path, dependency);
    }
    return dependency;
  });
}

export async function matchingValidationRecords(
  fileIO: FileIO,
  root: string,
  records: ReadonlyMap<string, SnapshotValidationRecord>,
  signal?: AbortSignal,
  withinRoot?: LocationChecker,
  directDirectories: ReadonlySet<string> = new Set(),
): Promise<{
  readonly keys: Set<string>;
  readonly versions: ReadonlyMap<string, SnapshotValidationDependency>;
}> {
  const currentVersions = await currentFileVersions(
    fileIO,
    root,
    snapshotDependencyPaths(records),
    signal,
    withinRoot,
    directDirectories,
    true,
  );
  return {
    keys: currentVersions
      ? findMatchingRecords(records, currentVersions)
      : new Set(),
    versions: currentVersions ??
      new Map<string, SnapshotValidationDependency>(),
  };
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
      const currentVersion = currentVersions.get(dependency.path);
      return currentVersion?.version === dependency.version &&
        currentVersion.lastModifiedMs === dependency.lastModifiedMs;
    })) {
      matching.add(key);
    }
  }
  return matching;
}
