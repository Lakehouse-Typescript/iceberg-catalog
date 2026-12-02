import type { SnapshotValidationDependency } from '../catalog/types.js';
import { canonicalStoragePath } from './validation-support.js';

export function stableBatchDependencies(
  paths: ReadonlySet<string>,
  versions: ReadonlyMap<string, SnapshotValidationDependency> | undefined,
  versionedBefore:
    ReadonlyMap<string, SnapshotValidationDependency> | undefined,
  observedVersions?: ReadonlyMap<string, SnapshotValidationDependency>,
): SnapshotValidationDependency[] | undefined {
  const canonicalPaths = new Set<string>();
  for (const path of paths) {
    canonicalPaths.add(canonicalStoragePath(path));
  }
  let dependencies: SnapshotValidationDependency[] | undefined;
  if (!canonicalPaths.size) {
    dependencies = [];
  } else if (versions !== undefined) {
    dependencies = [];
    for (const path of canonicalPaths) {
      const dependency = versions.get(path);
      if (dependency) {
        dependencies.push(dependency);
      }
    }
    dependencies.sort((left, right) => {
      if (left.path < right.path) {
        return -1;
      }
      return left.path > right.path ? 1 : 0;
    });
  }
  if (!dependencies || dependencies.length !== canonicalPaths.size) {
    return;
  }
  for (const path of canonicalPaths) {
    if (!snapshotDependencyUnchanged(
      path,
      versions,
      versionedBefore,
      observedVersions,
    )) {
      return;
    }
  }
  return dependencies;
}

function snapshotDependencyUnchanged(
  path: string,
  versions: ReadonlyMap<string, SnapshotValidationDependency> | undefined,
  versionedBefore:
    ReadonlyMap<string, SnapshotValidationDependency> | undefined,
  observedVersions:
    ReadonlyMap<string, SnapshotValidationDependency> | undefined,
): boolean {
  const before = versionedBefore?.get(path);
  const after = versions?.get(path);
  if (before) {
    return before.version === after?.version &&
      before.lastModifiedMs === after?.lastModifiedMs;
  }
  const observed = observedVersions?.get(path);
  if (!observed) {
    return true;
  }
  if (observed.version.startsWith('content:')) {
    return observed.version === after?.version;
  }
  return observed.version !== 'unstable-during-validation' &&
    observed.version === after?.version &&
    observed.lastModifiedMs === after?.lastModifiedMs;
}
