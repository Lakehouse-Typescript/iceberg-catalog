import { isAbsolute, relative, resolve, sep } from 'node:path';
import type { ValidationContext } from './validation-context.js';
import { canonicalStoragePath } from './validation-support.js';
import { localPath as storageLocalPath } from '../catalog/storage-location.js';

const watchedPathIndexes = new WeakMap<
  ValidationContext,
  Map<string, Map<string, Set<string>>>
>();
const watchedPathPruneCounts = new WeakMap<
  ValidationContext,
  Map<string, number>
>();
const watchedPathPruneInterval = 256;

export function currentValidationPaths(
  context: ValidationContext,
  paths: readonly string[],
): Set<string> {
  const active = new Set<string>();
  for (const path of paths) {
    active.add(path);
  }
  const records = context.validatedMetadata;
  if (records) {
    for (const record of records.values()) {
      for (const dependency of record.dependencies) {
        active.add(dependency.path);
      }
      for (const path of record.guardedPaths) {
        active.add(path);
      }
    }
  }
  const snapshots = context.validated;
  if (snapshots) {
    for (const record of snapshots.values()) {
      for (const dependency of record.dependencies ?? []) {
        active.add(dependency.path);
      }
    }
  }
  return active;
}

export function shouldPruneWatchedPaths(
  context: ValidationContext,
  key: string,
): boolean {
  let counts = watchedPathPruneCounts.get(context);
  if (!counts) {
    counts = new Map();
    watchedPathPruneCounts.set(context, counts);
  }
  const count = (counts.get(key) ?? 0) + 1;
  if (count < watchedPathPruneInterval) {
    counts.set(key, count);
    return false;
  }
  counts.set(key, 0);
  return true;
}

export function getWatchedPathIndex(
  context: ValidationContext,
  key: string,
): Map<string, Set<string>> {
  let indexes = watchedPathIndexes.get(context);
  if (!indexes) {
    indexes = new Map();
    watchedPathIndexes.set(context, indexes);
  }
  let index = indexes.get(key);
  if (!index) {
    index = new Map();
    indexes.set(key, index);
  }
  return index;
}

export function addWatchedPathToIndex(
  index: Map<string, Set<string>>,
  rootPath: string | undefined,
  dependency: string,
): void {
  if (!rootPath) {
    return;
  }
  const root = resolve(rootPath);
  const local = storageLocalPath(dependency);
  if (!local) {
    return;
  }
  const localPath = resolve(local);
  const relativePath = relative(root, localPath);
  if (
    relativePath === '..' || relativePath.startsWith(`..${sep}`) ||
    isAbsolute(relativePath)
  ) {
    return;
  }
  let indexedPath = root;
  addIndexedDependency(index, indexedPath, dependency);
  for (const segment of relativePath.split(sep).filter(Boolean)) {
    indexedPath = resolve(indexedPath, segment);
    addIndexedDependency(index, indexedPath, dependency);
  }
}

export function disposeValidationWatchIndexes(
  context: ValidationContext,
): void {
  watchedPathIndexes.delete(context);
  watchedPathPruneCounts.delete(context);
}

function addIndexedDependency(
  index: Map<string, Set<string>>,
  path: string,
  dependency: string,
): void {
  const key = canonicalStoragePath(path);
  let dependencies = index.get(key);
  if (!dependencies) {
    dependencies = new Set();
    index.set(key, dependencies);
  }
  dependencies.add(dependency);
}
