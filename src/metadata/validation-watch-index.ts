import type { ValidationContext } from './validation-context.js';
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

export function disposeValidationWatchIndexes(
  context: ValidationContext,
): void {
  watchedPathPruneCounts.delete(context);
}
