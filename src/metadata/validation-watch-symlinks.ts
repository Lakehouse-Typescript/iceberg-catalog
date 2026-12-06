import { realpath } from 'node:fs/promises';
import {
  dirname,
  isAbsolute,
  relative,
  resolve,
  sep,
} from 'node:path';
import type { ValidationContext } from './validation-context.js';
import { canonicalStoragePath } from './validation-support.js';
import { localPath as storageLocalPath } from '../catalog/storage-location.js';

type WatcherChange = (
  filename: string | Buffer | null,
  dependencies: ReadonlySet<string>,
) => void;

type StartWatcher = (
  context: ValidationContext,
  key: string,
  path: string,
  dependencies: Set<string>,
  onChange: WatcherChange,
) => boolean;

type RemoveWatcherState = (context: ValidationContext, key: string) => void;

const watchedSymlinkDirectories = new WeakMap<
  ValidationContext,
  Map<string, Set<string>>
>();

export async function watchSymlinkTargets(
  context: ValidationContext,
  key: string,
  paths: readonly string[],
  activePaths: ReadonlySet<string>,
  rootPath: string | undefined,
  realRootPath: string | undefined,
  targets: Map<string, Set<string>>,
  startWatcher: StartWatcher,
  removeWatcherState: RemoveWatcherState,
): Promise<void> {
  for (const [target, dependencies] of targets) {
    for (const dependency of dependencies) {
      if (!activePaths.has(dependency)) {
        dependencies.delete(dependency);
      }
    }
    if (dependencies.size === 0) {
      targets.delete(target);
    }
  }
  const directoryDependencies = new Map<string, Set<string>>();
  for (const dependency of paths) {
    const lexicalPath = storageLocalPath(dependency);
    if (!lexicalPath) {
      context.unwatchedDependencies.add(dependency);
      continue;
    }
    const targetPaths = new Set([resolve(lexicalPath)]);
    let realTargetPath = resolve(lexicalPath);
    try {
      realTargetPath = await realpath(lexicalPath);
      targetPaths.add(realTargetPath);
    } catch {
      realTargetPath = resolve(lexicalPath);
    }
    const lexicalTargetPath = resolve(lexicalPath);
    let expectedRealPath = lexicalTargetPath;
    if (rootPath && realRootPath) {
      const relativePath = relative(resolve(rootPath), lexicalTargetPath);
      if (
        relativePath !== '..' && !relativePath.startsWith(`..${sep}`) &&
        !isAbsolute(relativePath)
      ) {
        expectedRealPath = resolve(realRootPath, relativePath);
      }
    }
    if (resolve(realTargetPath) === resolve(expectedRealPath)) {
      continue;
    }
    addTargetDependencies(
      dependency,
      targetPaths,
      targets,
      directoryDependencies,
    );
  }
  for (const [target, dependencies] of targets) {
    const localTarget = storageLocalPath(target);
    if (!localTarget) {
      continue;
    }
    const directory = dirname(localTarget);
    let affected = directoryDependencies.get(directory);
    if (!affected) {
      affected = new Set();
      directoryDependencies.set(directory, affected);
    }
    for (const dependency of dependencies) {
      affected.add(dependency);
    }
  }
  let directoryKeys = watchedSymlinkDirectories.get(context);
  if (!directoryKeys) {
    directoryKeys = new Map();
    watchedSymlinkDirectories.set(context, directoryKeys);
  }
  const previousKeys = directoryKeys.get(key) ?? new Set<string>();
  const currentKeys = new Set<string>();
  for (const [directory, affected] of directoryDependencies) {
    const watcherKey = `${key}\0${canonicalStoragePath(directory)}`;
    currentKeys.add(watcherKey);
    startWatcher(
      context,
      watcherKey,
      directory,
      affected,
      (filename) => markSymlinkDependencies(
        context,
        directory,
        filename,
        targets,
      ),
    );
  }
  for (const watcherKey of previousKeys) {
    if (currentKeys.has(watcherKey)) {
      continue;
    }
    context.fileWatchers.get(watcherKey)?.close();
    context.fileWatchers.delete(watcherKey);
    context.failedWatchDirectories.delete(watcherKey);
    removeWatcherState(context, watcherKey);
  }
  directoryKeys.set(key, currentKeys);
}

export function hasWatchedSymlinkDirectories(
  context: ValidationContext,
  key: string,
): boolean {
  return (watchedSymlinkDirectories.get(context)?.get(key)?.size ?? 0) > 0;
}

export function disposeSymlinkWatchers(context: ValidationContext): void {
  watchedSymlinkDirectories.delete(context);
}

function addTargetDependencies(
  dependency: string,
  targetPaths: ReadonlySet<string>,
  targets: Map<string, Set<string>>,
  directoryDependencies: Map<string, Set<string>>,
): void {
  for (const targetPath of targetPaths) {
    const target = canonicalStoragePath(targetPath);
    let targetDependencies = targets.get(target);
    if (!targetDependencies) {
      targetDependencies = new Set();
      targets.set(target, targetDependencies);
    }
    targetDependencies.add(dependency);
    const directory = dirname(targetPath);
    let affected = directoryDependencies.get(directory);
    if (!affected) {
      affected = new Set();
      directoryDependencies.set(directory, affected);
    }
    affected.add(dependency);
  }
}

function markSymlinkDependencies(
  context: ValidationContext,
  directory: string,
  filename: string | Buffer | null,
  targets: Map<string, Set<string>>,
): void {
  if (filename === null) {
    markAllSymlinkDependencies(context, directory, targets);
    return;
  }
  try {
    const changedPath = canonicalStoragePath(
      resolve(directory, filename.toString()),
    );
    const dependencies = targets.get(changedPath);
    if (dependencies) {
      for (const dependency of dependencies) {
        context.dirtyDependencies.add(dependency);
      }
    }
  } catch {
    markAllSymlinkDependencies(context, directory, targets);
  }
}

function markAllSymlinkDependencies(
  context: ValidationContext,
  directory: string,
  targets: ReadonlyMap<string, ReadonlySet<string>>,
): void {
  const resolvedDirectory = resolve(directory);
  for (const [target, dependencies] of targets) {
    const localTarget = storageLocalPath(target);
    if (!localTarget || dirname(localTarget) !== resolvedDirectory) {
      continue;
    }
    for (const dependency of dependencies) {
      context.dirtyDependencies.add(dependency);
    }
  }
}
