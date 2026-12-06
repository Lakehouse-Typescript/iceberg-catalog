import { watch } from 'node:fs';
import { realpath } from 'node:fs/promises';
import {
  basename,
  dirname,
  isAbsolute,
  relative,
  resolve,
  sep,
} from 'node:path';
import { fileURLToPath } from 'node:url';
import type { SnapshotValidationDependency } from '../catalog/types.js';
import type { ValidationContext } from './validation-context.js';
import { canonicalStoragePath } from './validation-support.js';
import { localPath as storageLocalPath } from '../catalog/storage-location.js';
import {
  currentValidationPaths,
  disposeValidationWatchIndexes,
  shouldPruneWatchedPaths,
} from './validation-watch-index.js';

const watchedTargets = new WeakMap<
  ValidationContext,
  Map<string, Map<string, Set<string>>>
>();
const watchedSymlinkDirectories = new WeakMap<
  ValidationContext,
  Map<string, Set<string>>
>();
const watcherDependencySets = new WeakMap<
  ValidationContext,
  Map<string, Set<string>>
>();
const watchedPathWatcherKeys = new WeakMap<
  ValidationContext,
  Map<string, Set<string>>
>();

type WatcherChange = (
  filename: string | Buffer | null,
  dependencies: ReadonlySet<string>,
) => void;

interface ValidationWatchGroup {
  path: string;
  directory: boolean;
  dependencies: Set<string>;
  onChange?: WatcherChange;
}

export async function watchValidationDependencies(
  context: ValidationContext,
  dependencies: readonly SnapshotValidationDependency[],
  guardedPaths: readonly string[] = [],
): Promise<void> {
  if (!context.watchLocalFiles) {
    return;
  }
  const paths = [
    ...dependencies.map((dependency) => dependency.path),
    ...guardedPaths,
  ];
  const rootPath = localPath(context.warehouse);
  const key = canonicalStoragePath(context.warehouse);
  let watchedPaths = context.watchedDependencies.get(key);
  if (!watchedPaths) {
    watchedPaths = new Set();
    context.watchedDependencies.set(key, watchedPaths);
  }
  const pruneStalePaths = shouldPruneWatchedPaths(context, key);
  const activePaths = pruneStalePaths
    ? currentValidationPaths(context, paths)
    : new Set(paths);
  if (pruneStalePaths) {
    for (const dependency of watchedPaths) {
      if (!activePaths.has(dependency)) {
        watchedPaths.delete(dependency);
        context.dirtyDependencies.delete(dependency);
        context.unwatchedDependencies.delete(dependency);
      }
    }
  }
  for (const dependency of activePaths) {
    if (watchedPaths.has(dependency)) {
      continue;
    }
    watchedPaths.add(dependency);
  }
  const realRootPath = await watchWarehouseRoot(
    context,
    key,
    rootPath,
    watchedPaths,
    pruneStalePaths,
  );
  let targetsByRoot = watchedTargets.get(context);
  if (!targetsByRoot) {
    targetsByRoot = new Map();
    watchedTargets.set(context, targetsByRoot);
  }
  let targets = targetsByRoot.get(key);
  if (!targets) {
    targets = new Map();
    targetsByRoot.set(key, targets);
  }
  await watchSymlinkTargets(
    context,
    key,
    paths,
    watchedPaths,
    rootPath,
    realRootPath,
    targets,
  );
}

async function watchWarehouseRoot(
  context: ValidationContext,
  key: string,
  rootPath: string | undefined,
  watchedPaths: Set<string>,
  pruneStalePaths: boolean,
): Promise<string | undefined> {
  if (!rootPath) {
    return;
  }
  const root = resolve(rootPath);
  const groups = new Map<string, ValidationWatchGroup>();
  const requiredByDependency = new Map<string, Set<string>>();
  const rootDependencies = new Set<string>();
  const addGroup = (
    watcherKey: string,
    path: string,
    directory: boolean,
    dependency: string,
  ) => {
    let group = groups.get(watcherKey);
    if (!group) {
      group = { path, directory, dependencies: new Set() };
      groups.set(watcherKey, group);
    }
    group.dependencies.add(dependency);
    let required = requiredByDependency.get(dependency);
    if (!required) {
      required = new Set();
      requiredByDependency.set(dependency, required);
    }
    required.add(watcherKey);
  };
  for (const dependency of watchedPaths) {
    const path = storageLocalPath(dependency);
    if (!path) {
      context.unwatchedDependencies.add(dependency);
      continue;
    }
    const file = resolve(path);
    if (!pathWithin(root, file)) {
      context.unwatchedDependencies.add(dependency);
      continue;
    }
    rootDependencies.add(dependency);
    addGroup(
      `${key}\0file\0${canonicalStoragePath(file)}`,
      file,
      false,
      dependency,
    );
    let directory = dirname(file);
    while (pathWithin(root, directory)) {
      const watcherKey = directory === root
        ? key
        : `${key}\0directory\0${canonicalStoragePath(directory)}`;
      addGroup(watcherKey, directory, true, dependency);
      if (directory === root) {
        break;
      }
      const parent = dirname(directory);
      if (parent === directory) {
        break;
      }
      directory = parent;
    }
  }
  let realRootPath: string | undefined;
  try {
    realRootPath = await realpath(rootPath);
    if (resolve(realRootPath) !== root) {
      const parent = dirname(root);
      const rootName = basename(root);
      for (const dependency of rootDependencies) {
        addGroup(
          `${key}\0root-link\0${canonicalStoragePath(parent)}`,
          parent,
          true,
          dependency,
        );
      }
      const linkWatcherKey =
        `${key}\0root-link\0${canonicalStoragePath(parent)}`;
      const group = groups.get(linkWatcherKey);
      if (group) {
        group.dependencies = new Set(rootDependencies);
        group.onChange = (filename, dependencies) => {
          if (filename !== null && filename.toString() !== rootName) {
            return;
          }
          markDependenciesDirty(context, dependencies);
          restartWarehousePathWatchers(context, key);
        };
      }
    }
  } catch {
    realRootPath = undefined;
  }
  const successes = new Map<string, boolean>();
  const currentWatcherKeys = new Set<string>();
  for (const [watcherKey, group] of groups) {
    currentWatcherKeys.add(watcherKey);
    let onChange: WatcherChange;
    if (group.onChange) {
      onChange = group.onChange;
    } else if (group.directory) {
      onChange = (filename, dependencies) => {
        if (filename === null) {
          markDependenciesDirty(context, dependencies);
          return;
        }
        const changedPath = resolve(group.path, filename.toString());
        for (const dependency of dependencies) {
          const local = storageLocalPath(dependency);
          if (local && pathWithin(changedPath, resolve(local))) {
            context.dirtyDependencies.add(dependency);
          }
        }
      };
    } else {
      onChange = (_filename, dependencies) => {
        markDependenciesDirty(context, dependencies);
      };
    }
    successes.set(watcherKey, startWatcher(
      context,
      watcherKey,
      group.path,
      group.dependencies,
      onChange,
    ));
  }
  let watcherKeysByRoot = watchedPathWatcherKeys.get(context);
  if (!watcherKeysByRoot) {
    watcherKeysByRoot = new Map();
    watchedPathWatcherKeys.set(context, watcherKeysByRoot);
  }
  const previousWatcherKeys = watcherKeysByRoot.get(key) ?? new Set();
  if (pruneStalePaths) {
    for (const watcherKey of previousWatcherKeys) {
      if (currentWatcherKeys.has(watcherKey)) {
        continue;
      }
      context.fileWatchers.get(watcherKey)?.close();
      context.fileWatchers.delete(watcherKey);
      context.failedWatchDirectories.delete(watcherKey);
      watcherDependencySets.get(context)?.delete(watcherKey);
    }
  }
  watcherKeysByRoot.set(key, currentWatcherKeys);
  for (const [dependency, required] of requiredByDependency) {
    if ([...required].every((watcherKey) => successes.get(watcherKey))) {
      context.unwatchedDependencies.delete(dependency);
    } else {
      context.unwatchedDependencies.add(dependency);
    }
  }
  return realRootPath;
}

function pathWithin(parent: string, candidate: string): boolean {
  const remainder = relative(resolve(parent), resolve(candidate));
  return remainder === '' || (
    remainder !== '..' && !remainder.startsWith(`..${sep}`) &&
    !isAbsolute(remainder)
  );
}

function markDependenciesDirty(
  context: ValidationContext,
  dependencies: ReadonlySet<string>,
): void {
  for (const dependency of dependencies) {
    context.dirtyDependencies.add(dependency);
  }
}

function restartWarehousePathWatchers(
  context: ValidationContext,
  key: string,
): void {
  const prefix = `${key}\0`;
  const rootLinkPrefix = `${key}\0root-link\0`;
  for (const [watcherKey, watcher] of context.fileWatchers) {
    if (
      watcherKey !== key &&
      (!watcherKey.startsWith(prefix) || watcherKey.startsWith(rootLinkPrefix))
    ) {
      continue;
    }
    watcher.close();
    context.fileWatchers.delete(watcherKey);
    context.failedWatchDirectories.delete(watcherKey);
    watcherDependencySets.get(context)?.delete(watcherKey);
  }
}

async function watchSymlinkTargets(
  context: ValidationContext,
  key: string,
  paths: readonly string[],
  activePaths: ReadonlySet<string>,
  rootPath: string | undefined,
  realRootPath: string | undefined,
  targets: Map<string, Set<string>>,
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
    watcherDependencySets.get(context)?.delete(watcherKey);
  }
  directoryKeys.set(key, currentKeys);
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

function startWatcher(
  context: ValidationContext,
  key: string,
  path: string,
  dependencies: Set<string>,
  onChange: WatcherChange,
): boolean {
  let dependencySets = watcherDependencySets.get(context);
  if (!dependencySets) {
    dependencySets = new Map();
    watcherDependencySets.set(context, dependencySets);
  }
  const currentDependencies: Set<string> = dependencies;
  dependencySets.set(key, currentDependencies);
  if (context.fileWatchers.has(key)) {
    return true;
  }
  if (context.failedWatchDirectories.has(key)) {
    return false;
  }
  try {
    const watcher = watch(
      path,
      { persistent: false },
      (_event, filename) => {
        const activeDependencies =
          watcherDependencySets.get(context)?.get(key) ?? currentDependencies;
        onChange(filename, activeDependencies);
      },
    );
    watcher.on('error', () => {
      const activeDependencies: Set<string> =
        watcherDependencySets.get(context)?.get(key) ?? currentDependencies;
      for (const dependency of activeDependencies) {
        context.dirtyDependencies.add(dependency);
        context.unwatchedDependencies.add(dependency);
      }
      context.failedWatchDirectories.add(key);
      watcher.close();
      context.fileWatchers.delete(key);
    });
    watcher.unref();
    context.fileWatchers.set(key, watcher);
    return true;
  } catch {
    context.failedWatchDirectories.add(key);
    context.fileWatchers.delete(key);
    return false;
  }
}

export async function settleValidationWatchEvents(
  context: ValidationContext,
  root: string,
): Promise<void> {
  const key = canonicalStoragePath(root);
  if (
    context.fileWatchers.has(key) ||
    (watchedPathWatcherKeys.get(context)?.get(key)?.size ?? 0) > 0 ||
    (watchedSymlinkDirectories.get(context)?.get(key)?.size ?? 0) > 0
  ) {
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
}

export function disposeValidationWatchers(
  context: ValidationContext,
): void {
  for (const watcher of context.fileWatchers.values()) {
    watcher.close();
  }
  context.fileWatchers.clear();
  context.failedWatchDirectories.clear();
  context.watchedDependencies.clear();
  context.dirtyDependencies.clear();
  context.unwatchedDependencies.clear();
  watchedTargets.delete(context);
  watchedSymlinkDirectories.delete(context);
  watchedPathWatcherKeys.delete(context);
  disposeValidationWatchIndexes(context);
  watcherDependencySets.delete(context);
}

function localPath(location: string | undefined): string | undefined {
  if (!location) {
    return;
  }
  try {
    if (location.startsWith('file:')) {
      return fileURLToPath(location);
    }
    return isAbsolute(location) ? location : undefined;
  } catch {
    return;
  }
}
