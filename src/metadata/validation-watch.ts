import { watch } from 'node:fs';
import { realpath } from 'node:fs/promises';
import { dirname, isAbsolute, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { SnapshotValidationDependency } from '../catalog/types.js';
import type { ValidationContext } from './validation-context.js';
import { canonicalStoragePath } from './validation-support.js';
import { localPath as storageLocalPath } from '../catalog/storage-location.js';

const watchedTargets = new WeakMap<
  ValidationContext,
  Map<string, Map<string, Set<string>>>
>();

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
  for (const dependency of paths) {
    watchedPaths.add(dependency);
  }
  const realRootPath = await watchWarehouseRoot(
    context,
    key,
    rootPath,
    watchedPaths,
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
    rootPath,
    realRootPath,
    targets,
  );
}

async function watchWarehouseRoot(
  context: ValidationContext,
  key: string,
  rootPath: string | undefined,
  watchedPaths: ReadonlySet<string>,
): Promise<string | undefined> {
  if (!rootPath) {
    return;
  }
  const watchRoot = (directory: string, watcherKey: string) =>
    startWatcher(
      context,
      watcherKey,
      directory,
      true,
      watchedPaths,
      (filename) => {
        if (filename === null) {
          for (const dependency of watchedPaths) {
            context.dirtyDependencies.add(dependency);
          }
          return;
        }
        try {
          const changedPath = canonicalStoragePath(
            resolve(directory, filename.toString()),
          );
          for (const dependency of watchedPaths) {
            if (
              dependency === changedPath ||
              dependency.startsWith(`${changedPath}/`)
            ) {
              context.dirtyDependencies.add(dependency);
            }
          }
        } catch {
          for (const dependency of watchedPaths) {
            context.dirtyDependencies.add(dependency);
          }
        }
      },
    );
  watchRoot(rootPath, key);
  try {
    const realRootPath = await realpath(rootPath);
    if (realRootPath !== resolve(rootPath)) {
      watchRoot(
        realRootPath,
        `${key}\0${canonicalStoragePath(realRootPath)}`,
      );
    }
    return realRootPath;
  } catch {
    return;
  }
}

async function watchSymlinkTargets(
  context: ValidationContext,
  key: string,
  paths: readonly string[],
  rootPath: string | undefined,
  realRootPath: string | undefined,
  targets: Map<string, Set<string>>,
): Promise<void> {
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
  for (const [directory, affected] of directoryDependencies) {
    startWatcher(
      context,
      `${key}\0${canonicalStoragePath(directory)}`,
      directory,
      false,
      affected,
      (filename) => markSymlinkDependencies(
        context,
        directory,
        filename,
        targets,
        affected,
      ),
    );
  }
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
  affected: ReadonlySet<string>,
): void {
  if (filename === null) {
    for (const dependency of affected) {
      context.dirtyDependencies.add(dependency);
    }
    return;
  }
  try {
    const changedPath = canonicalStoragePath(
      resolve(directory, filename.toString()),
    );
    for (const [target, dependenciesForTarget] of targets) {
      if (target === changedPath || target.startsWith(`${changedPath}/`)) {
        for (const dependency of dependenciesForTarget) {
          context.dirtyDependencies.add(dependency);
        }
      }
    }
  } catch {
    for (const dependency of affected) {
      context.dirtyDependencies.add(dependency);
    }
  }
}

function startWatcher(
  context: ValidationContext,
  key: string,
  directory: string,
  recursive: boolean,
  dependencies: ReadonlySet<string>,
  onChange: (filename: string | Buffer | null) => void,
): void {
  if (context.fileWatchers.has(key)) {
    for (const dependency of dependencies) {
      context.unwatchedDependencies.delete(dependency);
    }
    return;
  }
  if (context.failedWatchDirectories.has(key)) {
    for (const dependency of dependencies) {
      context.unwatchedDependencies.add(dependency);
    }
    return;
  }
  try {
    const watcher = watch(
      directory,
      { persistent: false, ...(recursive && { recursive: true }) },
      (_event, filename) => onChange(filename),
    );
    watcher.on('error', () => {
      for (const dependency of dependencies) {
        context.dirtyDependencies.add(dependency);
        context.unwatchedDependencies.add(dependency);
      }
      context.failedWatchDirectories.add(key);
      watcher.close();
      context.fileWatchers.delete(key);
    });
    watcher.unref();
    context.fileWatchers.set(key, watcher);
    for (const dependency of dependencies) {
      context.unwatchedDependencies.delete(dependency);
    }
  } catch {
    context.failedWatchDirectories.add(key);
    for (const dependency of dependencies) {
      context.unwatchedDependencies.add(dependency);
    }
    context.fileWatchers.delete(key);
  }
}

export async function settleValidationWatchEvents(
  context: ValidationContext,
  root: string,
): Promise<void> {
  const key = canonicalStoragePath(root);
  if (context.fileWatchers.has(key)) {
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
