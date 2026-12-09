import assert from 'node:assert/strict';
import { mkdtemp, mkdir, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import {
  canonicalStoragePath,
} from '../dist/metadata/validation-support.js';
import { currentValidationPaths } from
  '../dist/metadata/validation-watch-index.js';
import {
  hasWatchedSymlinkDirectories,
  watchSymlinkTargets,
} from '../dist/metadata/validation-watch-symlinks.js';
import {
  disposeValidationWatchers,
  settleValidationWatchEvents,
  watchValidationDependencies,
} from '../dist/metadata/validation-watch.js';

function createContext(warehouse, watchLocalFiles = true) {
  return {
    warehouse,
    watchLocalFiles,
    watchedDependencies: new Map(),
    dirtyDependencies: new Set(),
    unwatchedDependencies: new Set(),
    fileWatchers: new Map(),
    failedWatchDirectories: new Set(),
  };
}

function dependency(path) {
  return { path, version: 'etag:one', lastModifiedMs: 1 };
}

test('pruning retains current and cached snapshot validation dependencies', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-watch-prune-'));
  const warehouse = join(directory, 'warehouse');
  await mkdir(warehouse);
  const currentPath = pathToFileURL(
    join(warehouse, 'large-table', 'manifest.avro'),
  ).href;
  const metadataPath = pathToFileURL(
    join(warehouse, 'other-table', 'manifest.avro'),
  ).href;
  const guardedPath = pathToFileURL(
    join(warehouse, 'other-table', 'guarded.json'),
  ).href;
  const snapshotPath = pathToFileURL(
    join(warehouse, 'cached-table', 'manifest.avro'),
  ).href;
  const context = createContext(warehouse);
  context.validatedMetadata = new Map([[
    'other-metadata',
    {
      dependencies: [dependency(metadataPath)],
      guardedPaths: [guardedPath],
    },
  ]]);
  context.validated = new Map([[
    'cached-snapshot',
    { dependencies: [dependency(currentPath), dependency(snapshotPath)] },
  ]]);
  try {
    for (let index = 0; index < 256; index += 1) {
      await watchValidationDependencies(context, [dependency(currentPath)]);
    }
    const watched = context.watchedDependencies.get(
      canonicalStoragePath(warehouse),
    );
    assert.ok(watched.has(currentPath));
    assert.ok(watched.has(metadataPath));
    assert.ok(watched.has(guardedPath));
    assert.ok(watched.has(snapshotPath));
    assert.deepEqual(
      currentValidationPaths(context, []),
      new Set([currentPath, metadataPath, guardedPath, snapshotPath]),
    );
    assert.deepEqual(
      currentValidationPaths(context, [currentPath]),
      new Set([currentPath, metadataPath, guardedPath, snapshotPath]),
    );
  } finally {
    disposeValidationWatchers(context);
    await rm(directory, { recursive: true, force: true });
  }
});

test('skips disabled watchers and marks remote dependencies unwatched', async () => {
  const disabled = createContext('/warehouse', false);
  await watchValidationDependencies(disabled, [
    dependency('file:///warehouse/table/manifest.avro'),
  ]);
  assert.equal(disabled.watchedDependencies.size, 0);

  const remoteRoot = 's3://bucket/warehouse';
  const remoteDependency = 's3://bucket/warehouse/table/manifest.avro';
  const remote = createContext(remoteRoot);
  await watchValidationDependencies(remote, [dependency(remoteDependency)]);
  assert.equal(remote.fileWatchers.size, 0);
  assert.ok(remote.unwatchedDependencies.has(remoteDependency));
  assert.deepEqual(
    [...remote.watchedDependencies.get(canonicalStoragePath(remoteRoot))],
    [remoteDependency],
  );
  disposeValidationWatchers(remote);
});

test('marks remote and out-of-warehouse paths unwatched for local roots', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-watch-outside-'));
  const warehouse = join(directory, 'warehouse');
  await mkdir(warehouse);
  const remotePath = 's3://bucket/warehouse/table/manifest.avro';
  const outsidePath = pathToFileURL(
    join(directory, 'outside', 'manifest.avro'),
  ).href;
  const context = createContext(warehouse);
  try {
    await watchValidationDependencies(context, [
      dependency(remotePath),
      dependency(outsidePath),
    ]);
    assert.ok(context.unwatchedDependencies.has(remotePath));
    assert.ok(context.unwatchedDependencies.has(outsidePath));
    assert.equal(context.fileWatchers.size, 0);
  } finally {
    disposeValidationWatchers(context);
    await rm(directory, { recursive: true, force: true });
  }
});

test('ignores empty and malformed file warehouse roots safely', async () => {
  for (const warehouse of ['', 'file:///warehouse%2Fbad']) {
    const context = createContext(warehouse);
    await watchValidationDependencies(context, []);
    assert.equal(context.fileWatchers.size, 0);
    disposeValidationWatchers(context);
  }
});

test('remembers failed watchers and clears watcher state on disposal', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-watch-missing-'));
  const warehouse = join(directory, 'invalid\0warehouse');
  const firstPath = pathToFileURL(
    join(warehouse, 'tenant-a', 'first.avro'),
  ).href;
  const secondPath = pathToFileURL(
    join(warehouse, 'tenant-a', 'second.avro'),
  ).href;
  const context = createContext(warehouse);
  const rootKey = canonicalStoragePath(warehouse);
  try {
    await watchValidationDependencies(context, [dependency(firstPath)]);
    assert.ok(context.failedWatchDirectories.has(rootKey));
    assert.ok(context.unwatchedDependencies.has(firstPath));

    await watchValidationDependencies(context, [
      dependency(firstPath),
      dependency(secondPath),
    ]);
    assert.ok(context.unwatchedDependencies.has(secondPath));
    assert.equal(context.fileWatchers.size, 0);
    await settleValidationWatchEvents(context, warehouse);
  } finally {
    disposeValidationWatchers(context);
    assert.equal(context.failedWatchDirectories.size, 0);
    assert.equal(context.watchedDependencies.size, 0);
    assert.equal(context.unwatchedDependencies.size, 0);
    await rm(directory, { recursive: true, force: true });
  }
});

test('watches dependency paths under a symlinked warehouse', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-watch-root-link-'));
  const realWarehouse = join(directory, 'warehouse-real');
  const replacementWarehouse = join(directory, 'warehouse-replacement');
  const linkedWarehouse = join(directory, 'warehouse');
  const manifest = join(realWarehouse, 'tenant-a', 'manifest.avro');
  const linkedManifest = join(linkedWarehouse, 'tenant-a', 'manifest.avro');
  const manifestLocation = pathToFileURL(
    linkedManifest,
  ).href;
  const context = createContext(linkedWarehouse);
  const rootKey = canonicalStoragePath(linkedWarehouse);
  const fileWatcherKey =
    `${rootKey}\0file\0${canonicalStoragePath(linkedManifest)}`;
  const linkWatcherKey =
    `${rootKey}\0root-link\0${canonicalStoragePath(directory)}`;
  try {
    await mkdir(join(realWarehouse, 'tenant-a'), { recursive: true });
    await mkdir(join(replacementWarehouse, 'tenant-a'), { recursive: true });
    await writeFile(manifest, 'manifest');
    await writeFile(
      join(replacementWarehouse, 'tenant-a', 'manifest.avro'),
      'replacement manifest',
    );
    await symlink(realWarehouse, linkedWarehouse, 'dir');
    await watchValidationDependencies(context, [dependency(manifestLocation)]);
    assert.ok(context.fileWatchers.has(rootKey));
    assert.ok(context.fileWatchers.has(fileWatcherKey));
    assert.ok(context.fileWatchers.has(linkWatcherKey));

    await writeFile(join(directory, 'unrelated.txt'), 'unrelated');
    await new Promise((resolve) => setTimeout(resolve, 20));
    await settleValidationWatchEvents(context, linkedWarehouse);

    await writeFile(manifest, 'updated manifest');
    await new Promise((resolve) => setTimeout(resolve, 20));
    await settleValidationWatchEvents(context, linkedWarehouse);
    assert.ok(context.dirtyDependencies.has(manifestLocation));
    context.dirtyDependencies.clear();

    await rm(linkedWarehouse);
    await symlink(replacementWarehouse, linkedWarehouse, 'dir');
    await new Promise((resolve) => setTimeout(resolve, 20));
    await settleValidationWatchEvents(context, linkedWarehouse);
    assert.ok(context.dirtyDependencies.has(manifestLocation));
    await watchValidationDependencies(context, [dependency(manifestLocation)]);
    assert.ok(context.fileWatchers.has(fileWatcherKey));
    await settleValidationWatchEvents(context, linkedWarehouse);
  } finally {
    disposeValidationWatchers(context);
    await rm(directory, { recursive: true, force: true });
  }
});

test('symlink target callbacks mark, fall back, and remove dependencies', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-watch-target-'));
  const warehouse = join(directory, 'warehouse');
  const tableDirectory = join(warehouse, 'tenant-a');
  const externalDirectory = join(directory, 'external');
  const externalManifest = join(externalDirectory, 'manifest.avro');
  const linkedManifest = join(tableDirectory, 'manifest.avro');
  const manifestLocation = pathToFileURL(linkedManifest).href;
  const rootKey = canonicalStoragePath(warehouse);
  const context = createContext(warehouse);
  const targets = new Map();
  const callbacks = new Map();
  const closed = [];
  const removed = [];
  try {
    await mkdir(tableDirectory, { recursive: true });
    await mkdir(externalDirectory, { recursive: true });
    await writeFile(externalManifest, 'manifest');
    await symlink(externalManifest, linkedManifest, 'file');

    const startWatcher = (_context, key, path, dependencies, onChange) => {
      callbacks.set(key, { path, dependencies, onChange });
      return true;
    };
    const removeWatcherState = (_context, key) => removed.push(key);
    await watchSymlinkTargets(
      context,
      rootKey,
      [manifestLocation],
      new Set([manifestLocation]),
      warehouse,
      warehouse,
      targets,
      startWatcher,
      removeWatcherState,
    );

    const targetWatcher = [...callbacks.values()].find(({ path }) =>
      path === externalDirectory
    );
    assert.ok(targetWatcher);
    targetWatcher.onChange('manifest.avro', targetWatcher.dependencies);
    assert.ok(context.dirtyDependencies.has(manifestLocation));
    context.dirtyDependencies.clear();
    targetWatcher.onChange(null, targetWatcher.dependencies);
    assert.ok(context.dirtyDependencies.has(manifestLocation));
    context.dirtyDependencies.clear();
    targetWatcher.onChange({
      toString() {
        throw new Error('invalid watcher filename');
      },
    }, targetWatcher.dependencies);
    assert.ok(context.dirtyDependencies.has(manifestLocation));

    for (const key of callbacks.keys()) {
      context.fileWatchers.set(key, {
        close() {
          closed.push(key);
        },
      });
      context.failedWatchDirectories.add(key);
    }
    await watchSymlinkTargets(
      context,
      rootKey,
      [],
      new Set(),
      warehouse,
      warehouse,
      targets,
      startWatcher,
      removeWatcherState,
    );
    assert.equal(targets.size, 0);
    assert.deepEqual(new Set(closed), new Set(callbacks.keys()));
    assert.deepEqual(new Set(removed), new Set(callbacks.keys()));
    assert.equal(context.failedWatchDirectories.size, 0);
  } finally {
    disposeValidationWatchers(context);
    await rm(directory, { recursive: true, force: true });
  }
});

test('watches symlinked manifest targets and prunes their stale watchers', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-watch-link-target-'));
  const warehouse = join(directory, 'warehouse');
  const tableDirectory = join(warehouse, 'tenant-a');
  const externalDirectory = join(directory, 'external');
  const externalManifest = join(externalDirectory, 'manifest.avro');
  const linkedManifest = join(tableDirectory, 'manifest.avro');
  const manifestLocation = pathToFileURL(linkedManifest).href;
  const context = createContext(warehouse);
  const rootKey = canonicalStoragePath(warehouse);
  try {
    await mkdir(tableDirectory, { recursive: true });
    await mkdir(externalDirectory, { recursive: true });
    await writeFile(externalManifest, 'initial');
    await symlink(externalManifest, linkedManifest, 'file');

    await watchValidationDependencies(context, [dependency(manifestLocation)]);
    assert.equal(hasWatchedSymlinkDirectories(context, rootKey), true);
    await writeFile(externalManifest, 'updated');
    await settleValidationWatchEvents(context, warehouse);
    assert.ok(context.dirtyDependencies.has(manifestLocation));
    assert.ok(context.fileWatchers.size > 0);

    await watchValidationDependencies(context, []);
    assert.ok(context.fileWatchers.size > 0);
    for (let index = 0; index < 253; index += 1) {
      await watchValidationDependencies(context, [
        dependency(manifestLocation),
      ]);
    }
    await watchValidationDependencies(context, []);
    assert.equal(context.watchedDependencies.get(rootKey).size, 0);
    assert.equal(context.fileWatchers.size, 0);
  } finally {
    disposeValidationWatchers(context);
    await rm(directory, { recursive: true, force: true });
  }
});
