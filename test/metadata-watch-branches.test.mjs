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
  const snapshotPath = pathToFileURL(
    join(warehouse, 'cached-table', 'manifest.avro'),
  ).href;
  const context = createContext(warehouse);
  context.validatedMetadata = new Map([[
    'other-metadata',
    {
      dependencies: [dependency(metadataPath)],
      guardedPaths: [],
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
    assert.ok(watched.has(snapshotPath));
    assert.deepEqual(
      currentValidationPaths(context, []),
      new Set([currentPath, metadataPath, snapshotPath]),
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
    await writeFile(manifest, 'manifest');
    await symlink(realWarehouse, linkedWarehouse, 'dir');
    await watchValidationDependencies(context, [dependency(manifestLocation)]);
    assert.ok(context.fileWatchers.has(rootKey));
    assert.ok(context.fileWatchers.has(fileWatcherKey));
    assert.ok(context.fileWatchers.has(linkWatcherKey));
    await settleValidationWatchEvents(context, linkedWarehouse);
  } finally {
    disposeValidationWatchers(context);
    await rm(directory, { recursive: true, force: true });
  }
});
