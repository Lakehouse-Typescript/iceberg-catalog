import assert from 'node:assert/strict';
import { mkdtemp, mkdir, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import {
  canonicalStoragePath,
} from '../dist/metadata/validation-support.js';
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

test('watches both lexical and resolved warehouse roots', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-watch-root-link-'));
  const realWarehouse = join(directory, 'warehouse-real');
  const linkedWarehouse = join(directory, 'warehouse');
  const manifest = join(realWarehouse, 'tenant-a', 'manifest.avro');
  const manifestLocation = pathToFileURL(
    join(linkedWarehouse, 'tenant-a', 'manifest.avro'),
  ).href;
  const context = createContext(linkedWarehouse);
  const rootKey = canonicalStoragePath(linkedWarehouse);
  const realRootKey = `${rootKey}\0${canonicalStoragePath(realWarehouse)}`;
  try {
    await mkdir(join(realWarehouse, 'tenant-a'), { recursive: true });
    await writeFile(manifest, 'manifest');
    await symlink(realWarehouse, linkedWarehouse, 'dir');
    await watchValidationDependencies(context, [dependency(manifestLocation)]);
    assert.ok(context.fileWatchers.has(rootKey));
    assert.ok(context.fileWatchers.has(realRootKey));
    await settleValidationWatchEvents(context, linkedWarehouse);
  } finally {
    disposeValidationWatchers(context);
    await rm(directory, { recursive: true, force: true });
  }
});
