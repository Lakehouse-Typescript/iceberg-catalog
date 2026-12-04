import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  encodeManifestList,
  readManifestList,
} from 'iceberg-typescript/manifests';
import { pathToFileURL } from 'node:url';
import { localFileIO } from 'iceberg-typescript/storage';
import { LocalTable } from 'iceberg-typescript/table';
import { createLocationChecker } from '../dist/catalog/locations.js';
import { localFileVersion } from '../dist/metadata/local-file-version.js';
import { validateSnapshotBatch } from '../dist/metadata/validation-batch.js';
import {
  createSnapshotBatches,
  validateSnapshot,
} from '../dist/metadata/validation-support.js';

test('validates batches with content, listing, and stable file versions', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-validation-batch-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const tableRoot = join(directory, 'warehouse', 'events');
  let table = await LocalTable.create(tableRoot, {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
  }, { formatVersion: 2 });
  table = await table.append([{ id: 1n }]);
  const { metadata } = table;
  const root = metadata.location;
  const batch = createSnapshotBatches(metadata, root)[0];
  assert.ok(batch);
  const validate = (
    fileIO,
    observedVersions = new Map(),
    signal = undefined,
  ) =>
    validateSnapshotBatch(
      fileIO,
      metadata,
      batch,
      root,
      createLocationChecker(root),
      signal,
      observedVersions,
    );

  const contentVersions = new Map();
  const noVersionIO = {
    ...localFileIO,
    getFileVersion: undefined,
    listFiles: undefined,
  };
  const contentPaths = await validate(noVersionIO, contentVersions);
  assert.ok(contentPaths instanceof Set);
  assert.ok([...contentVersions.values()].some(({ version }) =>
    version.startsWith('content:')));

  const listedVersions = new Map();
  const listingPaths = await validate({
    ...localFileIO,
    getFileVersion: undefined,
    async *listFiles(directoryPath, signal) {
      yield {
        path: pathToFileURL(
          join(tableRoot, 'metadata', 'invalid-version'),
        ).href,
        version: 7,
        lastModifiedMs: 1,
      };
      yield {
        path: pathToFileURL(join(tableRoot, 'metadata', 'invalid-time')).href,
        version: 'v1',
        lastModifiedMs: Number.NaN,
      };
      for await (const file of localFileIO.listFiles(directoryPath, signal)) {
        yield file;
      }
    },
  }, listedVersions);
  assert.ok(listingPaths instanceof Set);
  assert.ok([...listedVersions.values()].some(({ version }) =>
    version.length > 0 && version !== 'unstable-during-validation'));

  const stableVersions = new Map();
  const stablePaths = await validate({
    ...localFileIO,
    getFileVersion: localFileVersion,
  }, stableVersions);
  assert.ok(stablePaths instanceof Set);
  assert.ok([...stableVersions.values()].every(({ version }) =>
    version !== 'unstable-during-validation'));

  const changingReadCounts = new Map();
  const unstableVersions = new Map();
  await validate({
    ...localFileIO,
    getFileVersion: async (path) => {
      const count = (changingReadCounts.get(path) ?? 0) + 1;
      changingReadCounts.set(path, count);
      return { version: `version-${count}`, lastModifiedMs: count };
    },
  }, unstableVersions);
  assert.ok([...unstableVersions.values()].some(({ version }) =>
    version === 'unstable-during-validation'));

  const missingVersions = new Map();
  await validate({
    ...localFileIO,
    getFileVersion: async () => {
      throw new Error('version read unavailable');
    },
  }, missingVersions);
  assert.ok([...missingVersions.values()].some(({ version }) =>
    version === 'unstable-during-validation'));

  const controller = new AbortController();
  const reason = new Error('version lookup canceled');
  await assert.rejects(validate({
    ...localFileIO,
    getFileVersion: async (_path, signal) => {
      controller.abort(reason);
      signal?.throwIfAborted();
      return undefined;
    },
  }, new Map(), controller.signal), (error) => error === reason);
});

test('handles empty and canceled validation batches', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-validation-empty-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const metadata = {
    location: join(directory, 'table'),
    'format-version': 2,
    snapshots: [],
  };
  const empty = await validateSnapshotBatch(
    localFileIO,
    metadata,
    { key: 'empty', snapshots: [] },
    metadata.location,
    createLocationChecker(metadata.location),
    undefined,
  );
  assert.deepEqual([...empty], []);

  const controller = new AbortController();
  const reason = new Error('validation canceled');
  controller.abort(reason);
  await assert.rejects(
    validateSnapshotBatch(
      localFileIO,
      metadata,
      {
        key: 'canceled',
        snapshots: [{
          'snapshot-id': 1n,
          'manifest-list': 'metadata/snap-1.avro',
        }],
      },
      metadata.location,
      createLocationChecker(metadata.location),
      controller.signal,
    ),
    (error) => error === reason,
  );
});

test('bounds duplicate snapshot keys when batching repeated metadata', () => {
  const snapshot = {
    'snapshot-id': 1,
    'sequence-number': 1,
    'manifest-list': 'metadata/snap-1.avro',
  };
  const metadata = {
    location: '/warehouse/events',
    'format-version': 2,
    snapshots: Array.from({ length: 17 }, () => ({ ...snapshot })),
  };

  const batches = createSnapshotBatches(metadata, metadata.location);
  assert.deepEqual(batches.map((batch) => batch.snapshots.length), [16, 1]);
  assert.ok(batches.every((batch) => batch.snapshots.every((entry) =>
    entry['snapshot-id'] === 1)));
});

test('reads legacy manifest references and column statistics paths', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-legacy-validation-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const root = join(directory, 'warehouse', 'events');
  let table = await LocalTable.create(root, {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
  }, { formatVersion: 2 });
  table = await table.append([{ id: 1n }]);
  const { metadata } = table;
  const snapshot = metadata.snapshots.at(-1);
  assert.ok(snapshot);
  const manifests = readManifestList(await localFileIO.read(
    snapshot['manifest-list'],
  ));

  await assert.rejects(
    validateSnapshot(
      localFileIO,
      metadata,
      {
        ...snapshot,
        'manifest-list': undefined,
        manifests: [pathToFileURL(
          join(directory, 'outside', 'manifest.avro'),
        ).href],
      },
      metadata.location,
      createLocationChecker(metadata.location),
    ),
    /outside its table location/u,
  );

  const listPath = join(root, 'metadata', 'snap-legacy-list.avro');
  const statisticsPath = pathToFileURL(
    join(root, 'metadata', 'column-stats.puffin'),
  ).href;
  const listBytes = encodeManifestList(
    2,
    snapshot['snapshot-id'],
    snapshot['parent-snapshot-id'],
    snapshot['sequence-number'],
    manifests.map((manifest) => ({
      ...manifest,
      columnFilePaths: [statisticsPath],
    })),
  );
  await localFileIO.write(listPath, listBytes);
  await localFileIO.write(statisticsPath, new Uint8Array());
  await validateSnapshot(
    localFileIO,
    metadata,
    {
      ...snapshot,
      'manifest-list': pathToFileURL(listPath).href,
      'root-manifest': undefined,
      'key-id': undefined,
    },
    metadata.location,
    createLocationChecker(metadata.location),
  );
});
