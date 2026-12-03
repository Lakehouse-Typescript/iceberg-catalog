import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { createMetadata } from 'iceberg-typescript/metadata';
import {
  encodeManifestList,
  readManifestList,
} from 'iceberg-typescript/manifests';
import { localFileIO } from 'iceberg-typescript/storage';
import { LocalTable } from 'iceberg-typescript/table';
import { createTableMetadataValidator } from '../dist/metadata/guard.js';
import { localFileVersion } from '../dist/metadata/local-file-version.js';
import {
  createSnapshotBatches,
  snapshotValidationBatchSize,
} from '../dist/metadata/validation-support.js';
import { scopedPurgeFileIO } from '../dist/metadata/path-guard.js';
import {
  disposeValidationWatchers,
  settleValidationWatchEvents,
  watchValidationDependencies,
} from '../dist/metadata/validation-watch.js';

test('rejects snapshots that reference another table manifest', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-metadata-guard-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const tableRoot = join(warehouse, 'tenant-a', 'events');
    const metadata = createMetadata(
      pathToFileURL(tableRoot).href,
      {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
      { formatVersion: 2 },
    );
    const foreignManifestList = pathToFileURL(
      join(directory, 'tenant-b', 'events', 'metadata', 'snap-1.avro'),
    ).href;
    metadata.snapshots = [{
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      'sequence-number': 1n,
      'manifest-list': foreignManifestList,
      'schema-id': 0,
      summary: { operation: 'append' },
    }];
    metadata['last-sequence-number'] = 1n;
    metadata['current-snapshot-id'] = 1n;
    metadata['snapshot-log'] = [{
      'timestamp-ms': 1,
      'snapshot-id': 1n,
    }];

    const reads = [];
    const validate = createTableMetadataValidator(warehouse, {
      read: async (path) => {
        reads.push(path);
        return new Uint8Array();
      },
    });

    await assert.rejects(
      validate(
        { namespace: ['tenant-a'], name: 'events' },
        {
          metadata,
          metadataLocation: pathToFileURL(
            join(tableRoot, 'metadata', '00000.metadata.json'),
          ).href,
        },
      ),
      (error) => error.icebergCode === 'ACCESS_DENIED',
    );
    assert.deepEqual(reads, []);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('rechecks changed snapshots after validating frozen metadata', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-metadata-cache-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const tableRoot = join(warehouse, 'tenant-a', 'events');
    const metadata = createMetadata(
      pathToFileURL(tableRoot).href,
      {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
      { formatVersion: 2 },
    );
    const freezeNested = (value) => {
      if (
        typeof value !== 'object' || value === null || Object.isFrozen(value)
      ) {
        return;
      }
      for (const child of Object.values(value)) {
        freezeNested(child);
      }
      Object.freeze(value);
    };
    for (const value of Object.values(metadata)) {
      freezeNested(value);
    }
    const metadataLocation = pathToFileURL(
      join(tableRoot, 'metadata', '00000.metadata.json'),
    ).href;
    const validate = createTableMetadataValidator(warehouse, {
      read: async () => new Uint8Array(),
    });
    const table = { metadata, metadataLocation };

    await validate({ namespace: ['tenant-a'], name: 'events' }, table);
    metadata.snapshots = [{
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      'sequence-number': 1n,
      'manifest-list': pathToFileURL(
        join(directory, 'tenant-b', 'events', 'metadata', 'snap-1.avro'),
      ).href,
      'schema-id': 0,
      summary: { operation: 'append' },
    }];
    metadata['last-sequence-number'] = 1n;
    metadata['current-snapshot-id'] = 1n;
    metadata['snapshot-log'] = [{ 'timestamp-ms': 1, 'snapshot-id': 1n }];

    await assert.rejects(
      validate({ namespace: ['tenant-a'], name: 'events' }, table),
      (error) => error.icebergCode === 'ACCESS_DENIED',
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('bounds manifest rereads to one batch when a table gains snapshots', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-metadata-append-'));
  let validate;
  try {
    const warehouse = join(directory, 'warehouse');
    const tableRoot = join(warehouse, 'tenant-a', 'events');
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
    };
    let table = await LocalTable.create(tableRoot, schema, {
      formatVersion: 2,
    });
    for (let id = 0; id < 20; id += 1) {
      table = await table.append([{ id: BigInt(id) }]);
    }

    const reads = new Map();
    const fileIO = {
      ...localFileIO,
      getFileVersion: localFileVersion,
      async read(path, signal) {
        reads.set(path, (reads.get(path) ?? 0) + 1);
        return await localFileIO.read(path, signal);
      },
    };
    validate = createTableMetadataValidator(warehouse, fileIO);
    const identifier = { namespace: ['tenant-a'], name: 'events' };
    const validateCurrent = () => validate(identifier, {
      metadata: table.metadata,
      metadataLocation: table.metadataLocation,
    });
    await validateCurrent();

    for (let id = 20n; id < 25n; id += 1n) {
      const oldManifestLists = table.metadata.snapshots.map((snapshot) =>
        snapshot['manifest-list']);
      const oldReadCounts = new Map(oldManifestLists.map((path) =>
        [path, reads.get(path) ?? 0]));
      table = await table.append([{ id }]);
      await validateCurrent();

      const rereadOldManifests = oldManifestLists.filter((path) =>
        (reads.get(path) ?? 0) > oldReadCounts.get(path));
      assert.ok(
        rereadOldManifests.length <= snapshotValidationBatchSize,
        `re-read ${rereadOldManifests.length} old manifest lists`,
      );
      const newestManifest = table.metadata.snapshots.at(-1)['manifest-list'];
      assert.ok(reads.get(newestManifest) > 0);
    }
  } finally {
    validate?.dispose?.();
    await rm(directory, { recursive: true, force: true });
  }
});

test('warms independent validation batches that share manifest files', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-metadata-batches-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const tableRoot = join(warehouse, 'tenant-a', 'events');
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
    };
    let table = await LocalTable.create(tableRoot, schema, {
      formatVersion: 2,
    });
    for (let id = 0; id <= snapshotValidationBatchSize; id += 1) {
      table = await table.append([{ id: BigInt(id) }]);
    }

    const tableMetadata = table.metadata;
    const sharedSource = tableMetadata.snapshots[0];
    const sharedManifests = readManifestList(await localFileIO.read(
      sharedSource['manifest-list'],
    ));
    const crossBatchSnapshot = tableMetadata.snapshots[
      snapshotValidationBatchSize
    ];
    const sharedManifestListPath = join(
      tableRoot,
      'metadata',
      'snap-' + crossBatchSnapshot['snapshot-id'] + '-shared.avro',
    );
    await writeFile(
      sharedManifestListPath,
      encodeManifestList(
        2,
        crossBatchSnapshot['snapshot-id'],
        crossBatchSnapshot['parent-snapshot-id'],
        crossBatchSnapshot['sequence-number'],
        sharedManifests,
      ),
    );
    const metadata = {
      ...tableMetadata,
      snapshots: tableMetadata.snapshots.map((snapshot, index) =>
        index === snapshotValidationBatchSize
          ? {
            ...snapshot,
            'manifest-list': pathToFileURL(sharedManifestListPath).href,
          }
          : snapshot),
    };
    const batches = createSnapshotBatches(metadata, metadata.location);
    assert.ok(batches.length > 1);
    assert.ok(batches.every((batch) =>
      batch.snapshots.length <= snapshotValidationBatchSize));
    assert.equal(
      batches.reduce((count, batch) => count + batch.snapshots.length, 0),
      metadata.snapshots.length,
    );
    const batchesByManifest = new Map();
    for (const batch of batches) {
      for (const snapshot of batch.snapshots) {
        const manifests = readManifestList(await localFileIO.read(
          snapshot['manifest-list'],
        ));
        for (const manifest of manifests) {
          const batchKeys = batchesByManifest.get(manifest.path) ?? new Set();
          batchKeys.add(batch.key);
          batchesByManifest.set(manifest.path, batchKeys);
        }
      }
    }
    assert.ok([...batchesByManifest.values()].some((keys) => keys.size > 1));

    const persisted = new Map();
    const persistentCache = {
      async load(keys) {
        return new Map(keys.flatMap((key) =>
          persisted.has(key) ? [[key, persisted.get(key)]] : []));
      },
      async save(entries) {
        for (const entry of entries) {
          persisted.set(entry.key, entry.dependencies);
        }
      },
    };
    const readsByPath = new Map();
    const fileIO = {
      ...localFileIO,
      async read(location, signal) {
        readsByPath.set(location, (readsByPath.get(location) ?? 0) + 1);
        return await localFileIO.read(location, signal);
      },
      async *listFiles(location, signal) {
        for await (const file of localFileIO.listFiles(location, signal)) {
          yield { ...file, version: `etag:${file.version}` };
        }
      },
    };
    const validate = createTableMetadataValidator(
      warehouse,
      fileIO,
      100_000,
      persistentCache,
    );
    const identifier = { namespace: ['tenant-a'], name: 'events' };
    const handle = {
      metadata,
      metadataLocation: table.metadataLocation,
    };

    await validate(identifier, handle);
    for (const [manifest, keys] of batchesByManifest) {
      if (keys.size > 1) {
        assert.equal(
          readsByPath.get(manifest),
          1,
          `${manifest} is shared across ${keys.size} batches`,
        );
      }
    }
    assert.deepEqual(
      [...persisted.keys()].sort(),
      batches.map((batch) => batch.key).sort(),
    );
    const readsAfterValidation = new Map(readsByPath);
    await validate(identifier, handle);
    assert.deepEqual(readsByPath, readsAfterValidation);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('does not cache successful batches when another batch fails validation', async () => {
  const directory = await mkdtemp(join(
    tmpdir(),
    'iceberg-metadata-failed-batch-',
  ));
  try {
    const warehouse = join(directory, 'warehouse');
    const tableRoot = join(warehouse, 'tenant-a', 'events');
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
    };
    let table = await LocalTable.create(tableRoot, schema, {
      formatVersion: 2,
    });
    for (let id = 0; id <= snapshotValidationBatchSize; id += 1) {
      table = await table.append([{ id: BigInt(id) }]);
    }

    const metadata = structuredClone(table.metadata);
    const batches = createSnapshotBatches(metadata, metadata.location);
    assert.ok(batches.length > 1);
    const firstBatchSnapshots = new Set(batches[0].snapshots);
    const failedSnapshotIndex = metadata.snapshots.findIndex((snapshot) =>
      !firstBatchSnapshots.has(snapshot));
    assert.notEqual(failedSnapshotIndex, -1);
    const failedManifestList = pathToFileURL(join(
      tableRoot,
      'metadata',
      'missing-manifest-list.avro',
    )).href;
    metadata.snapshots[failedSnapshotIndex]['manifest-list'] =
      failedManifestList;

    const persisted = new Map();
    let saveCalls = 0;
    const persistentCache = {
      async load() {
        return new Map();
      },
      async save(entries) {
        saveCalls += 1;
        for (const entry of entries) {
          persisted.set(entry.key, entry.dependencies);
        }
      },
    };
    const firstBatchFiles = new Set();
    for (const snapshot of batches[0].snapshots) {
      firstBatchFiles.add(snapshot['manifest-list']);
      for (const manifest of readManifestList(await localFileIO.read(
        snapshot['manifest-list'],
      ))) {
        firstBatchFiles.add(manifest.path);
      }
    }
    let resolveFirstBatchFilesRead;
    const firstBatchFilesReadPromise = new Promise((resolve) => {
      resolveFirstBatchFilesRead = resolve;
    });
    let releaseFailure;
    const failureGate = new Promise((resolve) => {
      releaseFailure = resolve;
    });
    let resolveFailureReadStarted;
    const failureReadStarted = new Promise((resolve) => {
      resolveFailureReadStarted = resolve;
    });
    const fileIO = {
      ...localFileIO,
      async read(location, signal) {
        if (location === failedManifestList) {
          resolveFailureReadStarted();
          await failureGate;
          throw new Error('manifest list read failed');
        }
        const contents = await localFileIO.read(location, signal);
        if (firstBatchFiles.delete(location) && !firstBatchFiles.size) {
          resolveFirstBatchFilesRead();
        }
        return contents;
      },
      async *listFiles(location, signal) {
        for await (const file of localFileIO.listFiles(location, signal)) {
          yield { ...file, version: `etag:${file.version}` };
        }
      },
    };
    const validate = createTableMetadataValidator(
      warehouse,
      fileIO,
      100_000,
      persistentCache,
    );
    const validation = validate(
      { namespace: ['tenant-a'], name: 'events' },
      { metadata, metadataLocation: table.metadataLocation },
    );

    try {
      await failureReadStarted;
      await firstBatchFilesReadPromise;
      await new Promise((resolve) => setTimeout(resolve, 25));
    } finally {
      releaseFailure();
    }
    await assert.rejects(validation);
    assert.equal(saveCalls, 0);
    assert.equal(persisted.size, 0);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('keeps the validation cache warm beyond 420 snapshots', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-metadata-many-'));
  let validate;
  try {
    const warehouse = join(directory, 'warehouse');
    const tableRoot = join(warehouse, 'tenant-a', 'events');
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
    };
    let table = await LocalTable.create(tableRoot, schema, {
      formatVersion: 2,
    });
    for (let id = 0; id < 450; id += 1) {
      table = await table.append([{ id: BigInt(id) }]);
    }
    assert.equal(table.metadata.snapshots.length, 450);

    let reads = 0;
    const fileIO = {
      ...localFileIO,
      async read(location, signal) {
        reads += 1;
        return await localFileIO.read(location, signal);
      },
    };
    validate = createTableMetadataValidator(warehouse, fileIO);
    const identifier = { namespace: ['tenant-a'], name: 'events' };
    const handle = {
      metadata: table.metadata,
      metadataLocation: table.metadataLocation,
    };

    await validate(identifier, handle);
    const readsAfterValidation = reads;
    assert.ok(readsAfterValidation >= table.metadata.snapshots.length);
    await validate(identifier, handle);
    assert.equal(reads, readsAfterValidation);
  } finally {
    validate?.dispose?.();
    await rm(directory, { recursive: true, force: true });
  }
});

test('watches validation dependencies reached through a symlink', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-metadata-watch-'));
  const warehouse = join(directory, 'warehouse');
  const realDirectory = join(warehouse, 'tenant-a', 'real');
  const linkedDirectory = join(warehouse, 'tenant-a', 'linked');
  const target = join(realDirectory, 'manifest.avro');
  const dependency = pathToFileURL(join(linkedDirectory, 'manifest.avro')).href;
  const context = {
    warehouse,
    watchLocalFiles: true,
    watchedDependencies: new Map(),
    dirtyDependencies: new Set(),
    unwatchedDependencies: new Set(),
    fileWatchers: new Map(),
    failedWatchDirectories: new Set(),
  };
  try {
    await mkdir(realDirectory, { recursive: true });
    await symlink(realDirectory, linkedDirectory, 'dir');
    await writeFile(target, 'initial');
    await watchValidationDependencies(context, [{
      path: dependency,
      version: '1',
      lastModifiedMs: 1,
    }]);

    await writeFile(target, 'changed');
    await new Promise((resolve) => setTimeout(resolve, 50));
    await settleValidationWatchEvents(context, warehouse);
    assert.ok(context.dirtyDependencies.has(dependency));
  } finally {
    disposeValidationWatchers(context);
    await rm(directory, { recursive: true, force: true });
  }
});

test('pins a symlinked write path before storage opens the file', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-path-race-'));
  const tableRoot = join(directory, 'warehouse', 'tenant-a', 'events');
  const realDirectory = join(tableRoot, 'data');
  const outsideDirectory = join(directory, 'outside');
  const linkedDirectory = join(tableRoot, 'current-data');
  const aliasedFile = pathToFileURL(
    join(linkedDirectory, 'part.parquet'),
  ).href;
  const actualFile = pathToFileURL(
    join(realDirectory, 'part.parquet'),
  ).href;
  const outsideFile = pathToFileURL(
    join(outsideDirectory, 'part.parquet'),
  ).href;
  try {
    await mkdir(realDirectory, { recursive: true });
    await mkdir(outsideDirectory, { recursive: true });
    await symlink(realDirectory, linkedDirectory, 'dir');
    const racingFileIO = {
      ...localFileIO,
      async createWriter(location, signal) {
        await rm(linkedDirectory, { force: true });
        await symlink(outsideDirectory, linkedDirectory, 'dir');
        return await localFileIO.createWriter(location, signal);
      },
    };
    const guarded = scopedPurgeFileIO(racingFileIO, tableRoot);
    const writer = await guarded.createWriter(aliasedFile);
    assert.ok(writer);
    await writer.append(new TextEncoder().encode('payload'));
    await writer.finish();

    assert.equal(
      Buffer.from(await localFileIO.read(actualFile)).toString(),
      'payload',
    );
    await assert.rejects(localFileIO.read(outsideFile));
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('returns stable version data for paths and file URLs', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-file-version-'));
  const filename = join(directory, 'table metadata.json');
  await writeFile(filename, '{"metadata":true}');
  t.after(() => rm(directory, { recursive: true, force: true }));

  const pathVersion = await localFileVersion(filename);
  const urlVersion = await localFileVersion(pathToFileURL(filename).href);
  assert.ok(pathVersion);
  assert.ok(urlVersion);
  assert.equal(pathVersion.version, urlVersion.version);
  assert.equal(pathVersion.lastModifiedMs, urlVersion.lastModifiedMs);
});

test('returns no version for missing files and directories', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-file-version-'));
  t.after(() => rm(directory, { recursive: true, force: true }));

  assert.equal(await localFileVersion(join(directory, 'missing')), undefined);
  assert.equal(await localFileVersion(directory), undefined);
});

test('throws for invalid file URLs and already-aborted requests', async () => {
  await assert.rejects(
    localFileVersion('file://remote-host/private/table'),
    /File URL host/u,
  );

  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(
    localFileVersion('/tmp/table', controller.signal),
    /cancelled/u,
  );
});
