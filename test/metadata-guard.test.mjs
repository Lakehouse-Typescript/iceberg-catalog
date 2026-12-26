import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { IcebergError } from 'iceberg-typescript';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { createMetadata } from 'iceberg-typescript/metadata';
import {
  encodeManifestList,
  readManifestList,
} from 'iceberg-typescript/manifests';
import { localFileIO } from 'iceberg-typescript/storage';
import { LocalTable } from 'iceberg-typescript/table';
import { createTableMetadataValidator } from '../dist/metadata/guard.js';
import { validateTableUpdate } from '../dist/metadata/validation.js';
import { localFileVersion } from '../dist/metadata/local-file-version.js';
import {
  createSnapshotBatches,
  snapshotValidationBatchSize,
} from '../dist/metadata/validation-support.js';
import {
  assertPathsWithin,
  assertTableFilesWithin,
  fileIOWithin,
  scopedPurgeFileIO,
} from '../dist/metadata/path-guard.js';
import {
  disposeValidationWatchers,
  settleValidationWatchEvents,
  watchValidationDependencies,
} from '../dist/metadata/validation-watch.js';
import {
  validatedIndexedTableLocation,
} from '../dist/metadata/validation-location-fallback.js';
import {
  internSnapshotDependencies,
  matchingValidationRecords,
} from '../dist/metadata/validation-records.js';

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

test('missing snapshot files do not bypass path validation or warm its cache',
  async (t) => {
    const warehouse = await mkdtemp(
      join(tmpdir(), 'iceberg-missing-manifest-'),
    );
    t.after(() => rm(warehouse, { recursive: true, force: true }));
    const id = { namespace: ['tenant'], name: 'events' };
    const empty = await LocalTable.create(join(warehouse, 'tenant', 'events'), {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
    }, { formatVersion: 2 });
    const first = await empty.append([{ id: 1n }]);
    const table = await first.append([{ id: 2n }]);
    const broken = table.metadata.snapshots[0];
    const list = broken['manifest-list'];
    const manifests = readManifestList(await localFileIO.read(list));
    await rm(fileURLToPath(list));

    const validate = createTableMetadataValidator(warehouse, localFileIO);
    t.after(() => validate.dispose());
    await validate(id, table, { allowMissingSnapshotFiles: true });
    await assert.rejects(() => validate(id, table), /missing manifest list/u);
    await validateTableUpdate(validate, id, table, first.metadata, undefined);
    await assert.rejects(
      () => validateTableUpdate(validate, id, table, empty.metadata, undefined),
      /missing manifest list/u,
    );

    await writeFile(fileURLToPath(list), encodeManifestList(
      2, broken['snapshot-id'], undefined, broken['sequence-number'],
      manifests.map((manifest) => ({
        ...manifest,
        path: pathToFileURL(join(warehouse, 'other', 'manifest.avro')).href,
      })),
    ));
    await assert.rejects(
      () => validate(id, table, { allowMissingSnapshotFiles: true }),
      { icebergCode: 'ACCESS_DENIED' },
    );
  },
);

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

test('persists successful batches before a later batch fails validation', async () => {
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
    const failedManifestList = pathToFileURL(join(
      tableRoot,
      'metadata',
      'missing-manifest-list.avro',
    )).href;
    const originalManifestLists = metadata.snapshots.map((snapshot) =>
      snapshot['manifest-list']);
    let batches;
    let failedSnapshotIndex = -1;
    for (let index = metadata.snapshots.length - 1; index >= 0; index -= 1) {
      const snapshot = metadata.snapshots[index];
      if (!snapshot) {
        continue;
      }
      snapshot['manifest-list'] = failedManifestList;
      const candidateBatches = createSnapshotBatches(
        metadata,
        metadata.location,
      );
      if (!candidateBatches[0]?.snapshots.includes(snapshot)) {
        failedSnapshotIndex = index;
        batches = candidateBatches;
        break;
      }
      snapshot['manifest-list'] = originalManifestLists[index];
    }
    assert.notEqual(failedSnapshotIndex, -1);
    assert.ok(batches && batches.length > 1);
    assert.ok(!batches[0].snapshots.includes(
      metadata.snapshots[failedSnapshotIndex],
    ));

    const persisted = new Map();
    let saveCalls = 0;
    let resolveBatchSaved;
    let batchSavedTimer;
    const batchSaved = new Promise((resolve, reject) => {
      resolveBatchSaved = resolve;
      batchSavedTimer = setTimeout(() => {
        reject(new Error('The first stable validation batch was not saved'));
      }, 5_000);
    });
    const persistentCache = {
      async load() {
        return new Map();
      },
      async save(entries) {
        saveCalls += 1;
        for (const entry of entries) {
          persisted.set(entry.key, entry.dependencies);
        }
        clearTimeout(batchSavedTimer);
        resolveBatchSaved();
      },
    };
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
      getFileVersion: undefined,
      async read(location, signal) {
        if (location === failedManifestList) {
          resolveFailureReadStarted();
          await failureGate;
          throw new Error('manifest list read failed');
        }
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
    const validation = validate(
      { namespace: ['tenant-a'], name: 'events' },
      { metadata, metadataLocation: table.metadataLocation },
    );
    const validationOutcome = validation.then(
      () => ({ status: 'fulfilled' }),
      (error) => ({ status: 'rejected', error }),
    );

    let batchWaitError;
    try {
      await Promise.all([failureReadStarted, batchSaved]);
      assert.equal(saveCalls, 1);
      assert.deepEqual([...persisted.keys()], [batches[0].key]);
    } catch (error) {
      batchWaitError = error;
    } finally {
      clearTimeout(batchSavedTimer);
      releaseFailure();
    }
    const outcome = await validationOutcome;
    if (batchWaitError) {
      throw batchWaitError;
    }
    assert.equal(outcome.status, 'rejected');
    assert.match(outcome.error.message, /manifest list read failed/u);
    assert.equal(saveCalls, 1);
    assert.deepEqual([...persisted.keys()], [batches[0].key]);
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

test('scopes optional file operations and de-duplicates validation paths', async () => {
  const root = join(tmpdir(), 'iceberg-file-io-scope');
  const metadataPath = join(root, 'metadata', 'table.json');
  const safeMetadataPath = pathToFileURL(metadataPath).href;
  const calls = [];
  const onRead = [];
  const checker = async () => true;
  const signal = new AbortController().signal;
  const fileIO = {
    async read(path, requestSignal) {
      calls.push(['read', path, requestSignal]);
      return Buffer.from('metadata');
    },
    async readRange(path, offset, length, expectedSize, requestSignal) {
      calls.push(['readRange', path, offset, length, expectedSize,
        requestSignal]);
      return Buffer.from('range');
    },
    async size(path, requestSignal) {
      calls.push(['size', path, requestSignal]);
      return 8n;
    },
    async getFileVersion(path, requestSignal) {
      calls.push(['getFileVersion', path, requestSignal]);
      return { version: 'etag', lastModifiedMs: 1 };
    },
    async *listFiles(directory, requestSignal) {
      calls.push(['listFiles', directory, requestSignal]);
      yield { path: metadataPath, version: 'etag' };
    },
  };
  const guarded = fileIOWithin(fileIO, root, (path, bytes) => {
    onRead.push([path, bytes]);
  }, checker);

  assert.equal(Buffer.from(await guarded.read(metadataPath, signal)).toString(),
    'metadata');
  assert.equal(Buffer.from(await guarded.readRange(
    metadataPath,
    0n,
    4,
    8n,
    signal,
  )).toString(), 'range');
  assert.equal(await guarded.size(metadataPath, signal), 8n);
  assert.deepEqual(await guarded.getFileVersion(metadataPath, signal), {
    version: 'etag',
    lastModifiedMs: 1,
  });
  const listed = [];
  for await (const file of guarded.listFiles(root, signal)) {
    listed.push(file.path);
  }
  assert.deepEqual(listed, [metadataPath]);
  assert.equal(calls.length, 5);
  assert.ok(calls.every((call) => call.at(-1) === signal));
  assert.deepEqual(onRead.map(([path, bytes]) => [path, bytes?.toString()]), [
    [safeMetadataPath, 'metadata'],
    [safeMetadataPath, 'range'],
    [safeMetadataPath, undefined],
  ]);

  const minimal = fileIOWithin({
    async read() {
      return Buffer.alloc(0);
    },
  }, root, undefined, checker);
  assert.equal('readRange' in minimal, false);
  assert.equal('size' in minimal, false);
  assert.equal('getFileVersion' in minimal, false);
  assert.equal('listFiles' in minimal, false);

  const validated = [];
  await assertPathsWithin(
    root,
    ['a.parquet', 'a.parquet', 'b.parquet'],
    async (path) => {
      validated.push(path);
      return true;
    },
  );
  assert.equal(validated.length, 4);
  validated.length = 0;
  await assertPathsWithin(
    root,
    new Set(['a.parquet', 'b.parquet']),
    async (path) => {
      validated.push(path);
      return true;
    },
  );
  assert.equal(validated.length, 4);
  await assertTableFilesWithin(root, [], checker);
  await assertTableFilesWithin(root, Array.from(
    { length: 129 },
    (_, index) => `part-${index}.parquet`,
  ), checker);

  const purgeCalls = [];
  const purgeIO = {
    async read() {
      return Buffer.alloc(0);
    },
    async write(path) {
      purgeCalls.push(['write', path]);
    },
    async delete(path) {
      purgeCalls.push(['delete', path]);
    },
    async createWriter(path) {
      purgeCalls.push(['createWriter', path]);
      return {};
    },
    async deleteFiles(paths) {
      const received = [];
      for await (const path of paths) {
        received.push(path);
      }
      purgeCalls.push(['deleteFiles', ...received]);
    },
    async deletePrefix(path) {
      purgeCalls.push(['deletePrefix', path]);
    },
    async deleteFileIfUnchanged(file) {
      purgeCalls.push(['deleteFileIfUnchanged', file.path]);
    },
  };
  const purge = scopedPurgeFileIO(purgeIO, root, checker);
  await purge.write(metadataPath, Buffer.from('data'));
  await purge.delete(metadataPath);
  await purge.createWriter(metadataPath);
  await purge.deleteFiles([metadataPath, join(root, 'data.parquet')]);
  await purge.deletePrefix(join(root, 'metadata'));
  await purge.deleteFileIfUnchanged({ path: metadataPath, version: 'etag' });
  assert.deepEqual(purgeCalls.map(([operation]) => operation), [
    'write',
    'delete',
    'createWriter',
    'deleteFiles',
    'deletePrefix',
    'deleteFileIfUnchanged',
  ]);
  assert.ok(purgeCalls.every((call) => call[1].startsWith('file:')));

  const controller = new AbortController();
  const abortReason = new Error('path checks cancelled');
  controller.abort(abortReason);
  await assert.rejects(
    assertPathsWithin(root, ['a.parquet'], checker, controller.signal),
    (error) => error === abortReason,
  );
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

test('reads and versions the same literal Hadoop file path', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-literal-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'sales%20daily.avro');
  await writeFile(path, 'literal');
  await writeFile(join(root, 'sales daily.avro'), 'decoded');
  const io = fileIOWithin({
    ...localFileIO,
    getFileVersion: localFileVersion,
  }, root);
  const location = 'file:' + path;
  assert.equal(Buffer.from(await io.read(location)).toString(), 'literal');
  assert.deepEqual(
    await io.getFileVersion(location),
    await localFileVersion(path),
  );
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

test('validates indexed table location fallbacks against sibling tables', async () => {
  const warehouse = pathToFileURL(join(tmpdir(), 'iceberg-location-fallback'))
    .href;
  const identifier = { namespace: ['tenant-a'], name: 'events' };
  const indexedLocation = `${warehouse}/tenant-a/events`;
  const otherLocation = `${warehouse}/tenant-a/other`;
  const differentDepth = {
    namespace: ['tenant-a', 'nested'],
    name: 'events',
  };
  const differentPart = { namespace: ['tenant-b'], name: 'events' };
  const otherTable = { namespace: ['tenant-a'], name: 'other' };

  assert.equal(await validatedIndexedTableLocation(
    undefined,
    identifier,
    indexedLocation,
    undefined,
  ), undefined);

  const indexed = await validatedIndexedTableLocation({
    async listTableLocations() {
      return [
        { identifier, location: indexedLocation },
        {
          identifier: { namespace: ['tenant-a'], name: 'other' },
          location: otherLocation,
        },
      ];
    },
  }, identifier, indexedLocation, undefined);
  assert.equal(indexed, indexedLocation);

  await assert.rejects(
    validatedIndexedTableLocation({
      async listTableLocations() {
        return [{
          identifier: { namespace: ['tenant-a'], name: 'other' },
          location: `${indexedLocation}/metadata`,
        }];
      },
    }, identifier, indexedLocation, undefined),
    (error) => error.icebergCode === 'INVALID_METADATA',
  );

  const indexFailure = new Error('location index failed');
  await assert.rejects(
    validatedIndexedTableLocation({
      async listTableLocations() {
        throw indexFailure;
      },
    }, identifier, indexedLocation, undefined),
    (error) => error === indexFailure,
  );

  const scanned = [];
  const fallbackCatalog = {
    async listTableLocations() {
      throw new IcebergError('CATALOG_ALREADY_EXISTS', 'index unavailable');
    },
    async listTables(namespace, options) {
      assert.deepEqual(namespace, identifier.namespace);
      assert.equal(options, undefined);
      return [identifier, otherTable, differentDepth, differentPart];
    },
    async loadTable(table, options) {
      assert.equal(options, undefined);
      scanned.push(table);
      return { metadata: { location: otherLocation } };
    },
  };
  assert.equal(await validatedIndexedTableLocation(
    fallbackCatalog,
    identifier,
    indexedLocation,
    undefined,
  ), undefined);
  assert.deepEqual(scanned, [otherTable, differentDepth, differentPart]);

  await assert.rejects(
    validatedIndexedTableLocation({
      ...fallbackCatalog,
      async listTables() {
        return [{ namespace: ['tenant-a'], name: 'other' }];
      },
      async loadTable() {
        return { metadata: { location: `${indexedLocation}/metadata` } };
      },
    }, identifier, indexedLocation, undefined),
    (error) => error.icebergCode === 'INVALID_METADATA',
  );

  await assert.rejects(
    validatedIndexedTableLocation({
      ...fallbackCatalog,
      async listTables() {
        return [otherTable];
      },
      async loadTable() {
        return { metadata: {} };
      },
    }, identifier, indexedLocation, undefined),
    { status: 503 },
  );

  let fallbackLoadCount = 0;
  await assert.rejects(
    validatedIndexedTableLocation({
      ...fallbackCatalog,
      async listTables() {
        return Array.from({ length: 100_001 }, (_, index) => ({
          namespace: ['tenant-a'],
          name: `other-${index}`,
        }));
      },
      async loadTable(table) {
        fallbackLoadCount += 1;
        return {
          metadata: {
            location: `${warehouse}/tenant-a/${table.name}`,
          },
        };
      },
    }, identifier, indexedLocation, undefined),
    { status: 503 },
  );
  assert.equal(fallbackLoadCount, 100_000);
});

test('reuses matching validation dependencies and ignores stale records', async () => {
  const root = pathToFileURL(join(tmpdir(), 'iceberg-validation-records'))
    .href;
  const path = `${root}/metadata/manifest.avro`;
  const cached = { path, version: 'v1', lastModifiedMs: 1 };
  const context = { validationDependencyPool: new Map([[path, cached]]) };
  const reused = internSnapshotDependencies(context, [{ ...cached }]);
  assert.strictEqual(reused[0], cached);

  const updated = { path, version: 'v2', lastModifiedMs: 2 };
  assert.strictEqual(
    internSnapshotDependencies(context, [updated])[0],
    updated,
  );
  assert.strictEqual(context.validationDependencyPool.get(path), updated);

  const another = { path: `${root}/metadata/other.avro`, version: 'v1',
    lastModifiedMs: 1 };
  internSnapshotDependencies(context, [another]);
  assert.strictEqual(context.validationDependencyPool.get(another.path),
    another);

  const records = new Map([
    ['empty', { snapshotCount: 0, dependencies: [] }],
    ['current', { snapshotCount: 1, dependencies: [cached] }],
    ['stale', {
      snapshotCount: 1,
      dependencies: [{ ...cached, version: 'old' }],
    }],
  ]);
  const matching = await matchingValidationRecords({
    async getFileVersion() {
      return { version: 'v1', lastModifiedMs: 1 };
    },
  }, root, records, undefined, async () => true);
  assert.deepEqual(matching.keys, new Set(['current']));
  assert.equal(matching.versions.get(path).version, 'v1');

  const unavailable = await matchingValidationRecords({
    async getFileVersion() {
      return undefined;
    },
  }, root, records, undefined, async () => true);
  assert.deepEqual(unavailable.keys, new Set());
  assert.deepEqual(unavailable.versions, new Map());
});
