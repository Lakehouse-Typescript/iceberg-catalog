import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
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
      getFileVersion: localFileVersion,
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
