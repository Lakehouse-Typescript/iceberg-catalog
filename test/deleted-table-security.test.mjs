import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { stringifyIcebergJson } from 'iceberg-typescript';
import { createMetadata } from 'iceberg-typescript/metadata';
import {
  assertNoDeletedTableLocationOverlap,
  deletedTabularStorageLocation,
} from '../dist/catalog/rest/deleted-table-location-security.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

test('checks deleted table locations and safely follows paginated results', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-deleted-locations-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const warehouse = join(directory, 'warehouse');
  const deletedRoot = pathToFileURL(join(warehouse, 'old-table')).href;
  const newRoot = pathToFileURL(join(warehouse, 'new-table')).href;
  const signal = new AbortController().signal;

  await assertNoDeletedTableLocationOverlap({ warehouse }, undefined, newRoot,
    undefined, signal);
  await assert.rejects(
    assertNoDeletedTableLocationOverlap({
      warehouse,
      softDeleteTabular() {},
    }, undefined, newRoot, undefined, signal),
    { status: 501 },
  );
  await assert.rejects(
    assertNoDeletedTableLocationOverlap({ warehouse }, undefined, newRoot,
      undefined, signal, true),
    { status: 501 },
  );

  const overlappingCatalog = {
    name: 'deleted-overlap-test',
    warehouse,
    async listDeletedTabularsPage() {
      return { values: [], nextPageToken: null };
    },
    async listDeletedTabularsOverlappingLocations({ locations }) {
      assert.deepEqual(locations, [
        newRoot,
        `${deletedRoot}/metadata/new.json`,
      ]);
      return [{ type: 'view', location: newRoot }];
    },
  };
  await assertNoDeletedTableLocationOverlap(
    overlappingCatalog,
    undefined,
    newRoot,
    `${deletedRoot}/metadata/new.json`,
    signal,
  );
  overlappingCatalog.listDeletedTabularsOverlappingLocations = async () => [
    { type: 'table', location: deletedRoot },
  ];
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      overlappingCatalog,
      undefined,
      newRoot,
      `${deletedRoot}/metadata/new.json`,
      signal,
    ),
    { status: 400 },
  );
  overlappingCatalog.listDeletedTabularsOverlappingLocations = async () => {
    throw new Error('overlap lookup unavailable');
  };
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      overlappingCatalog,
      undefined,
      newRoot,
      undefined,
      signal,
    ),
    { status: 503 },
  );

  const tooManyDeletedTables = new Array(100_001).fill({
    type: 'table',
    location: deletedRoot,
  });
  overlappingCatalog.listDeletedTabularsOverlappingLocations = async () =>
    tooManyDeletedTables;
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      overlappingCatalog,
      undefined,
      newRoot,
      undefined,
      signal,
    ),
    { status: 503 },
  );
  overlappingCatalog.listDeletedTabularsOverlappingLocations = async () =>
    undefined;
  overlappingCatalog.listDeletedTabularsPage = async () => ({
    values: tooManyDeletedTables,
    nextPageToken: null,
  });
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      overlappingCatalog,
      undefined,
      newRoot,
      undefined,
      signal,
    ),
    { status: 503 },
  );

  const malformedLocationCatalog = {
    name: 'malformed-location-test',
    warehouse: 's3://bucket/warehouse',
    async listDeletedTabularsPage() {
      return { values: [], nextPageToken: null };
    },
    async listDeletedTabularsOverlappingLocations() {
      return [{ type: 'table', location: 's3://bucket/warehouse/old' }];
    },
  };
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      malformedLocationCatalog,
      undefined,
      null,
      undefined,
      signal,
    ),
    { status: 503 },
  );

  const requestedTokens = [];
  const catalog = {
    name: 'deleted-location-test',
    warehouse,
    async listDeletedTabularsPage({ pageToken }) {
      requestedTokens.push(pageToken);
      return pageToken === ''
        ? {
          values: [{ type: 'view', location: deletedRoot }],
          nextPageToken: 'next',
        }
        : { values: [], nextPageToken: null };
    },
  };
  await assertNoDeletedTableLocationOverlap(
    catalog,
    undefined,
    newRoot,
    undefined,
    signal,
  );
  assert.deepEqual(requestedTokens, ['', 'next']);

  catalog.listDeletedTabularsOverlappingLocations = async () => undefined;
  catalog.listDeletedTabularsPage = async () => ({
    values: [],
    nextPageToken: null,
  });
  await assertNoDeletedTableLocationOverlap(
    catalog,
    undefined,
    newRoot,
    undefined,
    signal,
  );

  catalog.listDeletedTabularsPage = async () => ({
    values: [{ type: 'table', location: deletedRoot }],
    nextPageToken: null,
  });
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      catalog,
      undefined,
      deletedRoot,
      undefined,
      signal,
    ),
    { status: 400 },
  );
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      catalog,
      undefined,
      newRoot,
      `${deletedRoot}/metadata/new.json`,
      signal,
    ),
    { status: 400 },
  );

  catalog.listDeletedTabularsPage = async () => {
    throw new Error('deleted table listing unavailable');
  };
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      catalog,
      undefined,
      newRoot,
      undefined,
      signal,
    ),
    { status: 503 },
  );

  const controller = new AbortController();
  const abortReason = new Error('deleted table listing cancelled');
  catalog.listDeletedTabularsPage = async () => {
    controller.abort(abortReason);
    throw new Error('listing stopped');
  };
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      catalog,
      undefined,
      newRoot,
      undefined,
      controller.signal,
    ),
    (error) => error === abortReason,
  );

  const listingError = new Error('listing error');
  const signalWithoutReason = {
    aborted: false,
    reason: undefined,
    throwIfAborted() {},
  };
  catalog.listDeletedTabularsPage = async () => {
    signalWithoutReason.aborted = true;
    throw listingError;
  };
  await assert.rejects(
    assertNoDeletedTableLocationOverlap(
      catalog,
      undefined,
      newRoot,
      undefined,
      signalWithoutReason,
    ),
    (error) => error === listingError,
  );

  for (const tokenSequence of [[''], ['cursor', 'cursor'], [
    'cursor', 'next', 'cursor',
  ]]) {
    let calls = 0;
    catalog.listDeletedTabularsPage = async () => {
      const nextPageToken = tokenSequence[calls];
      calls += 1;
      return { values: [], nextPageToken };
    };
    await assert.rejects(
      assertNoDeletedTableLocationOverlap(
        catalog,
        undefined,
        newRoot,
        undefined,
        signal,
      ),
      { status: 503 },
    );
  }
});

test('validates stored deleted locations and metadata fallback paths', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-deleted-metadata-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const warehouse = join(directory, 'warehouse');
  const tableRoot = pathToFileURL(join(warehouse, 'old-table')).href;
  const metadataLocation = `${tableRoot}/metadata/00000.metadata.json`;
  const signal = new AbortController().signal;

  assert.equal(await deletedTabularStorageLocation({}, warehouse, {
    type: 'table',
    location: tableRoot,
    metadataLocation,
  }, signal), tableRoot);
  await assert.rejects(
    deletedTabularStorageLocation({}, warehouse, {
      type: 'table',
      location: '',
      metadataLocation: '',
    }, signal),
    { status: 501 },
  );
  await assert.rejects(
    deletedTabularStorageLocation({}, warehouse, {
      type: 'table',
      location: pathToFileURL(join(directory, 'outside-table')).href,
    }, signal),
    { status: 503 },
  );

  const metadata = createMetadata(tableRoot, schema, { formatVersion: 2 });
  const bytes = Buffer.from(stringifyIcebergJson(metadata));
  const fileIO = {
    async size() {
      return BigInt(bytes.byteLength);
    },
    async readRange(_location, offset, length, expectedSize) {
      assert.equal(offset, 0n);
      assert.equal(length, bytes.byteLength);
      assert.equal(expectedSize, BigInt(bytes.byteLength));
      return bytes.subarray(Number(offset), Number(offset) + length);
    },
  };
  assert.equal(await deletedTabularStorageLocation(fileIO, warehouse, {
    type: 'table',
    metadataLocation,
  }, signal), tableRoot);

  await assert.rejects(
    deletedTabularStorageLocation({
      async size() {
        return 64n * 1024n * 1024n + 1n;
      },
      async readRange() {
        assert.fail('oversized metadata should not be read');
      },
    }, warehouse, {
      type: 'table',
      metadataLocation,
    }, signal),
    { status: 503 },
  );

  await assert.rejects(
    deletedTabularStorageLocation({
      async read() {
        assert.fail('metadata without a size should not be read');
      },
    }, warehouse, {
      type: 'table',
      metadataLocation,
    }, signal),
    { status: 503 },
  );

  const oversizedBytes = new Uint8Array(64 * 1024 * 1024 + 1);
  await assert.rejects(
    deletedTabularStorageLocation({
      async size() {
        return 1n;
      },
      async readRange() {
        return oversizedBytes;
      },
    }, warehouse, {
      type: 'table',
      metadataLocation,
    }, signal),
    { status: 503 },
  );

  await assert.rejects(
    deletedTabularStorageLocation({
      async size() {
        return BigInt(bytes.byteLength);
      },
      async read() {
        assert.fail('metadata without a range reader should not be read');
      },
    }, warehouse, {
      type: 'table',
      metadataLocation,
    }, signal),
    { status: 503 },
  );

  const controller = new AbortController();
  const abortReason = new Error('metadata validation cancelled');
  const failedRead = {
    async size() {
      return 1n;
    },
    async readRange() {
      controller.abort(abortReason);
      throw new Error('storage read failed');
    },
  };
  await assert.rejects(
    deletedTabularStorageLocation(failedRead, warehouse, {
      type: 'table',
      metadataLocation,
    }, controller.signal),
    (error) => error === abortReason,
  );
});
