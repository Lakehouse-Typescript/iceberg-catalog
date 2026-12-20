import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from 'iceberg-typescript/metadata';
import { encodeManifestList } from 'iceberg-typescript/manifests';
import { createTableMetadataValidator } from '../dist/metadata/guard.js';

test('revalidates changed metadata at the same pointer after a cache hit', async () => {
  const root = 's3://warehouse/analytics/events';
  const list = root + '/metadata/snap-1.avro';
  const metadata = createMetadata(root, {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  }, { formatVersion: 2 });
  metadata.snapshots = [{
    'snapshot-id': 1n,
    'sequence-number': 1n,
    'timestamp-ms': 1,
    'manifest-list': list,
    'schema-id': 0,
    summary: { operation: 'append' },
  }];
  metadata['last-sequence-number'] = 1n;
  metadata['current-snapshot-id'] = 1n;
  const bytes = encodeManifestList(2, 1n, undefined, 1n, []);
  let reads = 0;
  const validate = createTableMetadataValidator('s3://warehouse', {
    async read(path) {
      assert.equal(path, list);
      reads += 1;
      return bytes;
    },
    async getFileVersion() {
      return { version: 'v1', lastModifiedMs: 1 };
    },
  });
  const id = { namespace: ['analytics'], name: 'events' };
  const table = { metadata, metadataLocation: root + '/metadata/v1.json' };
  try {
    await validate(id, table);
    const coldReads = reads;
    assert.ok(coldReads > 0);
    await validate(id, table);
    assert.equal(reads, coldReads);
    metadata.properties['write.data.path'] = 's3://other/foreign';
    await assert.rejects(validate(id, table), { icebergCode: 'ACCESS_DENIED' });
    delete metadata.properties['write.data.path'];
    metadata.snapshots[0]['manifest-list'] = 's3://other/foreign.avro';
    await assert.rejects(validate(id, table), { icebergCode: 'ACCESS_DENIED' });
  } finally {
    validate.dispose();
  }
});

test('reports invalid metadata when the table location is missing', async () => {
  const root = 's3://warehouse/analytics/events';
  const metadata = createMetadata(root, {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  });
  delete metadata.location;
  const validate = createTableMetadataValidator('s3://warehouse', {
    async read() { throw new Error('Unexpected read'); },
  });
  try {
    await assert.rejects(validate(
      { namespace: ['analytics'], name: 'events' },
      { metadata, metadataLocation: root + '/metadata/v1.json' },
    ), { icebergCode: 'INVALID_METADATA' });
  } finally {
    validate.dispose();
  }
});
