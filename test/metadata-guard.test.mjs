import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { createMetadata } from 'iceberg-typescript/metadata';
import { createTableMetadataValidator } from '../dist/metadata-guard.js';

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
