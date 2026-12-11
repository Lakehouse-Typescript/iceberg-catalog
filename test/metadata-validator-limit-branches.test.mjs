import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { createMetadata } from 'iceberg-typescript/metadata';
import {
  createTableMetadataValidator,
} from '../dist/metadata/guard.js';
import {
  assertMetadataSnapshotLimit,
} from '../dist/metadata/snapshot-limits.js';

const identifier = { namespace: ['tenant-a'], name: 'events' };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
};

function snapshot(id) {
  return {
    'snapshot-id': BigInt(id),
    'timestamp-ms': id,
    'sequence-number': BigInt(id),
    'manifest-list': `file:///warehouse/metadata/snap-${id}.avro`,
    'schema-id': 0,
    summary: { operation: 'append' },
  };
}

function tableMetadata(tableRoot) {
  return createMetadata(pathToFileURL(tableRoot).href, schema, {
    formatVersion: 2,
  });
}

async function withValidator(t, warehouse) {
  const validate = createTableMetadataValidator(
    warehouse,
    { async read() { throw new Error('snapshot reads are not expected'); } },
    1,
  );
  t.after(() => validate.dispose?.());
  return validate;
}

test('allows missing and boundary-sized snapshot lists', () => {
  assert.doesNotThrow(() => assertMetadataSnapshotLimit(1, {}));
  assert.doesNotThrow(() =>
    assertMetadataSnapshotLimit(1, { snapshots: [] }));
  assert.doesNotThrow(() =>
    assertMetadataSnapshotLimit(1, { snapshots: [{}] }));
});

test('rejects snapshot arrays that exceed the configured validation limit',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-validation-limit-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const warehouse = join(directory, 'warehouse');
    const root = join(warehouse, 'tenant-a', 'events');
    const validate = await withValidator(t, warehouse);
    const metadata = tableMetadata(root);
    metadata.snapshots = [snapshot(1), snapshot(2)];

    await assert.rejects(
      validate(identifier, {
        metadata,
        metadataLocation: pathToFileURL(
          join(root, 'metadata', '00000.metadata.json'),
        ).href,
      }),
      (error) => error.status === 413 &&
        error.errorType === 'PayloadTooLargeException',
    );
  });

test('rechecks the snapshot limit after serializing mutable metadata',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-validation-race-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const warehouse = join(directory, 'warehouse');
    const root = join(warehouse, 'tenant-a', 'events');
    const validate = await withValidator(t, warehouse);
    const metadata = tableMetadata(root);
    const snapshots = [snapshot(1), snapshot(2)];
    let reads = 0;
    Object.defineProperty(metadata, 'snapshots', {
      configurable: true,
      enumerable: true,
      get() {
        reads += 1;
        return reads === 1 ? [] : snapshots;
      },
    });

    await assert.rejects(
      validate(identifier, {
        metadata,
        metadataLocation: pathToFileURL(
          join(root, 'metadata', '00000.metadata.json'),
        ).href,
      }),
      (error) => error.status === 413 &&
        error.errorType === 'PayloadTooLargeException',
    );
    assert.ok(reads >= 3);
  });
