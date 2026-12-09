import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { localFileIO } from 'iceberg-typescript/storage';
import { LocalTable } from 'iceberg-typescript/table';
import {
  createTableMetadataValidator,
} from '../dist/metadata/guard.js';

const identifier = { namespace: ['tenant-a'], name: 'events' };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

test('keeps validated metadata when persistent cache saves fail', async (t) => {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-pending-cache-save-failure-'),
  );
  t.after(() => rm(directory, { recursive: true, force: true }));
  const warehouse = join(directory, 'warehouse');
  let table = await LocalTable.create(
    join(warehouse, 'tenant-a', 'events'),
    schema,
    { formatVersion: 2 },
  );
  table = await table.append([{ id: 1n }]);

  const validator = createTableMetadataValidator(
    warehouse,
    localFileIO,
    100_000,
    {
      async load() { return new Map(); },
      async save() { throw new Error('persistent cache is read-only'); },
    },
  );
  t.after(() => validator.dispose?.());

  await validator(identifier, {
    metadata: table.metadata,
    metadataLocation: table.metadataLocation,
  });
});

test('propagates persistent cache save failures after request cancellation',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-pending-cache-save-cancelled-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const warehouse = join(directory, 'warehouse');
    let table = await LocalTable.create(
      join(warehouse, 'tenant-a', 'events'),
      schema,
      { formatVersion: 2 },
    );
    table = await table.append([{ id: 1n }]);
    const controller = new AbortController();
    const abortReason = new Error('validation request canceled');
    const validator = createTableMetadataValidator(
      warehouse,
      localFileIO,
      100_000,
      {
        async load() { return new Map(); },
        async save() {
          controller.abort(abortReason);
          throw new Error('persistent cache write failed');
        },
      },
    );
    t.after(() => validator.dispose?.());

    await assert.rejects(
      validator(identifier, {
        metadata: table.metadata,
        metadataLocation: table.metadataLocation,
      }, { signal: controller.signal }),
      (error) => error === abortReason,
    );
  });
