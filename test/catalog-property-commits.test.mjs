import assert from 'node:assert/strict';
import { rm } from 'node:fs/promises';
import test from 'node:test';
import { createMetadata } from 'iceberg-typescript/metadata';
import {
  applyTableCommitIfChanged,
} from '../dist/catalog/rest/commit-properties.js';
import { createNamespace, startBackendServer } from './server/support.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
};

test('preserves metadata for property updates that cancel out', () => {
  const base = createMetadata('s3://warehouse/ns/table', schema, {
    properties: { owner: 'team' },
  });
  const updates = [
    { action: 'set-properties', updates: { owner: 'other', temporary: 'x' } },
    { action: 'remove-properties', removals: ['temporary', 'missing'] },
    { action: 'set-properties', updates: { owner: 'team' } },
  ];
  assert.equal(applyTableCommitIfChanged(base, [], updates), undefined);
  assert.throws(() => applyTableCommitIfChanged(base, [
    { type: 'assert-table-uuid', uuid: 'different' },
  ], updates), { icebergCode: 'COMMIT_CONFLICT' });
  const changed = applyTableCommitIfChanged(base, [], [
    { action: 'set-properties', updates: { owner: 'other' } },
  ]);
  assert.notEqual(changed, base);
  assert.equal(changed.properties.owner, 'other');
  assert.equal(base.properties.owner, 'team');
});

test('keeps unchanged REST commits on the existing metadata pointer', async (t) => {
  const app = await startBackendServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const post = (path, body) => fetch(app.base + path, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify(body),
  });
  const tables = '/v1/namespaces/analytics/tables';
  const created = await post(tables, {
    name: 'events', schema, properties: { owner: 'team' },
  });
  assert.equal(created.status, 200);
  const first = await created.json();
  let writes = 0;
  const commit = app.catalog.commitTableMetadata.bind(app.catalog);
  app.catalog.commitTableMetadata = (...args) => {
    writes += 1;
    return commit(...args);
  };
  const update = (requirements, updates) => post(tables + '/events', {
    requirements, updates,
  });
  const unchanged = await update([], [
    { action: 'set-properties', updates: { owner: 'team' } },
    { action: 'remove-properties', removals: ['missing'] },
  ]);
  assert.equal(unchanged.status, 200);
  assert.equal((await unchanged.json())['metadata-location'],
    first['metadata-location']);
  assert.equal(writes, 0);
  const empty = await update([], []);
  assert.equal(empty.status, 200);
  assert.equal((await empty.json())['metadata-location'],
    first['metadata-location']);
  assert.equal(writes, 0);
  const conflict = await update([
    { type: 'assert-table-uuid', uuid: 'different' },
  ], [{ action: 'set-properties', updates: { owner: 'team' } }]);
  assert.equal(conflict.status, 409);
  assert.equal(writes, 0);
  const changed = await update([], [
    { action: 'set-properties', updates: { owner: 'other' } },
  ]);
  assert.equal(changed.status, 200);
  assert.notEqual((await changed.json())['metadata-location'],
    first['metadata-location']);
  assert.equal(writes, 1);
});

test('includes unchanged tables in atomic transaction checks', async (t) => {
  const app = await startBackendServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const post = (path, body) => fetch(app.base + path, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify(body),
  });
  const tables = '/v1/namespaces/analytics/tables';
  for (const name of ['events', 'orders']) {
    const response = await post(tables, {
      name, schema, properties: { owner: 'team' },
    });
    assert.equal(response.status, 200);
    await response.arrayBuffer();
  }
  const commit = app.catalog.commitTableMetadataTransaction.bind(app.catalog);
  let entries;
  app.catalog.commitTableMetadataTransaction = (changes, options) => {
    entries = changes;
    return commit(changes, options);
  };
  const response = await post('/v1/transactions/commit', {
    'table-changes': ['events', 'orders'].map((name) => ({
      identifier: { namespace: ['analytics'], name },
      requirements: [],
      updates: [{ action: 'set-properties', updates: {
        owner: name === 'events' ? 'team' : 'other',
      } }],
    })),
  });
  assert.equal(response.status, 204);
  assert.equal(entries.length, 2);
  assert.equal(Object.hasOwn(entries[0], 'metadata'), false);
  assert.equal(entries[1].metadata.properties.owner, 'other');

  const eventId = { namespace: ['analytics'], name: 'events' };
  app.catalog.commitTableMetadataTransaction = async (changes, options) => {
    const current = await app.catalog.loadTable(eventId);
    await app.catalog.commitTableMetadata(eventId, current.metadataLocation, {
      ...current.metadata,
      properties: { ...current.metadata.properties, owner: 'concurrent' },
    });
    return commit(changes, options);
  };
  const conflicted = await post('/v1/transactions/commit', {
    'table-changes': ['events', 'orders'].map((name) => ({
      identifier: { namespace: ['analytics'], name },
      requirements: [],
      updates: [{ action: 'set-properties', updates: {
        owner: name === 'events' ? 'team' : 'new',
      } }],
    })),
  });
  assert.equal(conflicted.status, 409);
  const orders = await app.catalog.loadTable({
    namespace: ['analytics'], name: 'orders',
  });
  assert.equal(orders.metadata.properties.owner, 'other');
});

test('merges concurrent unconditional property updates', async (t) => {
  const app = await startBackendServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const tables = '/v1/namespaces/analytics/tables';
  const post = (path, body) => fetch(app.base + path, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify(body),
  });
  const created = await post(tables, { name: 'events', schema });
  assert.equal(created.status, 200);
  await created.arrayBuffer();
  const responses = await Promise.all(Array.from({ length: 16 }, (_, index) =>
    post(tables + '/events', {
      requirements: [],
      updates: [{
        action: 'set-properties',
        updates: { [`key-${index}`]: String(index) },
      }],
    })));
  for (const response of responses) {
    assert.equal(response.status, 200);
    await response.arrayBuffer();
  }
  const table = await app.catalog.loadTable({
    namespace: ['analytics'],
    name: 'events',
  });
  for (let index = 0; index < 16; index += 1) {
    assert.equal(
      table.metadata.properties[`key-${index}`],
      String(index),
    );
  }
});
