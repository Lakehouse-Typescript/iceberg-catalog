import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import test from 'node:test';
import { bearerToken, createPostgreSQLCatalogServer } from '../dist/index.js';

const token = 'postgres-catalog-test-token-0123456789abcdef0123456789';
const connectionString = process.env.ICEBERG_TEST_POSTGRES_URL;

test('serves REST and SQL requests from PostgreSQL', {
  skip: connectionString === undefined,
}, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-postgres-test-'));
  const pool = new Pool({ connectionString, max: 1 });
  let server;
  t.after(async () => {
    await server?.close();
    await pool.end();
    await rm(directory, { recursive: true, force: true });
  });
  server = await createPostgreSQLCatalogServer({
    pool,
    warehouse: join(directory, 'warehouse'),
    name: `catalog-${randomUUID()}`,
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  const base = `http://127.0.0.1:${address.port}`;
  const headers = {
    authorization: `Bearer ${token}`,
    'content-type': 'application/json',
  };
  const namespace = await fetch(`${base}/v1/namespaces`, {
    method: 'POST',
    headers,
    body: JSON.stringify({ namespace: ['analytics'], properties: {} }),
  });
  assert.equal(namespace.status, 200);

  const table = await fetch(`${base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers,
    body: JSON.stringify({
      name: 'events',
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
    }),
  });
  assert.equal(table.status, 200);
  const events = await table.json();

  const metrics = await fetch(`${base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers,
    body: JSON.stringify({
      name: 'metrics',
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
    }),
  });
  assert.equal(metrics.status, 200);
  const metricsTable = await metrics.json();

  const config = await fetch(`${base}/v1/config`, { headers })
    .then((response) => response.json());
  assert.ok(config.endpoints.includes('POST /v1/{prefix}/transactions/commit'));
  const transaction = await fetch(`${base}/v1/transactions/commit`, {
    method: 'POST',
    headers,
    body: JSON.stringify({
      'table-changes': [
        {
          identifier: { namespace: ['analytics'], name: 'events' },
          requirements: [{
            type: 'assert-table-uuid',
            uuid: events.metadata['table-uuid'],
          }],
          updates: [{
            action: 'set-properties',
            updates: { 'transaction.marker': 'events' },
          }],
        },
        {
          identifier: { namespace: ['analytics'], name: 'metrics' },
          requirements: [{
            type: 'assert-table-uuid',
            uuid: metricsTable.metadata['table-uuid'],
          }],
          updates: [{
            action: 'set-properties',
            updates: { 'transaction.marker': 'metrics' },
          }],
        },
      ],
    }),
  });
  assert.equal(transaction.status, 204);

  for (const [name, marker] of [['events', 'events'], ['metrics', 'metrics']]) {
    const loaded = await fetch(
      `${base}/v1/namespaces/analytics/tables/${name}`,
      { headers },
    );
    assert.equal(loaded.status, 200);
    assert.equal(
      (await loaded.json()).metadata.properties['transaction.marker'],
      marker,
    );
  }

  const query = await fetch(`${base}/v1/sql`, {
    method: 'POST',
    headers,
    body: JSON.stringify({
      query: 'SELECT * FROM events',
      namespace: ['analytics'],
    }),
  });
  assert.equal(query.status, 200);
  assert.deepEqual((await query.json()).rows, []);

  const beforeCheck = await fetch(
    `${base}/v1/namespaces/analytics/tables/events`,
    { headers },
  ).then((response) => response.json());
  const checkOnlyTransaction = await fetch(
    `${base}/v1/transactions/commit`,
    {
      method: 'POST',
      headers,
      body: JSON.stringify({
        'table-changes': [{
          identifier: { namespace: ['analytics'], name: 'events' },
          requirements: [{
            type: 'assert-table-uuid',
            uuid: events.metadata['table-uuid'],
          }],
          updates: [],
        }],
      }),
    },
  );
  assert.equal(checkOnlyTransaction.status, 204);
  const afterCheck = await fetch(
    `${base}/v1/namespaces/analytics/tables/events`,
    { headers },
  ).then((response) => response.json());
  assert.equal(
    afterCheck['metadata-location'],
    beforeCheck['metadata-location'],
  );

  await t.test('keeps unregistered table storage reserved until registration',
    async () => {
      const unregister = await fetch(
        `${base}/v1/namespaces/analytics/tables/events/unregister`,
        { method: 'POST', headers },
      );
      assert.equal(unregister.status, 200);

      const competingStage = await fetch(
        `${base}/v1/namespaces/analytics/tables`,
        {
          method: 'POST',
          headers,
          body: JSON.stringify({
            name: 'competing',
            location: afterCheck.metadata.location,
            'stage-create': true,
            schema: {
              type: 'struct',
              'schema-id': 0,
              fields: [{
                id: 1,
                name: 'id',
                required: false,
                type: 'long',
              }],
            },
          }),
        },
      );
      assert.equal(competingStage.status, 409);

      const registered = await fetch(
        `${base}/v1/namespaces/analytics/register`,
        {
          method: 'POST',
          headers,
          body: JSON.stringify({
            name: 'events',
            'metadata-location': afterCheck['metadata-location'],
          }),
        },
      );
      assert.equal(registered.status, 200);
      assert.equal(
        (await registered.json()).metadata['table-uuid'],
        afterCheck.metadata['table-uuid'],
      );
    });
});
