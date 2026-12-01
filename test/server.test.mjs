import assert from 'node:assert/strict';
import { access, mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { request as httpRequest, Agent } from 'node:http';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import { createMetadata } from 'iceberg-typescript/metadata';
import { SQLiteCatalog } from 'iceberg-typescript/sql';
import {
  bearerToken,
  createIcebergServer,
  createSQLiteCatalogServer,
} from '../dist/index.js';

const token = 'catalog-test-token';

async function startServer(options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-test-'));
  const warehouse = join(directory, 'warehouse');
  const server = await createSQLiteCatalogServer({
    database: join(directory, 'catalog.sqlite'),
    warehouse,
    authenticate: bearerToken(token),
    logger: () => {},
    ...options,
  });
  const address = await server.listen(0, '127.0.0.1');
  return {
    directory,
    warehouse,
    server,
    base: `http://127.0.0.1:${address.port}`,
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
  };
}

async function createNamespace(base, headers, namespace) {
  return fetch(`${base}/v1/namespaces`, {
    method: 'POST',
    headers,
    body: JSON.stringify({ namespace, properties: { owner: 'test' } }),
  });
}

test('requires a bearer token and rejects a rebound Host header', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const unauthorized = await fetch(`${app.base}/v1/config`);
  assert.equal(unauthorized.status, 401);
  assert.equal(
    unauthorized.headers.get('www-authenticate'),
    'Bearer realm="iceberg-catalog"',
  );

  const port = Number(new URL(app.base).port);
  const rawResponse = await new Promise((resolve, reject) => {
    const socket = connect(port, '127.0.0.1');
    const chunks = [];
    socket.on('data', (chunk) => chunks.push(chunk));
    socket.once('error', reject);
    socket.once('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    socket.once('connect', () => socket.write(
      'GET /v1/config HTTP/1.1\r\n' +
        'Host: attacker.example\r\n' +
        `Authorization: Bearer ${token}\r\n` +
        'Connection: close\r\n\r\n',
    ));
  });
  assert.match(rawResponse, /^HTTP\/1\.1 421 /u);
  assert.match(rawResponse, /MisdirectedRequestException/u);
});

test('requires JSON and returns the stored namespace properties', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const unsupported = await fetch(`${app.base}/v1/namespaces`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'text/plain' },
    body: 'namespace=private',
  });
  assert.equal(unsupported.status, 415);
  assert.equal(
    (await unsupported.json()).error.type,
    'UnsupportedMediaTypeException',
  );

  const created = await createNamespace(app.base, app.headers, ['analytics']);
  assert.equal(created.status, 200);
  const body = await created.json();
  assert.equal(body.properties.owner, 'test');
  assert.equal(
    body.properties.location,
    pathToFileURL(join(app.warehouse, 'analytics')).href,
  );
});

test('confines and separates table locations', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const createTable = (name, location) => fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name, schema, location }),
    },
  );

  const external = await createTable(
    'external',
    join(app.directory, 'outside'),
  );
  assert.equal(external.status, 403);

  const location = join(app.warehouse, 'analytics', 'custom', 'events');
  const created = await createTable('events', location);
  assert.equal(created.status, 200);
  assert.equal(
    (await created.json()).config['table-location'],
    pathToFileURL(location).href,
  );

  const overlapping = await createTable('other', location);
  assert.equal(overlapping.status, 409);
  assert.equal((await overlapping.json()).error.type, 'AlreadyExistsException');
});

test('keeps namespace locations consistent with table roots', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  await createNamespace(app.base, app.headers, ['empty']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const created = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'events', schema }),
    },
  );
  assert.equal(created.status, 200);
  const oldLocation = pathToFileURL(join(app.warehouse, 'analytics')).href;
  const movedWithTable = await fetch(
    `${app.base}/v1/namespaces/analytics/properties`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        updates: {
          location: pathToFileURL(join(app.warehouse, 'relocated')).href,
        },
      }),
    },
  );
  assert.equal(movedWithTable.status, 409);
  const analytics = await fetch(
    `${app.base}/v1/namespaces/analytics`,
    { headers: app.headers },
  ).then((response) => response.json());
  assert.equal(analytics.properties.location, oldLocation);

  const newLocation = join(app.warehouse, 'custom-namespaces', 'empty');
  const movedEmpty = await fetch(
    `${app.base}/v1/namespaces/empty/properties`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        updates: { location: pathToFileURL(newLocation).href },
      }),
    },
  );
  assert.equal(movedEmpty.status, 200);
  const newTable = await fetch(
    `${app.base}/v1/namespaces/empty/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'events', schema }),
    },
  );
  assert.equal(newTable.status, 200);
  assert.equal(
    (await newTable.json()).config['table-location'],
    pathToFileURL(join(newLocation, 'table-events')).href,
  );
});

test('keeps table metadata and data write paths inside the table root', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const create = (name, properties) => fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name, schema, properties }),
    },
  );
  const outsideData = join(app.directory, 'outside-data');
  const escapedCreate = await create('escaped-create', {
    'write.data.path': outsideData,
  });
  assert.equal(escapedCreate.status, 403);

  const created = await create('safe', {
    'write.metadata.path': 'custom-metadata',
    'write.data.path': 'custom-data',
  });
  assert.equal(created.status, 200);
  const response = await created.json();
  const metadata = response.metadata;
  const root = fileURLToPath(response.config['table-location']);
  assert.equal(
    metadata.properties['write.metadata.path'],
    pathToFileURL(join(root, 'custom-metadata')).href,
  );

  const escapedCommit = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/safe`,
    {
      method: 'POST',
      headers: app.headers,
      body: stringifyIcebergJson({
        requirements: [{
          type: 'assert-table-uuid',
          uuid: metadata['table-uuid'],
        }],
        updates: [{
          action: 'set-properties',
          updates: {
            'write.metadata.path': join(app.directory, 'outside-meta'),
          },
        }],
      }),
    },
  );
  assert.equal(escapedCommit.status, 403);
  await assert.rejects(access(join(app.directory, 'outside-meta')));

  const afterRejectedCommit = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/safe`,
    { headers: app.headers },
  ).then((result) => result.json());
  assert.equal(
    afterRejectedCommit.metadata.properties['write.metadata.path'],
    pathToFileURL(join(root, 'custom-metadata')).href,
  );

  const escapedSqlProperty = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      query:
        "ALTER TABLE analytics.safe SET TBLPROPERTIES " +
        "('write.object-storage.path'='file:///tmp/escaped-table')",
      mode: 'execute',
      namespace: ['analytics'],
    }),
  });
  assert.equal(escapedSqlProperty.status, 403);
  const afterRejectedSqlUpdate = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/safe`,
    { headers: app.headers },
  ).then((result) => result.json());
  assert.equal(
    afterRejectedSqlUpdate.metadata.properties['write.object-storage.path'],
    undefined,
  );

  const inserted = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      query: 'INSERT INTO analytics.safe VALUES (42)',
      mode: 'execute',
      namespace: ['analytics'],
    }),
  });
  assert.equal(inserted.status, 200);
  await access(join(root, 'custom-data'));
  await assert.rejects(access(outsideData));
});

test('keeps unrelated table creation available when metadata is unreadable', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const first = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ name: 'broken', schema }),
  }).then((response) => response.json());
  await rm(fileURLToPath(first['metadata-location']));

  const next = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ name: 'next', schema }),
  });
  if (typeof SQLiteCatalog.prototype.listTableLocations === 'function') {
    assert.equal(next.status, 200);
    assert.ok((await next.json()).metadata);
  } else {
    assert.equal(next.status, 503);
    assert.equal((await next.json()).error.type, 'ServiceUnavailableException');
  }

  const dropped = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/broken`,
    { method: 'DELETE', headers: app.headers },
  );
  assert.equal(dropped.status, 204);
});

test('supports table HEAD checks advertised by the REST catalog', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const config = await fetch(`${app.base}/v1/config`, { headers: app.headers })
    .then((response) => response.json());
  assert.ok(config.endpoints.includes(
    'HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  ));
  const created = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      name: 'events',
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
    }),
  });
  assert.equal(created.status, 200);

  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
  const etag = loaded.headers.get('etag');
  assert.ok(etag);
  const unchanged = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: { ...app.headers, 'if-none-match': etag } },
  );
  assert.equal(unchanged.status, 304);
  assert.equal(unchanged.headers.get('etag'), etag);
  assert.equal(await unchanged.text(), '');

  const exists = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { method: 'HEAD', headers: app.headers },
  );
  assert.equal(exists.status, 204);
  assert.equal(await exists.text(), '');

  const missing = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/missing`,
    { method: 'HEAD', headers: app.headers },
  );
  assert.equal(missing.status, 404);
});

test('loads all snapshots by default and refs only on request', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const sql = async (query) => fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ query, mode: 'execute', namespace: ['analytics'] }),
  });
  assert.equal((await sql('CREATE TABLE events (id BIGINT)')).status, 200);
  assert.equal((await sql('INSERT INTO events VALUES (1)')).status, 200);
  assert.equal((await sql('INSERT INTO events VALUES (2)')).status, 200);

  const allResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: app.headers },
  );
  assert.equal(allResponse.status, 200);
  const all = parseIcebergJson(await allResponse.text()).metadata;
  assert.ok(all.snapshots.length >= 2);

  const refsResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events?snapshots=refs`,
    { headers: app.headers },
  );
  assert.equal(refsResponse.status, 200);
  const refs = parseIcebergJson(await refsResponse.text()).metadata;
  const referencedIds = new Set(
    Object.values(refs.refs).map((reference) =>
      String(reference['snapshot-id'])),
  );
  referencedIds.add(String(refs['current-snapshot-id']));
  assert.ok(refs.snapshots.length < all.snapshots.length);
  assert.ok(refs.snapshots.every((snapshot) =>
    referencedIds.has(String(snapshot['snapshot-id']))));

  const invalidMode = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events?snapshots=latest`,
    { headers: app.headers },
  );
  assert.equal(invalidMode.status, 400);
});

test('commits REST table transactions atomically', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const create = async (name) => {
    const response = await fetch(
      `${app.base}/v1/namespaces/analytics/tables`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify({ name, schema }),
      },
    );
    assert.equal(response.status, 200);
    return (await response.json()).metadata['table-uuid'];
  };
  const eventsUuid = await create('events');
  const metricsUuid = await create('metrics');
  const config = await fetch(`${app.base}/v1/config`, { headers: app.headers })
    .then((response) => response.json());
  assert.ok(config.endpoints.includes('POST /v1/{prefix}/transactions/commit'));

  const changes = (metricsUuidRequirement = metricsUuid) => [
    {
      identifier: { namespace: ['analytics'], name: 'events' },
      requirements: [{ type: 'assert-table-uuid', uuid: eventsUuid }],
      updates: [{
        action: 'set-properties',
        updates: { 'transaction.marker': 'events' },
      }],
    },
    {
      identifier: { namespace: ['analytics'], name: 'metrics' },
      requirements: [{
        type: 'assert-table-uuid',
        uuid: metricsUuidRequirement,
      }],
      updates: [{
        action: 'set-properties',
        updates: { 'transaction.marker': 'metrics' },
      }],
    },
  ];
  const committed = await fetch(`${app.base}/v1/transactions/commit`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ 'table-changes': changes() }),
  });
  assert.equal(committed.status, 204);

  const rejected = await fetch(`${app.base}/v1/transactions/commit`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ 'table-changes': changes('wrong-uuid') }),
  });
  assert.equal(rejected.status, 409);
  const loadProperties = async (name) => {
    const response = await fetch(
      `${app.base}/v1/namespaces/analytics/tables/${name}`,
      { headers: app.headers },
    );
    assert.equal(response.status, 200);
    return parseIcebergJson(await response.text()).metadata.properties;
  };
  const eventsProperties = await loadProperties('events');
  const metricsProperties = await loadProperties('metrics');
  assert.equal(eventsProperties['transaction.marker'], 'events');
  assert.equal(metricsProperties['transaction.marker'], 'metrics');
});

test('publishes a staged table with an assert-create commit', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const stagedResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'staged', schema, 'stage-create': true }),
    },
  );
  assert.equal(stagedResponse.status, 200);
  const staged = await stagedResponse.json();
  const beforeCommit = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    { headers: app.headers },
  ).then((response) => response.json());
  assert.deepEqual(beforeCommit.identifiers, []);

  const metadata = staged.metadata;
  const updates = [
    { action: 'assign-uuid', uuid: metadata['table-uuid'] },
    { action: 'add-schema', schema: metadata.schemas[0] },
    { action: 'set-current-schema', 'schema-id': -1 },
    { action: 'add-spec', spec: metadata['partition-specs'][0] },
    { action: 'set-default-spec', 'spec-id': -1 },
    {
      action: 'add-sort-order',
      'sort-order': metadata['sort-orders'][0],
    },
    { action: 'set-default-sort-order', 'sort-order-id': -1 },
    { action: 'set-location', location: metadata.location },
    { action: 'set-properties', updates: metadata.properties },
  ];
  const committed = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/staged`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        requirements: [{ type: 'assert-create' }],
        updates,
      }),
    },
  );
  assert.equal(committed.status, 200);
  const result = await committed.json();
  assert.equal(result.metadata['table-uuid'], metadata['table-uuid']);
  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/staged`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
});

test('renames a table and keeps its storage root', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const created = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ name: 'events', schema }),
  });
  assert.equal(created.status, 200);
  const originalRoot = (await created.json()).config['table-location'];

  const renamed = await fetch(`${app.base}/v1/tables/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'events' },
      destination: { namespace: ['analytics'], name: 'renamed' },
    }),
  });
  assert.equal(renamed.status, 204);
  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/renamed`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
  assert.equal((await loaded.json()).config['table-location'], originalRoot);
  const oldIdentifier = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: app.headers },
  );
  assert.equal(oldIdentifier.status, 404);
});

test('validates table creation and commit request shapes', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const malformedCreate = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'malformed',
        schema,
        'write-order': { fields: [] },
      }),
    },
  );
  assert.equal(malformedCreate.status, 400);

  const created = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ name: 'events', schema }),
  });
  assert.equal(created.status, 200);
  const createdBody = await created.json();
  const rejectedLocationChange = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        requirements: [{
          type: 'assert-table-uuid',
          uuid: createdBody.metadata['table-uuid'],
        }],
        updates: [{
          action: 'set-location',
          location: pathToFileURL(join(app.warehouse, 'moved')).href,
        }],
      }),
    },
  );
  assert.equal(rejectedLocationChange.status, 406);
  const unchangedLocation = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: app.headers },
  ).then((response) => response.json());
  assert.equal(
    unchangedLocation.metadata.location,
    createdBody.metadata.location,
  );
  const partitioned = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'partitioned',
        schema,
        'partition-spec': {
          fields: [{
            'source-id': 1,
            name: 'id_bucket',
            transform: 'bucket[16]',
          }],
        },
        'write-order': null,
        properties: null,
      }),
    },
  );
  assert.equal(partitioned.status, 200);
  const partitionedBody = await partitioned.json();
  assert.equal(partitionedBody.metadata['default-spec-id'], 0);
  assert.equal(
    partitionedBody.metadata['partition-specs'][0].fields[0]['field-id'],
    1000,
  );
  const malformedCommit = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        requirements: [{
          type: 'assert-last-assigned-field-id',
          'last-assigned-field-id': 'one',
        }],
        updates: [],
      }),
    },
  );
  assert.equal(malformedCommit.status, 400);
});

test('rejects file registration outside the warehouse and hides file contents', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);

  const outsideFile = join(app.directory, 'private.json');
  await writeFile(outsideFile, 'TOP-SECRET-CONTENT');
  const outside = await fetch(`${app.base}/v1/namespaces/analytics/register`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ name: 'outside', 'metadata-location': outsideFile }),
  });
  assert.equal(outside.status, 403);
  assert.equal((await outside.text()).includes('TOP-SECRET-CONTENT'), false);

  const secretFile = join(app.warehouse, 'import', 'metadata', 'secret.json');
  await mkdir(join(app.warehouse, 'import', 'metadata'), { recursive: true });
  await writeFile(secretFile, 'TOP-SECRET-CONTENT');
  const invalid = await fetch(`${app.base}/v1/namespaces/analytics/register`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      name: 'invalid',
      'metadata-location': pathToFileURL(secretFile).href,
    }),
  });
  assert.equal(invalid.status, 400);
  const response = await invalid.text();
  assert.equal(response.includes('TOP-SECRET-CONTENT'), false);
  assert.equal(response.includes(secretFile), false);
});

test('continues keyset page tokens across catalog changes', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  for (const name of ['a', 'b', 'c']) {
    await createNamespace(app.base, app.headers, [name]);
  }

  const firstRequest = await fetch(
    `${app.base}/v1/namespaces?pageToken=&pageSize=1`,
    { headers: app.headers },
  );
  const first = await firstRequest.json();
  assert.deepEqual(first.namespaces, [['a']]);
  assert.ok(first['next-page-token']);

  await createNamespace(app.base, app.headers, ['0']);
  const dropped = await fetch(`${app.base}/v1/namespaces/b`, {
    method: 'DELETE',
    headers: app.headers,
  });
  assert.equal(dropped.status, 204);
  const secondUrl = new URL('/v1/namespaces', app.base);
  secondUrl.searchParams.set('pageToken', first['next-page-token']);
  secondUrl.searchParams.set('pageSize', '1');
  const secondRequest = await fetch(secondUrl, { headers: app.headers });
  const second = await secondRequest.json();
  assert.deepEqual(second.namespaces, [['c']]);
  assert.equal(second['next-page-token'], null);

  const initialAll = await fetch(`${app.base}/v1/namespaces?pageSize=1`, {
    headers: app.headers,
  });
  const all = await initialAll.json();
  assert.equal(all.namespaces.length, 3);
  assert.equal(all['next-page-token'], null);
});

test('authorizes only the visible listing window with bounded concurrency', async (t) => {
  let reads = 0;
  let activeReads = 0;
  let maximumActiveReads = 0;
  const app = await startServer({
    authorize: async (_principal, action, _request, resource) => {
      if (action === 'read' && resource.kind === 'namespace') {
        reads += 1;
        activeReads += 1;
        maximumActiveReads = Math.max(maximumActiveReads, activeReads);
        await new Promise((resolve) => setTimeout(resolve, 1));
        activeReads -= 1;
      }
      return true;
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  for (let index = 0; index < 30; index += 1) {
    await createNamespace(app.base, app.headers, [`namespace-${index}`]);
  }

  const response = await fetch(
    `${app.base}/v1/namespaces?pageToken=&pageSize=17`,
    {
      headers: app.headers,
    },
  );
  assert.equal(response.status, 200);
  const page = await response.json();
  assert.equal(page.namespaces.length, 17);
  assert.ok(page['next-page-token']);
  assert.equal(reads, 17);
  assert.ok(maximumActiveReads > 1);
  assert.ok(maximumActiveReads <= 16);
});

test('does not reveal namespace existence in unpaginated table listings', async (t) => {
  let hideNamespace = false;
  const app = await startServer({
    authorize: async (_principal, action, _request, resource) =>
      !(hideNamespace && action === 'read' &&
        (resource.kind === 'namespace' || resource.kind === 'table')),
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const created = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'events',
        location: join(app.warehouse, 'analytics', 'events'),
        schema: {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
        },
      }),
    },
  );
  assert.equal(created.status, 200);

  hideNamespace = true;
  for (const suffix of ['', '?pageToken=&pageSize=1']) {
    const denied = await fetch(
      `${app.base}/v1/namespaces/analytics/tables${suffix}`,
      { headers: app.headers },
    );
    assert.equal(denied.status, 403);

    const missing = await fetch(
      `${app.base}/v1/namespaces/missing/tables${suffix}`,
      { headers: app.headers },
    );
    assert.equal(missing.status, denied.status);
  }
});

test('logs rejected requests with internal error details', async (t) => {
  const logs = [];
  const app = await startServer({
    authorize: async () => false,
    logger: (entry) => logs.push(entry),
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const denied = await fetch(`${app.base}/v1/namespaces`, {
    headers: app.headers,
  });
  assert.equal(denied.status, 403);
  assert.ok(logs.some((entry) =>
    entry.level === 'warn' && entry.status === 403 &&
    entry.errorName === 'HttpError' && entry.message,
  ));
});

test('decodes plus-encoded Java path segments as spaces', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  await createNamespace(app.base, app.headers, ['my space']);
  const loaded = await fetch(`${app.base}/v1/namespaces/my+space`, {
    headers: app.headers,
  });
  assert.equal(loaded.status, 200);
  assert.deepEqual((await loaded.json()).namespace, ['my space']);
});

test('scopes cached page snapshots to their catalog instance', async (t) => {
  const firstApp = await startServer();
  const secondApp = await startServer();
  t.after(async () => {
    await Promise.all([firstApp.server.close(), secondApp.server.close()]);
    await Promise.all([
      rm(firstApp.directory, { recursive: true, force: true }),
      rm(secondApp.directory, { recursive: true, force: true }),
    ]);
  });
  for (const name of ['a', 'b']) {
    await createNamespace(firstApp.base, firstApp.headers, [name]);
  }
  for (const name of ['c', 'd']) {
    await createNamespace(secondApp.base, secondApp.headers, [name]);
  }

  const firstPage = await fetch(
    `${firstApp.base}/v1/namespaces?pageToken=&pageSize=1`,
    { headers: firstApp.headers },
  ).then((response) => response.json());
  const continuedUrl = new URL('/v1/namespaces', secondApp.base);
  continuedUrl.searchParams.set('pageToken', firstPage['next-page-token']);
  continuedUrl.searchParams.set('pageSize', '1');
  const continued = await fetch(continuedUrl, { headers: secondApp.headers });
  assert.equal(continued.status, 200);
  assert.deepEqual((await continued.json()).namespaces, [['c']]);
});

test('rejects a snapshot commit that points at another table before purge', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  await createNamespace(app.base, app.headers, ['analytics']);
  const sql = async (query) => fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ query, mode: 'execute', namespace: ['analytics'] }),
  });
  assert.equal((await sql('CREATE TABLE attacker (id BIGINT)')).status, 200);
  assert.equal((await sql('CREATE TABLE victim (id BIGINT)')).status, 200);
  assert.equal((await sql('INSERT INTO victim VALUES (42)')).status, 200);

  const getTable = async (name) => {
    const response = await fetch(
      `${app.base}/v1/namespaces/analytics/tables/${name}`,
      { headers: app.headers },
    );
    assert.equal(response.status, 200);
    return parseIcebergJson(await response.text()).metadata;
  };
  const attacker = await getTable('attacker');
  const victim = await getTable('victim');
  const snapshot = victim.snapshots[0];
  assert.ok(snapshot);

  const forgedCommit = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/attacker`,
    {
      method: 'POST',
      headers: app.headers,
      body: stringifyIcebergJson({
        requirements: [{
          type: 'assert-table-uuid',
          uuid: attacker['table-uuid'],
        }],
        updates: [
          { action: 'add-snapshot', snapshot },
          {
            action: 'set-snapshot-ref',
            'ref-name': 'main',
            type: 'branch',
            'snapshot-id': snapshot['snapshot-id'],
          },
        ],
      }),
    },
  );
  assert.equal(forgedCommit.status, 403);
  assert.equal((await forgedCommit.json()).error.code, 403);

  const purge = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/attacker?purgeRequested=true`,
    { method: 'DELETE', headers: app.headers },
  );
  assert.equal(purge.status, 204);
  const victimQuery = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      query: 'SELECT * FROM victim',
      namespace: ['analytics'],
    }),
  });
  assert.equal(victimQuery.status, 200);
  assert.deepEqual(
    (await victimQuery.json()).rows,
    [[{ $type: 'bigint', value: '42' }]],
  );
});

test('drains oversized requests and keeps the connection usable', async (t) => {
  const app = await startServer({ maxRequestBytes: 32 });
  const agent = new Agent({ keepAlive: true, maxSockets: 1 });
  t.after(async () => {
    agent.destroy();
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const request = (path, method, body = '') =>
    new Promise((resolve, reject) => {
    const outgoing = httpRequest(new URL(path, app.base), {
      method,
      agent,
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
        ...(method === 'POST' && { 'content-length': Buffer.byteLength(body) }),
      },
    }, (response) => {
      const chunks = [];
      response.on('data', (chunk) => chunks.push(chunk));
      response.on('end', () => resolve({
        status: response.statusCode,
        body: Buffer.concat(chunks).toString('utf8'),
      }));
    });
    outgoing.once('error', reject);
    outgoing.end(body);
  });

  const oversized = await request(
    '/v1/namespaces',
    'POST',
    JSON.stringify({ namespace: ['a namespace that is too long'] }),
  );
  assert.equal(oversized.status, 413);

  const oversizedSql = await request(
    '/v1/sql',
    'POST',
    JSON.stringify({ query: `SELECT ${'x'.repeat(100)}` }),
  );
  assert.equal(oversizedSql.status, 413);

  const healthy = await request('/health', 'GET');
  assert.equal(healthy.status, 200);
});

test('authorizes SQL catalog enumeration and streams the row cap', async (t) => {
  const app = await startServer({
    sql: { limits: { maxResultRows: 1 } },
    authorize: (_principal, _action, _request, resource) =>
      resource.kind !== 'catalog',
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const query = (body, accept = 'application/json') => fetch(
    `${app.base}/v1/sql`,
    {
      method: 'POST',
      headers: { ...app.headers, accept },
      body: JSON.stringify(body),
    },
  );
  const names = await query({ query: 'SHOW NAMESPACES' });
  assert.equal(names.status, 403);
  assert.equal((await names.json()).error.code, 'ACCESS_DENIED');

  const date = await query({
    query: "SELECT DATE '2025-01-01' = $1 AS same",
    parameters: [{ $type: 'date', value: '2025-01-01' }],
  });
  assert.deepEqual((await date.json()).rows, [[true]]);

  const binary = await query({
    query: 'SELECT $1 = $2 AS same',
    parameters: [
      { $type: 'binary', base64: 'AQI=' },
      { $type: 'binary', base64: 'AQI=' },
    ],
  });
  assert.deepEqual((await binary.json()).rows, [[true]]);

  const syntaxError = await query({ query: 'SELECT (' });
  assert.equal(syntaxError.status, 400);
  const syntaxErrorBody = await syntaxError.json();
  assert.notEqual(syntaxErrorBody.error.code, 'INTERNAL_ERROR');
  assert.match(
    syntaxErrorBody.error.message,
    /^SQL syntax error(?: at line \d+, column \d+)?$/u,
  );

  const streamed = await query(
    { query: 'SELECT 1 AS value UNION ALL SELECT 2 AS value' },
    'application/x-ndjson',
  );
  assert.equal(streamed.status, 200);
  const frames = (await streamed.text()).trim().split('\n').map(JSON.parse);
  assert.equal(frames.filter((frame) => frame.type === 'row').length, 1);
  assert.equal(frames.at(-1).type, 'error');
  assert.equal(frames.at(-1).error.code, 'LIMIT_EXCEEDED');
});

test('authorizes SQL writes per table and supports CTAS', async (t) => {
  let denySecretWrites = false;
  const app = await startServer({
    sql: { writeEnabled: true },
    authorize: (_principal, action, _request, resource) =>
      !(denySecretWrites && action === 'write' && resource.kind === 'table' &&
        resource.identifier.namespace[0] === 'secret'),
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  await createNamespace(app.base, app.headers, ['secret']);
  const sql = (
    query,
    mode = 'execute',
    namespace = ['analytics'],
    parameters = [],
  ) =>
    fetch(`${app.base}/v1/sql`, {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ query, mode, namespace, parameters }),
    });

  const createTarget = await sql('CREATE TABLE secret.locked (id BIGINT)');
  assert.equal(createTarget.status, 200);
  denySecretWrites = true;
  const deniedInsert = await sql('INSERT INTO secret.locked VALUES (42)');
  assert.equal(deniedInsert.status, 403);
  assert.equal((await deniedInsert.json()).error.code, 'ACCESS_DENIED');
  denySecretWrites = false;
  const unchanged = await sql('SELECT * FROM secret.locked', 'query');
  assert.deepEqual((await unchanged.json()).rows, []);

  const createAs = await sql(
    'CREATE TABLE generated AS SELECT 7 AS id',
  );
  assert.equal(createAs.status, 200);
  const rows = await sql('SELECT * FROM generated', 'query');
  assert.deepEqual((await rows.json()).rows, [[7]]);

  const typedTable = await sql(
    'CREATE TABLE typed_values (d DATE, b BINARY)',
  );
  assert.equal(typedTable.status, 200);
  const typedParameters = [
    { $type: 'date', value: '2025-01-01' },
    { $type: 'binary', base64: 'AQI=' },
  ];
  const typedInsert = await sql(
    'INSERT INTO typed_values VALUES ($1, $2)',
    'execute',
    ['analytics'],
    typedParameters,
  );
  assert.equal(typedInsert.status, 200);
  const typedQuery = await sql(
    'SELECT d = $1 AS same_date, b = $2 AS same_binary FROM typed_values',
    'query',
    ['analytics'],
    typedParameters,
  );
  assert.deepEqual((await typedQuery.json()).rows, [[true, true]]);
});

test('authorizes metadata tables through their physical table', async (t) => {
  const app = await startServer({
    authorize: (_principal, action, _request, resource) =>
      !(action === 'read' && resource.kind === 'table' &&
        resource.identifier.name === 'snapshots'),
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const created = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ name: 'events', schema }),
  });
  assert.equal(created.status, 200);

  const result = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      query: 'SELECT * FROM events.snapshots',
      mode: 'query',
      namespace: ['analytics'],
    }),
  });
  assert.equal(result.status, 200);
  assert.deepEqual((await result.json()).rows, []);
});

test('times out SQL authorization work and releases its request slot', async (t) => {
  let releaseAuthorization;
  const authorization = new Promise((resolve) => {
    releaseAuthorization = resolve;
  });
  const app = await startServer({
    requestTimeoutMs: 1_000,
    sql: { timeoutMs: 25 },
    authorize: async () => {
      await authorization;
      return true;
    },
  });
  t.after(async () => {
    releaseAuthorization();
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const request = fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ query: 'SELECT 1', namespace: ['analytics'] }),
  });
  await new Promise((resolve) => setTimeout(resolve, 80));
  const activeSqlRequests = app.server.getMetrics().activeSqlRequests;
  releaseAuthorization();
  const response = await request;
  assert.equal(activeSqlRequests, 0);
  assert.equal(response.status, 504);
});

test('times out slow REST authorization callbacks', async (t) => {
  let releaseAuthorization;
  const authorization = new Promise((resolve) => {
    releaseAuthorization = resolve;
  });
  const app = await startServer({
    requestTimeoutMs: 25,
    authorize: async () => {
      await authorization;
      return true;
    },
  });
  t.after(async () => {
    releaseAuthorization();
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const response = await fetch(`${app.base}/v1/namespaces`, {
    headers: app.headers,
  });
  assert.equal(response.status, 504);
});

test('authorizes mutation methods exposed by custom SQL catalogs', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-sql-auth-'));
  const warehouse = join(directory, 'warehouse');
  const tableRoot = join(warehouse, 'secret', 'locked');
  const metadata = createMetadata(
    pathToFileURL(tableRoot).href,
    {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
    },
    { formatVersion: 2 },
  );
  const metadataLocation = pathToFileURL(
    join(tableRoot, 'metadata', '00000.metadata.json'),
  ).href;
  let deletions = 0;
  const table = {
    metadata,
    metadataLocation,
    schema: metadata.schemas[0],
    async *scanColumns() {},
    async append() {
      return table;
    },
    async deleteWhere() {
      deletions += 1;
      return table;
    },
  };
  const sqlCatalog = {
    async listNamespaces() {
      return [];
    },
    async listTables() {
      return [];
    },
    async loadTable() {
      return table;
    },
  };
  const catalog = {
    name: 'sql-auth-test',
    warehouse,
    async listNamespaces() {
      return [];
    },
    async loadNamespace(namespace) {
      return {
        location: pathToFileURL(join(warehouse, ...namespace)).href,
      };
    },
  };
  const server = createIcebergServer({
    catalog,
    sqlCatalog,
    sql: { writeEnabled: true },
    authenticate: bearerToken(token),
    authorize: (_principal, action, _request, resource) =>
      !(action === 'write' && resource.kind === 'table' &&
        resource.identifier.namespace[0] === 'secret'),
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  const response = await fetch(`http://127.0.0.1:${address.port}/v1/sql`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      query: 'DELETE FROM secret.locked WHERE id = 1',
      mode: 'execute',
      namespace: ['secret'],
    }),
  });

  const result = await response.json();
  assert.equal(response.status, 403, JSON.stringify(result));
  assert.equal(result.error.code, 'ACCESS_DENIED');
  assert.equal(deletions, 0);
});

test('removes a newly published table when its returned metadata is unsafe', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-cleanup-'));
  const warehouse = join(directory, 'warehouse');
  const identifier = { namespace: ['analytics'], name: 'unsafe' };
  const tableRoot = join(directory, 'outside');
  const metadata = createMetadata(
    pathToFileURL(tableRoot).href,
    {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
    },
    { formatVersion: 2 },
  );
  const metadataLocation = pathToFileURL(
    join(tableRoot, 'metadata', '00000.metadata.json'),
  ).href;
  let published = false;
  let drops = 0;
  const table = { metadata, metadataLocation };
  const catalog = {
    name: 'cleanup-test',
    warehouse,
    listNamespaces: async () => [],
    createNamespace: async () => {},
    loadNamespace: async () => ({}),
    updateNamespaceProperties: async () => ({
      updated: [],
      removed: [],
      missing: [],
    }),
    dropNamespace: async () => true,
    listTables: async () => [],
    listTableLocations: async () => published
      ? [{ identifier, metadataLocation, location: metadata.location }]
      : [],
    loadTable: async () => table,
    createTable: async () => {
      published = true;
      return table;
    },
    registerTable: async () => table,
    renameTable: async () => {},
    dropTable: async () => {
      drops += 1;
      published = false;
      return true;
    },
    commitTableMetadata: async () => ({
      metadata,
      metadataLocation,
    }),
  };
  const server = createIcebergServer({
    catalog,
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  const response = await fetch(
    `http://127.0.0.1:${address.port}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify({
        name: identifier.name,
        schema: {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
        },
      }),
    },
  );
  assert.equal(response.status, 403);
  assert.equal(drops, 1);
  assert.equal(published, false);
});

test('keeps timed out SQL engine work inside the concurrency limit', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-sql-limit-'));
  const warehouse = join(directory, 'warehouse');
  const tableRoot = join(warehouse, 'analytics', 'slow');
  const metadata = createMetadata(
    pathToFileURL(tableRoot).href,
    {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
    },
    { formatVersion: 2 },
  );
  const metadataLocation = pathToFileURL(
    join(tableRoot, 'metadata', '00000.metadata.json'),
  ).href;
  let releaseLoad;
  const loading = new Promise((resolve) => {
    releaseLoad = resolve;
  });
  let markLoadStarted;
  const loadStarted = new Promise((resolve) => {
    markLoadStarted = resolve;
  });
  const table = {
    metadata,
    metadataLocation,
    schema: metadata.schemas[0],
    async *scanColumns() {},
  };
  const sqlCatalog = {
    async listNamespaces() {
      return [];
    },
    async listTables() {
      return [];
    },
    async loadTable() {
      markLoadStarted();
      return await loading;
    },
  };
  const catalog = {
    name: 'slow-sql-test',
    warehouse,
    async listNamespaces() {
      return [];
    },
  };
  const server = createIcebergServer({
    catalog,
    sqlCatalog,
    sql: {
      timeoutMs: 50,
      maxConcurrentRequests: 1,
      maxQueuedRequests: 0,
    },
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });
  const sendQuery = () => fetch(`http://127.0.0.1:${address.port}/v1/sql`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      query: 'SELECT * FROM slow',
      namespace: ['analytics'],
    }),
  });

  const firstRequest = sendQuery();
  await loadStarted;
  const timedOut = await firstRequest;
  assert.equal(timedOut.status, 504);
  await timedOut.json();
  const limited = await sendQuery();
  assert.equal(limited.status, 429);
  await limited.json();
  let closed = false;
  const closing = server.close().then(() => {
    closed = true;
  });
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.equal(closed, false);
  releaseLoad(table);
  await closing;
  for (
    let attempt = 0;
    attempt < 50 && server.getMetrics().activeSqlRequests;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
  assert.equal(server.getMetrics().activeSqlRequests, 0);
});

test('supports idempotent close and request metrics', async (t) => {
  const app = await startServer();
  await fetch(`${app.base}/health`);
  await app.server.close();
  await app.server.close();
  assert.equal(app.server.getMetrics().requests, 1);
  assert.equal(app.server.getMetrics().activeRequests, 0);
  await rm(app.directory, { recursive: true, force: true });
  t.after(async () => rm(app.directory, { recursive: true, force: true }));
});

test('waits for active request handlers before closing the catalog', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-close-'));
  let markStarted;
  const started = new Promise((resolve) => {
    markStarted = resolve;
  });
  let releasePending;
  const pending = new Promise((resolve) => {
    releasePending = resolve;
  });
  let closed = false;
  const catalog = {
    name: 'close-test',
    warehouse: join(directory, 'warehouse'),
    async listNamespaces() {
      markStarted();
      await pending;
      return [];
    },
    async close() {
      closed = true;
    },
  };
  const server = createIcebergServer({
    catalog,
    authenticate: bearerToken(token),
    logger: () => {},
    closeCatalog: true,
  });
  const address = await server.listen(0, '127.0.0.1');
  const request = fetch(`http://127.0.0.1:${address.port}/v1/namespaces`, {
    headers: { authorization: `Bearer ${token}` },
  }).catch(() => undefined);
  t.after(async () => {
    releasePending();
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  await started;
  const closing = server.close();
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.equal(closed, false);
  releasePending();
  await Promise.all([closing, request]);
  assert.equal(closed, true);
});

test('checks catalog readiness and times out REST requests', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-health-'));
  let unavailable = true;
  const catalog = {
    name: 'health-test',
    warehouse: join(directory, 'warehouse'),
    async listNamespaces(_parent, { signal } = {}) {
      if (unavailable) {
        throw new Error('database unavailable');
      }
      return await new Promise((_resolve, reject) => {
        const onAbort = () => reject(signal.reason);
        signal.addEventListener('abort', onAbort, { once: true });
      });
    },
  };
  const sqlCatalog = {
    listNamespaces: (...args) => catalog.listNamespaces(...args),
    listTables: async () => [],
    loadTable: async () => {
      throw new Error('Unexpected table load');
    },
  };
  const server = createIcebergServer({
    catalog,
    sqlCatalog,
    sql: { timeoutMs: 5_000 },
    authenticate: bearerToken(token),
    logger: () => {},
    requestTimeoutMs: 50,
  });
  const address = await server.listen(0, '127.0.0.1');
  const base = `http://127.0.0.1:${address.port}`;
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  const health = await fetch(`${base}/health`);
  assert.equal(health.status, 503);
  assert.equal((await health.json()).error.type, 'ServiceUnavailableException');

  unavailable = false;
  const timedOut = await fetch(`${base}/v1/namespaces`, {
    headers: { authorization: `Bearer ${token}` },
  });
  assert.equal(timedOut.status, 504);
  assert.equal((await timedOut.json()).error.type, 'RequestTimeoutException');

  const timedOutSql = await fetch(`${base}/v1/sql`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify({ query: 'SHOW NAMESPACES' }),
  });
  assert.equal(timedOutSql.status, 504);
  assert.equal((await timedOutSql.json()).error.code, 'LIMIT_EXCEEDED');
});
