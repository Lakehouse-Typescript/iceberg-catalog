import assert from 'node:assert/strict';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { request as httpRequest, Agent } from 'node:http';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import { bearerToken, createSQLiteCatalogServer } from '../dist/index.js';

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

  const external = await createTable('external', join(app.directory, 'outside'));
  assert.equal(external.status, 403);

  const location = join(app.warehouse, 'custom', 'events');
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

test('uses stable camelCase page tokens across catalog changes', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  for (const name of ['a', 'b', 'c']) {
    await createNamespace(app.base, app.headers, [name]);
  }

  const firstRequest = await fetch(
    `${app.base}/v1/namespaces?pageSize=1`,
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
  const secondRequest = await fetch(
    `${app.base}/v1/namespaces?pageToken=${encodeURIComponent(first['next-page-token'])}&pageSize=1`,
    { headers: app.headers },
  );
  const second = await secondRequest.json();
  assert.deepEqual(second.namespaces, [['b']]);
  assert.ok(second['next-page-token']);

  const thirdRequest = await fetch(
    `${app.base}/v1/namespaces?pageToken=${encodeURIComponent(second['next-page-token'])}&pageSize=1`,
    { headers: app.headers },
  );
  const third = await thirdRequest.json();
  assert.deepEqual(third.namespaces, [['c']]);
  assert.equal(third['next-page-token'], null);

  const initialAll = await fetch(`${app.base}/v1/namespaces`, {
    headers: app.headers,
  });
  const all = await initialAll.json();
  assert.equal(all.namespaces.length, 3);
  assert.equal(all['next-page-token'], null);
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
    `${firstApp.base}/v1/namespaces?pageSize=1`,
    { headers: firstApp.headers },
  ).then((response) => response.json());
  const continued = await fetch(
    `${secondApp.base}/v1/namespaces?pageToken=${encodeURIComponent(firstPage['next-page-token'])}&pageSize=1`,
    { headers: secondApp.headers },
  );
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
  assert.deepEqual((await victimQuery.json()).rows, [[{ $type: 'bigint', value: '42' }]]);
});

test('drains oversized requests and keeps the connection usable', async (t) => {
  const app = await startServer({ maxRequestBytes: 32 });
  const agent = new Agent({ keepAlive: true, maxSockets: 1 });
  t.after(async () => {
    agent.destroy();
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const request = (path, method, body = '') => new Promise((resolve, reject) => {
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
  assert.notEqual((await syntaxError.json()).error.code, 'INTERNAL_ERROR');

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
