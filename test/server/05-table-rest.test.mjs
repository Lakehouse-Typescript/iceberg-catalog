import { test } from 'node:test';

import {
  IcebergError,
  SQLiteCatalog,
  access,
  applyTableCreateCommit,
  assert,
  createMetadata,
  createNamespace,
  fileURLToPath,
  functionRouteContext,
  icebergRest,
  initialViewVersion,
  join,
  localFileIO,
  maintenanceManagementRoute,
  mkdir,
  namespaceRegisterRoute,
  namespaceTableRoute,
  parseIcebergJson,
  pathToFileURL,
  renameTableRoute,
  requestFrom,
  rm,
  startBackendServer,
  startServer,
  stringifyIcebergJson,
  transactionsRoute,
  viewSchema,
  writeFile,
} from './support.mjs';
import { assertAddressableName } from '../../dist/catalog/rest/route-utils.js';

test('counts encoded namespace separators and multi-byte names in the REST budget', () => {
  const namespace = ['x'.repeat(8186), 'a'];
  assert.doesNotThrow(() => assertAddressableName(['x'.repeat(8187)], 'ab'));
  assert.throws(() => assertAddressableName(namespace, 'a'), /8192 bytes/u);
  assert.throws(() => assertAddressableName(['界'.repeat(911)]), /8192 bytes/u);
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

  for (const name of ['x'.repeat(100_000), '界'.repeat(911), '\ud800']) {
    const invalid = await createTable(name);
    assert.equal(invalid.status, 400);
    assert.match(
      (await invalid.json()).error.message,
      /8192 bytes|valid Unicode/u,
    );
  }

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
  assert.equal(overlapping.status, 400);
  assert.equal((await overlapping.json()).error.type, 'BadRequestException');
});

test('reuses dropped table names without reusing their storage locations', async (t) => {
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
  const tableUrl = `${app.base}/v1/namespaces/analytics/tables`;
  const createTable = (name = 'events', location) => fetch(tableUrl, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      name,
      schema,
      ...(location !== undefined && { location }),
    }),
  });
  const dropTable = () => fetch(`${tableUrl}/events`, {
    method: 'DELETE',
    headers: app.headers,
  });
  const created = await createTable();
  assert.equal(created.status, 200);
  const originalLocation = (await created.json()).config['table-location'];
  assert.equal((await dropTable()).status, 204);
  const recreated = await createTable();
  assert.equal(
    recreated.status,
    200,
    JSON.stringify(await recreated.clone().json()),
  );
  const recreatedLocation = (await recreated.json()).config['table-location'];
  assert.notEqual(recreatedLocation, originalLocation);
  const reservedLocation = await createTable('events-copy', originalLocation);
  assert.equal(reservedLocation.status, 400);
  const dropNamespace = await fetch(`${app.base}/v1/namespaces/analytics`, {
    method: 'DELETE',
    headers: app.headers,
  });
  assert.equal(dropNamespace.status, 409);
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

test('creates tables and views under the literal local namespace folder', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const namespace = ['Hà Nội', 'quý 1'];
  for (const parts of [namespace.slice(0, 1), namespace]) {
    const created = await createNamespace(app.base, app.headers, parts);
    assert.equal(created.status, 200, await created.text());
  }
  const encoded = encodeURIComponent(namespace.join('\x1f'));
  for (const [kind, name] of [['table', 'orders'], ['view', 'daily']]) {
    const url = `${app.base}/v1/namespaces/${encoded}/${kind}s`;
    const response = await fetch(url, {
      method: 'POST',
      headers: app.headers,
      body: stringifyIcebergJson({
        name,
        schema: viewSchema,
        ...(kind === 'view' && { 'view-version': initialViewVersion }),
      }),
    });
    assert.equal(response.status, 200, await response.text());
    const loaded = await fetch(`${url}/${name}`, { headers: app.headers });
    assert.equal(loaded.status, 200);
    const body = await loaded.json();
    const root = join(app.warehouse, ...namespace, `${kind}-${name}`);
    assert.equal(fileURLToPath(body.metadata.location), root);
    await access(join(root, 'metadata'));
    await access(fileURLToPath(body['metadata-location']));
  }
});

test('keeps a safe default location when resetting a special namespace', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const namespace = 'q?mark';
  const path = encodeURIComponent(namespace);
  const created = await createNamespace(
    app.base,
    app.headers,
    [namespace],
  );
  assert.equal(created.status, 200);
  const expectedLocation = 'file:' + join(app.warehouse, 'q~3Fmark');
  assert.equal(
    (await created.json()).properties.location,
    expectedLocation,
  );

  const reset = await fetch(
    `${app.base}/v1/namespaces/${path}/properties`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ removals: ['location'] }),
    },
  );
  assert.equal(reset.status, 200);
  const loaded = await fetch(
    `${app.base}/v1/namespaces/${path}`,
    { headers: app.headers },
  ).then((response) => response.json());
  assert.equal(loaded.properties.location, expectedLocation);

  const table = await fetch(
    `${app.base}/v1/namespaces/${path}/tables`,
    {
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
    },
  );
  assert.equal(table.status, 200);
  assert.equal(
    fileURLToPath((await table.json()).config['table-location']),
    join(app.warehouse, 'q~3Fmark', 'table-events'),
  );
  await access(join(app.warehouse, 'q~3Fmark', 'table-events', 'metadata'));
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

test('uses retained soft-deleted roots without reopening deleted metadata', async (t) => {
  const app = await startBackendServer({
    softDelete: { retentionMs: 60_000 },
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
  const retiredResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'retired', schema }),
    },
  );
  assert.equal(retiredResponse.status, 200);
  const retired = parseIcebergJson(await retiredResponse.text());
  const dropped = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/retired`,
    { method: 'DELETE', headers: app.headers },
  );
  assert.equal(dropped.status, 204);
  await rm(fileURLToPath(retired['metadata-location']));

  const created = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'current', schema }),
    },
  );
  assert.equal(created.status, 200, await created.clone().text());
});

test('does not undrop a table outside its relocated namespace', async (t) => {
  const app = await startServer({
    softDelete: { retentionMs: 60_000 },
    authorizationManagement: { authorize: async () => true },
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
  const created = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'events', schema }),
    },
  );
  assert.equal(created.status, 200, await created.clone().text());
  const dropped = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { method: 'DELETE', headers: app.headers },
  );
  assert.equal(dropped.status, 204);

  const movedLocation = pathToFileURL(
    join(app.warehouse, 'moved', 'analytics'),
  ).href;
  const relocatedNamespace = await fetch(
    `${app.base}/v1/namespaces/analytics/properties`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ updates: { location: movedLocation } }),
    },
  );
  assert.equal(relocatedNamespace.status, 200,
    await relocatedNamespace.clone().text());

  const deletedPage = await fetch(
    `${app.base}/management/v1/warehouse/iceberg/deleted-tabulars`,
    { headers: app.headers },
  );
  assert.equal(deletedPage.status, 200, await deletedPage.clone().text());
  const [entry] = (await deletedPage.json())['deleted-tabulars'];
  assert.ok(entry['deleted-id']);

  const restored = await fetch(
    `${app.base}/management/v1/warehouse/iceberg/deleted-tabulars/` +
      `${entry['deleted-id']}/undrop`,
    { method: 'POST', headers: app.headers },
  );
  assert.equal(restored.status, 409, await restored.clone().text());
  const missing = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: app.headers },
  );
  assert.equal(missing.status, 404);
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

  const explicitAllResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events?snapshots=ALL`,
    { headers: app.headers },
  );
  assert.equal(explicitAllResponse.status, 200);
  assert.deepEqual(
    parseIcebergJson(await explicitAllResponse.text()).metadata.snapshots,
    all.snapshots,
  );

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

  assert.equal(
    (await sql('CREATE TABLE empty_events (id BIGINT)')).status,
    200,
  );
  const emptyRefsResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/empty_events?snapshots=refs`,
    { headers: app.headers },
  );
  assert.equal(emptyRefsResponse.status, 200);
  assert.deepEqual(
    parseIcebergJson(await emptyRefsResponse.text()).metadata.snapshots,
    [],
  );

  const invalidMode = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events?snapshots=latest`,
    { headers: app.headers },
  );
  assert.equal(invalidMode.status, 400);

  const sparseMetadata = createMetadata(
    'file:///warehouse/analytics/sparse',
    { type: 'struct', 'schema-id': 0, fields: [] },
  );
  delete sparseMetadata.refs;
  delete sparseMetadata.snapshots;
  delete sparseMetadata['current-snapshot-id'];
  const sparse = functionRouteContext({
    async loadTable() {
      return {
        metadata: sparseMetadata,
        metadataLocation: 'file:///warehouse/analytics/sparse/metadata.json',
      };
    },
  }, ['namespaces', 'analytics', 'tables', 'sparse'], {
    url: 'http://catalog/v1/namespaces/analytics/tables/sparse?snapshots=refs',
  });
  sparse.context.request.headers = {};
  sparse.context.response.setHeader = () => {};
  await namespaceTableRoute(sparse.context, ['analytics']);
  assert.deepEqual(JSON.parse(sparse.response.body).metadata.snapshots, []);
});

test('commits REST table transactions atomically', async (t) => {
  const transactionContext = (catalog, path, body, method = 'POST') => {
    const route = functionRouteContext(catalog, path, { method });
    route.context.request = requestFrom(
      [Buffer.from(JSON.stringify(body))],
      { 'content-type': 'application/json' },
    );
    route.context.request.method = method;
    return route.context;
  };
  assert.equal(
    await transactionsRoute(transactionContext({}, ['namespaces'], null)),
    false,
  );
  assert.equal(
    await transactionsRoute(transactionContext(
      {}, ['transactions', 'commit'], null, 'GET',
    )),
    false,
  );
  await assert.rejects(
    transactionsRoute(transactionContext(
      {}, ['transactions', 'commit'], { 'table-changes': [] },
    )),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );
  const transactionCatalog = { async commitTableMetadataTransaction() {} };
  for (const body of [
    null,
    {},
    { 'table-changes': [] },
    { 'table-changes': [null] },
    { 'table-changes': [{ requirements: [], updates: [] }] },
  ]) {
    await assert.rejects(
      transactionsRoute(transactionContext(
        transactionCatalog, ['transactions', 'commit'], body,
      )),
      { status: 400 },
    );
  }
  const duplicateChange = {
    identifier: { namespace: ['analytics'], name: 'events' },
    requirements: [],
    updates: [],
  };
  await assert.rejects(
    transactionsRoute(transactionContext(
      transactionCatalog,
      ['transactions', 'commit'],
      { 'table-changes': [duplicateChange, duplicateChange] },
    )),
    { status: 400 },
  );

  const app = await startBackendServer();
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
  const loadProperties = async (name) => {
    const response = await fetch(
      `${app.base}/v1/namespaces/analytics/tables/${name}`,
      { headers: app.headers },
    );
    assert.equal(response.status, 200);
    return parseIcebergJson(await response.text()).metadata.properties;
  };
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

  const beforeNoOp = parseIcebergJson(await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: app.headers },
  ).then((response) => response.text()));
  let noOpBackendCalls = 0;
  let noOpBackendEntries;
  const originalTransactionCommit =
    app.catalog.commitTableMetadataTransaction.bind(app.catalog);
  app.catalog.commitTableMetadataTransaction = async (...args) => {
    noOpBackendCalls += 1;
    noOpBackendEntries = args[0];
    return await originalTransactionCommit(...args);
  };
  const noOpTransaction = await fetch(`${app.base}/v1/transactions/commit`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      'table-changes': [{
        identifier: { namespace: ['analytics'], name: 'events' },
        requirements: [{ type: 'assert-table-uuid', uuid: eventsUuid }],
        updates: [],
      }],
    }),
  });
  app.catalog.commitTableMetadataTransaction = originalTransactionCommit;
  assert.equal(noOpTransaction.status, 204);
  assert.equal(noOpBackendCalls, 1);
  assert.deepEqual(noOpBackendEntries, [{
    identifier: { namespace: ['analytics'], name: 'events' },
    expectedMetadataLocation: beforeNoOp['metadata-location'],
  }]);
  const afterNoOp = parseIcebergJson(await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: app.headers },
  ).then((response) => response.text()));
  assert.equal(
    afterNoOp['metadata-location'],
    beforeNoOp['metadata-location'],
  );

  const metricsIdentifier = {
    namespace: ['analytics'],
    name: 'metrics',
  };
  const currentMetrics = await app.catalog.loadTable(metricsIdentifier);
  const nextSchema = structuredClone(currentMetrics.metadata.schemas[0]);
  nextSchema['schema-id'] = 1;
  const nextMetricsMetadata = structuredClone(currentMetrics.metadata);
  nextMetricsMetadata.schemas = [
    ...currentMetrics.metadata.schemas,
    nextSchema,
  ];
  nextMetricsMetadata['current-schema-id'] = 1;
  const commitTableMetadata = app.catalog.commitTableMetadata.bind(
    app.catalog,
  );
  const beforeAtomicEvents = await loadProperties('events');
  app.catalog.commitTableMetadataTransaction = async (entries, options) => {
    await commitTableMetadata(
      metricsIdentifier,
      currentMetrics.metadataLocation,
      nextMetricsMetadata,
    );
    return await originalTransactionCommit(entries, options);
  };
  const racedRequirements = await fetch(
    `${app.base}/v1/transactions/commit`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        'table-changes': [{
          identifier: { namespace: ['analytics'], name: 'events' },
          requirements: [{
            type: 'assert-table-uuid',
            uuid: eventsUuid,
          }],
          updates: [{
            action: 'set-properties',
            updates: { 'transaction.marker': 'must-not-commit' },
          }],
        }, {
          identifier: metricsIdentifier,
          requirements: [{
            type: 'assert-current-schema-id',
            'current-schema-id': 0,
          }],
          updates: [],
        }],
      }),
    },
  );
  app.catalog.commitTableMetadataTransaction = originalTransactionCommit;
  assert.equal(racedRequirements.status, 409);
  assert.equal((await loadProperties('events'))['transaction.marker'],
    beforeAtomicEvents['transaction.marker']);
  assert.equal((await app.catalog.loadTable(metricsIdentifier)).metadata[
    'current-schema-id'
  ], 1);

  const rejected = await fetch(`${app.base}/v1/transactions/commit`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ 'table-changes': changes('wrong-uuid') }),
  });
  assert.equal(rejected.status, 409);
  const unsupportedLocationChange = await fetch(
    `${app.base}/v1/transactions/commit`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        'table-changes': [{
          identifier: { namespace: ['analytics'], name: 'events' },
          requirements: [{
            type: 'assert-table-uuid',
            uuid: eventsUuid,
          }],
          updates: [{
            action: 'set-location',
            location: pathToFileURL(join(app.warehouse, 'moved')).href,
          }],
        }],
      }),
    },
  );
  assert.equal(unsupportedLocationChange.status, 406);
  const commitTransaction =
    app.catalog.commitTableMetadataTransaction.bind(app.catalog);
  app.catalog.commitTableMetadataTransaction = async () => {
    throw new IcebergError('COMMIT_STATE_UNKNOWN');
  };
  const unknownCommit = await fetch(`${app.base}/v1/transactions/commit`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ 'table-changes': changes() }),
  });
  app.catalog.commitTableMetadataTransaction = commitTransaction;
  assert.equal(unknownCommit.status, 500);
  assert.equal(
    (await unknownCommit.json()).error.type,
    'CommitStateUnknownException',
  );
  const eventsProperties = await loadProperties('events');
  const metricsProperties = await loadProperties('metrics');
  assert.equal(eventsProperties['transaction.marker'], 'events');
  assert.equal(metricsProperties['transaction.marker'], 'metrics');
});

test('publishes a staged table with an assert-create commit', async (t) => {
  let allowNamespaceWrites = true;
  let failTableEnrichment = false;
  let failReservationRelease = false;
  const entries = new Map();
  const store = {
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const entry = entries.get(key);
      if (entry) {
        return entry.response.clone();
      }
      const response = await execute();
      if (response.status < 500) {
        entries.set(key, { response: response.clone() });
      }
      return response;
    },
  };
  const app = await startBackendServer({
    authorize: ({ action, resource }) =>
      action !== 'write' || resource.kind !== 'namespace' ||
      allowNamespaceWrites,
    idempotency: { store },
    loadTableEnrichment: async () => {
      if (failTableEnrichment) {
        throw new Error('table response enrichment failed');
      }
      return {};
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const releaseReservation =
    app.catalog.releaseTableLocationReservation.bind(app.catalog);
  app.catalog.releaseTableLocationReservation = async (...args) => {
    if (failReservationRelease) {
      throw new Error('reservation release failed');
    }
    return await releaseReservation(...args);
  };
  await createNamespace(app.base, app.headers, ['analytics']);
  const customNamespaceLocation = join(app.warehouse, 'custom-namespace');
  const customNamespace = await fetch(`${app.base}/v1/namespaces`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      namespace: ['custom'],
      properties: {
        location: pathToFileURL(customNamespaceLocation).href,
      },
    }),
  });
  assert.equal(customNamespace.status, 200);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const createCommitUpdates = (metadata) => [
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
  const stagedResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'staged', schema, 'stage-create': true }),
    },
  );
  assert.equal(stagedResponse.status, 200);
  failTableEnrichment = true;
  const failedStageResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'response-failure',
        schema,
        'stage-create': true,
      }),
    },
  );
  assert.equal(failedStageResponse.status, 500);
  assert.equal(
    (await failedStageResponse.json()).error.type,
    'InternalServerError',
  );
  failTableEnrichment = false;
  const retriedStageResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'response-failure',
        schema,
        'stage-create': true,
      }),
    },
  );
  assert.equal(retriedStageResponse.status, 200);
  failTableEnrichment = true;
  failReservationRelease = true;
  const failedReleaseResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'release-failure',
        schema,
        'stage-create': true,
      }),
    },
  );
  assert.equal(failedReleaseResponse.status, 500);
  failTableEnrichment = false;
  failReservationRelease = false;
  const retriedReleaseFailure = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'release-failure',
        schema,
        'stage-create': true,
      }),
    },
  );
  assert.equal(retriedReleaseFailure.status, 200);
  const customNamespaceStage = await fetch(
    `${app.base}/v1/namespaces/custom/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'staged',
        schema,
        location: pathToFileURL(
          join(customNamespaceLocation, 'manual-root'),
        ).href,
        'stage-create': true,
      }),
    },
  );
  assert.equal(customNamespaceStage.status, 200);
  const replacedStagedResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'staged', schema, 'stage-create': true }),
    },
  );
  assert.equal(replacedStagedResponse.status, 200);
  const staged = await replacedStagedResponse.json();
  const beforeCommit = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    { headers: app.headers },
  ).then((response) => response.json());
  assert.deepEqual(beforeCommit.identifiers, []);

  const metadata = staged.metadata;
  const updates = createCommitUpdates(metadata);
  const loadStagedTableMetadata =
    app.catalog.loadStagedTableMetadata.bind(app.catalog);
  app.catalog.loadStagedTableMetadata = async (...args) => {
    const stagedMetadata = await loadStagedTableMetadata(...args);
    return stagedMetadata
      ? { ...stagedMetadata, 'table-uuid': 'changed-before-commit' }
      : stagedMetadata;
  };
  const changedStageCommit = await fetch(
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
  app.catalog.loadStagedTableMetadata = loadStagedTableMetadata;
  assert.equal(changedStageCommit.status, 409);
  const committed = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/staged`,
    {
      method: 'POST',
      headers: {
        ...app.headers,
        'idempotency-key': '0195f866-1234-7abc-8abc-123456789abe',
      },
      body: JSON.stringify({
        requirements: [{ type: 'assert-create' }],
        updates,
      }),
    },
  );
  assert.equal(committed.status, 200);
  const result = await committed.json();
  assert.equal(result.metadata['table-uuid'], metadata['table-uuid']);

  const missingNamespaceCommit = await fetch(
    `${app.base}/v1/namespaces/missing/tables/staged`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        requirements: [{ type: 'assert-create' }],
        updates,
      }),
    },
  );
  assert.equal(missingNamespaceCommit.status, 404);
  assert.equal(
    (await missingNamespaceCommit.json()).error.type,
    'NoSuchNamespaceException',
  );

  const commitTransaction = app.catalog.commitTableMetadataTransaction;
  app.catalog.commitTableMetadataTransaction = undefined;
  let unsupportedAtomicCommit;
  try {
    unsupportedAtomicCommit = await fetch(
      `${app.base}/v1/namespaces/analytics/tables/unsupported-atomic`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify({
          requirements: [{ type: 'assert-create' }],
          updates,
        }),
      },
    );
  } finally {
    app.catalog.commitTableMetadataTransaction = commitTransaction;
  }
  assert.equal(unsupportedAtomicCommit.status, 406);
  allowNamespaceWrites = false;
  const replay = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/staged`,
    {
      method: 'POST',
      headers: {
        ...app.headers,
        'idempotency-key': '0195f866-1234-7abc-8abc-123456789abe',
      },
      body: JSON.stringify({
        requirements: [{ type: 'assert-create' }],
        updates,
      }),
    },
  );
  assert.equal(replay.status, 403);
  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/staged`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
});

test('unregister keeps old storage unavailable to another staged table',
  async (t) => {
    const app = await startBackendServer();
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
    const tablesUrl = `${app.base}/v1/namespaces/analytics/tables`;
    const created = await fetch(tablesUrl, {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'original', schema }),
    });
    assert.equal(created.status, 200);
    const table = await created.json();
    const unregistered = await fetch(`${tablesUrl}/original/unregister`, {
      method: 'POST',
      headers: app.headers,
    });
    assert.equal(unregistered.status, 200);
    assert.equal(
      (await app.catalog.loadStagedTableMetadata({
        namespace: ['analytics'],
        name: 'original',
      })).location,
      table.metadata.location,
    );

    const failedRegistration = await fetch(
      `${app.base}/v1/namespaces/analytics/register`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify({
          name: 'original',
          'metadata-location': pathToFileURL(
            join(app.warehouse, 'missing.metadata.json'),
          ).href,
        }),
      },
    );
    assert.equal(failedRegistration.status, 404);
    assert.equal(
      (await app.catalog.loadStagedTableMetadata({
        namespace: ['analytics'],
        name: 'original',
      })).location,
      table.metadata.location,
    );

    const staged = await fetch(tablesUrl, {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'other',
        schema,
        location: table.metadata.location,
        'stage-create': true,
      }),
    });
    assert.equal(staged.status, 409);

    const registered = await fetch(
      `${app.base}/v1/namespaces/analytics/register`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify({
          name: 'original',
          'metadata-location': table['metadata-location'],
        }),
      },
    );
    assert.equal(registered.status, 200);
    assert.equal(
      await app.catalog.loadStagedTableMetadata({
        namespace: ['analytics'],
        name: 'original',
      }),
      undefined,
    );
  });

test('assert-create cannot reuse a soft-deleted table location', async (t) => {
  const app = await startBackendServer();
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
  const tablesUrl = `${app.base}/v1/namespaces/analytics/tables`;
  const created = await fetch(tablesUrl, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ name: 'retired', schema }),
  });
  assert.equal(created.status, 200);
  const location = (await created.json()).config['table-location'];
  const dropped = await fetch(`${tablesUrl}/retired`, {
    method: 'DELETE',
    headers: app.headers,
  });
  assert.equal(dropped.status, 204);

  const metadata = createMetadata(location, schema);
  const updates = [
    { action: 'assign-uuid', uuid: metadata['table-uuid'] },
    { action: 'add-schema', schema: metadata.schemas[0] },
    { action: 'set-current-schema', 'schema-id': -1 },
    { action: 'add-spec', spec: metadata['partition-specs'][0] },
    { action: 'set-default-spec', 'spec-id': -1 },
    { action: 'add-sort-order', 'sort-order': metadata['sort-orders'][0] },
    { action: 'set-default-sort-order', 'sort-order-id': -1 },
    { action: 'set-location', location: metadata.location },
    { action: 'set-properties', updates: metadata.properties },
  ];
  const commit = await fetch(`${tablesUrl}/replacement`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      requirements: [{ type: 'assert-create' }],
      updates,
    }),
  });
  assert.equal(commit.status, 400);
  assert.equal((await commit.json()).error.type, 'BadRequestException');
});

test('renames a table and keeps its storage root', async (t) => {
  const app = await startBackendServer();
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

  const invalidRename = functionRouteContext(app.catalog, [
    'tables',
    'rename',
  ], { method: 'POST' });
  invalidRename.context.request = requestFrom(
    [Buffer.from('null')],
    { 'content-type': 'application/json' },
  );
  invalidRename.context.request.method = 'POST';
  await assert.rejects(
    renameTableRoute(invalidRename.context),
    { status: 400 },
  );

  const renameEvents = (destination) => fetch(
    `${app.base}/v1/tables/rename`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        source: { namespace: ['analytics'], name: 'events' },
        destination: { namespace: ['analytics'], name: destination },
      }),
    },
  );
  const originalLoadTable = app.catalog.loadTable.bind(app.catalog);
  const originalListTableLocations = app.catalog.listTableLocations.bind(
    app.catalog,
  );
  let reportChangedTableLocation = false;
  let reportChangedNamespaceLocation = false;
  app.catalog.listTableLocations = async (...args) => {
    const locations = await originalListTableLocations(...args);
    if (!reportChangedTableLocation && !reportChangedNamespaceLocation) {
      return locations;
    }
    return locations.map((entry) => {
      if (entry.identifier.name !== 'events') {
        return entry;
      }
      return {
        ...entry,
        ...(reportChangedTableLocation && {
          metadataLocation: `${entry.metadataLocation}-changed`,
        }),
        ...(reportChangedNamespaceLocation && {
          namespaceLocation: pathToFileURL(
            join(app.warehouse, 'analytics-moved'),
          ).href,
        }),
      };
    });
  };
  let tableLoads = 0;
  app.catalog.loadTable = async (...args) => {
    const table = await originalLoadTable(...args);
    tableLoads += 1;
    return tableLoads === 2
      ? {
          ...table,
          metadata: {
            ...table.metadata,
            'table-uuid': 'a0000000-0000-4000-8000-000000000001',
          },
        }
      : table;
  };
  reportChangedTableLocation = true;
  const changedUuid = await renameEvents('changed-uuid');
  reportChangedTableLocation = false;
  app.catalog.loadTable = originalLoadTable;
  assert.equal(changedUuid.status, 409);
  assert.equal((await changedUuid.json()).error.type, 'CommitFailedException');

  tableLoads = 0;
  app.catalog.loadTable = async (...args) => {
    const table = await originalLoadTable(...args);
    tableLoads += 1;
    return tableLoads === 2
      ? {
          ...table,
          metadata: {
            ...table.metadata,
            location: `${table.metadata.location}-changed`,
          },
        }
      : table;
  };
  reportChangedTableLocation = true;
  const changedLocation = await renameEvents('changed-location');
  reportChangedTableLocation = false;
  app.catalog.loadTable = originalLoadTable;
  assert.equal(changedLocation.status, 409);

  reportChangedNamespaceLocation = true;
  const changedDestination = await renameEvents('changed-namespace');
  reportChangedNamespaceLocation = false;
  assert.equal(changedDestination.status, 409);
  assert.equal(
    (await changedDestination.json()).error.type,
    'CommitFailedException',
  );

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
  assert.equal(oldIdentifier.status, 404, await oldIdentifier.text());

  assert.equal(await renameTableRoute(functionRouteContext(
    {}, ['tables', 'rename'], { method: 'GET' },
  ).context), false);
  const missingSource = await fetch(`${app.base}/v1/tables/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'missing' },
      destination: { namespace: ['analytics'], name: 'moved' },
    }),
  });
  assert.equal(missingSource.status, 404);
  assert.equal(
    (await missingSource.json()).error.type,
    'NoSuchTableException',
  );

  const missingNamespace = await fetch(`${app.base}/v1/tables/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'renamed' },
      destination: { namespace: ['missing'], name: 'moved' },
    }),
  });
  assert.equal(missingNamespace.status, 404);
  assert.equal(
    (await missingNamespace.json()).error.type,
    'NoSuchNamespaceException',
  );
});

test('rejects a cross-namespace rename outside the destination root', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  await createNamespace(app.base, app.headers, ['archive']);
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
  const original = await created.json();
  const originalRoot = original.config['table-location'];

  const renamed = await fetch(`${app.base}/v1/tables/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'events' },
      destination: { namespace: ['archive'], name: 'events' },
    }),
  });
  assert.equal(renamed.status, 406);

  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
  assert.equal((await loaded.json()).config['table-location'], originalRoot);

  const overlap = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'overlap',
        schema,
        location: originalRoot,
      }),
    },
  );
  assert.equal(overlap.status, 400);
});

test('rejects unsafe view renames and reuses duplicate versions', async (t) => {
  const app = await startServer({ authorize: async () => true });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  await createNamespace(app.base, app.headers, ['archive']);
  const created = await fetch(`${app.base}/v1/namespaces/analytics/views`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      name: 'daily',
      schema: { type: 'struct', fields: [] },
      'view-version': {
        representations: [
          { type: 'sql', dialect: 'ansi', sql: 'SELECT 1' },
        ],
        'default-namespace': ['analytics'],
        summary: {},
      },
    }),
  });
  assert.equal(created.status, 200);
  const original = await created.json();
  const initialVersion = original.metadata.versions[0];
  assert.ok(initialVersion);
  const originalLocation = original.metadata.location;
  const originalMetadataLocation = original['metadata-location'];

  const renamed = await fetch(`${app.base}/v1/views/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'daily' },
      destination: { namespace: ['archive'], name: 'daily' },
    }),
  });
  assert.equal(renamed.status, 403);
  assert.match(
    (await renamed.json()).error.message,
    /inside their namespace location/u,
  );
  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/views/daily`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
  const loadedView = await loaded.json();
  assert.equal(loadedView.metadata.location, originalLocation);
  assert.equal(loadedView['metadata-location'], originalMetadataLocation);
  const destinationView = await fetch(
    `${app.base}/v1/namespaces/archive/views/daily`,
    { headers: app.headers },
  );
  assert.equal(destinationView.status, 404);
  const unchangedCommit = await fetch(
    `${app.base}/v1/namespaces/analytics/views/daily`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ requirements: [], updates: [] }),
    },
  );
  assert.equal(unchangedCommit.status, 200);
  const movedView = await fetch(
    `${app.base}/v1/namespaces/analytics/views/daily`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        requirements: [],
        updates: [{ action: 'set-location', location: 'moved/daily' }],
      }),
    },
  );
  assert.equal(movedView.status, 200);
  assert.equal(
    (await movedView.json()).metadata.location,
    pathToFileURL(join(app.warehouse, 'analytics', 'moved/daily')).href,
  );
  const unchangedRename = await fetch(`${app.base}/v1/views/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'daily' },
      destination: { namespace: ['analytics'], name: 'daily' },
    }),
  });
  assert.equal(unchangedRename.status, 204);
  const oldDestinationIdentifier = await fetch(
    `${app.base}/v1/namespaces/archive/views/daily`,
    { headers: app.headers },
  );
  assert.equal(oldDestinationIdentifier.status, 404);

  const commit = async (updates) => await fetch(
    `${app.base}/v1/namespaces/analytics/views/daily`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        requirements: [{
          type: 'assert-view-uuid',
          uuid: original.metadata['view-uuid'],
        }],
        updates,
      }),
    },
  );
  const secondVersion = {
    ...initialVersion,
    'version-id': 2,
    'timestamp-ms': String(BigInt(initialVersion['timestamp-ms']) + 1n),
    representations: [
      { type: 'sql', dialect: 'ansi', sql: 'SELECT 2' },
    ],
  };
  let response = await commit([
    { action: 'add-view-version', 'view-version': secondVersion },
    { action: 'set-current-view-version', 'view-version-id': -1 },
  ]);
  assert.equal(response.status, 200);
  assert.equal((await response.json()).metadata['current-version-id'], 2);

  response = await commit([
    { action: 'add-view-version', 'view-version': initialVersion },
    {
      action: 'set-current-view-version',
      'view-version-id': initialVersion['version-id'],
    },
  ]);
  assert.equal(response.status, 200);
  let metadata = (await response.json()).metadata;
  assert.equal(metadata['current-version-id'], initialVersion['version-id']);
  assert.equal(metadata.versions.length, 2);

  response = await commit([
    {
      action: 'set-current-view-version',
      'view-version-id': secondVersion['version-id'],
    },
  ]);
  assert.equal(response.status, 200);

  const equivalentVersionWithNewId = {
    ...initialVersion,
    'version-id': 3,
    'timestamp-ms': String(BigInt(initialVersion['timestamp-ms']) + 2n),
  };
  response = await commit([
    {
      action: 'add-view-version',
      'view-version': equivalentVersionWithNewId,
    },
    {
      action: 'set-current-view-version',
      'view-version-id': initialVersion['version-id'],
    },
  ]);
  assert.equal(response.status, 200);
  metadata = (await response.json()).metadata;
  assert.equal(metadata['current-version-id'], initialVersion['version-id']);
  assert.deepEqual(
    metadata.versions.map((version) => version['version-id']),
    [initialVersion['version-id'], secondVersion['version-id']],
  );

  response = await commit([
    {
      action: 'add-view-version',
      'view-version': {
        ...secondVersion,
        representations: [
          { type: 'sql', dialect: 'ansi', sql: 'SELECT 3' },
        ],
      },
    },
  ]);
  assert.equal(response.status, 200, await response.clone().text());
  metadata = (await response.json()).metadata;
  assert.deepEqual(
    metadata.versions.map((version) => version['version-id']),
    [initialVersion['version-id'], secondVersion['version-id'], 3],
  );
});

test('validates table creation and commit request shapes', async (t) => {
  let failTableEnrichment = false;
  const app = await startServer({
    loadTableEnrichment: async () => {
      if (failTableEnrichment) {
        throw new Error('table response enrichment failed');
      }
      return {};
    },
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

  const invalidStageFlag = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'invalid-stage',
        schema,
        'stage-create': 'true',
      }),
    },
  );
  assert.equal(invalidStageFlag.status, 400);

  const invalidLocation = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'invalid-location', schema, location: 42 }),
    },
  );
  assert.equal(invalidLocation.status, 400);

  const created = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ name: 'events', schema }),
  });
  assert.equal(created.status, 200);
  const createdBody = await created.json();
  failTableEnrichment = true;
  const uncertainPublication = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'uncertain-publication', schema }),
    },
  );
  assert.equal(uncertainPublication.status, 500);
  assert.equal(
    (await uncertainPublication.json()).error.type,
    'CommitStateUnknownException',
  );
  failTableEnrichment = false;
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

test('validates table registration requests and metadata boundaries', async (t) => {
  let oversizedMetadata = false;
  const fileIO = {
    async size(location, signal) {
      if (oversizedMetadata) {
        return 64n * 1024n * 1024n + 1n;
      }
      if (String(location).endsWith('/missing.json')) {
        return undefined;
      }
      return await localFileIO.size(location, signal);
    },
    async read(location, signal) {
      return await localFileIO.read(location, signal);
    },
    async readRange(location, offset, length, expectedSize, signal) {
      return await localFileIO.readRange(
        location,
        offset,
        length,
        expectedSize,
        signal,
      );
    },
  };
  const app = await startServer({ fileIO });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);

  const nonRegistrationRoute = functionRouteContext(
    {},
    ['namespaces', 'analytics', 'register'],
    { method: 'GET' },
  );
  assert.equal(
    await namespaceRegisterRoute(
      nonRegistrationRoute.context,
      ['analytics'],
    ),
    undefined,
  );

  for (const [body, expectedStatus] of [
    [null, 400],
    [{ name: 'events', overwrite: true }, 400],
    [{ name: 'events', overwrite: false }, 400],
    [{ name: '../events', 'metadata-location': '/warehouse/events.json' }, 400],
    [{ name: 'events', 'metadata-location': 42 }, 400],
  ]) {
    const response = await fetch(
      `${app.base}/v1/namespaces/analytics/register`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify(body),
      },
    );
    assert.equal(response.status, expectedStatus);
  }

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

  oversizedMetadata = true;
  const oversized = await fetch(
    `${app.base}/v1/namespaces/analytics/register`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'large',
        'metadata-location': pathToFileURL(
          join(app.warehouse, 'analytics', 'large.json'),
        ).href,
      }),
    },
  );
  assert.equal(oversized.status, 413);

  oversizedMetadata = false;
  const missing = await fetch(
    `${app.base}/v1/namespaces/analytics/register`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'missing',
        'metadata-location': pathToFileURL(
          join(app.warehouse, 'analytics', 'missing.json'),
        ).href,
      }),
    },
  );
  assert.equal(missing.status, 404);
});

test('registers validated metadata stored under the target namespace', async (t) => {
  const app = await startServer({
    fileIO: {
      ...localFileIO,
      async read(location, signal) {
        return await localFileIO.read(location, signal);
      },
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const namespaceRoot = join(app.warehouse, 'analytics-data');
  const namespace = await fetch(`${app.base}/v1/namespaces`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      namespace: ['analytics'],
      properties: { location: pathToFileURL(namespaceRoot).href },
    }),
  });
  assert.equal(namespace.status, 200);

  const tableRoot = join(namespaceRoot, 'imported');
  const metadataLocation = join(tableRoot, 'metadata', '00000.metadata.json');
  await mkdir(join(tableRoot, 'metadata'), { recursive: true });
  const metadata = createMetadata(
    pathToFileURL(tableRoot).href,
    {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
    },
    { formatVersion: 2 },
  );
  await writeFile(metadataLocation, stringifyIcebergJson(metadata));

  const registered = await fetch(
    `${app.base}/v1/namespaces/analytics/register`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'imported',
        'metadata-location': pathToFileURL(metadataLocation).href,
      }),
    },
  );
  assert.equal(registered.status, 200);
  const result = parseIcebergJson(await registered.text());
  assert.equal(result.metadata.location, pathToFileURL(tableRoot).href);
  assert.equal(
    result['metadata-location'],
    pathToFileURL(metadataLocation).href,
  );

  const overwritten = await fetch(
    `${app.base}/v1/namespaces/analytics/register`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'imported',
        overwrite: true,
        'metadata-location': pathToFileURL(metadataLocation).href,
      }),
    },
  );
  assert.equal(overwritten.status, 200);

  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/imported`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
});

test('rejects registration when FileIO cannot bound metadata reads', async (t) => {
  let readCount = 0;
  const app = await startServer({
    fileIO: {
      async read(location, signal) {
        readCount += 1;
        return await localFileIO.read(location, signal);
      },
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const response = await fetch(
    `${app.base}/v1/namespaces/analytics/register`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'unbounded',
        'metadata-location': pathToFileURL(join(
          app.warehouse,
          'analytics',
          'unbounded',
          'metadata',
          'v1.metadata.json',
        )).href,
      }),
    },
  );
  assert.equal(response.status, 503);
  assert.equal(readCount, 0);
});

test('maps table registration failures from namespace and response handling', async () => {
  const metadataLocation =
    'file:///warehouse/analytics/events/metadata/v00001.metadata.json';
  const metadata = createMetadata(
    'file:///warehouse/analytics/events',
    { type: 'struct', 'schema-id': 0, fields: [] },
    { formatVersion: 2 },
  );
  const metadataText = stringifyIcebergJson(metadata);
  const makeContext = (catalogOverrides = {}, optionsOverrides = {}) => {
    const route = functionRouteContext({
      warehouse: '/warehouse',
      async listTableLocations() {
        return [];
      },
      async listNamespaces() {
        return [];
      },
      async softDeleteTabular() {},
      async listDeletedTabularsPage() {
        return { values: [], nextPageToken: null };
      },
      async loadNamespace() {
        return {};
      },
      async loadTable() {
        throw new IcebergError('CATALOG_NOT_FOUND', 'table not found');
      },
      async registerTable() {
        throw new IcebergError('CATALOG_NOT_FOUND', 'namespace disappeared');
      },
      ...catalogOverrides,
    }, [
      'namespaces',
      'analytics',
      'register',
    ], {
      method: 'POST',
      url: 'http://catalog/v1/namespaces/analytics/register',
    });
    const request = requestFrom([
      JSON.stringify({ name: 'events', 'metadata-location': metadataLocation }),
    ], { 'content-type': 'application/json' });
    request.method = 'POST';
    request.url = '/v1/namespaces/analytics/register';
    route.context.request = request;
    route.context.options.fileIO = {
      async readBounded() {
        return Buffer.from(metadataText);
      },
      async read() {
        return metadataText;
      },
    };
    Object.assign(route.context.options, optionsOverrides);
    route.context.validateTable = async () => {};
    return route.context;
  };

  await assert.rejects(
    namespaceRegisterRoute(makeContext(), ['analytics']),
    { status: 404, errorType: 'NoSuchNamespaceException' },
  );

  let namespaceLoads = 0;
  const movedNamespace = makeContext({
    async loadNamespace() {
      namespaceLoads += 1;
      if (namespaceLoads === 2) {
        throw new IcebergError('CATALOG_NOT_FOUND', 'namespace disappeared');
      }
      return {};
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(movedNamespace, ['analytics']),
    { status: 404, errorType: 'NoSuchNamespaceException' },
  );

  let reservation = metadata;
  let reservationReleases = 0;
  let reservationRestores = 0;
  const failedRegistration = makeContext({
    async loadStagedTableMetadata() {
      return reservation;
    },
    async releaseTableLocationReservation(_id, location) {
      assert.equal(location, metadata.location);
      reservationReleases += 1;
      reservation = undefined;
    },
    async reserveTableLocation(_id, restoredMetadata) {
      reservationRestores += 1;
      reservation = restoredMetadata;
    },
    async registerTable() {
      if (reservation) {
        throw new IcebergError(
          'CATALOG_ALREADY_EXISTS', 'Table locations must not overlap',
        );
      }
      throw new Error('registration validation failed');
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(failedRegistration, ['analytics']),
    /registration validation failed/u,
  );
  assert.equal(reservationReleases, 1);
  assert.equal(reservationRestores, 1);
  assert.equal(reservation, metadata);

  const atomicRegistration = makeContext({
    async loadStagedTableMetadata() {
      return reservation;
    },
    async releaseTableLocationReservation() {
      assert.fail('Registration validation must leave the reservation intact');
    },
    async registerTable() {
      throw new Error('registration validation failed');
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(atomicRegistration, ['analytics']),
    /registration validation failed/u,
  );

  const publicationResponse = makeContext({
    async registerTable() {
      return {
        metadata,
        metadataLocation,
      };
    },
  }, {
    loadTableEnrichment: async () => {
      throw new Error('table response enrichment failed');
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(publicationResponse, ['analytics']),
    { status: 500, errorType: 'CommitStateUnknownException' },
  );
});

test('does not register a table whose location belongs to another namespace', async (t) => {
  let credentialRequests = 0;
  const app = await startServer({
    loadStorageCredentials: async () => {
      credentialRequests += 1;
      return [{ prefix: 'file:///warehouse', config: { token: 'secret' } }];
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['finance']);
  await createNamespace(app.base, app.headers, ['sandbox']);
  const created = await fetch(`${app.base}/v1/namespaces/finance/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      name: 'ledger',
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
    }),
  });
  assert.equal(created.status, 200);
  const table = parseIcebergJson(await created.text());
  const registered = await fetch(
    `${app.base}/v1/namespaces/sandbox/register`,
    {
      method: 'POST',
      headers: {
        ...app.headers,
        'x-iceberg-access-delegation': 'vended-credentials',
      },
      body: JSON.stringify({
        name: 'copied-ledger',
        'metadata-location': table['metadata-location'],
      }),
    },
  );
  assert.equal(registered.status, 403);
  assert.equal(credentialRequests, 0);
});

test('recovers unregistered tables through REST and SQL in a shared warehouse', async (t) => {
  let sourceAccess = true;
  const app = await startServer({
    allowCrossNamespaceRegistration: true,
    sql: { writeEnabled: true },
    authorize: ({ resource }) =>
      sourceAccess || resource.kind !== 'namespace' ||
        resource.namespace[0] !== 'sales',
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['sales']);
  await createNamespace(app.base, app.headers, ['recovery']);
  await createNamespace(app.base, app.headers, ['archive']);
  const request = (path, method, body) => fetch(app.base + path, {
    method,
    headers: app.headers,
    ...(body && { body: JSON.stringify(body) }),
  });
  const sql = (query, parameters = [], mode = 'execute') => request(
    '/v1/sql', 'POST', { query, parameters, mode, namespace: ['recovery'] },
  );
  const read = async (response, status = 200) => {
    const body = await response.text();
    assert.equal(response.status, status, body);
    return body ? parseIcebergJson(body) : undefined;
  };
  await read(await sql('CREATE TABLE sales.orders (id INT)'));
  await read(await sql('INSERT INTO sales.orders VALUES (10)'));
  const source = '/v1/namespaces/sales/tables/orders';
  const target = '/v1/namespaces/recovery/tables/orders';
  const detached = await read(await request(`${source}/unregister`, 'POST'));
  const file = detached['metadata-location'];
  const registration = { name: 'orders', 'metadata-location': file };
  const register = () => request('/v1/namespaces/recovery/register', 'POST',
    registration);

  sourceAccess = false;
  await read(await register(), 403);
  assert.equal((await request(target, 'HEAD')).status, 404);
  sourceAccess = true;
  const restored = await read(await register());
  assert.equal(restored['metadata-location'], file);
  const uuid = detached.metadata['table-uuid'];
  assert.equal(restored.metadata['table-uuid'], uuid);
  await read(await sql('INSERT INTO recovery.orders VALUES (20)'));
  await read(await sql('CREATE TABLE sales.orders (id INT)'));
  const replacement = await read(await request(source, 'GET'));
  assert.notEqual(replacement.metadata.location, detached.metadata.location);
  await read(await request(`${source}?purgeRequested=true`, 'DELETE'), 204);
  const selected = await read(await sql(
    'SELECT id FROM recovery.orders ORDER BY id', [], 'query',
  ));
  assert.deepEqual(selected.rows, [[10], [20]]);
  const updated = await read(await request(`${target}/unregister`, 'POST'));

  const result = await read(await sql(
    "CALL system.register_table('archive.orders', $1)",
    [updated['metadata-location']],
  ));
  assert.equal(result.kind, 'registration');
  assert.equal(result.metadataLocation, updated['metadata-location']);
  const archive = '/v1/namespaces/archive/tables/orders';
  const published = await read(await request(archive, 'GET'));
  assert.equal(published.metadata['table-uuid'], uuid);
  await read(await request(`${archive}?purgeRequested=true`, 'DELETE'), 204);
  assert.equal((await request(archive, 'HEAD')).status, 404);
  await assert.rejects(access(fileURLToPath(published['metadata-location'])), {
    code: 'ENOENT',
  });
});

test('checks commit requirements with no updates and rejects invalid updates', async (t) => {
  let failTableResponse = false;
  const app = await startServer({
    loadTableEnrichment: async () => {
      if (failTableResponse) {
        throw new Error('table response enrichment failed');
      }
      return {};
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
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
  const table = parseIcebergJson(await created.text());
  const url = `${app.base}/v1/namespaces/analytics/tables/events`;
  const commit = (body) => fetch(url, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify(body),
  });
  const currentMetadata = await commit({
    'expected-metadata-location': table['metadata-location'],
    requirements: [],
    updates: [],
  });
  assert.equal(currentMetadata.status, 200);
  const invalidExpectedLocation = await commit({
    'expected-metadata-location': 42,
    requirements: [],
    updates: [],
  });
  assert.equal(invalidExpectedLocation.status, 400);
  const staleExpectedLocation = await commit({
    'expected-metadata-location': 'file:///stale.metadata.json',
    requirements: [],
    updates: [],
  });
  assert.equal(staleExpectedLocation.status, 409);

  const staleRequirement = await fetch(url, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      requirements: [{
        type: 'assert-ref-snapshot-id',
        ref: 'main',
        'snapshot-id': 42,
      }],
      updates: [],
    }),
  });
  assert.equal(staleRequirement.status, 409);
  assert.equal(
    (await staleRequirement.json()).error.type,
    'CommitFailedException',
  );

  const duplicateSchema = table.metadata.schemas[0];
  const invalidUpdate = await fetch(url, {
    method: 'POST',
    headers: app.headers,
    body: stringifyIcebergJson({
      requirements: [{
        type: 'assert-current-schema-id',
        'current-schema-id': 0,
      }],
      updates: [{ action: 'add-schema', schema: duplicateSchema }],
    }),
  });
  assert.equal(invalidUpdate.status, 409);
  assert.equal(
    (await invalidUpdate.json()).error.type,
    'CommitFailedException',
  );
  failTableResponse = true;
  const failedUnchangedResponse = await commit({
    'expected-metadata-location': table['metadata-location'],
    requirements: [],
    updates: [],
  });
  assert.equal(failedUnchangedResponse.status, 500);
  assert.equal(
    (await failedUnchangedResponse.json()).error.type,
    'InternalServerError',
  );
});

test('validates table-create commit requirements before applying updates', () => {
  assert.throws(() => applyTableCreateCommit([], []), { status: 400 });
  assert.throws(() => applyTableCreateCommit([
    { type: 'assert-table-uuid', uuid: '00000000-0000-4000-8000-000000000001' },
  ], []), { status: 400 });
  assert.throws(() => applyTableCreateCommit([
    { type: 'assert-create' },
  ], []), { icebergCode: 'INVALID_METADATA' });

  const originalGet = Reflect.get;
  let fallbackLookups = 0;
  Reflect.get = (target, property, receiver) => {
    if (target === icebergRest && property === 'applyTableCreateCommit') {
      fallbackLookups += 1;
      return undefined;
    }
    return receiver === undefined
      ? originalGet(target, property)
      : originalGet(target, property, receiver);
  };
  try {
    for (const updates of [
      [],
      [{ action: 'upgrade-format-version', 'format-version': 1 }],
    ]) {
      assert.throws(
        () => applyTableCreateCommit([{ type: 'assert-create' }], updates),
        { icebergCode: 'INVALID_METADATA' },
      );
    }
    assert.equal(fallbackLookups, 2);
  } finally {
    Reflect.get = originalGet;
  }
});

test('preserves backend failures while loading a table for commit', async (t) => {
  const app = await startBackendServer();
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
        schema: {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
        },
      }),
    },
  );
  assert.equal(created.status, 200);

  const originalLoadTable = app.catalog.loadTable;
  app.catalog.loadTable = async () => {
    throw new IcebergError(
      'SERVICE_UNAVAILABLE',
      'Catalog storage is temporarily unavailable',
    );
  };
  let response;
  try {
    response = await fetch(
      `${app.base}/v1/namespaces/analytics/tables/events`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify({ requirements: [], updates: [] }),
      },
    );
  } finally {
    app.catalog.loadTable = originalLoadTable;
  }
  assert.equal(response.status, 503);
  assert.equal(
    (await response.json()).error.type,
    'ServiceUnavailableException',
  );
});

test('covers maintenance policy and task management routes', async () => {
  const policyTypes = [
    'system.snapshot-expiry',
    'system.orphan-file-removal',
    'system.data-compaction',
  ];
  let deleted = false;
  let receivedPolicy;
  let includeOldestReadyAt = true;
  const catalog = {
    async listMaintenancePoliciesPage(options) {
      assert.equal(options.pageSize, 100);
      assert.equal(options.pageToken, '');
      return {
        values: [{
          id: 'policy-1',
          type: policyTypes[0],
          scope: { type: 'warehouse' },
          content: { version: '1', enabled: true, config: {} },
          updatedAt: 0,
        }],
        nextPageToken: undefined,
      };
    },
    async putMaintenancePolicy(type, scope, content) {
      receivedPolicy = { type, scope, content };
      return { id: 'policy-1', type, scope, content, updatedAt: 0 };
    },
    async deleteMaintenancePolicy() {
      const result = deleted;
      deleted = false;
      return result;
    },
    async getApplicableMaintenancePolicies(scope) {
      return [{
        type: policyTypes[0],
        scope,
        config: {},
        appliedAt: scope.type,
      }];
    },
    async getTaskQueueStats() {
      return {
        catalogName: 'test-catalog',
        sampledAt: 0,
        queued: 1,
        ready: 1,
        running: 0,
        succeeded: 2,
        failed: 0,
        cancelled: 0,
        ...(includeOldestReadyAt && { oldestReadyAt: 1 }),
        byType: [{
          type: policyTypes[0],
          queued: 1,
          ready: 1,
          running: 0,
          succeeded: 2,
          failed: 0,
          cancelled: 0,
          ...(includeOldestReadyAt && { oldestReadyAt: 1 }),
        }],
      };
    },
  };
  const route = async (
    resource,
    method = 'GET',
    body,
    routeCatalog = catalog,
    warehouse = 'test-catalog',
  ) => {
    const { context, response } = functionRouteContext(routeCatalog, [], {
      method,
      url: `http://catalog/management/v1/warehouse/${warehouse}/${resource}`,
      serverOptions: {
        authorizationManagement: { async authorize() { return true; } },
      },
    });
    response.headers = {};
    response.setHeader = (name, value) => {
      response.headers[name.toLowerCase()] = value;
    };
    response.writeHead = (status, headers = {}) => {
      response.status = status;
      Object.assign(response.headers, headers);
    };
    if (body !== undefined) {
      context.request = requestFrom(
        [Buffer.from(JSON.stringify(body))],
        { 'content-type': 'application/json' },
      );
      context.request.method = method;
    }
    const handled = await maintenanceManagementRoute(context);
    return { handled, response };
  };
  const policyBody = (type, scope) => ({
    type,
    scope,
    content: {
      version: '1',
      enabled: true,
      config: { 'interval-ms': 60_000 },
    },
  });

  assert.equal(await maintenanceManagementRoute(
    functionRouteContext(catalog, [], {
      url: 'http://catalog/v1/namespaces',
    }).context,
  ), false);
  await assert.rejects(
    route('maintenance-policies', 'GET', undefined, catalog, 'other'),
    { status: 404 },
  );

  const listed = await route('maintenance-policies');
  assert.equal(listed.handled, true);
  assert.equal(JSON.parse(listed.response.body).policies[0]['updated-at'],
    '1970-01-01T00:00:00.000Z');
  await assert.rejects(route('maintenance-policies?pageSize=1001'), {
    status: 400,
  });
  await assert.rejects(
    route('maintenance-policies', 'GET', undefined, {
      ...catalog,
      listMaintenancePoliciesPage: undefined,
    }),
    { status: 406 },
  );

  for (const [index, type] of policyTypes.entries()) {
    let scope;
    if (index === 0) {
      scope = { type: 'warehouse' };
    } else if (index === 1) {
      scope = { type: 'namespace', namespace: ['analytics'] };
    } else {
      scope = {
        type: 'table',
        identifier: { namespace: ['analytics'], name: 'events' },
      };
    }
    const saved = await route('maintenance-policies', 'PUT',
      policyBody(type, scope));
    assert.equal(saved.handled, true);
    assert.deepEqual(receivedPolicy.scope, scope);
  }
  await assert.rejects(
    route('maintenance-policies', 'PUT', policyBody('invalid', {
      type: 'warehouse',
    })),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    route('maintenance-policies', 'PUT', policyBody(policyTypes[0], {
      type: 'warehouse',
    }), {
      ...catalog,
      putMaintenancePolicy: undefined,
    }),
    { status: 406 },
  );
  await assert.rejects(
    route('maintenance-policies', 'PUT', policyBody(policyTypes[0], {
      type: 'namespace',
      namespace: [],
    })),
    { status: 400 },
  );
  await assert.rejects(
    route('maintenance-policies', 'PUT', {
      ...policyBody(policyTypes[0], { type: 'warehouse' }),
      content: {
        version: '1', enabled: true, config: { nested: {} },
      },
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  await assert.rejects(
    route('maintenance-policies', 'DELETE', policyBody(policyTypes[0], {
      type: 'warehouse',
    })),
    { status: 404 },
  );
  deleted = true;
  const removed = await route('maintenance-policies', 'DELETE',
    policyBody(policyTypes[0], { type: 'warehouse' }));
  assert.equal(removed.response.status, 204);
  assert.equal(removed.response.headers['cache-control'], 'no-store');
  await assert.rejects(
    route('maintenance-policies', 'DELETE', policyBody(policyTypes[0], {
      type: 'warehouse',
    }), {
      ...catalog,
      deleteMaintenancePolicy: undefined,
    }),
    { status: 406 },
  );

  const resolved = await route('maintenance-policies/resolve', 'POST', {
    scope: { type: 'namespace', namespace: ['analytics'] },
  });
  assert.equal(JSON.parse(resolved.response.body).policies[0].appliedAt,
    'namespace');
  await assert.rejects(
    route('maintenance-policies/resolve', 'POST', { scope: null }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    route('maintenance-policies/resolve', 'POST', {
      scope: { type: 'warehouse' },
    }, {
      ...catalog,
      getApplicableMaintenancePolicies: undefined,
    }),
    { status: 406 },
  );
  const stats = await route('tasks/stats');
  assert.equal(JSON.parse(stats.response.body)['oldest-ready-at'],
    '1970-01-01T00:00:00.001Z');
  assert.equal(JSON.parse(stats.response.body)['by-type'][0]['oldest-ready-at'],
    '1970-01-01T00:00:00.001Z');
  includeOldestReadyAt = false;
  const statsWithoutOldest = await route('tasks/stats');
  const statsWithoutOldestBody = JSON.parse(statsWithoutOldest.response.body);
  assert.equal(Object.hasOwn(statsWithoutOldestBody, 'oldest-ready-at'), false);
  assert.equal(
    Object.hasOwn(statsWithoutOldestBody['by-type'][0], 'oldest-ready-at'),
    false,
  );
  await assert.rejects(
    route('tasks/stats', 'GET', undefined, {
      ...catalog,
      getTaskQueueStats: undefined,
    }),
    { status: 406 },
  );
  await assert.rejects(route('tasks/stats', 'POST'), { status: 404 });
  const missingManagementCallback = functionRouteContext(catalog, [], {
    url: 'http://catalog/management/v1/warehouse/test-catalog/tasks/stats',
    serverOptions: { authorizationManagement: false },
  });
  await assert.rejects(
    maintenanceManagementRoute(missingManagementCallback.context),
    { status: 403 },
  );
});
