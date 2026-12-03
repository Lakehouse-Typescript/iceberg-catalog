import { test } from 'node:test';

import {
  assert,
  bearerToken,
  createIcebergServer,
  createMetadata,
  createNamespace,
  handleSqlRequest,
  join,
  mkdtemp,
  parseSqlPropertyUpdate,
  pathToFileURL,
  requestFrom,
  responseCapture,
  rm,
  startServer,
  tmpdir,
  token,
} from './support.mjs';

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

test('DELETE with an IN subquery removes only matching rows', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const sql = (query, mode = 'execute') => fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ query, mode, namespace: ['analytics'] }),
  });
  const execute = async (query) => {
    const response = await sql(query);
    assert.equal(response.status, 200, await response.clone().text());
  };

  await execute('CREATE TABLE events (id BIGINT)');
  await execute('CREATE TABLE matched (id BIGINT)');
  for (const id of [1, 2, 3, 4]) {
    await execute(`INSERT INTO events VALUES (${id})`);
  }
  for (const id of [2, 4]) {
    await execute(`INSERT INTO matched VALUES (${id})`);
  }

  await execute(
    'DELETE FROM events WHERE id IN (SELECT id FROM matched)',
  );
  const remaining = await sql('SELECT id FROM events ORDER BY id', 'query');
  assert.equal(remaining.status, 200, await remaining.clone().text());
  assert.deepEqual((await remaining.json()).rows, [
    [{ $type: 'bigint', value: '1' }],
    [{ $type: 'bigint', value: '3' }],
  ]);
});

test('authorizes SQL view reads as view access', async (t) => {
  const authorizations = [];
  const app = await startServer({
    authorize: (_principal, action, _request, resource) => {
      authorizations.push([action, resource.kind, resource.identifier?.name]);
      return !(action === 'read' && resource.kind === 'table' &&
        resource.identifier.name === 'summary');
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const created = await fetch(
    `${app.base}/v1/namespaces/analytics/views`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'summary',
        schema: {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
        },
        'view-version': {
          representations: [{
            type: 'sql',
            dialect: 'spark',
            sql: 'SELECT 7 AS id',
          }],
          'default-namespace': ['analytics'],
          summary: {},
        },
      }),
    },
  );
  assert.equal(created.status, 200, await created.clone().text());

  const queried = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      query: 'SELECT id FROM summary',
      mode: 'query',
      namespace: ['analytics'],
    }),
  });
  assert.equal(queried.status, 200, await queried.clone().text());
  assert.deepEqual((await queried.json()).rows, [[7]]);
  assert.ok(authorizations.some(([action, kind, name]) =>
    action === 'read' && kind === 'view' && name === 'summary'));
  assert.equal(
    authorizations.some(([action, kind, name]) =>
      action === 'read' && kind === 'table' && name === 'summary'),
    false,
  );
});

test('executes DELETE filters that need a residual row scan', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const sql = (query, mode = 'execute') => fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ query, mode, namespace: ['analytics'] }),
  });
  const execute = async (query) => {
    const response = await sql(query);
    assert.equal(response.status, 200, await response.clone().text());
  };

  await execute('CREATE TABLE events (id BIGINT, label TEXT)');
  await execute("INSERT INTO events VALUES (1, 'keep')");
  await execute("INSERT INTO events VALUES (2, 'discard')");
  await execute('DELETE FROM events WHERE length(label) > 4');

  const remaining = await sql('SELECT id, label FROM events', 'query');
  assert.equal(remaining.status, 200, await remaining.clone().text());
  assert.deepEqual((await remaining.json()).rows, [
    [{ $type: 'bigint', value: '1' }, 'keep'],
  ]);
});

test('parses guarded SQL table properties and rejects malformed clauses', () => {
  assert.deepEqual(
    parseSqlPropertyUpdate(
      "ALTER TABLE analytics.events SET TBLPROPERTIES " +
        "('write.data.path' = 's3://bucket/events')",
    ),
    {
      identifier: { namespace: ['analytics'], name: 'events' },
      properties: { 'write.data.path': 's3://bucket/events' },
    },
  );
  assert.deepEqual(
    parseSqlPropertyUpdate(
      "alter table ICEBERG.\"finance\".\"daily\" set tblproperties " +
        "(write.metadata.path = 's3://bucket/o''brien', " +
        "'ordinary.path' = 'metadata');",
    ),
    {
      identifier: { namespace: ['finance'], name: 'daily' },
      properties: {
        'write.metadata.path': "s3://bucket/o'brien",
        'ordinary.path': 'metadata',
      },
    },
  );
  assert.deepEqual(
    parseSqlPropertyUpdate(
      "ALTER TABLE events SET TBLPROPERTIES " +
        "('write.folder-storage.path' = 'warehouse/events')",
    ),
    {
      identifier: { namespace: [], name: 'events' },
      properties: { 'write.folder-storage.path': 'warehouse/events' },
    },
  );
  assert.deepEqual(
    parseSqlPropertyUpdate(
      'ALTER TABLE `analytics`.`daily` SET TBLPROPERTIES ' +
        "('write.object-storage.path' = 's3://bucket/(daily)')",
    ),
    {
      identifier: { namespace: ['analytics'], name: 'daily' },
      properties: { 'write.object-storage.path': 's3://bucket/(daily)' },
    },
  );
  assert.deepEqual(
    parseSqlPropertyUpdate(
      'ALTER TABLE tenant.analytics.daily SET TBLPROPERTIES ' +
        "('write.data.path' = 's3://bucket/daily');",
    ),
    {
      identifier: {
        namespace: ['tenant', 'analytics'],
        name: 'daily',
      },
      properties: { 'write.data.path': 's3://bucket/daily' },
    },
  );

  for (const query of [
    'SELECT 1',
    'ALTERTABLE events SET TBLPROPERTIES (\'write.data.path\' = \'x\')',
    'ALTER TABLE events',
    'ALTER TABLE events SET SOMETHING (x)',
    'ALTER TABLE events SET TBLPROPERTIES',
    'ALTER TABLE events SET TBLPROPERTIES (',
    "ALTER TABLE events SET TBLPROPERTIES ('write.data.path' = 'x') extra",
    'ALTER TABLE events SET TBLPROPERTIES (, \'write.data.path\' = \'x\')',
    "ALTER TABLE events SET TBLPROPERTIES ('write.data.path' 'x')",
    "ALTER TABLE events SET TBLPROPERTIES ('write.data.path' =)",
    "ALTER TABLE events SET TBLPROPERTIES ('write.data.path' = 'x' " +
      "'ordinary.path' = 'y')",
    "ALTER TABLE events SET TBLPROPERTIES (( 'write.data.path' = 'x'))",
    "ALTER TABLE 'unterminated",
    "ALTER TABLE events SET TBLPROPERTIES ('ordinary.path' = 'metadata')",
    "ALTER TABLE events SET TBLPROPERTIES('write.data.path' = 'x')",
    "ALTER TABLE .events SET TBLPROPERTIES ('write.data.path' = 'x')",
    'ALTER TABLE events SET TBLPROPERTIES ()',
    "ALTER TABLE events SET TBLPROPERTIES ('write.data.path' = 'unclosed)",
  ]) {
    assert.equal(parseSqlPropertyUpdate(query), undefined, query);
  }
});

test('validates guarded SQL write properties against complete table metadata', async () => {
  const request = requestFrom([Buffer.from(JSON.stringify({
    query: "ALTER TABLE events SET TBLPROPERTIES " +
      "('write.data.path' = 's3://bucket/events')",
    mode: 'execute',
    namespace: ['analytics'],
  }))], { 'content-type': 'application/json' });
  request.method = 'POST';
  const response = responseCapture();
  const authorizations = [];
  const reportedErrors = [];
  let validationCalls = 0;
  await handleSqlRequest(request, response, {
    settings: { writeEnabled: true },
    signal: new AbortController().signal,
    authorize: async (action, resource) => {
      authorizations.push([action, resource]);
    },
    catalog: {
      async loadTable(identifier, options) {
        assert.deepEqual(identifier, {
          namespace: ['analytics'],
          name: 'events',
        });
        assert.ok(options.signal instanceof AbortSignal);
        return { metadata: { location: 'file:///warehouse/events' } };
      },
    },
    backend: { name: 'sql-property-test', warehouse: '/warehouse' },
    validateTable: async () => { validationCalls += 1; },
    onError: (error) => reportedErrors.push(error),
  });

  assert.equal(response.statusCode, 503);
  assert.equal(JSON.parse(response.body).error.type,
    'ServiceUnavailableException');
  assert.deepEqual(authorizations.map(([action, resource]) => [
    action,
    resource.kind,
  ]), [['write', 'sql'], ['write', 'namespace'], ['write', 'table']]);
  assert.equal(validationCalls, 0);
  assert.equal(reportedErrors.length, 1);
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
    limits: {
      http: { requestTimeoutMs: 1_000 },
      sql: { timeoutMs: 25 },
    },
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
    limits: { http: { requestTimeoutMs: 25 } },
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
    limits: {
      sql: {
        timeoutMs: 50,
        maxConcurrentRequests: 1,
        maxQueuedRequests: 0,
      },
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
