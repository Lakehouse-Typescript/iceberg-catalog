import { once } from 'node:events';
import { test } from 'node:test';

import {
  IcebergError,
  SQLiteCatalog,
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

test('explains how to submit SQL writes', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const response = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ query: 'CREATE NAMESPACE example' }),
  });
  assert.equal(response.status, 400);
  assert.deepEqual((await response.json()).error, {
    code: 400,
    sqlCode: 'INVALID_OPERATION',
    type: 'IllegalStateException',
    message: 'Use mode "execute" for SQL writes',
  });
});

test('reports an unknown SQL commit outcome after the write or timeout',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-sql-commit-'));
    const catalog = await SQLiteCatalog.open(':memory:', {
      warehouse: join(directory, 'warehouse'),
    });
    const server = createIcebergServer({
      catalog,
      closeCatalog: true,
      authenticate: bearerToken(token),
      sql: { writeEnabled: true },
      limits: { sql: { timeoutMs: 500 } },
      logger: () => {},
      sqlCatalog: {
        listNamespaces: catalog.listNamespaces.bind(catalog),
        listTables: catalog.listTables.bind(catalog),
        loadTable: catalog.loadTable.bind(catalog),
        createTable: catalog.createTable.bind(catalog),
        async createNamespace(namespace, properties, options) {
          await catalog.createNamespace(namespace, properties, options);
          if (namespace[0] === 'after_timeout' && !options.signal.aborted) {
            await once(options.signal, 'abort');
          }
          throw new IcebergError(
            'COMMIT_STATE_UNKNOWN', 'Acknowledgement lost',
          );
        },
      },
    });
    t.after(async () => {
      await server.close();
      await rm(directory, { recursive: true, force: true });
    });
    const { port } = await server.listen(0, '127.0.0.1');

    for (const namespace of ['uncertain', 'after_timeout']) {
      const response = await fetch(`http://127.0.0.1:${port}/v1/sql`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${token}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          mode: 'execute',
          query: `CREATE NAMESPACE ${namespace}`,
        }),
      });
      assert.equal(response.status, 500);
      assert.deepEqual((await response.json()).error, {
        code: 500,
        type: 'CommitStateUnknownException',
        sqlCode: 'COMMIT_STATE_UNKNOWN',
        message: 'Commit state is unknown. Check the outcome before retrying.',
      });
      assert.equal(catalog.namespaceExists([namespace]), true);
    }
  });

test('authorizes SQL writes per table and supports CTAS', async (t) => {
  let denySecretWrites = false;
  const app = await startServer({
    sql: { writeEnabled: true },
    authorize: ({ action, resource }) =>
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
  assert.equal((await deniedInsert.json()).error.sqlCode, 'ACCESS_DENIED');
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
  const insertResult = await typedInsert.json();
  assert.deepEqual(insertResult.rowsWritten, { $type: 'bigint', value: '1' });
  assert.equal(Object.hasOwn(insertResult, 'rowsAffected'), false);
  const typedQuery = await sql(
    'SELECT d = $1 AS same_date, b = $2 AS same_binary FROM typed_values',
    'query',
    ['analytics'],
    typedParameters,
  );
  assert.deepEqual((await typedQuery.json()).rows, [[true, true]]);
});

test('recreates a soft-deleted table through SQL and keeps it recoverable',
  async (t) => {
    const app = await startServer({
      softDelete: { retentionMs: 60_000 },
      sql: { writeEnabled: true },
      authorizationManagement: { authorize: async () => true },
    });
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
    const tableUrl = `${app.base}/v1/namespaces/analytics/tables/reusable`;

    const created = await sql('CREATE TABLE reusable (id BIGINT)');
    assert.equal(created.status, 200, await created.clone().text());
    const originalResponse = await fetch(tableUrl, { headers: app.headers });
    assert.equal(originalResponse.status, 200);
    const original = await originalResponse.json();

    const dropped = await sql('DROP TABLE reusable');
    assert.equal(dropped.status, 200, await dropped.clone().text());
    const reused = await sql('CREATE TABLE reusable (id BIGINT)');
    assert.equal(reused.status, 200, await reused.clone().text());
    const currentResponse = await fetch(tableUrl, { headers: app.headers });
    assert.equal(currentResponse.status, 200);
    const current = await currentResponse.json();
    assert.notEqual(
      current.metadata['table-uuid'],
      original.metadata['table-uuid'],
    );
    assert.notEqual(current.metadata.location, original.metadata.location);

    const deletedResponse = await fetch(
      `${app.base}/management/v1/warehouse/iceberg/deleted-tabulars`,
      { headers: app.headers },
    );
    assert.equal(deletedResponse.status, 200);
    const [deleted] = (await deletedResponse.json())['deleted-tabulars'];
    assert.equal(deleted.name, 'reusable');

    const restore = await fetch(
      `${app.base}/management/v1/warehouse/iceberg/deleted-tabulars/` +
        `${deleted['deleted-id']}/undrop`,
      { method: 'POST', headers: app.headers },
    );
    assert.equal(restore.status, 409);
    const afterRestoreResponse = await fetch(
      `${app.base}/management/v1/warehouse/iceberg/deleted-tabulars`,
      { headers: app.headers },
    );
    assert.equal(afterRestoreResponse.status, 200);
    const afterRestore = await afterRestoreResponse.json();
    assert.ok(afterRestore['deleted-tabulars'].some((entry) =>
      entry['deleted-id'] === deleted['deleted-id']
    ));
    assert.equal((await fetch(tableUrl, { headers: app.headers })).status, 200);
  },
);

test('reports disabled and unavailable SQL endpoints', async (t) => {
  const disabled = await startServer({ sql: { enabled: false } });
  t.after(async () => {
    await disabled.server.close();
    await rm(disabled.directory, { recursive: true, force: true });
  });
  const disabledResponse = await fetch(`${disabled.base}/v1/sql`, {
    method: 'POST',
    headers: disabled.headers,
    body: JSON.stringify({ query: 'SELECT 1', mode: 'query' }),
  });
  assert.equal(disabledResponse.status, 404);

  const unavailable = createIcebergServer({
    catalog: {
      name: 'sql-unavailable-test',
      warehouse: '/tmp/sql-unavailable-test',
    },
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const address = await unavailable.listen(0, '127.0.0.1');
  t.after(async () => unavailable.close());
  const unavailableResponse = await fetch(
    `http://127.0.0.1:${address.port}/v1/sql`,
    {
      method: 'POST',
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify({ query: 'SELECT 1', mode: 'query' }),
    },
  );
  assert.equal(unavailableResponse.status, 503);
});

test('resolves a physical snapshots table before the metadata table', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['shop']);
  await createNamespace(app.base, app.headers, ['orders']);
  const sql = async (query, mode = 'execute') => await fetch(
    `${app.base}/v1/sql`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ query, mode, namespace: ['shop'] }),
    },
  );

  for (const query of [
    'CREATE TABLE shop.orders (id INT)',
    'INSERT INTO shop.orders VALUES (1)',
    'CREATE TABLE orders.snapshots (note STRING)',
    "INSERT INTO orders.snapshots VALUES ('mine')",
  ]) {
    const response = await sql(query);
    const body = await response.text();
    assert.equal(response.status, 200, `${query}: ${body}`);
  }
  const physical = await sql('SELECT * FROM orders.snapshots', 'query');
  assert.equal(physical.status, 200);
  assert.deepEqual((await physical.json()).rows, [['mine']]);
  const metadata = await sql('SELECT snapshot_id FROM shop.orders.snapshots',
    'query');
  assert.equal(metadata.status, 200);
  assert.equal((await metadata.json()).rows.length, 1);
});

test('keeps a view schema stable when its base table gains a column', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['semantic']);
  const sql = async (query, mode = 'execute') => await fetch(
    `${app.base}/v1/sql`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ query, mode, namespace: ['semantic'] }),
    },
  );

  for (const query of [
    'CREATE TABLE base_orders (id INT, region STRING)',
    "INSERT INTO base_orders VALUES (1, 'eu')",
    'CREATE VIEW orders_v AS SELECT * FROM base_orders',
    'ALTER TABLE base_orders ADD COLUMN channel STRING',
  ]) {
    const response = await sql(query);
    const body = await response.text();
    assert.equal(response.status, 200, `${query}: ${body}`);
  }
  const addedColumn = await sql('SELECT * FROM orders_v', 'query');
  const addedBody = await addedColumn.json();
  assert.equal(addedColumn.status, 200, JSON.stringify(addedBody));
  assert.deepEqual(addedBody.columns.map(({ name }) => name), ['id', 'region']);
  assert.deepEqual(addedBody.rows, [[1, 'eu']]);

  const rename = await sql(
    'ALTER TABLE base_orders RENAME COLUMN region TO market',
  );
  assert.equal(rename.status, 200, await rename.text());
  const renamedView = await sql('SELECT * FROM orders_v', 'query');
  const renamedBody = await renamedView.json();
  assert.equal(renamedView.status, 500, JSON.stringify(renamedBody));
  assert.equal(renamedBody.error.sqlCode, 'INVALID_RESPONSE');
});

test('uses the configured SQL default namespace', async (t) => {
  const app = await startServer({
    sql: { writeEnabled: true, defaultNamespace: ['analytics'] },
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
        name: 'defaulted',
        schema: {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
        },
      }),
    },
  );
  assert.equal(created.status, 200, await created.clone().text());
  const queried = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      query: 'SELECT id FROM defaulted',
      mode: 'query',
    }),
  });
  assert.equal(queried.status, 200, await queried.clone().text());
  assert.deepEqual((await queried.json()).rows, []);
});

test('limits SQL request bodies and handles failed idempotency stores', async (t) => {
  const limited = await startServer({
    limits: { sql: { maxRequestBodyBytes: 8 } },
  });
  t.after(async () => {
    await limited.server.close();
    await rm(limited.directory, { recursive: true, force: true });
  });
  const oversized = await fetch(`${limited.base}/v1/sql`, {
    method: 'POST',
    headers: limited.headers,
    body: JSON.stringify({ query: 'SELECT 1' }),
  });
  assert.equal(oversized.status, 413);

  const unavailable = await startServer({
    sql: { writeEnabled: true },
    idempotency: {
      store: {
        async run() {
          throw new Error('idempotency store unavailable');
        },
      },
    },
  });
  t.after(async () => {
    await unavailable.server.close();
    await rm(unavailable.directory, { recursive: true, force: true });
  });
  const failedStoreWrite = await fetch(`${unavailable.base}/v1/sql`, {
    method: 'POST',
    headers: {
      ...unavailable.headers,
      'idempotency-key': '0190f7b6-7a42-7a56-8c8b-987654321abc',
    },
    body: JSON.stringify({
      query: 'CREATE TABLE store_failure (id INT)',
      mode: 'execute',
      namespace: ['analytics'],
    }),
  });
  assert.equal(failedStoreWrite.status, 500);
});

test('replays idempotent SQL writes and leaves query mode unkeyed', async (t) => {
  const entries = new Map();
  let enrichmentCalls = 0;
  const store = {
    async run(request, execute) {
      const existing = entries.get(request.key);
      if (existing) {
        if (existing.fingerprint !== request.fingerprint) {
          return new Response('', { status: 409 });
        }
        return existing.response.clone();
      }
      const response = await execute();
      entries.set(request.key, {
        fingerprint: request.fingerprint,
        response: response.clone(),
      });
      return response;
    },
  };
  const app = await startServer({
    sql: { writeEnabled: true },
    idempotency: { store },
    loadTableEnrichment: async ({ metadataLocation }) => {
      assert.equal(typeof metadataLocation, 'string');
      enrichmentCalls += 1;
      return { readRestrictions: undefined };
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const key = '0190f7b6-7a42-7a56-8c8b-987654321abc';
  const sql = (query, mode = 'execute', headers = app.headers) =>
    fetch(`${app.base}/v1/sql`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ query, mode, namespace: ['analytics'] }),
    });

  const table = await sql('CREATE TABLE replayed (id INT)');
  assert.equal(table.status, 200, await table.clone().text());
  const invalidKey = await sql(
    'INSERT INTO replayed VALUES (9)',
    'execute',
    { ...app.headers, 'idempotency-key': 'not-a-uuid' },
  );
  assert.equal(invalidKey.status, 400);
  const keyedHeaders = { ...app.headers, 'idempotency-key': key };
  const first = await sql(
    'INSERT INTO replayed VALUES (7)', 'execute', keyedHeaders,
  );
  assert.equal(first.status, 200, await first.clone().text());
  const replay = await sql(
    'INSERT INTO replayed VALUES (7)', 'execute', keyedHeaders,
  );
  assert.equal(replay.status, 200, await replay.clone().text());
  assert.equal(entries.size, 1);

  const query = await sql('SELECT id FROM replayed', 'query', keyedHeaders);
  assert.equal(query.status, 200, await query.clone().text());
  assert.deepEqual((await query.json()).rows, [[7]]);
  assert.equal(entries.size, 1);
  assert.ok(enrichmentCalls > 0);

  const ndjson = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: { ...keyedHeaders, accept: 'application/x-ndjson' },
    body: JSON.stringify({
      query: 'SELECT id FROM replayed',
      mode: 'query',
      namespace: ['analytics'],
    }),
  });
  assert.equal(ndjson.status, 200, await ndjson.clone().text());
  assert.match(await ndjson.text(), /"id"/u);
  assert.equal(entries.size, 1);

  const malformed = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: keyedHeaders,
    body: '{',
  });
  assert.equal(malformed.status, 400);
  assert.equal(entries.size, 1);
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
    authorize: ({ action, resource }) => {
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
    authorize: ({ action, resource }) =>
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
    authorize: ({ action, resource }) =>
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
  assert.equal(result.error.sqlCode, 'ACCESS_DENIED');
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
      http: { requestTimeoutMs: 100 },
      sql: {
        timeoutMs: 50,
        maxConcurrentRequests: 1,
        maxQueuedRequests: 1,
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
  const queued = await sendQuery();
  assert.equal(queued.status, 504);
  await queued.json();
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
