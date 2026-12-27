import { test } from 'node:test';

import {
  EventEmitter,
  HttpError,
  TLSSocket,
  acquireSqlRequest,
  assert,
  bearerToken,
  createHttpServer,
  createIcebergMultiWarehouseServer,
  createIcebergServer,
  createServerLifecycle,
  createServerRuntimeState,
  join,
  logError,
  logRequest,
  mkdtemp,
  releaseSqlRequest,
  rm,
  sendHeadersAndWaitForClose,
  startCatalogRequestMetrics,
  startServer,
  tmpdir,
  token,
  waitForSqlWork,
} from './support.mjs';
import {
  createDynamicWarehouseResolver,
  loadDynamicRuntime,
} from
  '../../dist/catalog/server/dynamic-warehouse-runtime.js';

test('supports idempotent close and request metrics', async (t) => {
  const app = await startServer();
  await fetch(`${app.base}/health`);
  await app.server.close();
  await app.server.close();
  assert.equal(app.server.getMetrics().requests, 1);
  assert.equal(app.server.getMetrics().activeRequests, 0);
  await rm(app.directory, { recursive: true, force: true });
  t.after(async () => rm(app.directory, { recursive: true, force: true }));

  const tlsMetrics = startCatalogRequestMetrics({
    method: 'CUSTOM',
    socket: Object.create(TLSSocket.prototype),
  });
  tlsMetrics(undefined, -1, false);
  tlsMetrics(500, 1, true);

  const failedMetrics = startCatalogRequestMetrics({
    method: 'CUSTOM',
    socket: {},
  });
  failedMetrics(500, 1, true);
  failedMetrics(500, 2, true);
});

test('serves catalog requests through the Fetch handler', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const response = await app.server.fetch(
    new Request(`${app.base}/v1/namespaces`, { headers: app.headers }),
  );

  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), {
    namespaces: [],
    'next-page-token': null,
  });
});

test('reads JSON and chunked SQL POST bodies through Fetch', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const created = await app.server.fetch(new Request(
    `${app.base}/v1/namespaces`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ namespace: ['analytics'] }),
      signal: AbortSignal.timeout(2_000),
    },
  ));
  assert.equal(created.status, 200);
  assert.deepEqual((await created.json()).namespace, ['analytics']);

  const encoder = new TextEncoder();
  const chunks = ['{"query":"SELECT 7 AS n",', '"namespace":["analytics"]}'];
  const body = new ReadableStream({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(encoder.encode(chunk));
      }
      controller.close();
    },
  });
  const response = await app.server.fetch(new Request(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: { ...app.headers, accept: 'application/x-ndjson' },
    body,
    duplex: 'half',
    signal: AbortSignal.timeout(2_000),
  }));
  assert.equal(response.status, 200);
  const frames = (await response.text()).trim().split('\n').map(JSON.parse);
  assert.deepEqual(frames.map(({ type }) => type), [
    'columns', 'row', 'complete',
  ]);
  assert.deepEqual(frames[1].values, [7]);
});

test('aggregates shutdown resource failures and runs additional cleanup once', async () => {
  const catalogFailure = new Error('catalog close failed');
  const cacheFailure = new Error('cache close failed');
  const lifecycle = createServerLifecycle(
    createHttpServer(),
    createServerRuntimeState(),
    {
      catalog: {
        async close() {
          throw catalogFailure;
        },
      },
      closeCatalog: true,
      snapshotValidationCache: {
        async close() {
          throw cacheFailure;
        },
      },
    },
    50,
  );
  const closing = lifecycle.close();
  assert.equal(lifecycle.close(), closing);
  await assert.rejects(closing, (error) => error instanceof AggregateError &&
    error.errors[0] === catalogFailure && error.errors[1] === cacheFailure);

  let additionalCloseCount = 0;
  const additional = createServerLifecycle(
    createHttpServer(),
    createServerRuntimeState(),
    { catalog: {}, closeCatalog: false },
    50,
    [],
    async () => {
      additionalCloseCount += 1;
    },
  );
  await additional.close();
  assert.equal(additionalCloseCount, 1);
});

test('covers SQL admission handoff, queue rejection, and shutdown paths', async () => {
  const state = createServerRuntimeState();
  const signal = new AbortController().signal;
  assert.equal(await waitForSqlWork(state), undefined);
  assert.equal(await acquireSqlRequest(state, 1, 0, signal), true);
  assert.equal(await acquireSqlRequest(state, 1, 0, signal), false);

  const queued = acquireSqlRequest(state, 1, 1, signal);
  let drained = false;
  const drain = waitForSqlWork(state).then(() => {
    drained = true;
  });
  releaseSqlRequest(state);
  assert.equal(await queued, true);
  releaseSqlRequest(state);
  await drain;
  assert.equal(drained, true);

  const abortedState = createServerRuntimeState();
  await acquireSqlRequest(abortedState, 1, 1, signal);
  const abortController = new AbortController();
  const abortWaiter = acquireSqlRequest(
    abortedState,
    1,
    1,
    abortController.signal,
  );
  abortController.abort(new HttpError(499, 'queue waiter cancelled'));
  await assert.rejects(abortWaiter, { status: 499 });
  releaseSqlRequest(abortedState);

  const closingState = createServerRuntimeState();
  await acquireSqlRequest(closingState, 1, 1, signal);
  const shutdownWaiter = acquireSqlRequest(closingState, 1, 1, signal);
  closingState.closingOrClosed = true;
  releaseSqlRequest(closingState);
  await assert.rejects(shutdownWaiter, { status: 503 });
  assert.throws(
    () => acquireSqlRequest(closingState, 1, 1, signal),
    { status: 503 },
  );

  const alreadyAborted = new AbortController();
  alreadyAborted.abort(new Error('request cancelled'));
  assert.throws(
    () => acquireSqlRequest(
      createServerRuntimeState(),
      1,
      1,
      alreadyAborted.signal,
    ),
    /request cancelled/u,
  );
});

test('logs normalized requests and isolates logger failures', (t) => {
  const entries = [];
  const options = { logger: (entry) => entries.push(entry) };
  logRequest(options, 'valid', 'GET', '/v1/namespaces?debug=true', 200, 1.257);
  logRequest(options, 'invalid', 'GET', 'http://[', 400, 1);
  logError(
    options,
    'known-error',
    { method: 'POST' },
    new URL('http://catalog/v1/sql'),
    new Error('query failed'),
  );
  const noStack = new Error('missing stack');
  Object.defineProperty(noStack, 'stack', { value: '' });
  logError(options, 'unknown-error', {}, undefined, noStack);
  assert.deepEqual(entries.slice(0, 2).map(({ path }) => path), [
    '/v1/namespaces',
    '/',
  ]);
  assert.equal(entries[0].durationMs, 1.26);
  assert.equal(entries[2].level, 'error');
  assert.equal(entries[2].path, '/v1/sql');
  assert.ok(entries[2].stack);
  assert.equal(entries[3].method, 'UNKNOWN');
  assert.equal(entries[3].stack, undefined);

  const writes = [];
  t.mock.method(process.stderr, 'write', (chunk) => {
    writes.push(String(chunk));
    return true;
  });
  logRequest({}, 'stderr', 'GET', '/health', 200, 0);
  assert.equal(JSON.parse(writes[0]).requestId, 'stderr');

  const throwingLogger = { logger() { throw new Error('logger failed'); } };
  assert.doesNotThrow(() =>
    logRequest(throwingLogger, 'ignored', 'GET', '/health', 200, 0));
  assert.doesNotThrow(() =>
    logError(throwingLogger, 'ignored', {}, undefined, 'plain failure'));
});

test('resets failed listener startup and rejects invalid server addresses', async () => {
  const makeServer = (
    listen,
    address = { address: '127.0.0.1', family: 'IPv4', port: 1 },
  ) => {
    const server = new EventEmitter();
    Object.assign(server, {
      listening: false,
      listen,
      address: () => address,
      close(callback) {
        this.listening = false;
        callback?.();
      },
      closeIdleConnections() {},
      closeAllConnections() {},
    });
    return server;
  };
  const syncFailure = new Error('listen failed synchronously');
  const eventFailure = new Error('listen failed asynchronously');
  const cases = [
    [makeServer(() => { throw syncFailure; }), syncFailure],
    [makeServer(function () {
      queueMicrotask(() => this.emit('error', eventFailure));
    }), eventFailure],
    [makeServer(function () { this.emit('listening'); }, null), {
      icebergCode: 'INTERNAL_ERROR',
    }],
    [makeServer(function () { this.emit('listening'); }, 'unix:/tmp/catalog'), {
      icebergCode: 'INTERNAL_ERROR',
    }],
  ];
  for (const [server, expected] of cases) {
    const state = createServerRuntimeState();
    const lifecycle = createServerLifecycle(
      server,
      state,
      { catalog: {}, closeCatalog: false },
      50,
    );
    if (expected instanceof Error) {
      await assert.rejects(lifecycle.listen(0, '127.0.0.1'), (error) =>
        error === expected);
    } else {
      await assert.rejects(lifecycle.listen(0, '127.0.0.1'), expected);
    }
    assert.equal(state.listenPromise, undefined);
    await lifecycle.close();
  }

  const beforeListenFailure = new Error('warehouse validation failed');
  let listenCalls = 0;
  const state = createServerRuntimeState();
  const lifecycle = createServerLifecycle(
    makeServer(() => { listenCalls += 1; }),
    state,
    { catalog: {}, closeCatalog: false },
    50,
    [],
    undefined,
    async () => { throw beforeListenFailure; },
  );
  await assert.rejects(lifecycle.listen(0, '127.0.0.1'), (error) =>
    error === beforeListenFailure);
  assert.equal(listenCalls, 0);
  assert.equal(state.listenPromise, undefined);
  await lifecycle.close();
});

test('rejects duplicate and post-close server listen attempts', async (t) => {
  const server = createIcebergServer({
    catalog: {
      name: 'listen-test',
      warehouse: '/tmp/iceberg-listen-test',
    },
    authenticate: () => ({ subject: 'listen-test' }),
    authorize: async () => true,
    logger: () => {},
  });
  t.after(() => server.close());

  const starting = server.listen(0, '127.0.0.1');
  await assert.rejects(
    server.listen(0, '127.0.0.1'),
    { icebergCode: 'INVALID_OPERATION' },
  );
  await starting;
  await server[Symbol.asyncDispose]();
  await assert.rejects(
    server.listen(0, '127.0.0.1'),
    { icebergCode: 'INVALID_OPERATION' },
  );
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

test('serves a large response before closing the server', async (t) => {
  const namespace = 'x'.repeat(33_554_432);
  const catalog = {
    name: 'large-response-test',
    warehouse: '/tmp/large-response-test',
    async listNamespaces() {
      return [[namespace]];
    },
  };
  const server = createIcebergServer({
    catalog,
    authenticate: bearerToken(token),
    authorize: async () => true,
    logger: () => {},
    sql: { enabled: false },
    shutdownTimeoutMs: 10_000,
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => server.close());

  const response = await fetch(
    `http://127.0.0.1:${address.port}/v1/namespaces`,
    { headers: { authorization: `Bearer ${token}` } },
  );
  const expectedBytes = Number(response.headers.get('content-length'));
  assert.ok(expectedBytes > 32 * 1024 * 1024);
  const body = await response.arrayBuffer();
  await server.close();

  assert.equal(response.status, 200);
  assert.equal(body.byteLength, expectedBytes);
});

test('checks catalog readiness and times out REST requests', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-health-'));
  let unavailable = true;
  let holdFailedProbe = true;
  let releaseFailedProbe;
  let announceProbeStart;
  let blockNamespaceReads = false;
  let readinessChecks = 0;
  const failedProbeGate = new Promise((resolve) => {
    releaseFailedProbe = resolve;
  });
  const probeStarted = new Promise((resolve) => {
    announceProbeStart = resolve;
  });
  const catalog = {
    name: 'health-test',
    warehouse: join(directory, 'warehouse'),
    async listNamespaces(_parent, { signal } = {}) {
      readinessChecks += 1;
      if (unavailable) {
        if (holdFailedProbe) {
          announceProbeStart();
          await failedProbeGate;
        }
        throw new Error('database unavailable');
      }
      if (blockNamespaceReads) {
        return await new Promise((_resolve, reject) => {
          const onAbort = () => reject(signal.reason);
          signal.addEventListener('abort', onAbort, { once: true });
        });
      }
      return [];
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
    limits: {
      sql: { timeoutMs: 5_000 },
      http: { requestTimeoutMs: 50 },
    },
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  const base = `http://127.0.0.1:${address.port}`;
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  const healthRequest = fetch(`${base}/health`);
  await probeStarted;
  const concurrentHealthRequest = fetch(`${base}/health`);
  for (
    let attempt = 0;
    attempt < 50 && server.getMetrics().requests < 2;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  assert.equal(server.getMetrics().requests, 2);
  releaseFailedProbe();
  const [health, concurrentHealth] = await Promise.all([
    healthRequest,
    concurrentHealthRequest,
  ]);
  assert.equal(health.status, 503);
  assert.equal((await health.json()).error.type, 'ServiceUnavailableException');
  assert.equal(concurrentHealth.status, 503);
  await concurrentHealth.json();
  holdFailedProbe = false;
  assert.equal(readinessChecks, 1);
  const cachedHealth = await fetch(`${base}/health`);
  assert.equal(cachedHealth.status, 503);
  assert.equal(readinessChecks, 1);

  unavailable = false;
  await new Promise((resolve) => setTimeout(resolve, 260));
  const recoveredHealth = await fetch(`${base}/health`);
  assert.equal(recoveredHealth.status, 200);
  assert.equal(readinessChecks, 2);

  blockNamespaceReads = true;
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
  assert.equal((await timedOutSql.json()).error.sqlCode, 'LIMIT_EXCEEDED');
});

test('checks readiness for every warehouse in a multi-warehouse server', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-multi-health-'));
  const healthyCatalog = {
    name: 'healthy',
    warehouse: join(directory, 'healthy'),
    async listNamespacesPage(namespace, request) {
      assert.deepEqual(namespace, []);
      assert.equal(request.pageSize, 1);
      assert.equal(request.pageToken, '');
      return { values: [], nextPageToken: null };
    },
  };
  const unavailableCatalog = {
    name: 'unavailable',
    warehouse: join(directory, 'unavailable'),
    async listNamespaces() {
      throw new Error('database unavailable');
    },
  };
  const server = createIcebergMultiWarehouseServer({
    defaultWarehouse: 'primary',
    warehouses: {
      primary: {
        catalog: healthyCatalog,
        authenticate: bearerToken(token),
        logger: () => {},
      },
      secondary: {
        catalog: unavailableCatalog,
        authenticate: bearerToken(token),
        logger: () => {},
      },
    },
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  const response = await fetch(
    'http://127.0.0.1:' + address.port + '/health',
  );
  assert.equal(response.status, 503);
  assert.equal(
    (await response.json()).error.type,
    'ServiceUnavailableException',
  );
  const cachedHealthResponse = await fetch(
    'http://127.0.0.1:' + address.port + '/health',
  );
  assert.equal(cachedHealthResponse.status, 503);
  await cachedHealthResponse.body?.cancel();

  const sqlResponse = await fetch(
    `http://127.0.0.1:${address.port}/v1/primary/sql`,
    {
      method: 'POST',
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify({ query: 'SELECT 1' }),
    },
  );
  assert.equal(sqlResponse.status, 503);
  assert.equal(
    (await sqlResponse.json()).error.type,
    'ServiceUnavailableException',
  );

  const sqlGetResponse = await fetch(
    `http://127.0.0.1:${address.port}/v1/primary/sql`,
    { headers: { authorization: `Bearer ${token}` } },
  );
  assert.equal(sqlGetResponse.status, 404);
});

test('stops accepting connections before draining active requests', async (t) => {
  let requestStarted;
  const started = new Promise((resolve) => {
    requestStarted = resolve;
  });
  let releaseRequest;
  const requestGate = new Promise((resolve) => {
    releaseRequest = resolve;
  });
  const catalog = {
    name: 'drain-test',
    warehouse: '/tmp/drain-test-warehouse',
    async listNamespaces() {
      requestStarted();
      await requestGate;
      return [];
    },
  };
  const server = createIcebergServer({
    catalog,
    authenticate: bearerToken(token),
    logger: () => {},
    shutdownTimeoutMs: 8_000,
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => {
    releaseRequest();
    await server.close();
  });

  const activeRequest = fetch(
    `http://127.0.0.1:${address.port}/v1/namespaces`,
    { headers: { authorization: `Bearer ${token}` } },
  );
  await started;
  const closing = server.close();
  await new Promise((resolve) => setTimeout(resolve, 25));
  await assert.rejects(
    fetch(`http://127.0.0.1:${address.port}/health`),
  );
  releaseRequest();
  assert.equal((await activeRequest).status, 200);
  await closing;
});

test('returns a bad request for malformed multi-warehouse URLs', async (t) => {
  const catalog = (name) => ({
    name,
    warehouse: `/tmp/${name}-warehouse`,
    async listNamespaces() {
      return [];
    },
  });
  const server = createIcebergMultiWarehouseServer({
    defaultWarehouse: 'primary',
    warehouses: {
      primary: {
        catalog: catalog('primary'),
        authenticate: bearerToken(token),
        allowedHosts: ['catalog.example'],
        logger: () => {},
      },
      secondary: {
        catalog: catalog('secondary'),
        authenticate: bearerToken(token),
        allowedHosts: ['catalog.example'],
        logger: () => {},
      },
    },
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => await server.close());

  const rawResponse = await sendHeadersAndWaitForClose(
    address.port,
    'GET //a:b/ HTTP/1.1\r\n' +
      `Host: 127.0.0.1:${address.port}\r\n` +
      'Connection: close\r\n\r\n',
  );
  assert.match(rawResponse, /^HTTP\/1\.1 400 /u);
  const health = await fetch(`http://127.0.0.1:${address.port}/health`);
  assert.equal(health.status, 421);
  const deniedHost = await fetch(
    `http://127.0.0.1:${address.port}/v1/config`,
  );
  assert.equal(deniedHost.status, 421);
});

test('resolves dynamic warehouses only after Host and authentication checks', async (t) => {
  const catalog = (name) => ({
    name,
    warehouse: `/tmp/${name}-warehouse`,
    async listNamespaces() {
      return [['analytics']];
    },
  });
  let resolutions = 0;
  const authorizedWarehouses = [];
  const server = createIcebergMultiWarehouseServer({
    defaultWarehouse: 'primary',
    allowedHosts: ['catalog.example'],
    allowedWarehouseRoots: ['/tmp'],
    warehouses: {
      primary: {
        catalog: catalog('primary'),
        authenticate: bearerToken(token),
        logger: () => {},
      },
    },
    resolveWarehouse: async (reference) => {
      resolutions += 1;
      assert.equal(reference, 'dynamic');
      return {
        id: 'dynamic',
        async load() {
          return {
            catalog: catalog('dynamic'),
            logger: () => {},
            authorize: async ({ warehouseId }) => {
              authorizedWarehouses.push(warehouseId);
              return true;
            },
          };
        },
      };
    },
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => await server.close());
  const rawRequest = (host, authorization) => sendHeadersAndWaitForClose(
    address.port,
    'GET /v1/dynamic/namespaces HTTP/1.1\r\n' +
      `Host: ${host}\r\n` +
      (authorization ? `Authorization: ${authorization}\r\n` : '') +
      'Connection: close\r\n\r\n',
  );

  const unauthenticated = await rawRequest('catalog.example');
  assert.match(unauthenticated, /^HTTP\/1\.1 401 /u);
  assert.equal(resolutions, 0);
  const rejectedHost = await rawRequest(
    '127.0.0.1',
    `Bearer ${token}`,
  );
  assert.match(rejectedHost, /^HTTP\/1\.1 421 /u);
  assert.equal(resolutions, 0);
  const authenticated = await rawRequest(
    'catalog.example',
    `Bearer ${token}`,
  );
  assert.match(authenticated, /^HTTP\/1\.1 200 /u);
  assert.equal(resolutions, 1);
  assert.deepEqual(authorizedWarehouses, ['dynamic']);
});

test('retires removed dynamic warehouses after active requests drain', async (t) => {
  let active = true;
  let markListStarted;
  let releaseList;
  let markCatalogClosed;
  const listStarted = new Promise((resolve) => { markListStarted = resolve; });
  const listGate = new Promise((resolve) => { releaseList = resolve; });
  const catalogClosed = new Promise((resolve) => {
    markCatalogClosed = resolve;
  });
  let closeCalls = 0;
  const catalog = (name, warehouse, listNamespaces) => ({
    name,
    warehouse,
    listNamespaces,
    async close() {
      closeCalls += 1;
      markCatalogClosed();
    },
  });
  const server = createIcebergMultiWarehouseServer({
    defaultWarehouse: 'primary',
    allowedWarehouseRoots: ['/tmp'],
    warehouses: {
      primary: {
        catalog: catalog('primary', '/tmp/primary-warehouse', async () => []),
        authenticate: bearerToken(token),
        logger: () => {},
      },
    },
    resolveWarehouse: async (reference) => {
      assert.equal(reference, 'dynamic');
      if (!active) {
        return;
      }
      return {
        id: 'dynamic',
        async load() {
          return {
            catalog: catalog(
              'dynamic-catalog',
              '/tmp/dynamic-warehouse',
              async () => {
                markListStarted();
                await listGate;
                return [['analytics']];
              },
            ),
            closeCatalog: true,
            logger: () => {},
          };
        },
      };
    },
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => {
    releaseList();
    await server.close();
  });
  const url = `http://127.0.0.1:${address.port}/v1/dynamic/namespaces`;
  const firstRequest = fetch(url, {
    headers: { authorization: `Bearer ${token}` },
  });
  await listStarted;

  active = false;
  const missing = await fetch(url, {
    headers: { authorization: `Bearer ${token}` },
  });
  assert.equal(missing.status, 404);
  assert.equal(closeCalls, 0);

  releaseList();
  assert.equal((await firstRequest).status, 200);
  let closeTimer;
  await Promise.race([
    catalogClosed,
    new Promise((_, reject) => {
      closeTimer = setTimeout(
        () => reject(new Error('Dynamic catalog did not close after drain')),
        1_000,
      );
    }),
  ]);
  clearTimeout(closeTimer);
  assert.equal(closeCalls, 1);
});

test('retires loaded dynamic warehouses after management changes', async () => {
  let closeCalls = 0;
  const primaryOptions = {
    catalog: { name: 'primary-catalog', warehouse: '/tmp/primary' },
    authenticate: bearerToken(token),
    logger: () => {},
  };
  const primary = {
    options: primaryOptions,
    state: createServerRuntimeState(),
    context: {},
    requestTimeoutMs: 100,
    shutdownTimeoutMs: 100,
    disposeValidation() {},
  };
  const dynamicOptions = {
    catalog: {
      name: 'dynamic-catalog',
      warehouse: '/tmp/dynamic',
      async close() {
        closeCalls += 1;
      },
    },
    closeCatalog: true,
  };
  const dynamicRuntimes = new Map();
  const dynamicWarehouseReferences = new Map();
  const dynamicLoads = new Map();
  const retiringRuntimes = new Map();
  const states = [primary.state];
  const resolver = createDynamicWarehouseResolver({
    options: {
      warehouses: { primary: primaryOptions },
      allowedWarehouseRoots: ['/tmp'],
      resolveWarehouse: async () => ({
        id: 'dynamic',
        load: async () => dynamicOptions,
      }),
    },
    defaultWarehouse: 'primary',
    defaultRuntime: primary,
    runtimes: [primary],
    runtimeById: new Map([['primary', primary]]),
    warehouseNames: new Map([['primary-catalog', 'primary']]),
    dynamicRuntimes,
    dynamicWarehouseReferences,
    dynamicLoads,
    retiringRuntimes,
    states,
    retirementErrors: [],
    prepareRuntime: (options, state) => ({
      options,
      state,
      context: { options, state },
      requestTimeoutMs: 100,
      shutdownTimeoutMs: 100,
      disposeValidation() {},
    }),
  });

  const selected = await resolver(
    { url: '/v1/dynamic/namespaces', method: 'GET' },
    new AbortController().signal,
  );
  selected.releaseRuntimeRequest();
  resolver.onWarehouseManagementAction('dynamic');
  const retirement = retiringRuntimes.get('dynamic');
  assert.ok(retirement);
  await retirement;
  assert.equal(closeCalls, 1);
  assert.equal(dynamicRuntimes.has('dynamic'), false);
  assert.equal(states.includes(selected.state), false);
});

test('validates and coalesces dynamic warehouse runtime loads', async (t) => {
  const runtime = (options, state = createServerRuntimeState()) => ({
    options,
    state,
    context: {},
    requestTimeoutMs: 100,
    shutdownTimeoutMs: 100,
    disposeValidation() {},
  });
  const loadOptions = (overrides = {}) => {
    let loadCalls = 0;
    const catalog = {
      name: overrides.catalogName ?? 'dynamic-catalog',
      warehouse: overrides.warehouse ?? '/tmp/dynamic',
      ...(overrides.closeCatalog && { close: overrides.closeCatalog }),
    };
    const serverOptions = overrides.serverOptions ?? {
      catalog,
      ...(overrides.closeCatalog && { closeCatalog: true }),
    };
    return {
      options: {
        resolution: {
          id: overrides.id ?? 'dynamic',
          async load() {
            loadCalls += 1;
            await overrides.beforeLoad?.();
            return serverOptions;
          },
        },
        dynamicRuntimes: overrides.dynamicRuntimes ?? new Map(),
        dynamicLoads: overrides.dynamicLoads ?? new Map(),
        runtimeById: overrides.runtimeById ?? new Map(),
        warehouseNames: overrides.warehouseNames ?? new Map(),
        configuredRuntimes: overrides.configuredRuntimes ?? [],
        defaultWarehouse: 'primary',
        authenticate: bearerToken(token),
        allowedHosts: ['catalog.example'],
        allowedWarehouseRoots: overrides.allowedWarehouseRoots ?? ['/tmp'],
        prepareRuntime: overrides.prepareRuntime ?? runtime,
      },
      serverOptions,
      get loadCalls() {
        return loadCalls;
      },
    };
  };

  await t.test('rejects invalid IDs and configured ID collisions', async () => {
    const invalid = loadOptions({ id: 'bad/id' });
    await assert.rejects(loadDynamicRuntime(invalid.options), { status: 400 });
    assert.equal(invalid.loadCalls, 0);

    const primary = runtime({
      catalog: { name: 'primary', warehouse: '/tmp/primary' },
    });
    const collision = loadOptions({
      id: 'primary',
      runtimeById: new Map([['primary', primary]]),
    });
    await assert.rejects(
      loadDynamicRuntime(collision.options),
      { status: 409 },
    );
    assert.equal(collision.loadCalls, 0);
  });

  await t.test('reuses existing and pending runtimes', async () => {
    const existing = runtime({
      catalog: { name: 'dynamic', warehouse: '/tmp/dynamic' },
    });
    const cached = loadOptions({
      dynamicRuntimes: new Map([['dynamic', existing]]),
    });
    assert.strictEqual(await loadDynamicRuntime(cached.options), existing);
    assert.equal(cached.loadCalls, 0);

    const pendingRuntime = runtime({
      catalog: { name: 'dynamic', warehouse: '/tmp/dynamic' },
    });
    const pending = loadOptions({
      dynamicLoads: new Map([['dynamic', Promise.resolve(pendingRuntime)]]),
    });
    assert.strictEqual(
      await loadDynamicRuntime(pending.options),
      pendingRuntime,
    );
    assert.equal(pending.loadCalls, 0);
  });

  await t.test('closes warehouses rejected by storage roots', async () => {
    let closeCalls = 0;
    const outside = loadOptions({
      allowedWarehouseRoots: [],
      closeCatalog: async () => { closeCalls += 1; },
    });
    await assert.rejects(loadDynamicRuntime(outside.options), { status: 403 });
    assert.equal(closeCalls, 1);

    const cleanupFailure = new Error('warehouse close failed');
    const aggregate = loadOptions({
      allowedWarehouseRoots: [],
      closeCatalog: async () => { throw cleanupFailure; },
    });
    await assert.rejects(
      loadDynamicRuntime(aggregate.options),
      (error) => error instanceof AggregateError &&
        error.errors[0]?.status === 403 &&
        error.errors[1] instanceof AggregateError &&
        error.errors[1].errors[0] === cleanupFailure,
    );
  });

  await t.test('rejects overlapping roots and duplicate catalog names', async () => {
    const configured = runtime({
      catalog: { name: 'primary', warehouse: '/tmp/warehouse' },
    });
    const configuredOverlap = loadOptions({
      warehouse: '/tmp/warehouse/dynamic',
      configuredRuntimes: [configured],
    });
    await assert.rejects(
      loadDynamicRuntime(configuredOverlap.options),
      { status: 400 },
    );

    const dynamic = runtime({
      catalog: { name: 'existing', warehouse: '/tmp/shared' },
    });
    const dynamicOverlap = loadOptions({
      warehouse: '/tmp/shared/dynamic',
      dynamicRuntimes: new Map([['existing', dynamic]]),
    });
    await assert.rejects(
      loadDynamicRuntime(dynamicOverlap.options),
      { status: 400 },
    );

    const named = runtime({
      catalog: { name: 'shared-catalog', warehouse: '/tmp/existing' },
    });
    const duplicateName = loadOptions({
      id: 'second',
      catalogName: 'shared-catalog',
      warehouse: '/tmp/second',
      dynamicRuntimes: new Map([['first', named]]),
      warehouseNames: new Map([['shared-catalog', 'first']]),
    });
    await assert.rejects(
      loadDynamicRuntime(duplicateName.options),
      { status: 409 },
    );
  });

  await t.test('coalesces concurrent loads and applies shared server options', async () => {
    let beginLoad;
    const loadStarted = new Promise((resolve) => { beginLoad = resolve; });
    let releaseLoad;
    const loadGate = new Promise((resolve) => { releaseLoad = resolve; });
    let preparedOptions;
    let preparedRoute;
    let healthCatalogs;
    const primary = runtime({
      catalog: { name: 'primary', warehouse: '/tmp/primary' },
    });
    const coalesced = loadOptions({
      warehouseNames: new Map([['dynamic-catalog', 'dynamic']]),
      runtimeById: new Map([['primary', primary]]),
      configuredRuntimes: [primary],
      beforeLoad: async () => {
        beginLoad();
        await loadGate;
      },
      prepareRuntime(options, state, route, catalogs) {
        preparedOptions = options;
        preparedRoute = route;
        healthCatalogs = catalogs;
        return runtime(options, state);
      },
    });
    const first = loadDynamicRuntime(coalesced.options);
    await loadStarted;
    const second = loadDynamicRuntime(coalesced.options);
    releaseLoad();
    const [loaded, reused] = await Promise.all([first, second]);

    assert.strictEqual(loaded, reused);
    assert.equal(coalesced.loadCalls, 1);
    assert.equal(preparedOptions.prefix, 'dynamic');
    assert.deepEqual(preparedOptions.allowedHosts, ['catalog.example']);
    assert.deepEqual(preparedRoute, {
      id: 'dynamic',
      defaultId: 'primary',
      registryManaged: true,
    });
    assert.deepEqual(healthCatalogs, [
      primary.options.catalog,
      coalesced.serverOptions.catalog,
    ]);
    assert.equal(coalesced.options.dynamicLoads.size, 0);
  });
});

test('times out and logs dynamic warehouse resolution', async (t) => {
  const catalog = (name) => ({
    name,
    warehouse: `/tmp/${name}-warehouse`,
    async listNamespaces() { return []; },
  });
  let resolveLookupStarted;
  const lookupStarted = new Promise((resolve) => {
    resolveLookupStarted = resolve;
  });
  let lookupSignal;
  const logEntries = [];
  const server = createIcebergMultiWarehouseServer({
    defaultWarehouse: 'primary',
    allowedHosts: ['catalog.example'],
    warehouses: {
      primary: {
        catalog: catalog('primary'),
        authenticate: bearerToken(token),
        limits: { http: { requestTimeoutMs: 25 } },
        logger: (entry) => logEntries.push(entry),
      },
    },
    resolveWarehouse: async (_reference, signal) => {
      lookupSignal = signal;
      resolveLookupStarted();
      await new Promise((resolve) => {
        signal?.addEventListener('abort', resolve, { once: true });
      });
      return undefined;
    },
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => await server.close());
  const response = sendHeadersAndWaitForClose(
    address.port,
    'GET /v1/dynamic/namespaces HTTP/1.1\r\n' +
      'Host: catalog.example\r\n' +
      `Authorization: Bearer ${token}\r\n` +
      'Connection: close\r\n\r\n',
  );
  await lookupStarted;
  // The resolver receives the request signal, and that signal is aborted at
  // the configured request deadline.
  await new Promise((resolve) => setTimeout(resolve, 40));
  const rawResponse = await response;
  assert.match(rawResponse, /^HTTP\/1\.1 504 /u);
  assert.equal(lookupSignal?.aborted, true);
  assert.ok(logEntries.some((entry) =>
    entry.path === '/v1/dynamic/namespaces' && entry.status === 504));
});
