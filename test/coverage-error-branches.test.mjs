import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import {
  deletedTabularManagementRoute,
} from '../dist/catalog/rest/deleted-tabular-management.js';
import { namespaceTableRoute } from '../dist/catalog/rest/namespace-table.js';
import {
  closeUnpreparedWarehouse,
  createServerLifecycle,
} from '../dist/catalog/server/lifecycle.js';
import { createServerRuntimeState } from '../dist/catalog/server/state.js';
import {
  functionRouteContext,
  rm,
  startServer,
} from './server/support.mjs';

const namespace = ['analytics'];
const tablePath = ['namespaces', 'analytics', 'tables', 'events'];
const deletedTabularPath =
  '/management/v1/warehouse/test-catalog/deleted-tabulars';

function deletedRoute(catalog, path, options = {}) {
  const route = functionRouteContext(catalog, [], {
    url: new URL(path, 'http://catalog.test').href,
    ...options,
  });
  route.context.principal = { subject: 'coverage-user' };
  route.context.options.authorizationManagement = {
    async authorize() { return true; },
  };
  return route;
}

test('validates deleted tabular feature availability and request limits',
  async () => {
    const unsupportedList = deletedRoute(
      {},
      deletedTabularPath,
      { method: 'GET' },
    );
    await assert.rejects(
      deletedTabularManagementRoute(unsupportedList.context),
      { status: 406 },
    );

    const invalidPageSize = deletedRoute({
      async listDeletedTabularsPage() {
        return { values: [], nextPageToken: null };
      },
    }, `${deletedTabularPath}?pageSize=bad`, { method: 'GET' });
    await assert.rejects(
      deletedTabularManagementRoute(invalidPageSize.context),
      { status: 400 },
    );

    const unsupportedPurge = deletedRoute(
      {},
      `${deletedTabularPath}/purge-expired`,
      { method: 'POST' },
    );
    await assert.rejects(
      deletedTabularManagementRoute(unsupportedPurge.context),
      { status: 406 },
    );

    const invalidPurgeLimit = deletedRoute({
      async purgeExpiredDeletedTabulars() { return {}; },
    }, `${deletedTabularPath}/purge-expired`, {
      method: 'POST',
      body: { limit: 0 },
    });
    await assert.rejects(
      deletedTabularManagementRoute(invalidPurgeLimit.context),
      { status: 400 },
    );

    const unsupportedRestore = deletedRoute(
      {},
      `${deletedTabularPath}/deleted-1/undrop`,
      { method: 'POST' },
    );
    await assert.rejects(
      deletedTabularManagementRoute(unsupportedRestore.context),
      { status: 406 },
    );

    const unavailableLookup = deletedRoute({
      async restoreDeletedTabular() { return true; },
    }, `${deletedTabularPath}/deleted-1/undrop`, { method: 'POST' });
    await assert.rejects(
      deletedTabularManagementRoute(unavailableLookup.context),
      { status: 406 },
    );

    const missingDeletedObject = deletedRoute({
      async restoreDeletedTabular() { return true; },
      async listDeletedTabularsPage() {
        return { values: [], nextPageToken: null };
      },
    }, `${deletedTabularPath}/deleted-1/undrop`, { method: 'POST' });
    await assert.rejects(
      deletedTabularManagementRoute(missingDeletedObject.context),
      { status: 404 },
    );
  });

test('serves project management routes through the configured registry',
  async (t) => {
    const app = await startServer({
      authorizationManagement: { authorize: async () => true },
    });
    t.after(async () => {
      await app.server.close();
      await rm(app.directory, { recursive: true, force: true });
    });

    const response = await fetch(`${app.base}/management/v1/project`, {
      headers: app.headers,
    });
    assert.equal(response.status, 200, await response.clone().text());
    assert.ok(Array.isArray((await response.json()).projects));
  });

test('ignores namespace child paths owned by other routes', async () => {
  const route = functionRouteContext({}, [
    'namespaces', 'analytics', 'views', 'daily',
  ]);

  assert.equal(await namespaceTableRoute(route.context, namespace), undefined);
});

test('HEAD table lookup falls back to loading when tableExists is absent',
  async () => {
    let loads = 0;
    const route = functionRouteContext({
      async loadTable() {
        loads += 1;
        return {
          metadata: { location: '/warehouse/analytics/events' },
          metadataLocation: '/warehouse/analytics/events/metadata.json',
        };
      },
    }, tablePath, { method: 'HEAD' });

    await namespaceTableRoute(route.context, namespace);

    assert.equal(loads, 1);
    assert.equal(route.response.status, 204);
    assert.equal(route.response.body, '');
  });

test('HEAD table lookup maps missing storage errors to not found', async () => {
  const missing = Object.assign(new Error('table storage is missing'), {
    code: 'ENOENT',
  });
  const route = functionRouteContext({
    async tableExists() {
      throw missing;
    },
  }, tablePath, { method: 'HEAD' });

  await assert.rejects(
    namespaceTableRoute(route.context, namespace),
    { status: 404, errorType: 'NoSuchTableException' },
  );
});

test('rejects unsupported and unsuccessful table deletion paths', async () => {
  const unsupported = functionRouteContext({
    async softDeleteTabular() { return { id: 'deleted' }; },
  }, tablePath, {
    method: 'DELETE',
    serverOptions: { softDelete: false },
  });
  await assert.rejects(
    namespaceTableRoute(unsupported.context, namespace),
    { status: 406 },
  );

  const invalidExpiry = functionRouteContext({
    async listTableLocations() {
      return [{
        identifier: { namespace, name: 'events' },
        location: '/warehouse/analytics/events',
      }];
    },
    async softDeleteTabular() { return { id: 'deleted' }; },
  }, tablePath, {
    method: 'DELETE',
    serverOptions: { softDelete: { retentionMs: Number.POSITIVE_INFINITY } },
  });
  await assert.rejects(
    namespaceTableRoute(invalidExpiry.context, namespace),
    { status: 400 },
  );

  const failedExistenceCheck = Object.assign(
    new Error('table storage is missing'),
    { code: 'ENOENT' },
  );
  const missing = functionRouteContext({
    async tableExists() { throw failedExistenceCheck; },
    async softDeleteTabular() { return { id: 'deleted' }; },
  }, tablePath, { method: 'DELETE' });
  await assert.rejects(
    namespaceTableRoute(missing.context, namespace),
    { status: 404, errorType: 'NoSuchTableException' },
  );

  const notDeleted = functionRouteContext({
    async listTableLocations() {
      return [{
        identifier: { namespace, name: 'events' },
        location: '/warehouse/analytics/events',
      }];
    },
    async softDeleteTabular() { return undefined; },
  }, tablePath, { method: 'DELETE' });
  await assert.rejects(
    namespaceTableRoute(notDeleted.context, namespace),
    { status: 404, errorType: 'NoSuchTableException' },
  );

  const notPurged = functionRouteContext({
    async loadTable() {
      return {
        metadata: { location: '/warehouse/analytics/events' },
        metadataLocation: '/warehouse/analytics/events/metadata.json',
      };
    },
    async purgeTableScoped() { return false; },
  }, tablePath, {
    method: 'DELETE',
    url: 'http://catalog/v1/namespaces/analytics/tables/events' +
      '?purgeRequested=true',
  });
  await assert.rejects(
    namespaceTableRoute(notPurged.context, namespace),
    { status: 404, errorType: 'NoSuchTableException' },
  );
});

test('rejects table deletion after repeated storage location changes',
  async () => {
    let locationReads = 0;
    const route = functionRouteContext({
      async listTableLocations() {
        locationReads += 1;
        return [{
          identifier: { namespace, name: 'events' },
          location: `/warehouse/analytics/events-${locationReads}`,
        }];
      },
      async softDeleteTabular() {
        assert.fail('the moving table location must not be deleted');
      },
    }, tablePath, { method: 'DELETE' });

    await assert.rejects(
      namespaceTableRoute(route.context, namespace),
      { status: 409, errorType: 'ConflictException' },
    );
    assert.equal(locationReads, 6);
  });

function fakeHttpServer(listening) {
  const server = new EventEmitter();
  Object.assign(server, {
    listening,
    close(_callback) {},
    closeAllConnections() {},
    closeIdleConnections() {},
  });
  return server;
}

test('forces active handlers and sockets closed after the shutdown deadline',
  async () => {
    const state = createServerRuntimeState();
    const controller = new AbortController();
    let finishHandler;
    const handler = new Promise((resolve) => { finishHandler = resolve; });
    controller.signal.addEventListener('abort', () => {
      state.activeHandlers.delete(handler);
      finishHandler();
    }, { once: true });
    state.activeRequests.add(controller);
    state.activeHandlers.add(handler);

    let destroyed = 0;
    state.sockets.add({ destroy() { destroyed += 1; } });
    const server = fakeHttpServer(true);
    const lifecycle = createServerLifecycle(
      server,
      state,
      { catalog: {}, closeCatalog: false },
      20,
    );

    await assert.rejects(lifecycle.close(), { icebergCode: 'TIMEOUT' });

    assert.equal(controller.signal.aborted, true);
    assert.equal(destroyed, 1);
  });

test('reports additional cleanup failures after the listener has stopped',
  async () => {
    const cleanupFailure = new Error('additional cleanup failed');
    const lifecycle = createServerLifecycle(
      fakeHttpServer(false),
      createServerRuntimeState(),
      { catalog: {}, closeCatalog: false },
      20,
      [],
      async () => { throw cleanupFailure; },
    );

    await assert.rejects(lifecycle.close(), (error) =>
      error === cleanupFailure);
  });

test('drains tracked work and handles connection and server error events',
  async () => {
    const state = createServerRuntimeState();
    let finishWork;
    const work = new Promise((resolve) => { finishWork = resolve; });
    state.activeWork.add(work);
    const logEntries = [];
    const server = fakeHttpServer(false);
    const lifecycle = createServerLifecycle(
      server,
      state,
      {
        catalog: {},
        closeCatalog: false,
        logger: (entry) => logEntries.push(entry),
      },
      20,
    );

    const closing = lifecycle.close();
    await new Promise((resolve) => setImmediate(resolve));
    state.activeWork.delete(work);
    finishWork();

    const socket = new EventEmitter();
    let destroyed = false;
    socket.destroy = () => { destroyed = true; };
    server.emit('connection', socket);
    const failure = new Error('server emitted an error');
    server.emit('error', failure);
    await closing;

    assert.equal(destroyed, true);
    assert.equal(state.sockets.has(socket), true);
    assert.equal(logEntries[0].message, failure.message);
  });

test('surfaces listener close and unprepared warehouse cleanup failures',
  async () => {
    const listenerFailure = new Error('listener close failed');
    const server = fakeHttpServer(true);
    server.close = (callback) => {
      server.listening = false;
      callback(listenerFailure);
    };
    const lifecycle = createServerLifecycle(
      server,
      createServerRuntimeState(),
      { catalog: {}, closeCatalog: false },
      20,
    );
    await assert.rejects(lifecycle.close(), (error) =>
      error === listenerFailure);

    const catalogFailure = new Error('catalog cleanup failed');
    const cacheFailure = new Error('cache cleanup failed');
    await assert.rejects(
      closeUnpreparedWarehouse({
        catalog: { async close() { throw catalogFailure; } },
        closeCatalog: true,
        snapshotValidationCache: {
          async close() { throw cacheFailure; },
        },
      }),
      (error) => error instanceof AggregateError &&
        error.errors[0] === catalogFailure &&
        error.errors[1] === cacheFailure,
    );
  });
