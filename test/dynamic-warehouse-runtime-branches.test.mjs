import assert from 'node:assert/strict';
import { setImmediate as yieldToEventLoop } from 'node:timers/promises';
import { test } from 'node:test';
import {
  createDynamicWarehouseResolver,
} from '../dist/catalog/server/dynamic-warehouse-runtime.js';
import {
  createServerRuntimeState,
} from '../dist/catalog/server/state.js';

function runtime(options, state = createServerRuntimeState()) {
  return {
    options,
    state,
    context: { options, state },
    requestTimeoutMs: 100,
    shutdownTimeoutMs: 100,
    disposeValidation() {},
  };
}

function resolverFixture({
  load = async () => ({
    catalog: { name: 'dynamic-catalog', warehouse: '/tmp/dynamic' },
  }),
  resolveWarehouse,
  prepareRuntime = runtime,
} = {}) {
  const primaryOptions = {
    catalog: { name: 'primary-catalog', warehouse: '/tmp/primary' },
  };
  const primary = runtime(primaryOptions);
  const dynamicRuntimes = new Map();
  const dynamicLoads = new Map();
  const runtimeById = new Map([['primary', primary]]);
  const warehouseNames = new Map([['primary-catalog', 'primary']]);
  const dynamicWarehouseReferences = new Map([['dynamic', 'dynamic']]);
  const retiringRuntimes = new Map();
  const states = [primary.state];
  const retirementErrors = [];
  const resolver = createDynamicWarehouseResolver({
    options: {
      warehouses: { primary: primaryOptions },
      allowedWarehouseRoots: ['/tmp'],
      resolveWarehouse: resolveWarehouse ?? (async () => ({
        id: 'dynamic',
        load,
      })),
    },
    defaultWarehouse: 'primary',
    defaultRuntime: primary,
    runtimes: [primary],
    runtimeById,
    warehouseNames,
    dynamicRuntimes,
    dynamicWarehouseReferences,
    dynamicLoads,
    retiringRuntimes,
    states,
    retirementErrors,
    prepareRuntime,
  });

  return {
    resolver,
    primary,
    dynamicRuntimes,
    dynamicLoads,
    runtimeById,
    warehouseNames,
    dynamicWarehouseReferences,
    retiringRuntimes,
    states,
    retirementErrors,
  };
}

function dynamicRequest() {
  return { url: '/v1/dynamic/namespaces', method: 'GET' };
}

test('retires a warehouse after a pending load and active SQL work drain', async () => {
  let beginLoad;
  const loadStarted = new Promise((resolve) => { beginLoad = resolve; });
  let releaseLoad;
  const loadGate = new Promise((resolve) => { releaseLoad = resolve; });
  let closeCalls = 0;
  const closeFailure = new Error('dynamic warehouse close failed');
  let loadedRuntime;
  const fixture = resolverFixture({
    async load() {
      beginLoad();
      await loadGate;
      return {
        catalog: {
          name: 'dynamic-catalog',
          warehouse: '/tmp/dynamic',
          async close() {
            closeCalls += 1;
            throw closeFailure;
          },
        },
        closeCatalog: true,
      };
    },
    prepareRuntime(options, state) {
      state.activeSqlRequests = 1;
      state.sqlAdmission.activeSqlRequests = 1;
      loadedRuntime = runtime(options, state);
      return loadedRuntime;
    },
  });

  const resolving = fixture.resolver(
    dynamicRequest(),
    new AbortController().signal,
  );
  await loadStarted;
  fixture.resolver.onWarehouseManagementAction('dynamic');
  fixture.resolver.onWarehouseManagementAction('dynamic');
  const retirement = fixture.retiringRuntimes.get('dynamic');
  assert.ok(retirement);
  releaseLoad();

  while (!loadedRuntime?.state.sqlWorkWaiters.size) {
    await yieldToEventLoop();
  }
  assert.equal(closeCalls, 0);
  loadedRuntime.state.activeSqlRequests = 0;
  loadedRuntime.state.sqlAdmission.activeSqlRequests = 0;
  for (const wake of loadedRuntime.state.sqlWorkWaiters) {
    wake();
  }
  loadedRuntime.state.sqlWorkWaiters.clear();

  await assert.rejects(resolving, { status: 404 });
  await retirement;
  assert.equal(closeCalls, 1);
  assert.equal(fixture.dynamicRuntimes.has('dynamic'), false);
  assert.equal(fixture.runtimeById.has('dynamic'), false);
  assert.equal(fixture.warehouseNames.has('dynamic-catalog'), false);
  assert.equal(fixture.dynamicWarehouseReferences.has('dynamic'), false);
  assert.equal(fixture.states.length, 1);
  assert.deepEqual(fixture.retirementErrors, [closeFailure]);
});

test('handles repeated request release and shutdown during dynamic loading', async () => {
  let beginLoad;
  const loadStarted = new Promise((resolve) => { beginLoad = resolve; });
  let releaseLoad;
  const loadGate = new Promise((resolve) => { releaseLoad = resolve; });
  let loadedRuntime;
  const fixture = resolverFixture({
    async load() {
      beginLoad();
      await loadGate;
      return {
        catalog: { name: 'dynamic-catalog', warehouse: '/tmp/dynamic' },
      };
    },
    prepareRuntime(options, state) {
      loadedRuntime = runtime(options, state);
      return loadedRuntime;
    },
  });
  const defaultRequest = await fixture.resolver(
    { url: '/v1/namespaces', method: 'GET' },
    new AbortController().signal,
  );
  defaultRequest.releaseRuntimeRequest();
  defaultRequest.releaseRuntimeRequest();

  const resolving = fixture.resolver(
    dynamicRequest(),
    new AbortController().signal,
  );
  await loadStarted;
  fixture.primary.state.closingOrClosed = true;
  releaseLoad();

  await assert.rejects(resolving, { status: 503 });
  assert.equal(loadedRuntime.state.closingOrClosed, true);
  await assert.rejects(
    fixture.resolver(
      { url: '/v1/namespaces', method: 'GET' },
      new AbortController().signal,
    ),
    { status: 503 },
  );

  fixture.resolver.onWarehouseManagementAction('dynamic');
  const retirement = fixture.retiringRuntimes.get('dynamic');
  assert.ok(retirement);
  await retirement;
});

test('waits for retirement before reloading the same warehouse', async () => {
  let resolveSecond;
  const secondResolutionRequested = new Promise((resolve) => {
    resolveSecond = resolve;
  });
  let resolutionCalls = 0;
  let loadCalls = 0;
  let beginClose;
  const closeStarted = new Promise((resolve) => { beginClose = resolve; });
  let releaseClose;
  const closeGate = new Promise((resolve) => { releaseClose = resolve; });
  const firstOptions = {
    catalog: {
      name: 'dynamic-catalog',
      warehouse: '/tmp/dynamic',
      async close() {
        beginClose();
        await closeGate;
      },
    },
    closeCatalog: true,
  };
  const secondOptions = {
    catalog: { name: 'dynamic-catalog', warehouse: '/tmp/dynamic' },
  };
  const fixture = resolverFixture({
    resolveWarehouse: async () => {
      resolutionCalls += 1;
      if (resolutionCalls === 2) {
        resolveSecond();
      }
      return {
        id: 'dynamic',
        async load() {
          loadCalls += 1;
          return loadCalls === 1 ? firstOptions : secondOptions;
        },
      };
    },
  });
  const signal = new AbortController().signal;
  const first = await fixture.resolver(dynamicRequest(), signal);
  first.releaseRuntimeRequest();

  fixture.resolver.onWarehouseManagementAction('dynamic');
  const retirement = fixture.retiringRuntimes.get('dynamic');
  assert.ok(retirement);
  await closeStarted;

  const secondPending = fixture.resolver(dynamicRequest(), signal);
  await secondResolutionRequested;
  assert.equal(loadCalls, 1);
  releaseClose();
  await retirement;

  const second = await secondPending;
  assert.equal(loadCalls, 2);
  second.releaseRuntimeRequest();
  assert.equal(fixture.dynamicRuntimes.has('dynamic'), true);
});

test('ignores retirement requests for an unloaded warehouse reference', () => {
  const fixture = resolverFixture();

  fixture.resolver.onWarehouseManagementAction('dynamic');

  assert.equal(fixture.retiringRuntimes.size, 0);
  assert.equal(fixture.dynamicLoads.size, 0);
  assert.equal(fixture.dynamicRuntimes.size, 0);
});
