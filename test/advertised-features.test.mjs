import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import test from 'node:test';
import {
  createAuthorizationManagementStoreFixtures,
} from './authorization-fixtures.mjs';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/catalog-sql';
import { createIcebergRestHandler } from 'iceberg-typescript/server';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  bearerToken,
  createIcebergServer,
  createSQLiteCatalogServer,
  createSQLiteMultiWarehouseServer,
  createPostgreSQLMultiWarehouseServer,
} from '../dist/index.js';
import {
  maintenanceManagementRoute,
} from '../dist/catalog/rest/maintenance-management.js';
import {
  parseMetricsReport,
} from '../dist/catalog/rest/metrics-report.js';

const token = 'advertised-features-test-token-0123456789abcdef0123456789';

test('both REST servers advertise the same endpoints and page namespaces',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-rest-contract-'));
    const database = join(directory, 'catalog.sqlite');
    const catalog = await SQLiteCatalog.open(database, {
      warehouse: join(directory, 'warehouse'),
    });
    const prefix = 'tenant';
    const standalone = createIcebergRestHandler(catalog, {
      prefix,
      allowUnauthenticated: true,
    });
    const service = createIcebergServer({
      catalog,
      prefix,
      authenticate: bearerToken(token),
      scanPlanning: {},
      logger: () => {},
    });
    t.after(async () => {
      await service.close();
      catalog.close();
      await rm(directory, { recursive: true, force: true });
    });
    await catalog.createNamespace(['alpha']);
    await catalog.createNamespace(['beta']);
    const endpointLists = [];
    for (const fetch of [standalone, (request) => service.fetch(request)]) {
      const get = async (path) => {
        const response = await fetch(new Request(
          new URL(path, 'http://127.0.0.1'),
          { headers: { authorization: `Bearer ${token}` } },
        ));
        const body = await response.json();
        assert.equal(response.status, 200, JSON.stringify(body));
        return body;
      };
      const config = await get('/v1/config');
      assert.equal(config.overrides.prefix, prefix);
      assert.ok(config.endpoints.includes(
        'POST /v1/{prefix}/namespaces/{namespace}/register',
      ));
      assert.equal(new Set(config.endpoints).size, config.endpoints.length);
      endpointLists.push(config.endpoints.toSorted());

      const listing = `/v1/${prefix}/namespaces?pageSize=1`;
      const first = await get(listing + '&pageToken=');
      assert.deepEqual(first.namespaces, [['alpha']]);
      assert.ok(first['next-page-token']);
      assert.deepEqual(
        await get(listing + '&pageToken=' +
          encodeURIComponent(first['next-page-token'])),
        { namespaces: [['beta']], 'next-page-token': null },
      );
      assert.deepEqual(await get(listing), {
        namespaces: [['alpha'], ['beta']],
        'next-page-token': null,
      });
    }
    assert.deepEqual(endpointLists[0], endpointLists[1]);
  });

async function startServer(options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-feature-test-'));
  const database = join(directory, 'catalog.sqlite');
  const warehouse = join(directory, 'warehouse');
  const server = await createSQLiteCatalogServer({
    database,
    warehouse,
    authenticate: bearerToken(token),
    authorizationManagement: false,
    logger: () => {},
    ...options,
  });
  const address = await server.listen(0, '127.0.0.1');
  return {
    directory,
    database,
    warehouse,
    server,
    base: `http://127.0.0.1:${address.port}`,
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
  };
}

function removeAfterTest(t, app) {
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
}

async function createNamespace(base, headers, namespace) {
  return await fetch(`${base}/v1/namespaces`, {
    method: 'POST',
    headers,
    body: JSON.stringify({ namespace, properties: {} }),
  });
}

function managementContext(url, method = 'GET', catalog = { name: 'plain' }) {
  return {
    request: { method, headers: {} },
    response: {},
    url: new URL(url, 'http://catalog.local'),
    options: {
      catalog,
      authorizationManagement: { authorize: async () => true },
    },
    authorize: async () => {},
    signal: new AbortController().signal,
  };
}

test('parses scan and commit reports and rejects malformed report fields', () => {
  const scan = parseMetricsReport({
    'report-type': 'scan-report',
    'table-name': 'analytics.events',
    'snapshot-id': 9n,
    metrics: {
      files: { unit: 'count', value: 2n },
      planning: {
        'time-unit': 'milliseconds',
        count: 1,
        'total-duration': 5,
      },
    },
    metadata: { client: 'test' },
    filter: false,
    'schema-id': 0n,
    'projected-field-ids': [1n],
    'projected-field-names': ['id'],
  });
  assert.equal(scan['snapshot-id'], 9n);
  assert.equal(scan.metrics.files.value, 2n);
  assert.equal(scan.metrics.planning['total-duration'], 5);
  assert.deepEqual(scan['projected-field-ids'], [1]);

  const commit = parseMetricsReport({
    'report-type': 'commit-report',
    'table-name': 'analytics.events',
    'snapshot-id': 10,
    'sequence-number': 3n,
    operation: 'append',
    metrics: {},
  });
  assert.equal(commit['sequence-number'], 3n);
  assert.equal(commit.operation, 'append');

  const validScan = {
    'report-type': 'scan-report',
    'table-name': 'analytics.events',
    'snapshot-id': 1,
    metrics: {},
    filter: true,
    'schema-id': 0,
    'projected-field-ids': [],
    'projected-field-names': [],
  };
  for (const report of [
    null,
    { ...validScan, metrics: [] },
    { ...validScan, metrics: { files: null } },
    { ...validScan, metrics: { files: { unit: 'count', value: 1.5 } } },
    { ...validScan, metadata: { client: 1 } },
    { ...validScan, filter: 'id > 0' },
    { ...validScan, 'schema-id': 1.1 },
    { ...validScan, 'projected-field-ids': ['1'] },
    { ...validScan, 'projected-field-names': [1] },
    {
      ...validScan,
      metrics: {
        planning: {
          'time-unit': 'milliseconds',
          count: 1,
          'total-duration': '5',
        },
      },
    },
    {
      'report-type': 'commit-report',
      'table-name': 'analytics.events',
      'snapshot-id': 1,
      'sequence-number': 1.5,
      operation: 'append',
      metrics: {},
    },
  ]) {
    assert.throws(() => parseMetricsReport(report), { status: 400 });
  }
  assert.throws(
    () => parseMetricsReport({ ...validScan, 'report-type': 'future-report' }),
    { status: 406 },
  );
});

test('serves maintenance policy CRUD, resolution, paging, and task stats', async (t) => {
  const actions = [];
  const app = await startServer({
    authorize: async ({ action, resource }) => {
      actions.push([action, resource.kind]);
      return true;
    },
    authorizationManagement: { authorize: async () => true },
  });
  removeAfterTest(t, app);
  const endpoint = `${app.base}/management/v1/warehouse/iceberg`;
  const policies = [
    {
      type: 'system.orphan-file-removal',
      scope: { type: 'warehouse' },
      content: {
        version: '1',
        enabled: true,
        config: { 'dry-run': true },
      },
    },
    {
      type: 'system.snapshot-expiry',
      scope: { type: 'namespace', namespace: ['analytics'] },
    },
    {
      type: 'system.data-compaction',
      scope: {
        type: 'table',
        identifier: { namespace: ['analytics'], name: 'events' },
      },
    },
  ].map((policy) => ({
    content: { version: '1', enabled: true, config: {} },
    ...policy,
  }));

  for (const policy of policies) {
    const response = await fetch(`${endpoint}/maintenance-policies`, {
      method: 'PUT',
      headers: app.headers,
      body: JSON.stringify(policy),
    });
    assert.equal(response.status, 200);
    const saved = await response.json();
    assert.equal(saved.type, policy.type);
    assert.match(saved['updated-at'], /^\d{4}-\d\d-\d\dT/u);
  }

  const firstPage = await fetch(
    `${endpoint}/maintenance-policies?pageSize=1`,
    { headers: app.headers },
  );
  assert.equal(firstPage.status, 200);
  const first = await firstPage.json();
  assert.equal(first.policies.length, 1);
  assert.ok(first['next-page-token']);
  const nextPage = await fetch(
    `${endpoint}/maintenance-policies?pageSize=1&pageToken=${
      encodeURIComponent(first['next-page-token'])
    }`,
    { headers: app.headers },
  );
  assert.equal(nextPage.status, 200);
  assert.equal((await nextPage.json()).policies.length, 1);

  const resolved = await fetch(`${endpoint}/maintenance-policies/resolve`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ scope: policies[2]?.scope }),
  });
  assert.equal(resolved.status, 200);
  const applicable = (await resolved.json()).policies;
  assert.equal(applicable.length, 3);
  assert.deepEqual(
    applicable.map((policy) => policy.appliedAt),
    ['warehouse', 'namespace', 'table'],
  );

  const catalog = await SQLiteCatalog.open(app.database, {
    warehouse: app.warehouse,
  });
  try {
    await catalog.enqueueTask({
      type: 'test.feature-task',
      payload: { source: 'coverage' },
      availableAt: 1,
    });
  } finally {
    catalog.close();
  }
  const stats = await fetch(`${endpoint}/tasks/stats`, {
    headers: app.headers,
  });
  assert.equal(stats.status, 200);
  const queue = await stats.json();
  assert.equal(queue['catalog-name'], 'iceberg');
  assert.equal(queue.queued, 1);
  assert.equal(queue.ready, 1);
  assert.ok(queue['oldest-ready-at']);
  assert.equal(queue['by-type'][0].type, 'test.feature-task');
  assert.ok(queue['by-type'][0]['oldest-ready-at']);

  const removed = await fetch(`${endpoint}/maintenance-policies`, {
    method: 'DELETE',
    headers: app.headers,
    body: JSON.stringify(policies[0]),
  });
  assert.equal(removed.status, 204);
  assert.equal(removed.headers.get('cache-control'), 'no-store');
  assert.ok(actions.some(([action]) => action === 'read'));
  assert.ok(actions.some(([action]) => action === 'write'));
});

test('rejects invalid and unsupported maintenance management requests', async (t) => {
  const app = await startServer({
    authorizationManagement: { authorize: async () => true },
  });
  removeAfterTest(t, app);
  const endpoint = `${app.base}/management/v1/warehouse/iceberg`;
  const request = (path, method, body) => fetch(`${endpoint}${path}`, {
    method,
    headers: app.headers,
    ...(body !== undefined && { body: JSON.stringify(body) }),
  });

  assert.equal(
    (await request('/maintenance-policies?pageSize=0', 'GET')).status,
    400,
  );
  for (const [path, method] of [
    ['/maintenance-policies', 'PUT'],
    ['/maintenance-policies', 'DELETE'],
    ['/maintenance-policies/resolve', 'POST'],
  ]) {
    assert.equal((await request(path, method, null)).status, 400);
  }
  assert.equal(
    (await request('/maintenance-policies', 'PUT', {
      type: 'unknown',
      scope: { type: 'warehouse' },
      content: { version: '1', enabled: true, config: {} },
    })).status,
    400,
  );
  assert.equal(
    (await request('/maintenance-policies', 'PUT', {
      type: 'system.data-compaction',
      scope: { type: 'table', identifier: { namespace: [], name: '' } },
      content: { version: '1', enabled: true, config: {} },
    })).status,
    400,
  );
  assert.equal(
    (await request('/maintenance-policies', 'PUT', {
      type: 'system.data-compaction',
      scope: { type: 'warehouse' },
      content: { version: '2', enabled: true, config: {} },
    })).status,
    400,
  );
  assert.equal(
    (await request('/maintenance-policies', 'PUT', {
      type: 'system.orphan-file-removal',
      scope: { type: 'warehouse' },
      content: {
        version: '1',
        enabled: true,
        config: { 'dry-run': [] },
      },
    })).status,
    400,
  );
  assert.equal(
    (await request('/maintenance-policies/resolve', 'POST', {
      scope: { type: 'namespace', namespace: [] },
    })).status,
    400,
  );
  assert.equal(
    (await request('/maintenance-policies', 'DELETE', {
      type: 'system.data-compaction',
      scope: { type: 'warehouse' },
    })).status,
    404,
  );
  assert.equal(
    (await fetch(
      `${app.base}/management/v1/warehouse/else/maintenance-policies`,
      { headers: app.headers },
    )).status,
    404,
  );

  const route = '/management/v1/warehouse/plain/maintenance-policies';
  await assert.rejects(
    maintenanceManagementRoute(managementContext(route)),
    { status: 406 },
  );
  assert.equal(
    await maintenanceManagementRoute(
      managementContext('/v1/config'),
    ),
    false,
  );
  await assert.rejects(
    maintenanceManagementRoute(
      managementContext(
        '/management/v1/warehouse/other/maintenance-policies',
      ),
    ),
    { status: 404 },
  );
});

test('validates maintenance policies before calling a custom store', async () => {
  const calls = [];
  const route = '/management/v1/warehouse/plain/maintenance-policies';
  const context = managementContext(route, 'PUT', {
    name: 'plain',
    putMaintenancePolicy(type, scope, content, options) {
      calls.push({ type, scope, content, options });
      return { id: 'policy', type, scope, content, updatedAt: 0 };
    },
  });
  const type = 'system.data-compaction';
  const scope = { type: 'warehouse' };
  const applyPolicy = (content) => maintenanceManagementRoute({
    ...context,
    request: Object.assign(Readable.from([
      Buffer.from(JSON.stringify({ type, scope, content })),
    ]), {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
    }),
    response: {
      setHeader() {},
      writeHead(status) { assert.equal(status, 200); },
      end() {},
    },
  });

  const content = { version: '1', enabled: true };
  await assert.rejects(applyPolicy({
    ...content,
    config: { 'misspelled-setting': 3 },
  }), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Unknown maintenance policy setting misspelled-setting',
  });
  assert.equal(calls.length, 0);

  assert.equal(await applyPolicy(content), true);
  assert.deepEqual(calls, [{
    type,
    scope,
    content: { ...content, config: {} },
    options: { signal: context.signal },
  }]);
});

test('denies maintenance management when its callback is missing', async (t) => {
  const app = await startServer();
  removeAfterTest(t, app);
  const response = await fetch(
    `${app.base}/management/v1/warehouse/iceberg/maintenance-policies`,
    { headers: app.headers },
  );
  assert.equal(response.status, 403);
});

test('plans, reads, fetches, and cancels deferred scan tasks', async (t) => {
  const plans = new Map();
  const tasks = new Map();
  const store = {
    async put(planId, value, taskIds) {
      plans.set(planId, value);
      for (const taskId of taskIds) {
        tasks.set(taskId, { planId, value });
      }
    },
    async get(planId) {
      return plans.get(planId);
    },
    async getTask(taskId) {
      return tasks.get(taskId);
    },
    async delete(planId) {
      plans.delete(planId);
      for (const [taskId, task] of tasks) {
        if (task.planId === planId) {
          tasks.delete(taskId);
        }
      }
    },
  };
  const reports = [];
  const app = await startServer({
    sql: { writeEnabled: true },
    scanPlanning: { store, batchSize: 1, startSnapshotInclusive: false },
    reportMetrics: async (report) => reports.push(report),
  });
  removeAfterTest(t, app);
  assert.equal((await createNamespace(app.base, app.headers, ['analytics']))
    .status, 200);
  const sql = async (query) => fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ query, mode: 'execute', namespace: ['analytics'] }),
  });
  assert.equal((await sql('CREATE TABLE events (id BIGINT)')).status, 200);
  assert.equal((await sql('INSERT INTO events VALUES (1)')).status, 200);
  assert.equal((await sql('INSERT INTO events VALUES (2)')).status, 200);

  const config = await fetch(`${app.base}/v1/config`, {
    headers: app.headers,
  }).then((response) => response.json());
  assert.ok(config.endpoints.includes(
    'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
  ));
  assert.ok(config.endpoints.includes(
    'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics',
  ));

  const tablePath = '/v1/namespaces/analytics/tables/events';
  const planned = await fetch(`${app.base}${tablePath}/plan`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({}),
  });
  assert.equal(planned.status, 200);
  const plan = await planned.json();
  assert.equal(plan.status, 'completed');
  assert.ok(plan['plan-id']);
  assert.equal(plan['plan-tasks'].length, 1);

  const deferred = await fetch(
    `${app.base}${tablePath}/plan/${plan['plan-id']}`,
    { headers: app.headers },
  );
  assert.equal(deferred.status, 200);
  assert.deepEqual((await deferred.json())['plan-tasks'], plan['plan-tasks']);

  const task = await fetch(`${app.base}${tablePath}/tasks`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ 'plan-task': plan['plan-tasks'][0] }),
  });
  assert.equal(task.status, 200);
  assert.ok((await task.json())['file-scan-tasks'].length > 0);

  const reportResponse = await fetch(`${app.base}${tablePath}/metrics`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      'report-type': 'scan-report',
      'table-name': 'analytics.events',
      'snapshot-id': 1,
      metrics: { files: { unit: 'count', value: 2 } },
      filter: false,
      'schema-id': 0,
      'projected-field-ids': [1],
      'projected-field-names': ['id'],
    }),
  });
  assert.equal(reportResponse.status, 204);
  assert.equal(reports.length, 1);
  assert.equal(reports[0].report['report-type'], 'scan-report');
  assert.deepEqual(reports[0].identifier, {
    namespace: ['analytics'],
    name: 'events',
  });
  const commitReport = await fetch(`${app.base}${tablePath}/metrics`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      'report-type': 'commit-report',
      'table-name': 'analytics.events',
      'snapshot-id': 1,
      'sequence-number': 1,
      operation: 'append',
      metrics: {},
    }),
  });
  assert.equal(commitReport.status, 204);
  assert.equal(reports.length, 2);
  assert.equal(reports[1].report['report-type'], 'commit-report');

  const invalidMetrics = await fetch(`${app.base}${tablePath}/metrics`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      'report-type': 'commit-report',
      'table-name': 'analytics.events',
      'snapshot-id': 1,
      'sequence-number': 1,
      operation: 'append',
      metrics: [],
    }),
  });
  assert.equal(invalidMetrics.status, 400);

  const unsupportedReport = await fetch(`${app.base}${tablePath}/metrics`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      'report-type': 'future-report',
      'table-name': 'analytics.events',
      'snapshot-id': 1,
      metrics: {},
    }),
  });
  assert.equal(unsupportedReport.status, 406);

  const missingTableReport = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/missing/metrics`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        'report-type': 'commit-report',
        'table-name': 'analytics.missing',
        'snapshot-id': 1,
        'sequence-number': 1,
        operation: 'append',
        metrics: {},
      }),
    },
  );
  assert.equal(missingTableReport.status, 404);

  const cancelled = await fetch(
    `${app.base}${tablePath}/plan/${plan['plan-id']}`,
    { method: 'DELETE', headers: app.headers },
  );
  assert.equal(cancelled.status, 204);
  const missingPlan = await fetch(
    `${app.base}${tablePath}/plan/${plan['plan-id']}`,
    { headers: app.headers },
  );
  assert.equal(missingPlan.status, 404);
});

test('rejects metrics reports when the endpoint is disabled', async (t) => {
  const app = await startServer();
  removeAfterTest(t, app);

  const response = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events/metrics`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({}),
    },
  );
  assert.equal(response.status, 406);
});

test('routes requests to isolated SQLite multi-warehouse catalogs', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-multi-feature-'));
  let cacheCloseCount = 0;
  const server = await createSQLiteMultiWarehouseServer({
    database: join(directory, 'catalog.sqlite'),
    busyTimeoutMs: 5000,
    defaultWarehouse: 'east',
    warehouses: {
      east: {
        warehouse: join(directory, 'east'),
        name: 'catalog-east',
        fileIO: localFileIO,
        strictNamespaces: true,
      },
      west: {
        warehouse: join(directory, 'west'),
        strictNamespaces: false,
        snapshotValidationCache: {
          async close() {
            cacheCloseCount += 1;
          },
        },
      },
    },
    authenticate: bearerToken(token),
    authorizationManagement: { authorize: async () => true },
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  const base = `http://127.0.0.1:${address.port}`;
  const headers = {
    authorization: `Bearer ${token}`,
    'content-type': 'application/json',
  };
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  for (const [warehouse, namespace] of [
    ['east', 'analytics'],
    ['west', 'finance'],
  ]) {
    const response = await fetch(`${base}/v1/${warehouse}/namespaces`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ namespace: [namespace], properties: {} }),
    });
    assert.equal(response.status, 200);
  }

  const eastNamespaces = await fetch(`${base}/v1/east/namespaces`, { headers })
    .then((response) => response.json());
  assert.deepEqual(eastNamespaces.namespaces, [['analytics']]);
  const westNamespaces = await fetch(`${base}/v1/west/namespaces`, { headers })
    .then((response) => response.json());
  assert.deepEqual(westNamespaces.namespaces, [['finance']]);

  const westPolicies = await fetch(
    `${base}/management/v1/warehouse/west/maintenance-policies`,
    { headers },
  );
  assert.equal(westPolicies.status, 200);
  assert.equal((await westPolicies.json()).policies.length, 0);
  await server.close();
  assert.equal(cacheCloseCount, 1);
});

test('creates, routes, and toggles API-managed SQLite warehouses', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-managed-warehouse-'));
  const server = await createSQLiteMultiWarehouseServer({
    database: join(directory, 'catalog.sqlite'),
    allowedWarehouseRoots: [directory],
    warehouses: {
      primary: {
        warehouse: join(directory, 'primary'),
        name: 'primary-catalog',
      },
    },
    authenticate: bearerToken(token),
    authorizationManagement: { authorize: async () => true },
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  const base = `http://127.0.0.1:${address.port}`;
  const headers = {
    authorization: `Bearer ${token}`,
    'content-type': 'application/json',
  };
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  const projectResponse = await fetch(`${base}/management/v1/project`, {
    method: 'POST',
    headers,
    body: JSON.stringify({ 'project-name': 'Dynamic project' }),
  });
  assert.equal(projectResponse.status, 201);
  const project = await projectResponse.json();

  const overlappingWarehouse = await fetch(
    `${base}/management/v1/project/${project['project-id']}/warehouse`,
    {
      method: 'POST',
      headers,
      body: JSON.stringify({
        'warehouse-name': 'overlapping',
        'storage-location': join(directory, 'primary'),
      }),
    },
  );
  assert.equal(overlappingWarehouse.status, 400);

  const warehouseResponse = await fetch(
    `${base}/management/v1/project/${project['project-id']}/warehouse`,
    {
      method: 'POST',
      headers,
      body: JSON.stringify({
        'warehouse-name': 'reports',
        'storage-location': join(directory, 'reports'),
      }),
    },
  );
  assert.equal(warehouseResponse.status, 201);
  const warehouse = await warehouseResponse.json();
  const warehouseId = warehouse['warehouse-id'];

  const listResponse = await fetch(
    `${base}/management/v1/project/${project['project-id']}/warehouse`,
    { headers },
  );
  assert.equal(listResponse.status, 200);
  assert.deepEqual(
    (await listResponse.json()).warehouses.map((item) => item['warehouse-id']),
    [warehouseId],
  );

  const aliasConfigResponse = await fetch(
    `${base}/v1/config?warehouse=${encodeURIComponent(
      'Dynamic project/reports',
    )}`,
    { headers },
  );
  assert.equal(aliasConfigResponse.status, 200);
  const aliasConfig = await aliasConfigResponse.json();
  assert.equal(aliasConfig.overrides.prefix, warehouseId);

  const configResponse = await fetch(
    `${base}/v1/config?warehouse=${encodeURIComponent(warehouseId)}`,
    { headers },
  );
  assert.equal(configResponse.status, 200);
  assert.equal((await configResponse.json()).overrides.prefix, warehouseId);

  const namespaceResponse = await fetch(
    `${base}/v1/${warehouseId}/namespaces`,
    {
      method: 'POST',
      headers,
      body: JSON.stringify({ namespace: ['reports'], properties: {} }),
    },
  );
  assert.equal(namespaceResponse.status, 200);

  const deactivateResponse = await fetch(
    `${base}/management/v1/warehouse/${warehouseId}/deactivate`,
    { method: 'POST', headers },
  );
  assert.equal(deactivateResponse.status, 200);
  const inactiveRequest = await fetch(
    `${base}/v1/${warehouseId}/namespaces`,
    { headers },
  );
  assert.equal(inactiveRequest.status, 404);
  const inactiveAliasConfig = await fetch(
    `${base}/v1/config?warehouse=${encodeURIComponent(
      'Dynamic project/reports',
    )}`,
    { headers },
  );
  assert.equal(inactiveAliasConfig.status, 404);

  const activateResponse = await fetch(
    `${base}/management/v1/warehouse/${warehouseId}/activate`,
    { method: 'POST', headers },
  );
  assert.equal(activateResponse.status, 200, await activateResponse.text());
  const activeRequest = await fetch(
    `${base}/v1/${warehouseId}/namespaces`,
    { headers },
  );
  assert.equal(activeRequest.status, 200);
  assert.deepEqual((await activeRequest.json()).namespaces, [['reports']]);
  const activeAliasConfig = await fetch(
    `${base}/v1/config?warehouse=${encodeURIComponent(
      'Dynamic project/reports',
    )}`,
    { headers },
  );
  assert.equal(activeAliasConfig.status, 200);
  assert.equal((await activeAliasConfig.json()).overrides.prefix, warehouseId);
});

test('rejects overlapping SQLite multi-warehouse roots', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-multi-overlap-'));
  t.after(() => rm(directory, { recursive: true, force: true }));

  await assert.rejects(createSQLiteMultiWarehouseServer({
    database: join(directory, 'catalog.sqlite'),
    defaultWarehouse: 'primary',
    authorizationManagement: false,
    warehouses: {
      primary: { warehouse: join(directory, 'warehouse') },
      nested: { warehouse: join(directory, 'warehouse', 'nested') },
    },
  }), /overlap/u);
});

test('keeps SQLite multi-warehouse setup working when its optional cache is unavailable', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-multi-cache-'));
  const database = join(directory, 'catalog.sqlite');
  const setup = new DatabaseSync(database);
  setup.exec(
    'CREATE VIEW iceberg_catalog_snapshot_validation_cache AS SELECT 1',
  );
  setup.close();

  const server = await createSQLiteMultiWarehouseServer({
    database,
    warehouses: {
      primary: { warehouse: join(directory, 'primary') },
    },
    authenticate: bearerToken(token),
    authorizationManagement: false,
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });

  const health = await fetch(`http://127.0.0.1:${address.port}/health`);
  assert.equal(health.status, 200);
  await server.close();
});

test('closes already opened SQLite catalogs when warehouse setup fails', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-multi-cleanup-'));
  t.after(async () => {
    await rm(directory, { recursive: true, force: true });
  });
  await assert.rejects(
    createSQLiteMultiWarehouseServer({
      database: join(directory, 'catalog.sqlite'),
      warehouses: {
        primary: { warehouse: join(directory, 'primary') },
        '../invalid': { warehouse: join(directory, 'invalid') },
      },
      authenticate: bearerToken(token),
      authorizationManagement: false,
      logger: () => {},
    }),
    /Invalid warehouse route ID/u,
  );
});

test('rejects invalid warehouse IDs before opening PostgreSQL pools', async () => {
  await assert.rejects(
    createPostgreSQLMultiWarehouseServer({
      pool: {},
      warehouses: {
        '../invalid': { warehouse: '/unused' },
      },
      authenticate: bearerToken(token),
      authorizationManagement: false,
      logger: () => {},
    }),
    /Invalid warehouse route ID/u,
  );
});

test('prepares PostgreSQL warehouse options and closes supplied caches', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-postgres-multi-'));
  const originalOpen = Object.getOwnPropertyDescriptor(
    PostgreSQLCatalog,
    'open',
  );
  const opened = [];
  let cacheCloseCount = 0;
  let server;
  Object.defineProperty(PostgreSQLCatalog, 'open', {
    configurable: true,
    value: async (pool, options) => {
      const catalog = {
        name: options.name,
        warehouse: String(options.warehouse),
        async dropTable() {
          return false;
        },
        async listNamespaces() {
          return [];
        },
      };
      opened.push({ pool, options, catalog });
      return catalog;
    },
  });
  t.after(async () => {
    await server?.close();
    if (originalOpen) {
      Object.defineProperty(PostgreSQLCatalog, 'open', originalOpen);
    } else {
      Reflect.deleteProperty(PostgreSQLCatalog, 'open');
    }
    await rm(directory, { recursive: true, force: true });
  });

  server = await createPostgreSQLMultiWarehouseServer({
    pool: {},
    defaultWarehouse: 'primary',
    allowedWarehouseRoots: [directory],
    warehouses: {
      primary: {
        warehouse: join(directory, 'primary'),
        name: 'primary-catalog',
        strictNamespaces: false,
        snapshotValidationCache: {
          async close() {
            cacheCloseCount += 1;
          },
        },
      },
      secondary: {
        warehouse: join(directory, 'secondary'),
        strictNamespaces: true,
        initialize: true,
        fileIO: localFileIO,
      },
    },
    authenticate: bearerToken(token),
    authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      authorize: async () => true,
    },
    allowedHosts: ['127.0.0.1'],
    scanPlanning: false,
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  const health = await fetch(`http://127.0.0.1:${address.port}/health`, {
    headers: { authorization: `Bearer ${token}` },
  });
  assert.equal(health.status, 200);
  assert.deepEqual(opened.map(({ options }) => options.name), [
    'primary-catalog', 'secondary',
  ]);
  assert.deepEqual(opened.map(({ options }) => options.strictNamespaces), [
    false, true,
  ]);
  assert.equal(opened[0].options.fileIO, localFileIO);
  assert.equal(opened[1].options.initialize, true);
  await server.close();
  assert.equal(cacheCloseCount, 1);
});
