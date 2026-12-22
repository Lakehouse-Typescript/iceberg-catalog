import { test } from 'node:test';
import { validateSqlLimits } from 'iceberg-sql';

import {
  HttpError,
  IcebergError,
  assert,
  bearerToken,
  createIcebergMultiWarehouseServer,
  createAuthorizationManagementStoreFixtures,
  createServerFetchRequest,
  functionRouteContext,
  isValidWarehouseRouteId,
  namespaceCollectionRoute,
  namespaceDetailRoute,
  namespaceFunctionsRoute,
  namespaceMetricsRoute,
  namespaceScanPlanningRoute,
  namespaceStorageAccessRoute,
  namespaceStorageSigningRoute,
  namespaceTablesRoute,
  requestFrom,
  routeIdForRequest,
  token,
  validateServerOptions,
  validateWarehouseConfigSelection,
} from './support.mjs';

test('removes namespace grants after dropping a namespace', async () => {
  const namespace = ['analytics'];
  const removed = [];
  const route = functionRouteContext({
    async dropNamespace() {
      return true;
    },
  }, ['namespaces', 'analytics'], { method: 'DELETE' });
  route.context.authorize.removeResourceGrants = async (resource) => {
    removed.push(resource);
  };

  assert.equal(await namespaceDetailRoute(route.context, namespace), true);
  assert.deepEqual(removed, [{ type: 'namespace', namespace }]);
  assert.equal(route.response.status, 204);
});

test('lists and loads catalog functions with scoped authorization', async () => {
  const calls = [];
  const identifier = { namespace: ['analytics'], name: 'daily' };
  const catalog = {
    async listFunctions(namespace) {
      calls.push(['list', namespace]);
      return [identifier];
    },
    async loadFunction(id) {
      calls.push(['load', id]);
      return {
        metadata: { function: 'daily' },
        metadataLocation: 'file:///warehouse/analytics/daily.json',
      };
    },
  };
  const list = functionRouteContext(
    catalog,
    ['namespaces', 'analytics', 'functions'],
  );
  assert.equal(
    await namespaceFunctionsRoute(list.context, ['analytics']),
    true,
  );
  const listedFunctions = JSON.parse(list.response.body);
  assert.deepEqual(listedFunctions.identifiers, [['analytics', 'daily']]);
  assert.equal(listedFunctions['next-page-token'] ?? null, null);
  assert.deepEqual(list.authorization, [
    ['read', { kind: 'namespace', namespace: ['analytics'] }],
    ['read', { kind: 'function', identifier }],
  ]);

  const load = functionRouteContext(
    catalog,
    ['namespaces', 'analytics', 'functions', 'daily'],
  );
  assert.equal(
    await namespaceFunctionsRoute(load.context, ['analytics']),
    true,
  );
  assert.deepEqual(JSON.parse(load.response.body), {
    metadata: { function: 'daily' },
    'metadata-location': 'file:///warehouse/analytics/daily.json',
  });
  assert.deepEqual(calls, [
    ['list', ['analytics']],
    ['load', identifier],
  ]);
});

test('uses backend function pages and rejects unavailable function routes', async () => {
  const pages = [];
  const catalog = {
    async listFunctions() {
      return [];
    },
    async listFunctionsPage(namespace, request) {
      pages.push([namespace, request.pageToken, request.pageSize]);
      return request.pageToken
        ? { values: [], nextPageToken: null }
        : {
            values: [{ namespace, name: 'daily' }],
            nextPageToken: 'backend-next',
          };
    },
    async loadFunction() {
      const error = new Error('missing function');
      error.code = 'ENOENT';
      throw error;
    },
  };
  const path = ['namespaces', 'analytics', 'functions'];
  const first = functionRouteContext(catalog, path, {
    url:
      'http://catalog/v1/namespaces/analytics/functions?pageToken=&pageSize=5',
  });
  assert.equal(
    await namespaceFunctionsRoute(first.context, ['analytics']),
    true,
  );
  const firstPage = JSON.parse(first.response.body);
  assert.equal(firstPage.identifiers[0][1], 'daily');
  assert.match(firstPage['next-page-token'], /^v1\./u);

  const second = functionRouteContext(catalog, path, {
    url: `http://catalog/v1/namespaces/analytics/functions?pageToken=${
      encodeURIComponent(firstPage['next-page-token'])
    }&pageSize=5`,
  });
  second.context.pageSnapshots = first.context.pageSnapshots;
  assert.equal(
    await namespaceFunctionsRoute(second.context, ['analytics']),
    true,
  );
  assert.deepEqual(pages.map(([, token]) => token), ['', 'backend-next']);
  const secondPage = JSON.parse(second.response.body);
  assert.deepEqual(secondPage.identifiers, []);
  assert.equal(secondPage['next-page-token'] ?? null, null);

  const missing = functionRouteContext(
    catalog,
    ['namespaces', 'analytics', 'functions', 'missing'],
  );
  await assert.rejects(
    namespaceFunctionsRoute(missing.context, ['analytics']),
    (error) => error instanceof HttpError && error.status === 404,
  );
  assert.equal(
    await namespaceFunctionsRoute(
      functionRouteContext({}, path).context,
      ['analytics'],
    ),
    false,
  );
  assert.equal(
    await namespaceFunctionsRoute(
      functionRouteContext(catalog, ['namespaces', 'analytics', 'other'])
        .context,
      ['analytics'],
    ),
    false,
  );
  const wrongMethod = functionRouteContext(catalog, path, { method: 'POST' });
  assert.equal(
    await namespaceFunctionsRoute(wrongMethod.context, ['analytics']),
    false,
  );

  const missingName = functionRouteContext(
    catalog,
    ['namespaces', 'analytics', 'functions', undefined],
  );
  await assert.rejects(
    namespaceFunctionsRoute(missingName.context, ['analytics']),
    { status: 404 },
  );

  const missingNamespace = functionRouteContext({
    ...catalog,
    async listFunctions() {
      throw new IcebergError('CATALOG_NOT_FOUND', 'namespace disappeared');
    },
  }, path);
  await assert.rejects(
    namespaceFunctionsRoute(missingNamespace.context, ['analytics']),
    { status: 404, errorType: 'NoSuchNamespaceException' },
  );

  const aborted = functionRouteContext(catalog, path);
  const controller = new AbortController();
  aborted.context.signal = controller.signal;
  const pendingList = namespaceFunctionsRoute(aborted.context, ['analytics']);
  controller.abort(new Error('function listing aborted'));
  await assert.rejects(pendingList, /function listing aborted/u);
});

test('covers namespace and table listings with fallback and backend paging', async () => {
  const namespacePath = ['namespaces'];
  const namespaces = functionRouteContext({
    async listNamespaces(parent) {
      return parent.length ? [] : [['analytics']];
    },
  }, namespacePath, { url: 'http://catalog/v1/namespaces' });
  assert.equal(await namespaceCollectionRoute(namespaces.context), true);
  const listedNamespaces = JSON.parse(namespaces.response.body);
  assert.deepEqual(listedNamespaces.namespaces, [['analytics']]);
  assert.equal(listedNamespaces['next-page-token'] ?? null, null);

  const pagedNamespaces = functionRouteContext({
    async listNamespaces() {
      assert.fail('backend paging should be used');
    },
    async listNamespacesPage(parent, request) {
      assert.deepEqual(parent, []);
      assert.equal(request.pageSize, 1);
      return { values: [['finance']], nextPageToken: null };
    },
  }, namespacePath, {
    url: 'http://catalog/v1/namespaces?pageToken=&pageSize=1',
  });
  assert.equal(await namespaceCollectionRoute(pagedNamespaces.context), true);
  assert.deepEqual(JSON.parse(pagedNamespaces.response.body).namespaces, [
    ['finance'],
  ]);

  const hiddenNamespaces = functionRouteContext({
    async listNamespaces() {
      return [['analytics', 'private']];
    },
  }, namespacePath, {
    url: 'http://catalog/v1/namespaces?parent=analytics',
  });
  hiddenNamespaces.context.options.authorize = true;
  hiddenNamespaces.context.authorize = async (_action, resource) => {
    if (resource.namespace.length > 1) {
      throw new HttpError(403, 'hidden namespace');
    }
  };
  assert.equal(await namespaceCollectionRoute(hiddenNamespaces.context), true);
  assert.deepEqual(JSON.parse(hiddenNamespaces.response.body).namespaces, []);

  const missingNamespace = functionRouteContext({
    async listNamespaces() {
      const error = new Error('missing namespace');
      error.code = 'ENOENT';
      throw error;
    },
  }, namespacePath, {
    url: 'http://catalog/v1/namespaces?parent=missing',
  });
  await assert.rejects(
    namespaceCollectionRoute(missingNamespace.context),
    { status: 404 },
  );
  assert.equal(await namespaceCollectionRoute(functionRouteContext(
    {}, ['namespaces', 'extra'],
  ).context), false);

  const tablePath = ['namespaces', 'analytics', 'tables'];
  const tables = functionRouteContext({
    async listTables() {
      return [{ namespace: ['analytics'], name: 'events' }];
    },
  }, tablePath, { url: 'http://catalog/v1/namespaces/analytics/tables' });
  assert.equal(
    await namespaceTablesRoute(tables.context, ['analytics']),
    undefined,
  );
  assert.deepEqual(JSON.parse(tables.response.body).identifiers, [
    { namespace: ['analytics'], name: 'events' },
  ]);

  const pagedTables = functionRouteContext({
    async listTables() {
      assert.fail('backend paging should be used');
    },
    async listTablesPage(namespace) {
      assert.deepEqual(namespace, ['analytics']);
      return {
        values: [{ namespace, name: 'private' }],
        nextPageToken: null,
      };
    },
  }, tablePath, {
    url: 'http://catalog/v1/namespaces/analytics/tables?pageToken=&pageSize=1',
  });
  pagedTables.context.options.authorize = true;
  pagedTables.context.authorize = async (_action, resource) => {
    if (resource.kind === 'table') {
      throw new HttpError(403, 'hidden table');
    }
  };
  assert.equal(
    await namespaceTablesRoute(pagedTables.context, ['analytics']),
    undefined,
  );
  assert.deepEqual(JSON.parse(pagedTables.response.body).identifiers, []);

  const missingTables = functionRouteContext({
    async listTablesPage() {
      const error = new Error('missing namespace');
      error.code = 'ENOENT';
      throw error;
    },
  }, tablePath, {
    url: 'http://catalog/v1/namespaces/analytics/tables?pageToken=&pageSize=1',
  });
  await assert.rejects(
    namespaceTablesRoute(missingTables.context, ['analytics']),
    { status: 404 },
  );

  const missingFallbackTables = functionRouteContext({
    async listTables() {
      throw new IcebergError('CATALOG_NOT_FOUND', 'namespace is missing');
    },
  }, tablePath, {
    url: 'http://catalog/v1/namespaces/analytics/tables',
  });
  await assert.rejects(
    namespaceTablesRoute(missingFallbackTables.context, ['analytics']),
    { status: 404 },
  );

  const unsupportedMethod = functionRouteContext(
    {},
    tablePath,
    { method: 'DELETE' },
  );
  assert.equal(
    await namespaceTablesRoute(unsupportedMethod.context, ['analytics']),
    undefined,
  );
});

test('routes metrics reports through configured table reporting', async () => {
  const path = ['namespaces', 'analytics', 'tables', 'events', 'metrics'];
  const unsupportedPath = functionRouteContext({}, path, { method: 'GET' });
  assert.equal(
    await namespaceMetricsRoute(unsupportedPath.context, ['analytics']),
    false,
  );

  const disabled = functionRouteContext({}, path, { method: 'POST' });
  await assert.rejects(
    namespaceMetricsRoute(disabled.context, ['analytics']),
    { status: 406 },
  );
  const missingTableName = functionRouteContext({}, [
    'namespaces', 'analytics', 'tables', undefined, 'metrics',
  ], { method: 'POST' });
  missingTableName.context.options.reportMetrics = async () => {};
  await assert.rejects(
    namespaceMetricsRoute(missingTableName.context, ['analytics']),
    { status: 404 },
  );

  const report = {
    'report-type': 'commit-report',
    'table-name': 'events',
    'snapshot-id': 3,
    'sequence-number': 4,
    operation: 'append',
    metrics: { files: { unit: 'count', value: 2 } },
  };
  let reported;
  const route = functionRouteContext({
    async loadTable(identifier, options) {
      assert.deepEqual(identifier, {
        namespace: ['analytics'],
        name: 'events',
      });
      assert.equal(options.signal, route.context.signal);
      return { metadata: { location: '/warehouse/analytics/events' } };
    },
  }, path, { method: 'POST' });
  route.context.request = requestFrom(
    [Buffer.from(JSON.stringify(report))],
    { 'content-type': 'application/json' },
  );
  route.context.request.method = 'POST';
  route.context.options.reportMetrics = async (event) => {
    reported = event;
  };
  assert.equal(await namespaceMetricsRoute(route.context, ['analytics']), true);
  assert.ok(reported.request instanceof Request);
  assert.deepEqual(reported.identifier, {
    namespace: ['analytics'],
    name: 'events',
  });
  assert.equal(reported.report.operation, 'append');
  assert.equal(route.response.status, 204);

  const invalidReport = functionRouteContext({}, path, { method: 'POST' });
  invalidReport.context.request = requestFrom(
    [Buffer.from('{}')],
    { 'content-type': 'application/json' },
  );
  invalidReport.context.request.method = 'POST';
  invalidReport.context.options.reportMetrics = async () => {};
  await assert.rejects(
    namespaceMetricsRoute(invalidReport.context, ['analytics']),
    { status: 400 },
  );
});

test('covers scan-planning fallback routes and backend capability checks', async () => {
  const namespace = ['analytics'];
  const path = ['namespaces', 'analytics', 'tables', 'events', 'plan'];
  const disabled = functionRouteContext({}, path, { method: 'POST' });
  disabled.context.options.scanPlanning = false;
  assert.equal(await namespaceScanPlanningRoute(disabled.context, namespace),
    false);

  for (const [routePath, method, scanPlanning] of [
    [['namespaces', 'analytics', 'tables', 'events', 'plan', 'plan-id'],
      'GET', {}],
    [['namespaces', 'analytics', 'tables', 'events', 'plan', 'plan-id'],
      'PATCH', { store: {} }],
    [['namespaces', 'analytics', 'tables', 'events', 'tasks'], 'GET', {
      store: {},
    }],
  ]) {
    const unsupported = functionRouteContext({}, routePath, { method });
    unsupported.context.options.scanPlanning = scanPlanning;
    assert.equal(
      await namespaceScanPlanningRoute(unsupported.context, namespace),
      false,
    );
  }

  const missingTableName = functionRouteContext({}, [
    'namespaces', 'analytics', 'tables', undefined, 'plan',
  ], { method: 'POST' });
  missingTableName.context.options.scanPlanning = {};
  await assert.rejects(
    namespaceScanPlanningRoute(missingTableName.context, namespace),
    { status: 404 },
  );

  const unsupportedBackend = functionRouteContext({
    async loadTable() {
      return { metadata: { location: '/warehouse/analytics/events' } };
    },
  }, path, { method: 'POST' });
  unsupportedBackend.context.options.scanPlanning = {};
  unsupportedBackend.context.validateTable = async () => {};
  await assert.rejects(
    namespaceScanPlanningRoute(unsupportedBackend.context, namespace),
    { status: 406 },
  );
});

test('dispatches credential and signing routes through supported server features', async () => {
  const delegatedRequests = [];
  const remoteHandler = async (request) => {
    delegatedRequests.push(request);
    return new Response(null, { status: 204 });
  };
  const defaultRequest = createServerFetchRequest({
    request: { headers: {} },
    signal: new AbortController().signal,
  });
  assert.equal(defaultRequest.method, 'GET');
  assert.equal(defaultRequest.url, 'http://catalog.local/');

  const tablePath = ['namespaces', 'analytics', 'tables', 'events'];
  const tableLoad = functionRouteContext({}, tablePath);
  tableLoad.context.request.url = '/v1/namespaces/analytics/tables/events';
  tableLoad.context.request.headers = {
    connection: 'keep-alive',
    'x-multiple-values': ['first', 'second'],
    'x-single-value': 'plain',
    'x-omitted-value': undefined,
  };
  tableLoad.context.options.signStorageRequest = async () => ({
    uri: 's3://signed',
  });
  tableLoad.context.serverRestHandler = remoteHandler;
  assert.equal(
    await namespaceStorageAccessRoute(tableLoad.context, ['analytics']),
    true,
  );
  assert.equal(tableLoad.response.statusCode, 204);
  assert.equal(
    delegatedRequests[0].headers.get('x-multiple-values'),
    'first, second',
  );
  assert.equal(delegatedRequests[0].headers.get('x-single-value'), 'plain');
  assert.equal(delegatedRequests[0].headers.has('connection'), false);
  assert.equal(delegatedRequests[0].headers.has('x-omitted-value'), false);

  const credentialPath = [...tablePath, 'credentials'];
  const refresh = functionRouteContext({}, credentialPath);
  refresh.context.request.url =
    '/v1/namespaces/analytics/tables/events/credentials';
  refresh.context.request.headers = {};
  refresh.context.options.loadStorageCredentials = async () => [];
  refresh.context.serverRestHandler = remoteHandler;
  assert.equal(
    await namespaceStorageAccessRoute(refresh.context, ['analytics']),
    true,
  );
  assert.equal(refresh.response.statusCode, 204);

  const vendedTableLoad = functionRouteContext({}, tablePath);
  vendedTableLoad.context.request.url =
    '/v1/namespaces/analytics/tables/events';
  vendedTableLoad.context.request.headers = {};
  vendedTableLoad.context.options.loadStorageCredentials = async () => [];
  vendedTableLoad.context.serverRestHandler = remoteHandler;
  assert.equal(
    await namespaceStorageAccessRoute(
      vendedTableLoad.context,
      ['analytics'],
    ),
    true,
  );
  const otherResource = functionRouteContext(
    {},
    ['namespaces', 'analytics', 'views', 'daily'],
  );
  otherResource.context.options.loadStorageCredentials = async () => [];
  assert.equal(
    await namespaceStorageAccessRoute(otherResource.context, ['analytics']),
    false,
  );
  const wrongMethod = functionRouteContext({}, tablePath, { method: 'POST' });
  wrongMethod.context.options.signStorageRequest = async () => ({
    uri: 's3://signed',
  });
  assert.equal(
    await namespaceStorageAccessRoute(wrongMethod.context, ['analytics']),
    false,
  );
  await assert.rejects(
    namespaceStorageAccessRoute({
      ...tableLoad.context,
      path: ['namespaces', 'analytics', 'tables', undefined],
    }, ['analytics']),
    { status: 404 },
  );

  const signingPath = [...tablePath, 'sign'];
  const signing = functionRouteContext({}, signingPath, { method: 'POST' });
  signing.context.request = requestFrom([Buffer.from('{}')], {});
  signing.context.request.method = 'POST';
  signing.context.request.url = '/v1/namespaces/analytics/tables/events/sign';
  signing.context.options.signStorageRequest = async () => ({
    uri: 's3://signed',
  });
  signing.context.serverRestHandler = remoteHandler;
  const authorizationAttempts = [];
  signing.context.authorize = async (action) => {
    authorizationAttempts.push(action);
    if (action === 'read') {
      throw new HttpError(403, 'read denied');
    }
  };
  assert.equal(
    await namespaceStorageSigningRoute(signing.context, ['analytics']),
    true,
  );
  assert.deepEqual(authorizationAttempts, ['read', 'write']);
  assert.equal(signing.response.statusCode, 204);

  const denied = functionRouteContext({}, signingPath, { method: 'POST' });
  denied.context.request = requestFrom([Buffer.from('{}')], {});
  denied.context.request.method = 'POST';
  denied.context.request.url = '/v1/namespaces/analytics/tables/events/sign';
  denied.context.options.signStorageRequest = async () => ({
    uri: 's3://signed',
  });
  denied.context.authorize = async () => {
    throw new HttpError(403, 'sign denied');
  };
  await assert.rejects(
    namespaceStorageSigningRoute(denied.context, ['analytics']),
    { status: 403 },
  );

  const unavailable = functionRouteContext({}, signingPath, { method: 'POST' });
  unavailable.context.request = requestFrom([Buffer.from('{}')], {});
  unavailable.context.request.method = 'POST';
  unavailable.context.request.url =
    '/v1/namespaces/analytics/tables/events/sign';
  unavailable.context.options.signStorageRequest = async () => ({
    uri: 's3://signed',
  });
  await assert.rejects(
    namespaceStorageSigningRoute(unavailable.context, ['analytics']),
    { status: 503 },
  );
  await assert.rejects(
    namespaceStorageSigningRoute({
      ...signing.context,
      path: ['namespaces', 'analytics', 'tables', undefined, 'sign'],
    }, ['analytics']),
    { status: 404 },
  );
  const wrongSignPath = functionRouteContext({}, tablePath, { method: 'POST' });
  wrongSignPath.context.options.signStorageRequest = async () => ({
    uri: 's3://signed',
  });
  assert.equal(
    await namespaceStorageSigningRoute(wrongSignPath.context, ['analytics']),
    false,
  );
});

test('validates server limits, authorization options, and scan planning', () => {
  const base = {
    catalog: { name: 'options-test', warehouse: '/tmp/options' },
    authenticate: async () => undefined,
    authorize: async () => true,
  };
  validateServerOptions(base);
  validateServerOptions({
    ...base,
    loadStorageCredentials: async () => [],
    signStorageRequest: async () => ({}),
    shutdownTimeoutMs: 2_147_483_647,
    authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      authorize: async () => {},
      resolveAuditPrincipal: async () => undefined,
    },
    scanPlanning: {
      store: {
        put() {},
        get() {},
        getTask() {},
        delete() {},
      },
      batchSize: 10_000,
      lifetimeMs: 2_147_483_647,
      startSnapshotInclusive: false,
    },
    limits: {
      http: { maxRequestBodyBytes: 1, requestTimeoutMs: 2_147_483_647 },
      rest: { defaultPageSize: 5, maxPageSize: 5 },
      sql: {
        maxRequestBodyBytes: 1,
        timeoutMs: 2_147_483_647,
        maxConcurrentRequests: 1024,
        maxQueuedRequests: 0,
        query: { maxResultRows: 1 },
      },
      metadata: { maxValidatedSnapshots: 1 },
    },
    allowedHosts: ['example.com', 'localhost:8080'],
  });
  validateServerOptions({ ...base, authorizationManagement: false });
  validateServerOptions({ ...base, scanPlanning: false });
  validateServerOptions({
    ...base,
    sql: {
      enabled: true,
      writeEnabled: false,
      defaultNamespace: ['analytics'],
    },
    idempotency: {
      store: { async run(_request, execute) { return execute(); } },
      scope: 'warehouse',
    },
    limits: {
      rest: { maxTransactionTables: 100_000 },
      sql: {
        query: {
          maxWorkingMemoryBytes: null,
          maxResultRows: 0,
          maxSqlTokens: undefined,
        },
      },
    },
    allowedHosts: ['example.com'],
  });

  const invalidOptions = [
    [{ unknownOption: true }, /Unknown server option/u],
    [{ requestTimeoutMs: 1 }, /use "limits.http.requestTimeoutMs"/u],
    [{ sql: { timeoutMs: 1 } }, /use "limits.sql.timeoutMs"/u],
    [{ sql: { unknownOption: true } }, /Unknown sql option/u],
    [{ idempotency: { unknownOption: true } }, /Unknown idempotency option/u],
    [{ scanPlanning: { unknownOption: true } }, /Unknown scanPlanning option/u],
    [{ limits: { unknownOption: true } }, /Unknown limits option/u],
    [{ limits: 'invalid' }, /limits must be an options object/u],
    [{ limits: { http: { unknownOption: true } } }, /Unknown limits\.http/u],
    [{ limits: { rest: { unknownOption: true } } }, /Unknown limits\.rest/u],
    [{ limits: { sql: { unknownOption: true } } }, /Unknown limits\.sql/u],
    [{ limits: { metadata: { unknownOption: true } } },
      /Unknown limits\.metadata/u],
    [{ limits: { sql: { query: { maxStringLength: null } } } },
      /nonnegative safe integer/u],
    [{ limits: { sql: { query: { unknownLimit: 1 } } } },
      /Unknown SQL limit/u],
    [{ limits: { rest: { defaultPageSize: 10, maxPageSize: 5 } } },
      /must not exceed/u],
    [{ limits: { rest: { maxTransactionTables: 100_001 } } },
      /maxTransactionTables/u],
    [{ limits: { sql: { maxConcurrentRequests: 0 } } },
      /maxConcurrentRequests/u],
    [{ limits: { http: { requestTimeoutMs: '10' } } }, /requestTimeoutMs/u],
    [{ limits: { metadata: { maxValidatedSnapshots: false } } },
      /maxValidatedSnapshots/u],
    [{ loadStorageCredentials: true }, /loadStorageCredentials/u],
    [{ signStorageRequest: true }, /signStorageRequest/u],
    [{ shutdownTimeoutMs: 0 }, /shutdownTimeoutMs/u],
    [{ shutdownTimeoutMs: 2_147_483_648 }, /shutdownTimeoutMs/u],
    [{ authorizationManagement: null }, /authorizationManagement/u],
    [{ authorizationManagement: {} }, /requires registry/u],
    [{ authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      grantStore: {},
    } }, /CatalogGrantManagementStore/u],
    [{ authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      registry: {},
    } }, /CatalogRegistry/u],
    [{ authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      catalogRoleStore: {},
    } }, /CatalogRoleStore/u],
    [{ authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      auditStore: {},
    } }, /CatalogAuthorizationAuditStore/u],
    [{ authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      authorize: true,
    } }, /authorize must be a function/u],
    [{ authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      resolveAuditPrincipal: true,
    } }, /resolveAuditPrincipal must be a function/u],
    [{ authorizationManagement: {
      ...createAuthorizationManagementStoreFixtures(),
      unknownOption: true,
    } }, /Unknown authorizationManagement option/u],
    [{ authorizationManagement: 'invalid' }, /authorizationManagement must/u],
    [{ scanPlanning: null }, /scanPlanning/u],
    [{ scanPlanning: 'invalid' }, /scanPlanning must be an options object/u],
    [{ scanPlanning: { store: null } }, /scan plan store interface/u],
    [{ scanPlanning: { store: { put() {}, get() {}, getTask() {} } } },
      /scan plan store interface/u],
    ...['put', 'get', 'getTask', 'delete'].map((missingMethod) => {
      const store = {
        put() {},
        get() {},
        getTask() {},
        delete() {},
      };
      delete store[missingMethod];
      return [
        { scanPlanning: { store } },
        /scan plan store interface/u,
      ];
    }),
    [{ scanPlanning: { batchSize: 0 } }, /scanPlanning.batchSize/u],
    [{ scanPlanning: { batchSize: 10_001 } }, /scanPlanning.batchSize/u],
    [{ scanPlanning: { lifetimeMs: 0 } }, /scanPlanning.lifetimeMs/u],
    [{ scanPlanning: { startSnapshotInclusive: 1 } },
      /startSnapshotInclusive/u],
    [{ limits: null }, /limits must be an options object/u],
    [{ limits: { http: [] } }, /limits.http must be an options object/u],
    [{ limits: { http: { maxRequestBodyBytes: 0 } } },
      /maxRequestBodyBytes/u],
    [{ limits: { http: { requestTimeoutMs: 2_147_483_648 } } },
      /requestTimeoutMs/u],
    [{ limits: { rest: { defaultPageSize: 1_001 } } },
      /must not exceed/u],
    [{ limits: { rest: { defaultPageSize: 0 } } }, /defaultPageSize/u],
    [{ limits: { rest: { maxPageSize: 0 } } }, /maxPageSize/u],
    [{ limits: { sql: { maxRequestBodyBytes: 0 } } },
      /maxRequestBodyBytes/u],
    [{ limits: { sql: { timeoutMs: 2_147_483_648 } } }, /timeoutMs/u],
    [{ limits: { sql: { maxConcurrentRequests: 1_025 } } },
      /maxConcurrentRequests/u],
    [{ limits: { sql: { maxQueuedRequests: -1 } } }, /maxQueuedRequests/u],
    [{ limits: { sql: { maxQueuedRequests: 4_097 } } }, /maxQueuedRequests/u],
    [{ limits: { sql: { query: [] } } }, /query must be an options object/u],
    [{ limits: { sql: { query: { maxResultRows: -1 } } } },
      /limits.sql.query/u],
    [{ limits: { metadata: { maxValidatedSnapshots: 0 } } },
      /maxValidatedSnapshots/u],
    [{ allowedHosts: [] }, /allowedHosts/u],
    [{ allowedHosts: ['bad host'] }, /allowedHosts/u],
  ];
  for (const [overrides, message] of invalidOptions) {
    assert.throws(
      () => validateServerOptions({ ...base, ...overrides }),
      message,
    );
  }
});

test('validates join limits supported by the installed SQL version', () => {
  const options = {
    catalog: { name: 'options-test', warehouse: '/tmp/options' },
    authenticate: async () => undefined,
    authorize: async () => true,
    limits: { sql: { query: { maxJoinComparisons: 0 } } },
  };
  try {
    validateSqlLimits(options.limits.sql.query);
  } catch (error) {
    assert.match(error.message, /Unknown SQL limit: maxJoinComparisons/u);
    assert.throws(
      () => validateServerOptions(options),
      /Unknown SQL limit: maxJoinComparisons/u,
    );
    return;
  }
  validateServerOptions(options);
});

test('rejects staged table creation without backend reservation support', async () => {
  const createContext = (catalog, headers = {}) => {
    const route = functionRouteContext(catalog, [
      'namespaces', 'analytics', 'tables',
    ], { method: 'POST' });
    route.context.request = requestFrom([Buffer.from(JSON.stringify({
      name: 'events',
      schema: { type: 'struct', 'schema-id': 0, fields: [] },
      'stage-create': true,
    }))], { 'content-type': 'application/json', ...headers });
    route.context.request.method = 'POST';
    return route;
  };

  const missingTransaction = createContext({ loadNamespace: async () => ({}) });
  await assert.rejects(
    namespaceTablesRoute(missingTransaction.context, ['analytics']),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  const missingReservation = createContext({
    loadNamespace: async () => ({}),
    listTableLocations: async () => [],
    commitTableMetadataTransaction: async () => {},
  });
  await assert.rejects(
    namespaceTablesRoute(missingReservation.context, ['analytics']),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  const missingReservationRelease = createContext({
    loadNamespace: async () => ({}),
    listTableLocations: async () => [],
    commitTableMetadataTransaction: async () => {},
    reserveTableLocation: async () => {},
    loadStagedTableMetadata: async () => undefined,
  });
  await assert.rejects(
    namespaceTablesRoute(
      missingReservationRelease.context,
      ['analytics'],
    ),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  let namespaceLoads = 0;
  const movedNamespace = createContext({
    async loadNamespace() {
      namespaceLoads += 1;
      return namespaceLoads === 1
        ? {}
        : { location: 'file:///warehouse/analytics-moved' };
    },
    async listTableLocations() {
      return [];
    },
    async commitTableMetadataTransaction() {},
    async reserveTableLocation() {},
    async releaseTableLocationReservation() {},
    async loadStagedTableMetadata() {
      return undefined;
    },
  });
  await assert.rejects(
    namespaceTablesRoute(movedNamespace.context, ['analytics']),
    { status: 409, errorType: 'CommitFailedException' },
  );

  const unsupportedCredentialRefresh = createContext({
    loadNamespace: async () => ({}),
  }, {
    'x-iceberg-access-delegation': 'vended-credentials',
  });
  unsupportedCredentialRefresh.context.options.loadStorageCredentials =
    async () => [];
  await assert.rejects(
    namespaceTablesRoute(unsupportedCredentialRefresh.context, ['analytics']),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  const unsupportedMethod = functionRouteContext({}, [
    'namespaces', 'analytics', 'tables',
  ], { method: 'DELETE' });
  assert.equal(
    await namespaceTablesRoute(unsupportedMethod.context, ['analytics']),
    undefined,
  );
});

test('validates multi-warehouse options and closes shared resources once', async () => {
  const warehouse = (id, name = id, root = `/tmp/${id}`) => ({
    catalog: {
      name,
      warehouse: root,
      async listNamespaces() {
        return [];
      },
      async close() {
        closedCatalogs.push(name);
      },
    },
    authenticate: bearerToken(token),
    logger: () => {},
    closeCatalog: true,
  });
  const closedCatalogs = [];
  const primary = warehouse('primary');
  const secondary = warehouse('secondary');
  const invalidConfigurations = [
    [undefined, /options must include a warehouses object/u],
    [null, /options must include a warehouses object/u],
    [{ warehouses: null }, /warehouses must be a non-empty object/u],
    [{ warehouses: [] }, /warehouses must be a non-empty object/u],
    [{ warehouses: {} }, /at least one warehouse/u],
    [{ defaultWarehouse: '', warehouses: { primary } }, /defaultWarehouse/u],
    [
      { warehouses: { primary }, unexpectedOption: true },
      /Unknown multi-warehouse/u,
    ],
    [{ warehouses: { primary }, requestTimeoutMs: 1 }, /use /u],
    [{
      defaultWarehouse: 'missing',
      warehouses: { primary },
    }, /defaultWarehouse/u],
    [{ warehouses: { '../invalid': warehouse('invalid') } }, /route ID/u],
    [{
      warehouses: {
        primary: { ...primary, catalog: { ...primary.catalog, name: '  ' } },
      },
    }, /catalog name/u],
    [{
      warehouses: {
        first: warehouse('first', 'same'),
        second: warehouse('second', 'same'),
      },
    }, /must be unique/u],
  ];
  for (const [options, message] of invalidConfigurations) {
    assert.throws(() => createIcebergMultiWarehouseServer(options), message);
  }

  const catalogNames = new Map([
    ['primary-catalog', 'primary'],
    ['secondary-catalog', 'secondary'],
  ]);
  const routeId = (url, method = 'GET') => routeIdForRequest(
    Object.assign(requestFrom([]), { url, method }),
    'primary',
    catalogNames,
  );
  assert.equal(routeId('/v1/config'), 'primary');
  assert.equal(routeId('/v1/config?warehouse=secondary'), 'secondary');
  assert.equal(routeId('/v1/config?warehouse='), '');
  assert.equal(routeId('/v1/secondary/namespaces'), 'secondary');
  assert.equal(routeId('/health'), 'primary');
  assert.equal(routeId('/v1/config', 'POST'), 'config');
  assert.equal(routeId('/management/v1/warehouse/secondary-catalog'),
    'secondary');
  assert.equal(routeId('/management/v1/catalog/secondary-catalog'),
    'secondary');
  assert.equal(routeId('/management/v1/warehouse'), 'primary');
  assert.equal(routeId('/management/v1/warehouse/unknown'), 'primary');
  assert.equal(routeId('/management/v1/warehouse/%xx'), 'primary');
  assert.equal(routeId(
    '/management/v1/audit-events?catalogId=secondary-catalog',
  ), 'secondary');
  assert.equal(routeId('/management/v1/audit-events?catalogId=unknown'),
    'primary');
  assert.equal(
    routeId(
      '/management/v1/audit-events?catalogId=secondary-catalog&' +
        'catalogId=primary-catalog',
    ),
    'primary',
  );
  assert.equal(isValidWarehouseRouteId('tenant-2.eu'), true);
  for (
    const invalidId of ['', '.', '..', '-tenant', 'bad/name', 'x'.repeat(129)]
  ) {
    assert.equal(isValidWarehouseRouteId(invalidId), false);
  }
  const selectedRoute = { id: 'secondary', defaultId: 'primary' };
  assert.doesNotThrow(() => validateWarehouseConfigSelection(
    selectedRoute,
    { method: 'GET' },
    new URL('http://catalog/v1/config?warehouse=secondary'),
  ));
  assert.throws(() => validateWarehouseConfigSelection(
    selectedRoute,
    { method: 'GET' },
    new URL('http://catalog/v1/config?warehouse=primary'),
  ), { status: 404 });
  assert.throws(() => validateWarehouseConfigSelection(
    selectedRoute,
    { method: 'GET' },
    new URL('http://catalog/v1/config?warehouse=primary&warehouse=secondary'),
  ), { status: 400 });
  assert.doesNotThrow(() => validateWarehouseConfigSelection(
    undefined,
    { method: 'GET' },
    new URL('http://catalog/v1/config'),
  ));
  assert.doesNotThrow(() => validateWarehouseConfigSelection(
    selectedRoute,
    { method: 'POST' },
    new URL('http://catalog/v1/config'),
  ));

  let sharedCacheCloseCount = 0;
  const sharedCache = {
    async close() {
      sharedCacheCloseCount += 1;
    },
  };
  primary.snapshotValidationCache = sharedCache;
  secondary.snapshotValidationCache = sharedCache;
  const server = createIcebergMultiWarehouseServer({
    warehouses: { primary, secondary },
  });
  await server.close();
  assert.deepEqual(closedCatalogs, ['primary', 'secondary']);
  assert.equal(sharedCacheCloseCount, 1);

  const catalogError = new Error('catalog close failed');
  const cacheError = new Error('cache close failed');
  const failingWarehouse = warehouse('failing');
  failingWarehouse.catalog.close = async () => { throw catalogError; };
  failingWarehouse.snapshotValidationCache = {
    async close() {
      throw cacheError;
    },
  };
  const failingServer = createIcebergMultiWarehouseServer({
    warehouses: { failing: failingWarehouse },
  });
  await assert.rejects(failingServer.close(), (error) => {
    assert.equal(error instanceof AggregateError, true);
    assert.deepEqual(error.errors, [catalogError, cacheError]);
    return true;
  });

  const singleCloseError = new Error('single warehouse close failed');
  const singleFailure = warehouse('single-failure');
  singleFailure.catalog.close = async () => { throw singleCloseError; };
  const singleFailureServer = createIcebergMultiWarehouseServer({
    warehouses: { single: singleFailure },
  });
  await assert.rejects(
    singleFailureServer.close(),
    (error) => error === singleCloseError,
  );

  const overlapServer = createIcebergMultiWarehouseServer({
    warehouses: {
      root: warehouse('root', 'root', '/tmp/iceberg-overlap-root'),
      child: warehouse('child', 'child', '/tmp/iceberg-overlap-root/child'),
    },
  });
  await assert.rejects(overlapServer.listen(0), /overlap/u);
  await overlapServer.close();
});
