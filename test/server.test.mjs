import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { access, mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import {
  Agent,
  createServer as createHttpServer,
  request as httpRequest,
} from 'node:http';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { TLSSocket } from 'node:tls';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  IcebergError,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import * as icebergServer from 'iceberg-typescript/server';
import * as icebergRest from 'iceberg-typescript/rest';
import { parseViewMetadata } from 'iceberg-typescript/catalog-metadata';
import { createMetadata } from 'iceberg-typescript/metadata';
import { localFileIO } from 'iceberg-typescript/storage';
import { tableEtag, tableResponse } from 'iceberg-typescript/server';
import { SQLiteCatalog } from 'iceberg-typescript/sql';
import {
  assertLiveResponse,
  cacheRequestBody,
  getIcebergErrorCode,
  HttpError,
  icebergStatus,
  readBody,
  readJson,
  requiredString,
  sendIcebergError,
  sendJson,
  stringMap,
} from '../dist/shared/http-utils.js';
import { createPageSnapshotCache } from
  '../dist/catalog/rest/pagination.js';
import { namespaceCollectionRoute } from
  '../dist/catalog/rest/namespace-collection.js';
import { namespaceRoute } from '../dist/catalog/rest/namespace-route.js';
import { namespaceMetricsRoute } from
  '../dist/catalog/rest/namespace-metrics.js';
import { namespaceScanPlanningRoute } from
  '../dist/catalog/rest/namespace-scan-planning.js';
import { applyTableCreateCommit } from
  '../dist/catalog/rest/create-table-commit.js';
import {
  integerArray,
  isEncryptedKey,
  isPartitionSpec,
  isSnapshot,
  isSortOrder,
  longLike,
  parseCreatePartitionSpec,
  parseCreateSchema,
  parseCreateSortOrder,
  parseInteger,
  parseLong,
  parsePartitionStatisticsFile,
  parseTableStatisticsFile,
} from '../dist/catalog/rest/commit-metadata.js';
import { namespaceFunctionsRoute } from
  '../dist/catalog/rest/namespace-functions.js';
import {
  parseCommitRequirements,
  parseTableUpdates,
} from '../dist/catalog/rest/commit-request.js';
import {
  applyViewCommit,
  viewDefinition,
  viewRequirements,
  viewUpdates,
} from '../dist/catalog/rest/view-commit.js';
import {
  integer as viewInteger,
  longValue as viewLongValue,
  record as viewRecord,
  stringArray as viewStringArray,
  text as viewText,
} from '../dist/catalog/rest/view-commit-values.js';
import {
  readViewMetadata,
  sendView,
} from '../dist/catalog/rest/view-response.js';
import {
  assertIdentifierVacant,
  assertViewLocation,
  assertViewLocations,
  assertViewStorageLocations,
  loadViewHandle,
  namespaceLocation as viewNamespaceLocation,
  sameIdentifier,
  sameNamespace,
  validatePublishedView,
} from '../dist/catalog/rest/view-security.js';
import {
  bodyIdentifier,
  decodeSegment,
  empty,
  identifier,
  matchesIfNoneMatch,
  namespaceBody,
  namespaceQuery,
  namespaceSegment,
  noSuchResource,
  pathSegments,
  sendConfig,
  withPrefix,
} from '../dist/catalog/rest/route-utils.js';
import {
  bearerToken,
  createIcebergMultiWarehouseServer,
  createIcebergServer,
  createSQLiteCatalogServer,
} from '../dist/index.js';
import { createServerLifecycle } from '../dist/catalog/server/lifecycle.js';
import {
  assertAllowedHost,
  normalizeHost,
} from '../dist/catalog/server/host.js';
import { startCatalogRequestMetrics } from '../dist/catalog/server/metrics.js';
import {
  acquireSqlRequest,
  createServerRuntimeState,
  releaseSqlRequest,
  waitForSqlWork,
} from '../dist/catalog/server/state.js';
import {
  logError,
  logRequest,
} from '../dist/catalog/server/request-logging.js';
import { namespaceStorageAccessRoute } from
  '../dist/catalog/rest/namespace-storage-access.js';
import { namespaceStorageSigningRoute } from
  '../dist/catalog/rest/namespace-storage-signing.js';
import { createServerFetchRequest } from
  '../dist/catalog/rest/server-rest-bridge.js';
import { internalIdempotencyCredentialHeader } from
  '../dist/catalog/rest/storage-vending.js';
import { namespaceTablesRoute } from
  '../dist/catalog/rest/namespace-tables.js';
import { renameTableRoute } from '../dist/catalog/rest/rename-table.js';
import { namespaceTableRoute } from
  '../dist/catalog/rest/namespace-table.js';
import { namespaceRegisterRoute } from
  '../dist/catalog/rest/namespace-registration.js';
import {
  namespaceDetailRoute,
  namespacePropertiesRoute,
} from '../dist/catalog/rest/namespace-detail.js';
import {
  namespaceViewsRoute,
  renameViewRoute,
} from
  '../dist/catalog/rest/namespace-views.js';
import { maintenanceManagementRoute } from
  '../dist/catalog/rest/maintenance-management.js';
import { deletedTabularManagementRoute } from
  '../dist/catalog/rest/deleted-tabular-management.js';
import { authorizationManagementRoute } from
  '../dist/catalog/rest/authorization-management.js';
import { transactionsRoute } from '../dist/catalog/rest/transactions.js';
import {
  createIdempotencyContext,
  prepareIdempotencyRequest,
  runIdempotentMutation,
} from '../dist/catalog/rest/idempotency.js';
import { validateServerOptions } from '../dist/catalog/server/config.js';
import {
  isValidWarehouseRouteId,
  routeIdForRequest,
  validateWarehouseConfigSelection,
} from '../dist/catalog/server/warehouse-routing.js';
import { parseSqlPropertyUpdate } from
  '../dist/catalog/sql/property-update.js';
import { handleSqlRequest } from '../dist/catalog/sql/handler.js';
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

async function startBackendServer(options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-backend-test-'));
  const warehouse = join(directory, 'warehouse');
  const catalog = await SQLiteCatalog.open(
    join(directory, 'catalog.sqlite'),
    { warehouse },
  );
  const server = createIcebergServer({
    ...options,
    catalog,
    authenticate: options.authenticate ?? bearerToken(token),
    logger: options.logger ?? (() => {}),
    closeCatalog: true,
  });
  const address = await server.listen(0, '127.0.0.1');
  return {
    directory,
    warehouse,
    catalog,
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

function functionRouteContext(catalog, path, options = {}) {
  const response = {
    status: undefined,
    headers: undefined,
    body: undefined,
    writeHead(status, headers) {
      this.status = status;
      this.headers = headers;
    },
    end(body) {
      this.body = Buffer.from(body ?? '').toString('utf8');
    },
  };
  const authorization = [];
  const request = requestFrom(
    options.chunks ?? [
      Buffer.from(JSON.stringify(
        options.body === undefined ? {} : options.body,
      )),
    ],
    { 'content-type': 'application/json', ...options.headers },
  );
  request.method = options.method ?? 'GET';
  return {
    authorization,
    response,
    context: {
      request,
      response,
      options: {
        ...options.serverOptions,
        catalog: { name: 'test-catalog', warehouse: '/warehouse', ...catalog },
      },
      pageSnapshots: createPageSnapshotCache(),
      url: new URL(
        options.url ?? 'http://catalog/v1/namespaces/analytics/functions',
      ),
      path,
      maximumBytes: 4096,
      signal: options.signal ?? new AbortController().signal,
      authorize: async (action, resource) => {
        authorization.push([action, resource]);
        if (options.authorize) {
          await options.authorize(action, resource);
        }
      },
      validateTable: async () => {},
      idempotency: undefined,
      idempotencyRequest: undefined,
      serverRestHandler: undefined,
      onError: () => {},
    },
  };
}

function requestFrom(chunks, headers = {}) {
  const request = Readable.from(chunks);
  request.headers = headers;
  request.complete = true;
  return request;
}

function responseCapture() {
  return {
    statusCode: 200,
    headersSent: false,
    shouldKeepAlive: true,
    headers: {},
    body: Buffer.alloc(0),
    setHeader(name, value) {
      this.headers[name.toLowerCase()] = value;
    },
    writeHead(status, headers = {}) {
      this.statusCode = status;
      this.headersSent = true;
      Object.assign(this.headers, headers);
    },
    end(chunk) {
      this.body = Buffer.from(chunk ?? '');
    },
  };
}

const viewUuid = 'a0000000-0000-4000-8000-000000000001';
const viewSchema = { 'schema-id': 0, type: 'struct', fields: [] };
const initialViewVersion = {
  'version-id': 1,
  'schema-id': 0,
  'timestamp-ms': 10n,
  summary: {},
  representations: [
    { type: 'sql', dialect: 'ansi', sql: 'SELECT 1' },
    { type: 'sql', dialect: 'spark', sql: 'SELECT 1' },
  ],
  'default-namespace': ['analytics'],
};

function viewCommitMetadata(overrides = {}) {
  return parseViewMetadata(stringifyIcebergJson({
    'view-uuid': viewUuid,
    'format-version': 1,
    location: 'file:///warehouse/views/daily',
    schemas: [viewSchema],
    'current-version-id': 1,
    versions: [initialViewVersion],
    'version-log': [{ 'timestamp-ms': 10n, 'version-id': 1 }],
    properties: { owner: 'team' },
    ...overrides,
  }));
}

test('covers shared HTTP body parsing and error responses', async () => {
  const cached = requestFrom([]);
  cacheRequestBody(cached, Buffer.from('cached body'));
  const cachedBody = await readBody(cached, 32);
  cachedBody[0] = 0;
  assert.equal((await readBody(cached, 32)).toString(), 'cached body');
  await assert.rejects(readBody(cached, 4), { status: 413 });

  const aborted = new AbortController();
  const abortReason = new Error('request cancelled');
  aborted.abort(abortReason);
  await assert.rejects(
    readBody(cached, 32, aborted.signal),
    (error) => error === abortReason,
  );
  await assert.rejects(readBody(requestFrom([]), 0), { status: 500 });
  const declaredLarge = requestFrom([], { 'content-length': '5' });
  await assert.rejects(readBody(declaredLarge, 4), { status: 413 });

  await assert.rejects(
    readBody(requestFrom([Buffer.from('123'), Buffer.from('45')]), 4),
    { status: 413 },
  );
  const interrupted = new Readable({ read() {} });
  interrupted.headers = {};
  interrupted.complete = false;
  const interruptedBody = readBody(interrupted, 32);
  interrupted.emit('close');
  await assert.rejects(interruptedBody, { status: 400 });
  const failedRead = new Readable({ read() {} });
  failedRead.headers = {};
  failedRead.complete = true;
  const failedBody = readBody(failedRead, 32);
  const readError = new Error('socket failed');
  failedRead.destroy(readError);
  await assert.rejects(failedBody, (error) => error === readError);

  const json = requestFrom([], { 'content-type': 'application/json' });
  cacheRequestBody(json, Buffer.from('{"count":2}'));
  assert.deepEqual(await readJson(json, 32), { count: 2 });
  const emptyJson = requestFrom([], {
    'content-type': 'application/problem+json',
  });
  cacheRequestBody(emptyJson, Buffer.alloc(0));
  assert.deepEqual(await readJson(emptyJson, 32), {});
  const icebergJson = requestFrom([], {
    'content-type': 'application/json; charset=utf-8',
  });
  cacheRequestBody(icebergJson, Buffer.from('{"count":2}'));
  assert.deepEqual(await readJson(icebergJson, 32, true), { count: 2 });
  await assert.rejects(readJson(requestFrom([], {}), 32), { status: 415 });
  const tooLargeJson = requestFrom([], {
    'content-type': 'application/json',
    'content-length': '10',
  });
  await assert.rejects(readJson(tooLargeJson, 4), { status: 413 });
  const malformedJson = requestFrom([], { 'content-type': 'application/json' });
  cacheRequestBody(malformedJson, Buffer.from('{bad json'));
  await assert.rejects(readJson(malformedJson, 32), { status: 400 });

  assert.equal(requiredString(' value ', 'name'), ' value ');
  assert.throws(() => requiredString('  ', 'name'), { status: 400 });
  assert.deepEqual(stringMap(undefined), {});
  assert.deepEqual(stringMap({ owner: 'team' }), { owner: 'team' });
  assert.throws(() => stringMap(null), { status: 400 });
  assert.throws(() => stringMap({ owner: 1 }), { status: 400 });
  assert.equal(getIcebergErrorCode(new IcebergError('COMMIT_CONFLICT')),
    'COMMIT_CONFLICT');
  assert.equal(getIcebergErrorCode(null), undefined);
  assert.equal(assertLiveResponse instanceof Function, true);
  assert.throws(() => assertLiveResponse(responseCapture()), { status: 500 });

  const statusCases = [
    ['INVALID_ARGUMENT', 400],
    ['AUTHENTICATION_FAILED', 401],
    ['ACCESS_DENIED', 403],
    ['CATALOG_NOT_FOUND', 404],
    ['COMMIT_CONFLICT', 409],
    ['UNSUPPORTED_FEATURE', 406],
    ['THROTTLED', 503],
    ['INTERNAL_ERROR', 500],
  ];
  for (const [code, status] of statusCases) {
    assert.equal(icebergStatus(new IcebergError(code)), status);
  }
  assert.equal(icebergStatus(new HttpError(418, 'teapot')), 418);
  assert.equal(icebergStatus(new Error('unexpected')), 500);

  const response = responseCapture();
  sendJson(response, 201, { created: true });
  assert.equal(response.statusCode, 201);
  assert.deepEqual(JSON.parse(response.body), { created: true });
  const unauthorized = responseCapture();
  sendIcebergError(unauthorized, new IcebergError('AUTHENTICATION_FAILED'));
  assert.equal(unauthorized.statusCode, 401);
  assert.equal(unauthorized.headers['www-authenticate'],
    'Bearer realm="iceberg-catalog"');
  assert.equal(
    JSON.parse(unauthorized.body).error.type,
    'NotAuthorizedException',
  );
  const tooLarge = responseCapture();
  sendIcebergError(
    tooLarge,
    new HttpError(413, 'body limit', undefined, undefined, true),
  );
  assert.equal(tooLarge.headers.connection, 'close');
  assert.equal(tooLarge.shouldKeepAlive, false);
  assert.equal(JSON.parse(tooLarge.body).error.message, 'body limit');
});

test('covers REST path, identifier, and entity-tag helpers', () => {
  assert.equal(decodeSegment('daily%20view'), 'daily view');
  assert.throws(() => decodeSegment('%xy'), { status: 400 });
  assert.deepEqual(namespaceSegment('a%1Fb%1Fc'), ['a', 'b', 'c']);
  assert.deepEqual(namespaceQuery(null), []);
  assert.deepEqual(namespaceQuery(''), []);
  assert.deepEqual(namespaceQuery('a\u001fb'), ['a', 'b']);
  assert.deepEqual(namespaceBody(['a', 'b']), ['a', 'b']);
  assert.throws(() => namespaceBody([]), { status: 400 });
  assert.throws(() => namespaceBody('analytics'), { status: 400 });
  assert.throws(() => namespaceBody(['analytics', '']), { status: 400 });
  assert.deepEqual(identifier(['analytics'], 'daily'), {
    namespace: ['analytics'],
    name: 'daily',
  });
  assert.throws(() => identifier(['analytics'], ''), { status: 400 });
  assert.deepEqual(
    bodyIdentifier({ namespace: ['analytics'], name: 'daily' }, 'source'),
    { namespace: ['analytics'], name: 'daily' },
  );
  assert.throws(
    () => bodyIdentifier(null, 'source'),
    { status: 400 },
  );
  assert.throws(
    () => bodyIdentifier({ namespace: [], name: 'daily' }, 'source'),
    { status: 400 },
  );

  const request = requestFrom([]);
  request.url = '/v1/namespaces/analytics/tables';
  assert.deepEqual(pathSegments(request).path, [
    'namespaces', 'analytics', 'tables',
  ]);
  assert.throws(
    () => pathSegments({ ...request, url: '/other/namespaces' }),
    { status: 404 },
  );
  assert.deepEqual(
    pathSegments(request, new URL('http://catalog/v1/namespaces')),
    { url: new URL('http://catalog/v1/namespaces'), path: ['namespaces'] },
  );
  assert.throws(() => pathSegments({
    ...request,
    url: '/v1//namespaces',
  }), { status: 400 });
  assert.deepEqual(
    withPrefix(['catalog', 'namespaces'], 'catalog'),
    ['namespaces'],
  );
  assert.deepEqual(withPrefix(['namespaces'], undefined), ['namespaces']);
  assert.deepEqual(withPrefix(['namespaces'], ''), ['namespaces']);
  assert.throws(() => withPrefix(['other'], 'catalog'), { status: 404 });

  const featureCatalog = {
    name: 'feature-catalog',
    warehouse: '/warehouse',
    unregisterTable() {},
    commitTableMetadataTransaction() {},
    listFunctions() {},
    loadFunction() {},
    listViews() {},
    listTableLocations() {},
    loadView() {},
    createView() {},
    registerView() {},
    commitViewMetadata() {},
    renameView() {},
    dropView() {},
  };
  const fullConfig = responseCapture();
  sendConfig(fullConfig, {
    prefix: 'tenant',
    idempotency: { keyLifetime: 'PT1M' },
    limits: { rest: { defaultPageSize: 20, maxPageSize: 50 } },
    reportMetrics: true,
    loadStorageCredentials: async () => [],
    signStorageRequest: async () => {},
    scanPlanning: { startSnapshotInclusive: false, store: {} },
    catalog: featureCatalog,
  });
  const fullConfigBody = JSON.parse(fullConfig.body);
  assert.equal(fullConfigBody.overrides.prefix, 'tenant');
  assert.equal(fullConfigBody['idempotency-key-lifetime'], 'PT1M');
  assert.equal(fullConfigBody.defaults['rest-page-size'], '20');
  assert.equal(
    fullConfigBody.defaults['rest-scan-planning.start-snapshot-inclusive'],
    'false',
  );
  assert.ok(fullConfigBody.endpoints.includes(
    'POST /v1/{prefix}/transactions/commit',
  ));
  assert.ok(fullConfigBody.endpoints.includes(
    'GET /v1/{prefix}/namespaces/{namespace}/functions',
  ));
  assert.ok(fullConfigBody.endpoints.includes(
    'POST /v1/{prefix}/views/rename',
  ));

  const basicConfig = responseCapture();
  sendConfig(basicConfig, {
    catalog: { name: 'basic-catalog', warehouse: '/warehouse' },
    idempotency: {},
    scanPlanning: {},
    limits: { rest: {} },
  });
  const basicConfigBody = JSON.parse(basicConfig.body);
  assert.deepEqual(basicConfigBody.overrides, {});
  assert.equal(basicConfigBody['idempotency-key-lifetime'], 'PT30M');
  assert.equal(basicConfigBody.defaults['rest-page-size'], '100');
  assert.equal(
    basicConfigBody.defaults['rest-scan-planning.start-snapshot-inclusive'],
    'true',
  );
  assert.equal(basicConfigBody.endpoints.some((endpoint) =>
    endpoint.includes('/views/')), false);

  const selectiveConfig = responseCapture();
  sendConfig(selectiveConfig, {
    prefix: '',
    limits: { rest: { defaultPageSize: 20, maxPageSize: 10 } },
    scanPlanning: false,
    signStorageRequest: false,
    catalog: { name: 'selective-catalog', warehouse: '/warehouse' },
  });
  const selectiveConfigBody = JSON.parse(selectiveConfig.body);
  assert.deepEqual(selectiveConfigBody.overrides, {});
  assert.equal(selectiveConfigBody.defaults['rest-page-size'], '10');
  assert.equal(
    Object.hasOwn(selectiveConfigBody.defaults,
      'rest-scan-planning.start-snapshot-inclusive'),
    false,
  );
  assert.equal(selectiveConfigBody.endpoints.some((endpoint) =>
    endpoint.includes('/sign')), false);

  const table = tableResponse({
    'format-version': 2,
    location: 'file:///warehouse/table',
  });
  assert.equal(table.metadata.location, 'file:///warehouse/table');
  assert.equal(table['metadata-location'], undefined);
  const enriched = tableResponse(
    { 'format-version': 2, location: 's3://bucket/table' },
    's3://bucket/table/metadata/v1.json',
    [],
    { readRestrictions: { data: true }, labels: { owner: 'team' } },
  );
  assert.equal(
    enriched['metadata-location'],
    's3://bucket/table/metadata/v1.json',
  );
  assert.deepEqual(enriched['read-restrictions'], { data: true });
  assert.deepEqual(enriched.labels, { owner: 'team' });

  const firstUrl = new URL('http://catalog/table?b=2&a=1');
  const secondUrl = new URL('http://catalog/table?a=1&b=2');
  const etag = tableEtag('metadata.json', firstUrl, {
    labels: { owner: 'team' },
  });
  assert.equal(
    tableEtag('metadata.json', secondUrl, { labels: { owner: 'team' } }),
    etag,
  );
  assert.equal(matchesIfNoneMatch(undefined, etag), false);
  assert.equal(matchesIfNoneMatch('*', etag), true);
  assert.equal(matchesIfNoneMatch(['"other"', etag], etag), true);
  assert.equal(matchesIfNoneMatch('"other,inside"', etag), false);
  assert.equal(matchesIfNoneMatch(`W/${etag}`, etag), true);
  assert.equal(matchesIfNoneMatch(`"other", ${etag}`, etag), true);
  assert.equal(matchesIfNoneMatch('"other"', etag), false);

  const emptyResponse = responseCapture();
  empty(emptyResponse);
  assert.equal(emptyResponse.statusCode, 204);
  assert.throws(() => noSuchResource(new IcebergError('FILE_NOT_FOUND'),
    'NoSuchTableException', 'Table'), { status: 404 });
  assert.throws(() => noSuchResource(new IcebergError('CATALOG_NOT_FOUND'),
    'NoSuchCatalogException', 'Catalog'), { status: 404 });
  assert.throws(() => noSuchResource(Object.assign(new Error('missing'), {
    code: 'ENOENT',
  }), 'NoSuchTableException', 'Table'), { status: 404 });
  const otherError = new Error('unavailable');
  assert.throws(
    () => noSuchResource(otherError, 'NoSuchTableException', 'Table'),
    (error) => error === otherError);
  for (const error of [null, 'missing', { code: 'EACCES' }]) {
    assert.throws(
      () => noSuchResource(error, 'NoSuchTableException', 'Table'),
      (caught) => caught === error,
    );
  }
});

test('validates view definitions, requirements, and update shapes', () => {
  assert.deepEqual(viewRecord({ value: 1 }, 'value'), { value: 1 });
  assert.throws(() => viewRecord(null, 'value'), /must be an object/u);
  assert.equal(viewText('value', 'value'), 'value');
  assert.throws(() => viewText('  ', 'value'), /non-empty string/u);
  assert.equal(viewInteger(2, 'view ID'), 2);
  assert.equal(viewInteger(-1, 'last added ID', true), -1);
  for (const value of [
    -1,
    -2,
    2.5,
    Number.MAX_SAFE_INTEGER + 1,
    2_147_483_648,
  ]) {
    assert.throws(() => viewInteger(value, 'view ID'), /integer|range/u);
  }
  assert.equal(viewLongValue(10n, 'timestamp'), 10n);
  assert.equal(viewLongValue(11, 'timestamp'), 11n);
  assert.equal(viewLongValue('12', 'timestamp'), 12n);
  assert.throws(() => viewLongValue('1.2', 'timestamp'), /integer/u);
  assert.deepEqual(viewStringArray(['analytics', 'daily'], 'namespace'), [
    'analytics', 'daily',
  ]);
  assert.throws(() => viewStringArray([' '], 'namespace'), /array/u);

  const definition = viewDefinition({
    schema: { type: 'struct', fields: [] },
    location: 'file:///warehouse/views/new',
    properties: { owner: 'team' },
    'view-version': {
      'default-catalog': 'warehouse',
      'default-namespace': ['analytics'],
      representations: [{ type: 'sql', dialect: 'ansi', sql: 'SELECT 1' }],
      summary: { purpose: 'daily totals' },
    },
  });
  assert.equal(definition.schema['schema-id'], 0);
  assert.equal(definition.defaultCatalog, 'warehouse');
  assert.equal(definition.location, 'file:///warehouse/views/new');
  assert.deepEqual(viewRequirements([{
    type: 'assert-view-uuid',
    uuid: viewUuid,
  }]), [{ type: 'assert-view-uuid', uuid: viewUuid }]);
  assert.deepEqual(
    viewUpdates([
      { action: 'assign-uuid', uuid: viewUuid },
      { action: 'upgrade-format-version', 'format-version': 1 },
      { action: 'add-schema', schema: viewSchema },
      { action: 'set-location', location: 'file:///warehouse/views/next' },
      { action: 'set-properties', updates: { owner: 'catalog' } },
      { action: 'remove-properties', removals: ['owner'] },
      {
        action: 'add-view-version',
        'view-version': {
          ...initialViewVersion,
          'version-id': 2,
          'schema-id': -1,
          'timestamp-ms': '11',
        },
      },
      { action: 'set-current-view-version', 'view-version-id': -1 },
    ]).map(({ action }) => action),
    [
      'assign-uuid',
      'upgrade-format-version',
      'add-schema',
      'set-location',
      'set-properties',
      'remove-properties',
      'add-view-version',
      'set-current-view-version',
    ],
  );
  assert.deepEqual(
    viewUpdates([{
      action: 'add-view-version',
      'view-version': {
        ...initialViewVersion,
        representations: [{ type: 'future', value: 1 }],
      },
    }])[0]['view-version'].representations,
    [{ type: 'future', value: 1 }],
  );
  const catalogVersion = viewUpdates([{
    action: 'add-view-version',
    'view-version': {
      ...initialViewVersion,
      'version-id': 2,
      'default-catalog': 'warehouse',
    },
  }])[0]['view-version'];
  assert.equal(catalogVersion['default-catalog'], 'warehouse');
  assert.throws(() => viewUpdates([{
    action: 'add-view-version',
    'view-version': {
      ...initialViewVersion,
      'default-catalog': 1,
    },
  }]), /default-catalog must be a string/u);
  assert.throws(() => viewDefinition({}), /view version must be an object/u);
  assert.throws(() => viewDefinition({
    schema: { type: 'list' },
    'view-version': {},
  }), /View schema must be a struct/u);
  assert.throws(() => viewDefinition({
    schema: { type: 'struct', 'schema-id': -1, fields: [] },
    'view-version': {},
  }), /view schema ID is out of range/u);
  assert.throws(() => viewDefinition({
    schema: viewSchema,
    'view-version': { representations: [] },
  }), /at least one representation/u);
  assert.throws(() => viewDefinition({
    schema: viewSchema,
    location: 1,
    'view-version': {},
  }), /view location must be a string/u);
  assert.throws(() => viewDefinition({
    schema: viewSchema,
    'view-version': { 'default-catalog': 1 },
  }), /default-catalog must be a string/u);
  assert.throws(() => viewDefinition({
    schema: viewSchema,
    'view-version': {
      representations: [{ type: 'json', value: '{}' }],
    },
  }), /Unsupported view representation json/u);
  assert.throws(() => viewDefinition({
    schema: viewSchema,
    'view-version': {
      representations: [
        { type: 'sql', dialect: 'ansi', sql: 'SELECT 1' },
        { type: 'sql', dialect: 'ANSI', sql: 'SELECT 2' },
      ],
    },
  }), /Duplicate view SQL dialect ANSI/u);
  assert.throws(() => viewRequirements(null), /Expected view requirements/u);
  assert.throws(() => viewRequirements([{}]), /Unsupported view requirement/u);
  assert.throws(() => viewRequirements([{
    type: 'assert-view-uuid', uuid: ' ',
  }]), /view UUID must be a non-empty string/u);
  assert.throws(() => viewUpdates(null), /Expected view updates/u);
  assert.throws(
    () => viewUpdates([{ action: 'unknown' }]),
    /Unsupported view update unknown/u,
  );
  assert.throws(() => viewUpdates([{
    action: 'upgrade-format-version', 'format-version': 2,
  }]), /Expected view format version 1/u);
});

test('applies view schema, version, location, and property updates', () => {
  const base = viewCommitMetadata();
  const changed = applyViewCommit(
    base,
    viewRequirements([{ type: 'assert-view-uuid', uuid: viewUuid }]),
    viewUpdates([
      {
        action: 'add-schema',
        schema: {
          ...viewSchema,
          fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
        },
      },
      { action: 'set-location', location: 'file:///warehouse/views/next' },
      {
        action: 'set-properties',
        updates: { owner: 'catalog', source: 'sql' },
      },
      { action: 'remove-properties', removals: ['owner', 'missing'] },
      {
        action: 'add-view-version',
        'view-version': {
          ...initialViewVersion,
          'version-id': 2,
          'schema-id': -1,
          'timestamp-ms': '11',
          representations: [
            { type: 'sql', dialect: 'ansi', sql: 'SELECT 2' },
            { type: 'sql', dialect: 'spark', sql: 'SELECT 2' },
          ],
        },
      },
      { action: 'set-current-view-version', 'view-version-id': -1 },
    ]),
  );
  assert.notEqual(changed, base);
  assert.equal(changed.location, 'file:///warehouse/views/next');
  assert.equal(changed.schemas.length, 2);
  assert.equal(changed.schemas[1]['schema-id'], 1);
  assert.equal(changed['current-version-id'], 2);
  assert.equal(changed.versions[1]['schema-id'], 1);
  assert.equal(changed.properties?.owner, undefined);
  assert.equal(changed.properties?.source, 'sql');
  assert.equal(changed['version-log'].at(-1)?.['version-id'], 2);

  const unchanged = applyViewCommit(
    base,
    viewRequirements([{ type: 'assert-view-uuid', uuid: viewUuid }]),
    viewUpdates([
      { action: 'assign-uuid', uuid: viewUuid },
      { action: 'upgrade-format-version', 'format-version': 1 },
      { action: 'set-location', location: base.location },
      { action: 'set-properties', updates: { owner: 'team' } },
      { action: 'remove-properties', removals: ['missing'] },
      { action: 'add-view-version', 'view-version': initialViewVersion },
      { action: 'set-current-view-version', 'view-version-id': 1 },
    ]),
  );
  assert.equal(unchanged, base);
});

test('rejects view commit conflicts and protects SQL dialects', () => {
  const base = viewCommitMetadata();
  assert.throws(() => applyViewCommit(base, [{ type: 'unknown' }], []),
    /Unsupported view requirement unknown/u);
  assert.throws(() => applyViewCommit(base, [], [{
    action: 'upgrade-format-version',
    'format-version': 2,
  }]), /Unsupported view format version 2/u);
  assert.throws(() => applyViewCommit(base, [], viewUpdates([
    { action: 'set-current-view-version', 'view-version-id': -1 },
  ])), /Cannot select the last added view version/u);
  assert.strictEqual(applyViewCommit(base, [], viewUpdates([{
    action: 'add-schema',
    schema: base.schemas[0],
  }])), base);

  assert.throws(() => applyViewCommit(
    base,
    viewRequirements([{
      type: 'assert-view-uuid',
      uuid: 'a0000000-0000-4000-8000-000000000002',
    }]),
    [],
  ), /View UUID changed during the commit/u);
  assert.throws(() => applyViewCommit(base, [], viewUpdates([
    { action: 'assign-uuid', uuid: 'a0000000-0000-4000-8000-000000000002' },
  ])), /View UUID cannot be reassigned/u);
  assert.throws(() => applyViewCommit(base, [], viewUpdates([
    { action: 'set-current-view-version', 'view-version-id': 2 },
  ])), /View version does not exist: 2/u);
  assert.throws(() => applyViewCommit(base, [], viewUpdates([
    {
      action: 'add-view-version',
      'view-version': {
        ...initialViewVersion,
        'version-id': 2,
        'schema-id': -1,
      },
    },
  ])), /no schema was added/u);
  assert.throws(() => applyViewCommit(base, [], viewUpdates([
    {
      action: 'add-view-version',
      'view-version': {
        ...initialViewVersion,
        'version-id': 2,
        'schema-id': 9,
      },
    },
  ])), /View schema ID does not exist: 9/u);
  assert.throws(() => applyViewCommit(base, [], viewUpdates([
    {
      action: 'add-view-version',
      'view-version': {
        ...initialViewVersion,
        representations: [
          { type: 'sql', dialect: 'ansi', sql: 'SELECT changed' },
          { type: 'sql', dialect: 'spark', sql: 'SELECT changed' },
        ],
      },
    },
  ])), /View version ID already exists: 1/u);

  const narrowerVersion = {
    ...initialViewVersion,
    'version-id': 2,
    'timestamp-ms': '11',
    representations: [{ type: 'sql', dialect: 'ansi', sql: 'SELECT 2' }],
  };
  assert.throws(() => applyViewCommit(base, [], viewUpdates([
    { action: 'add-view-version', 'view-version': narrowerVersion },
    { action: 'set-current-view-version', 'view-version-id': -1 },
  ])), /Cannot replace view due to loss of SQL dialects: spark/u);

  const allowed = applyViewCommit(base, [], viewUpdates([
    {
      action: 'set-properties',
      updates: { 'replace.drop-dialect.allowed': 'true' },
    },
    { action: 'add-view-version', 'view-version': narrowerVersion },
    { action: 'set-current-view-version', 'view-version-id': -1 },
  ]));
  assert.equal(allowed['current-version-id'], 2);

  const futureVersion = {
    ...initialViewVersion,
    'version-id': 2,
    'timestamp-ms': 9_000_000_000_000n,
  };
  const activatedFutureVersion = applyViewCommit(base, [], viewUpdates([
    { action: 'add-view-version', 'view-version': futureVersion },
    { action: 'set-current-view-version', 'view-version-id': -1 },
  ]));
  const restoredVersion = applyViewCommit(
    activatedFutureVersion,
    [],
    viewUpdates([{ action: 'set-current-view-version', 'view-version-id': 1 }]),
  );
  assert.equal(restoredVersion['current-version-id'], 1);
});

test('reads and sends view metadata with bounded file access', async () => {
  const metadata = viewCommitMetadata();
  const bytes = Buffer.from(stringifyIcebergJson(metadata));
  const route = functionRouteContext({}, [], {});
  route.context.options.fileIO = {
    async size() {
      return BigInt(bytes.byteLength);
    },
    async read() {
      return bytes;
    },
  };
  const loaded = await readViewMetadata(route.context, 'file:///view.json');
  assert.equal(loaded['view-uuid'], viewUuid);

  sendView(route.context, 200, {
    metadata: loaded,
    metadataLocation: 'file:///view.json',
  });
  assert.equal(route.response.status, 200);
  assert.deepEqual(JSON.parse(route.response.body), {
    metadata: JSON.parse(stringifyIcebergJson(metadata)),
    'metadata-location': 'file:///view.json',
    config: {},
  });

  route.context.options.fileIO = {
    async size() {
      return 64n * 1024n * 1024n + 1n;
    },
    async read() {
      assert.fail('oversized view metadata must not be read');
    },
  };
  await assert.rejects(
    readViewMetadata(route.context, 'file:///large-view.json'),
    (error) => error.status === 413,
  );

  route.context.options.fileIO = {
    async read() {
      const error = new Error('missing view metadata');
      error.code = 'ENOENT';
      throw error;
    },
  };
  await assert.rejects(
    readViewMetadata(route.context, 'file:///missing-view.json'),
    (error) =>
      error.status === 404 && error.errorType === 'NoSuchViewException',
  );
});

test('validates view locations, catalog handles, and identifier collisions', async () => {
  const warehouse = join(tmpdir(), 'iceberg-view-security');
  const namespace = ['analytics'];
  const namespaceRoot = pathToFileURL(join(warehouse, 'analytics')).href;
  const identifier = { namespace, name: 'daily' };
  const view = {
    metadata: {
      location: pathToFileURL(
        join(warehouse, 'analytics', 'views', 'daily'),
      ).href,
    },
    metadataLocation: pathToFileURL(
      join(warehouse, 'analytics', 'metadata', '00001.view.json'),
    ).href,
  };
  const signal = new AbortController().signal;
  const missing = new IcebergError('CATALOG_NOT_FOUND', 'missing');
  const catalog = {
    warehouse,
    async loadNamespace() {
      return {};
    },
    async loadTable() {
      throw missing;
    },
    async loadView() {
      return view;
    },
    async listTableLocations() {
      return [];
    },
    async dropView() {},
  };
  const context = { options: { catalog }, signal };

  assert.equal(await viewNamespaceLocation(context, namespace), namespaceRoot);
  assert.equal(await loadViewHandle(catalog, identifier, signal), view);
  await assertViewLocation(context, namespaceRoot, view.metadata.location);
  await assertViewLocations(context, namespaceRoot, view);
  await assertViewStorageLocations(context, view);
  await validatePublishedView(
    context,
    catalog,
    identifier,
    view,
    namespaceRoot,
  );
  assert.equal(sameNamespace(namespace, ['analytics']), true);
  assert.equal(sameNamespace(namespace, ['finance']), false);
  assert.equal(
    sameIdentifier(identifier, { namespace: ['analytics'], name: 'daily' }),
    true,
  );
  assert.equal(
    sameIdentifier(identifier, { namespace: ['analytics'], name: 'weekly' }),
    false,
  );
  await assertIdentifierVacant(context, {
    ...catalog,
    async loadView() {
      throw missing;
    },
  }, identifier);

  await assert.rejects(
    assertViewLocation(
      context,
      namespaceRoot,
      pathToFileURL(join(tmpdir(), 'outside-view')).href,
    ),
    (error) => getIcebergErrorCode(error) === 'ACCESS_DENIED',
  );
  await assert.rejects(
    assertViewLocations(context, namespaceRoot, {
      ...view,
      metadataLocation: pathToFileURL(join(tmpdir(), 'outside-view.json')).href,
    }),
    (error) => getIcebergErrorCode(error) === 'ACCESS_DENIED',
  );
  await assert.rejects(
    assertIdentifierVacant(context, {
      ...catalog,
      async loadTable() {
        return view;
      },
    }, identifier),
    { status: 409 },
  );
  await assert.rejects(
    assertIdentifierVacant(context, catalog, identifier),
    { status: 409 },
  );

  const invalidView = {
    ...view,
    metadata: {
      location: pathToFileURL(join(tmpdir(), 'outside-view')).href,
    },
  };
  let removals = 0;
  await assert.rejects(
    validatePublishedView(context, {
      ...catalog,
      async dropView() {
        removals += 1;
      },
    }, identifier, invalidView, namespaceRoot),
    (error) => getIcebergErrorCode(error) === 'ACCESS_DENIED',
  );
  assert.equal(removals, 1);

  const cleanupFailure = new Error('view cleanup failed');
  await assert.rejects(
    validatePublishedView(context, {
      ...catalog,
      async dropView() {
        throw cleanupFailure;
      },
    }, identifier, invalidView, namespaceRoot),
    (error) => error instanceof AggregateError &&
      error.errors[1] === cleanupFailure,
  );
  await assert.rejects(
    viewNamespaceLocation({
      options: {
        catalog: {
          warehouse,
          async loadNamespace() {
            throw missing;
          },
        },
      },
      signal,
    }, namespace),
    { status: 404 },
  );
  await assert.rejects(
    loadViewHandle({
      async loadView() {
        throw missing;
      },
    }, identifier, signal),
    { status: 404 },
  );
});

test('lists, registers, checks, and drops views through REST', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const createView = async (name) => await fetch(
    `${app.base}/v1/namespaces/analytics/views`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name,
        schema: { type: 'struct', fields: [] },
        'view-version': {
          representations: [{ type: 'sql', dialect: 'ansi', sql: 'SELECT 1' }],
          'default-namespace': ['analytics'],
          summary: {},
        },
      }),
    },
  );
  assert.equal((await createView('daily')).status, 200);
  assert.equal((await createView('weekly')).status, 200);

  const firstPageResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/views?pageToken=&pageSize=1`,
    { headers: app.headers },
  );
  assert.equal(firstPageResponse.status, 200);
  const firstPage = await firstPageResponse.json();
  assert.equal(firstPage.identifiers.length, 1);
  assert.ok(firstPage['next-page-token']);
  const secondPageResponse = await fetch(
    `${app.base}/v1/namespaces/analytics/views?pageSize=1&pageToken=${
      encodeURIComponent(firstPage['next-page-token'])
    }`,
    { headers: app.headers },
  );
  assert.equal(secondPageResponse.status, 200);
  assert.equal((await secondPageResponse.json()).identifiers.length, 1);

  const head = await fetch(
    `${app.base}/v1/namespaces/analytics/views/daily`,
    { method: 'HEAD', headers: app.headers },
  );
  assert.equal(head.status, 204);
  assert.equal(await head.text(), '');
  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/views/daily`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
  const loadedView = (await loaded.json()).metadata;
  assert.equal(loadedView.location,
    pathToFileURL(join(app.warehouse, 'analytics', 'view-daily')).href);

  const commitView = (updates) => fetch(
    `${app.base}/v1/namespaces/analytics/views/daily`,
    {
      method: 'POST',
      headers: app.headers,
      body: stringifyIcebergJson({
        requirements: [{
          type: 'assert-view-uuid',
          uuid: loadedView['view-uuid'],
        }],
        updates,
      }),
    },
  );
  const unchangedView = await commitView([]);
  assert.equal(unchangedView.status, 200);
  const updatedView = await commitView([
    {
      action: 'set-location',
      location: pathToFileURL(
        join(app.warehouse, 'analytics', 'view-daily-v2'),
      ).href,
    },
    { action: 'set-properties', updates: { owner: 'catalog' } },
  ]);
  assert.equal(updatedView.status, 200, await updatedView.clone().text());
  const updatedMetadata = (await updatedView.json()).metadata;
  assert.equal(updatedMetadata.properties.owner, 'catalog');

  const renamed = await fetch(`${app.base}/v1/views/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'weekly' },
      destination: { namespace: ['analytics'], name: 'weekly-archived' },
    }),
  });
  assert.equal(renamed.status, 204);
  const sameView = await fetch(`${app.base}/v1/views/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'weekly-archived' },
      destination: { namespace: ['analytics'], name: 'weekly-archived' },
    }),
  });
  assert.equal(sameView.status, 204);

  for (const body of [
    null,
    { name: 'missing-metadata' },
    { name: '../unsafe', 'metadata-location': 'file:///warehouse/unsafe' },
  ]) {
    const invalidRegistration = await fetch(
      `${app.base}/v1/namespaces/analytics/register-view`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify(body),
      },
    );
    assert.equal(invalidRegistration.status, 400);
  }

  const viewRoot = join(app.warehouse, 'analytics', 'imported');
  const metadataLocation = join(viewRoot, 'metadata', '00000.metadata.json');
  await mkdir(join(viewRoot, 'metadata'), { recursive: true });
  const metadata = viewCommitMetadata({
    location: pathToFileURL(viewRoot).href,
    'view-uuid': 'a0000000-0000-4000-8000-000000000003',
  });
  await writeFile(metadataLocation, stringifyIcebergJson(metadata));
  const registered = await fetch(
    `${app.base}/v1/namespaces/analytics/register-view`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'imported',
        'metadata-location': pathToFileURL(metadataLocation).href,
      }),
    },
  );
  assert.equal(registered.status, 200, await registered.clone().text());
  assert.equal(
    (await registered.json()).metadata['view-uuid'],
    metadata['view-uuid'],
  );

  const unsupportedOverwrite = await fetch(
    `${app.base}/v1/namespaces/analytics/register-view`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ name: 'imported', overwrite: true }),
    },
  );
  assert.equal(unsupportedOverwrite.status, 406);

  const dropped = await fetch(
    `${app.base}/v1/namespaces/analytics/views/weekly-archived`,
    { method: 'DELETE', headers: app.headers },
  );
  assert.equal(dropped.status, 204);
  const missing = await fetch(
    `${app.base}/v1/namespaces/analytics/views/weekly-archived`,
    { method: 'DELETE', headers: app.headers },
  );
  assert.equal(missing.status, 404);
});

test('covers REST view and table route fallbacks', async () => {
  const namespace = ['analytics'];
  const viewId = { namespace, name: 'daily' };
  const supportedCatalog = {
    async listViews() {
      return [viewId];
    },
    async listTableLocations() {
      return [];
    },
    async loadView() {},
    async createView() {},
    async registerView() {},
    async commitViewMetadata() {},
    async renameView() {},
    async dropView() {},
  };
  const viewsPath = ['namespaces', 'analytics', 'views'];

  const unsupported = functionRouteContext({}, viewsPath, {
    url: 'http://catalog/v1/namespaces/analytics/views',
  });
  assert.equal(
    await namespaceViewsRoute(unsupported.context, namespace),
    false,
  );

  const unsupportedMethod = functionRouteContext(supportedCatalog, viewsPath, {
    method: 'DELETE',
    url: 'http://catalog/v1/namespaces/analytics/views',
  });
  assert.equal(
    await namespaceViewsRoute(unsupportedMethod.context, namespace),
    false,
  );
  const unsupportedViewMethod = functionRouteContext(
    supportedCatalog,
    [...viewsPath, 'daily'],
    {
      method: 'PUT',
      url: 'http://catalog/v1/namespaces/analytics/views/daily',
    },
  );
  assert.equal(
    await namespaceViewsRoute(unsupportedViewMethod.context, namespace),
    false,
  );

  const listing = functionRouteContext(supportedCatalog, viewsPath, {
    url: 'http://catalog/v1/namespaces/analytics/views',
  });
  assert.equal(
    await namespaceViewsRoute(listing.context, namespace),
    true,
  );
  assert.deepEqual(JSON.parse(listing.response.body).identifiers, [viewId]);

  const undefinedViewName = functionRouteContext(
    supportedCatalog,
    [...viewsPath, undefined],
  );
  await assert.rejects(
    namespaceViewsRoute(undefinedViewName.context, namespace),
    { status: 404 },
  );

  assert.equal(await renameViewRoute(functionRouteContext(
    {}, ['views', 'rename'], { method: 'POST' },
  ).context), false);
  assert.equal(await renameViewRoute(functionRouteContext(
    supportedCatalog, ['views', 'rename'], { method: 'GET' },
  ).context), false);

  const pagedViews = functionRouteContext({
    ...supportedCatalog,
    async listViewsPage(_namespace, request) {
      assert.equal(request.pageSize, 1);
      return { values: [viewId], nextPageToken: null };
    },
  }, viewsPath, {
    url: 'http://catalog/v1/namespaces/analytics/views?pageToken=&pageSize=1',
  });
  assert.equal(await namespaceViewsRoute(pagedViews.context, namespace), true);
  assert.deepEqual(JSON.parse(pagedViews.response.body).identifiers, [viewId]);

  const missing = new Error('namespace is missing');
  missing.code = 'ENOENT';
  const missingListing = functionRouteContext({
    ...supportedCatalog,
    async listViews() {
      throw missing;
    },
  }, viewsPath, {
    url: 'http://catalog/v1/namespaces/analytics/views',
  });
  await assert.rejects(
    namespaceViewsRoute(missingListing.context, namespace),
    { status: 404 },
  );
  const missingPagedListing = functionRouteContext({
    ...supportedCatalog,
    async listViewsPage() {
      throw missing;
    },
  }, viewsPath, {
    url: 'http://catalog/v1/namespaces/analytics/views?pageToken=&pageSize=1',
  });
  await assert.rejects(
    namespaceViewsRoute(missingPagedListing.context, namespace),
    { status: 404 },
  );

  const tablePath = ['namespaces', 'analytics', 'tables', 'events'];
  const unsupportedTableMethod = functionRouteContext({}, tablePath, {
    method: 'PUT',
  });
  assert.equal(
    await namespaceTableRoute(unsupportedTableMethod.context, namespace),
    undefined,
  );

  const unsupportedUnregister = functionRouteContext({}, [
    ...tablePath,
    'unregister',
  ], { method: 'POST' });
  await assert.rejects(
    namespaceTableRoute(unsupportedUnregister.context, namespace),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  const unsupportedPurge = functionRouteContext({}, tablePath, {
    method: 'DELETE',
    url:
      'http://catalog/v1/namespaces/analytics/tables/events?' +
        'purgeRequested=true',
  });
  await assert.rejects(
    namespaceTableRoute(unsupportedPurge.context, namespace),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  const missingTable = functionRouteContext({
    async dropTable() {
      return false;
    },
  }, tablePath, { method: 'DELETE' });
  await assert.rejects(
    namespaceTableRoute(missingTable.context, namespace),
    { status: 404, errorType: 'NoSuchTableException' },
  );

  const invalidPurge = functionRouteContext({
    async dropTable() {
      return true;
    },
  }, tablePath, {
    method: 'DELETE',
    url:
      'http://catalog/v1/namespaces/analytics/tables/events' +
      '?purgeRequested=yes',
  });
  await assert.rejects(
    namespaceTableRoute(invalidPurge.context, namespace),
    { status: 400 },
  );

  const droppedTable = functionRouteContext({
    async dropTable() {
      return true;
    },
  }, tablePath, {
    method: 'DELETE',
    serverOptions: { softDelete: false },
  });
  await namespaceTableRoute(droppedTable.context, namespace);
  assert.equal(droppedTable.response.status, 204);

  const softDeleted = [];
  const softDeleteTable = functionRouteContext({
    async softDeleteTabular(...args) {
      softDeleted.push(args);
      return true;
    },
  }, tablePath, {
    method: 'DELETE',
    serverOptions: { softDelete: { retentionMs: 10_000 } },
  });
  await namespaceTableRoute(softDeleteTable.context, namespace);
  assert.equal(softDeleteTable.response.status, 204);
  assert.deepEqual(softDeleted[0].slice(0, 2), [
    { namespace, name: 'events' },
    'table',
  ]);
  assert.ok(softDeleted[0][2] > Date.now());

  const unsupportedSoftDelete = functionRouteContext({}, tablePath, {
    method: 'DELETE',
    serverOptions: { softDelete: { retentionMs: 1_000 } },
  });
  await assert.rejects(
    namespaceTableRoute(unsupportedSoftDelete.context, namespace),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  const unregisterTable = functionRouteContext({
    async unregisterTable() {
      return {
        metadata: { 'table-uuid': '00000000-0000-4000-8000-000000000001' },
        metadataLocation: 'file:///warehouse/analytics/events/metadata.json',
      };
    },
  }, [...tablePath, 'unregister'], { method: 'POST' });
  await namespaceTableRoute(unregisterTable.context, namespace);
  assert.equal(unregisterTable.response.status, 200);

  const missingUnregister = functionRouteContext({
    async unregisterTable() {
      throw new IcebergError('CATALOG_NOT_FOUND', 'table is missing');
    },
  }, [...tablePath, 'unregister'], { method: 'POST' });
  await assert.rejects(
    namespaceTableRoute(missingUnregister.context, namespace),
    { status: 404, errorType: 'NoSuchTableException' },
  );

  const malformedCreate = functionRouteContext(supportedCatalog, viewsPath, {
    method: 'POST',
    body: null,
  });
  await assert.rejects(
    namespaceViewsRoute(malformedCreate.context, namespace),
    { status: 400 },
  );

  const malformedCommit = functionRouteContext(supportedCatalog, [
    ...viewsPath,
    'daily',
  ], { method: 'POST', body: null });
  await assert.rejects(
    namespaceViewsRoute(malformedCommit.context, namespace),
    { status: 400 },
  );

  const missingView = functionRouteContext({
    ...supportedCatalog,
    async dropView() {
      return false;
    },
  }, [...viewsPath, 'daily'], {
    method: 'DELETE',
    serverOptions: { softDelete: false },
  });
  await assert.rejects(
    namespaceViewsRoute(missingView.context, namespace),
    { status: 404, errorType: 'NoSuchViewException' },
  );

  const renamedViews = [];
  const sharedNamespaceLocation = 'file:///warehouse/shared';
  const renameAcrossNamespaces = functionRouteContext({
    ...supportedCatalog,
    async loadNamespace() {
      return { location: sharedNamespaceLocation };
    },
    async loadView(id) {
      const location = `${sharedNamespaceLocation}/${id.name}`;
      return {
        metadata: { location },
        metadataLocation: `${location}/metadata.json`,
      };
    },
    async renameView(source, destination) {
      renamedViews.push([source, destination]);
    },
  }, ['views', 'rename'], {
    method: 'POST',
    body: {
      source: { namespace: ['analytics'], name: 'daily' },
      destination: { namespace: ['finance'], name: 'daily' },
    },
  });
  assert.equal(
    await renameViewRoute(renameAcrossNamespaces.context),
    true,
  );
  assert.equal(renameAcrossNamespaces.response.status, 204);
  assert.deepEqual(renamedViews, [[
    { namespace: ['analytics'], name: 'daily' },
    { namespace: ['finance'], name: 'daily' },
  ]]);

  const invalidRename = functionRouteContext(supportedCatalog, [
    'views', 'rename',
  ], { method: 'POST', body: null });
  await assert.rejects(
    renameViewRoute(invalidRename.context),
    { status: 400 },
  );

  const droppedView = functionRouteContext({
    ...supportedCatalog,
    async dropView() {
      return true;
    },
  }, [...viewsPath, 'daily'], {
    method: 'DELETE',
    serverOptions: { softDelete: false },
  });
  await namespaceViewsRoute(droppedView.context, namespace);
  assert.equal(droppedView.response.status, 204);

  const softDeletedViews = [];
  const softDeletedView = functionRouteContext({
    ...supportedCatalog,
    async softDeleteTabular(...args) {
      softDeletedViews.push(args);
      return true;
    },
  }, [...viewsPath, 'daily'], {
    method: 'DELETE',
    serverOptions: { softDelete: { retentionMs: 10_000 } },
  });
  await namespaceViewsRoute(softDeletedView.context, namespace);
  assert.equal(softDeletedView.response.status, 204);
  assert.deepEqual(softDeletedViews[0].slice(0, 2), [
    { namespace, name: 'daily' },
    'view',
  ]);

  const unsupportedViewSoftDelete = functionRouteContext(supportedCatalog, [
    ...viewsPath,
    'daily',
  ], {
    method: 'DELETE',
    serverOptions: { softDelete: { retentionMs: 1_000 } },
  });
  await assert.rejects(
    namespaceViewsRoute(unsupportedViewSoftDelete.context, namespace),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  const malformedTableCreate = functionRouteContext({}, [
    'namespaces', 'analytics', 'tables',
  ], { method: 'POST', body: null });
  await assert.rejects(
    namespaceTablesRoute(malformedTableCreate.context, namespace),
    { status: 400 },
  );
});

test('covers deleted tabular listing, purge, and restore management routes', async () => {
  const base = '/management/v1/warehouse/test-catalog/deleted-tabulars';
  const route = (catalog, suffix = '', options = {}) => {
    const url = `http://catalog${base.replace(
      '/test-catalog/',
      `/${options.warehouseId ?? 'test-catalog'}/`,
    )}${suffix}`;
    const result = functionRouteContext(catalog, [], {
      method: options.method ?? 'GET',
      url,
      body: options.body,
      serverOptions: options.serverOptions,
    });
    result.context.request.url = url;
    result.response.headers = {};
    result.response.setHeader = (name, value) => {
      result.response.headers[name.toLowerCase()] = value;
    };
    result.response.writeHead = (status, headers = {}) => {
      result.response.status = status;
      Object.assign(result.response.headers, headers);
    };
    return result;
  };

  assert.equal(await deletedTabularManagementRoute(functionRouteContext(
    {}, [], { url: 'http://catalog/v1/namespaces' },
  ).context), false);
  await assert.rejects(
    deletedTabularManagementRoute(route({}, '', {
      warehouseId: 'another-catalog',
    }).context),
    { status: 404, errorType: 'NotFoundException' },
  );
  await assert.rejects(
    deletedTabularManagementRoute(route({}).context),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );
  await assert.rejects(
    deletedTabularManagementRoute(route({
      async listDeletedTabularsPage() {
        return { values: [], nextPageToken: null };
      },
    }, '?pageSize=1001').context),
    { status: 400 },
  );

  const listed = route({
    async listDeletedTabularsPage(request) {
      assert.equal(request.catalogName, 'test-catalog');
      assert.equal(request.pageSize, 1);
      assert.equal(request.pageToken, 'cursor');
      return {
        values: [{
          id: 'deleted-1',
          type: 'table',
          identifier: { namespace: ['analytics'], name: 'events' },
          deletedAt: 0,
          expiresAt: 1_000,
        }],
        nextPageToken: null,
      };
    },
  }, '?pageSize=1&pageToken=cursor');
  assert.equal(await deletedTabularManagementRoute(listed.context), true);
  assert.equal(listed.response.status, 200);
  assert.equal(listed.response.headers['cache-control'], 'no-store');
  assert.deepEqual(JSON.parse(listed.response.body)['deleted-tabulars'][0], {
    'deleted-id': 'deleted-1',
    type: 'table',
    namespace: ['analytics'],
    name: 'events',
    'deleted-at': '1970-01-01T00:00:00.000Z',
    'expiration-date': '1970-01-01T00:00:01.000Z',
    'warehouse-id': 'test-catalog',
  });

  const defaultListing = route({
    async listDeletedTabularsPage(request) {
      assert.equal(request.pageSize, 100);
      assert.equal(request.pageToken, '');
      return { values: [], nextPageToken: null };
    },
  });
  assert.equal(
    await deletedTabularManagementRoute(defaultListing.context),
    true,
  );

  await assert.rejects(
    deletedTabularManagementRoute(route({}, '/purge-expired').context),
    { status: 404, errorType: 'NotFoundException' },
  );

  await assert.rejects(
    deletedTabularManagementRoute(route({}, '/purge-expired', {
      method: 'POST',
      body: {},
    }).context),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );
  const purgeUrl = '/purge-expired';
  await assert.rejects(
    deletedTabularManagementRoute(route({
      async purgeExpiredDeletedTabulars() { return {}; },
    }, purgeUrl, { method: 'POST', body: null }).context),
    { status: 400 },
  );
  await assert.rejects(
    deletedTabularManagementRoute(route({
      async purgeExpiredDeletedTabulars() { return {}; },
    }, purgeUrl, { method: 'POST', body: { limit: 0 } }).context),
    { status: 400 },
  );
  const purged = route({
    async purgeExpiredDeletedTabulars(limit) {
      assert.equal(limit, 100);
      return { purged: 100 };
    },
  }, purgeUrl, { method: 'POST', body: {} });
  assert.equal(await deletedTabularManagementRoute(purged.context), true);
  assert.deepEqual(JSON.parse(purged.response.body), { purged: 100 });

  await assert.rejects(
    deletedTabularManagementRoute(route({}, '/deleted-1/undrop', {
      method: 'POST',
    }).context),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );
  await assert.rejects(
    deletedTabularManagementRoute(route({
      async restoreDeletedTabular() { return false; },
    }, '/deleted-1/undrop', { method: 'POST' }).context),
    { status: 404 },
  );
  const restored = route({
    async restoreDeletedTabular(id) {
      assert.equal(id, 'deleted-1');
      return true;
    },
  }, '/deleted-1/undrop', { method: 'POST' });
  assert.equal(await deletedTabularManagementRoute(restored.context), true);
  assert.equal(restored.response.status, 204);

  const denied = route({
    async listDeletedTabularsPage() {
      assert.fail('denied management requests must stop before listing');
    },
  }, '', {
    serverOptions: {
      authorizationManagement: { async authorize() { return false; } },
    },
  });
  await assert.rejects(
    deletedTabularManagementRoute(denied.context),
    { status: 403 },
  );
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
  assert.deepEqual(JSON.parse(list.response.body), {
    identifiers: [['analytics', 'daily']],
    'next-page-token': null,
  });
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
  assert.deepEqual(JSON.parse(second.response.body), {
    identifiers: [],
    'next-page-token': null,
  });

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
  assert.deepEqual(JSON.parse(namespaces.response.body), {
    namespaces: [['analytics']],
    'next-page-token': null,
  });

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
  assert.equal(reported.request, route.context.request);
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
  const base = { catalog: { name: 'options-test', warehouse: '/tmp/options' } };
  validateServerOptions(base);
  validateServerOptions({
    ...base,
    loadStorageCredentials: async () => [],
    signStorageRequest: async () => ({}),
    shutdownTimeoutMs: 2_147_483_647,
    authorizationManagement: {
      registry: {},
      grantStore: {},
      catalogRoleStore: {},
      auditStore: {},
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
      sql: { query: { maxWorkingMemoryBytes: null, maxResultRows: 0 } },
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
      registry: {}, grantStore: {}, catalogRoleStore: {}, auditStore: {},
      authorize: true,
    } }, /authorize must be a function/u],
    [{ authorizationManagement: {
      registry: {}, grantStore: {}, catalogRoleStore: {}, auditStore: {},
      resolveAuditPrincipal: true,
    } }, /resolveAuditPrincipal must be a function/u],
    [{ authorizationManagement: {
      registry: {}, grantStore: {}, catalogRoleStore: {}, auditStore: {},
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

function sendHeadersAndWaitForClose(port, headers) {
  return new Promise((resolve, reject) => {
    const socket = connect(port, '127.0.0.1');
    const chunks = [];
    let settled = false;
    const finish = (error) => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      if (error) {
        socket.destroy();
        reject(error);
      } else {
        resolve(Buffer.concat(chunks).toString('utf8'));
      }
    };
    const timer = setTimeout(() => {
      finish(new Error('server left the request connection open'));
    }, 2_000);
    socket.on('data', (chunk) => chunks.push(chunk));
    socket.once('error', (error) => finish(error));
    socket.once('end', () => finish());
    socket.once('connect', () => socket.write(headers));
  });
}

test('normalizes and caches allowed HTTP hostnames', () => {
  assert.equal(normalizeHost('EXAMPLE.COM.:8080'), 'example.com');
  assert.equal(normalizeHost('[2001:db8::1]:443'), '2001:db8::1');
  assert.equal(normalizeHost('127.0.0.1:65535'), '127.0.0.1');
  for (const host of [
    'bad..host',
    'bad_name.example',
    'invalid:port',
    '[not-ipv6]:8080',
    'example.com:65536',
    ' example.com',
    'user@example.com',
    'example.com/path',
    'bad\nhost',
  ]) {
    assert.equal(normalizeHost(host), undefined, host);
    assert.equal(normalizeHost(host), undefined, `cached ${host}`);
  }

  const requestFor = (host) => ({
    headers: { host },
    paused: false,
    pause() { this.paused = true; },
  });
  const options = { allowedHosts: ['first.example'] };
  assert.equal(assertAllowedHost(requestFor('FIRST.EXAMPLE:8181'), options),
    undefined);
  assert.equal(assertAllowedHost(requestFor('first.example'), options),
    undefined);
  options.allowedHosts = ['second.example', 'third.example'];
  assert.equal(assertAllowedHost(requestFor('second.example'), options),
    undefined);
  options.allowedHosts[0] = 'updated.example';
  assert.equal(assertAllowedHost(requestFor('updated.example'), options),
    undefined);

  const rejected = requestFor(undefined);
  assert.throws(() => assertAllowedHost(rejected, options), { status: 421 });
  assert.equal(rejected.paused, true);

  for (let index = 0; index < 132; index += 1) {
    assert.equal(normalizeHost(`cache-${index}.example`),
      `cache-${index}.example`);
  }
  assert.equal(normalizeHost('cache-0.example'), 'cache-0.example');
});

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

test('closes connections for rejected streaming request bodies', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const port = Number(new URL(app.base).port);
  const cases = [
    {
      status: 401,
      headers:
        `Host: 127.0.0.1:${port}\r\nTransfer-Encoding: chunked\r\n`,
    },
    {
      status: 421,
      headers: `Host: denied.example\r\nAuthorization: Bearer ${token}\r\n` +
        'Transfer-Encoding: chunked\r\n',
    },
    {
      status: 415,
      headers: `Host: 127.0.0.1:${port}\r\nAuthorization: Bearer ${token}\r\n` +
        'Content-Type: text/plain\r\nTransfer-Encoding: chunked\r\n',
    },
  ];
  for (const { status, headers } of cases) {
    const response = await sendHeadersAndWaitForClose(
      port,
      `POST /v1/namespaces HTTP/1.1\r\n${headers}\r\n`,
    );
    assert.match(response, new RegExp(`^HTTP/1\\.1 ${status} `, 'u'));
    assert.match(response, /connection: close/iu);
  }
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

test('reads, updates, and deletes namespace details through REST', async (t) => {
  const app = await startServer({ softDelete: false });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await fetch(`${app.base}/v1/namespaces`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      namespace: ['analytics'],
      properties: {
        owner: 'test',
        location: pathToFileURL(join(app.warehouse, 'analytics')).href,
      },
    }),
  });
  await createNamespace(app.base, app.headers, ['empty']);

  const namespaceUrl = `${app.base}/v1/namespaces/analytics`;
  const loaded = await fetch(namespaceUrl, { headers: app.headers });
  assert.equal(loaded.status, 200);
  assert.deepEqual((await loaded.json()).namespace, ['analytics']);
  const head = await fetch(namespaceUrl, {
    method: 'HEAD',
    headers: app.headers,
  });
  assert.equal(head.status, 204);
  assert.equal(await head.text(), '');

  const missing = await fetch(`${app.base}/v1/namespaces/missing`, {
    headers: app.headers,
  });
  assert.equal(missing.status, 404);
  const missingHead = await fetch(`${app.base}/v1/namespaces/missing`, {
    method: 'HEAD',
    headers: app.headers,
  });
  assert.equal(missingHead.status, 404);

  const propertiesUrl = `${namespaceUrl}/properties`;
  const changed = await fetch(propertiesUrl, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      updates: { owner: 'catalog', environment: 'test' },
      removals: ['missing-property'],
    }),
  });
  assert.equal(changed.status, 200);

  const invalidRequest = await fetch(propertiesUrl, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify([]),
  });
  assert.equal(invalidRequest.status, 400);
  const invalidRemovals = await fetch(propertiesUrl, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ removals: 'owner' }),
  });
  assert.equal(invalidRemovals.status, 400);
  const conflictingProperties = await fetch(propertiesUrl, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      updates: { owner: 'new-owner' },
      removals: ['owner'],
    }),
  });
  assert.equal(conflictingProperties.status, 422);

  const resetLocation = await fetch(
    `${app.base}/v1/namespaces/empty/properties`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({ removals: ['location'] }),
    },
  );
  assert.equal(resetLocation.status, 200);
  const resetNamespace = await fetch(
    `${app.base}/v1/namespaces/empty`,
    { headers: app.headers },
  ).then((response) => response.json());
  assert.equal(
    resetNamespace.properties.location,
    pathToFileURL(join(app.warehouse, 'empty')).href,
  );

  const createdView = await fetch(`${namespaceUrl}/views`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      name: 'daily',
      schema: { type: 'struct', fields: [] },
      'view-version': {
        representations: [{ type: 'sql', dialect: 'ansi', sql: 'SELECT 1' }],
        'default-namespace': ['analytics'],
        summary: {},
      },
    }),
  });
  assert.equal(createdView.status, 200);
  const keptViewLocation = await fetch(propertiesUrl, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      updates: {
        location: pathToFileURL(join(app.warehouse, 'analytics')).href,
      },
    }),
  });
  assert.equal(keptViewLocation.status, 200);
  const nonemptyDelete = await fetch(namespaceUrl, {
    method: 'DELETE',
    headers: app.headers,
  });
  assert.equal(nonemptyDelete.status, 409);

  const droppedView = await fetch(`${namespaceUrl}/views/daily`, {
    method: 'DELETE',
    headers: app.headers,
  });
  assert.equal(droppedView.status, 204);
  const droppedNamespace = await fetch(namespaceUrl, {
    method: 'DELETE',
    headers: app.headers,
  });
  assert.equal(droppedNamespace.status, 204);
  const repeatedDrop = await fetch(namespaceUrl, {
    method: 'DELETE',
    headers: app.headers,
  });
  assert.equal(repeatedDrop.status, 404);

  assert.equal(await namespaceDetailRoute(functionRouteContext(
    {}, ['namespaces', 'analytics', 'extra'],
  ).context, ['analytics']), false);
  assert.equal(await namespacePropertiesRoute(functionRouteContext(
    {}, ['namespaces', 'analytics', 'properties'],
  ).context, ['analytics']), false);
  for (const path of [
    ['elsewhere'],
    ['namespaces', undefined],
    ['namespaces', 'analytics', 'unknown'],
  ]) {
    await assert.rejects(
      namespaceRoute(functionRouteContext({}, path).context),
      { status: 404 },
    );
  }
  const withoutViewSupport = functionRouteContext({
    async dropNamespace() {
      return true;
    },
  }, ['namespaces', 'empty'], { method: 'DELETE' });
  assert.equal(
    await namespaceDetailRoute(withoutViewSupport.context, ['empty']),
    true,
  );
  assert.equal(withoutViewSupport.response.status, 204);
});

test('matches authorization management routes with query parameters', async (t) => {
  const app = await startServer({
    authorizationManagement: { authorize: async () => true },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const response = await fetch(
    `${app.base}/management/v1/audit-events?catalogId=iceberg`,
    { headers: app.headers },
  );
  assert.equal(response.status, 200);
  await response.json();

  const managementContext = (pathname, method) => ({
    request: { method, url: pathname, headers: {} },
    response: responseCapture(),
    url: new URL(`http://catalog${pathname}`),
    options: {
      catalog: { name: 'iceberg', warehouse: '/warehouse' },
      authorizationManagement: {},
    },
    principal: { subject: 'alice' },
    authorize: async () => true,
    signal: new AbortController().signal,
  });
  const acceptedRoutes = [
    ['/management/v1/audit-events', 'GET'],
    ['/management/v1/catalog/iceberg/grants', 'GET'],
    ['/management/v1/catalog/iceberg/grants', 'POST'],
    ['/management/v1/catalog/iceberg/roles', 'GET'],
    ['/management/v1/catalog/iceberg/roles', 'POST'],
    ['/management/v1/catalog/iceberg/roles/reader', 'GET'],
    ['/management/v1/catalog/iceberg/roles/reader', 'PUT'],
    ['/management/v1/catalog/iceberg/roles/reader', 'DELETE'],
    ['/management/v1/catalog/iceberg/roles/reader/bindings', 'GET'],
    ['/management/v1/catalog/iceberg/roles/reader/bindings', 'POST'],
    ['/management/v1/catalog/iceberg/roles/reader/bindings/alice', 'DELETE'],
  ];
  for (const [pathname, method] of acceptedRoutes) {
    await assert.rejects(
      authorizationManagementRoute(managementContext(pathname, method)),
      { status: 503, errorType: 'ServiceUnavailableException' },
    );
  }
  const completeManagementContext = managementContext(
    '/management/v1/audit-events',
    'GET',
  );
  completeManagementContext.options.authorizationManagement = {
    registry: {},
    grantStore: {},
    catalogRoleStore: {},
    auditStore: {},
  };
  const originalGet = Reflect.get;
  Reflect.get = (target, property, receiver) => {
    if (
      target === icebergServer &&
      property === 'createIcebergRestManagementHandler'
    ) {
      return undefined;
    }
    return receiver === undefined
      ? originalGet(target, property)
      : originalGet(target, property, receiver);
  };
  try {
    await assert.rejects(
      authorizationManagementRoute(completeManagementContext),
      { status: 501, errorType: 'UnsupportedOperationException' },
    );
  } finally {
    Reflect.get = originalGet;
  }
  const ignoredRoutes = [
    ['/v1/namespaces', 'GET'],
    ['/management/v1/audit-events', 'POST'],
    ['/management/v1/catalog', 'GET'],
    ['/management/v1/catalog/iceberg/grants/extra', 'GET'],
    ['/management/v1/catalog/iceberg/grants', 'DELETE'],
    ['/management/v1/catalog/iceberg/roles', 'PUT'],
    ['/management/v1/catalog/iceberg/roles/reader', 'POST'],
    ['/management/v1/catalog/iceberg/roles/reader/bindings', 'DELETE'],
    ['/management/v1/catalog/iceberg/roles/reader/bindings/alice', 'GET'],
    ['/management/v1/catalog/iceberg/roles/reader/extra/path', 'DELETE'],
  ];
  for (const [pathname, method] of ignoredRoutes) {
    assert.equal(
      await authorizationManagementRoute(managementContext(pathname, method)),
      false,
    );
  }

  let managementOptions;
  Reflect.get = (target, property, receiver) => {
    if (
      target === icebergServer &&
      property === 'createIcebergRestManagementHandler'
    ) {
      return (options) => {
        managementOptions = options;
        return async () => new Response(null, { status: 204 });
      };
    }
    return receiver === undefined
      ? originalGet(target, property)
      : originalGet(target, property, receiver);
  };
  try {
    assert.equal(
      await authorizationManagementRoute(completeManagementContext),
      true,
    );
    const catalogActions = [];
    completeManagementContext.authorize = async (action, resource) => {
      catalogActions.push([action, resource]);
    };
    assert.equal(await managementOptions.authorize({
      action: 'grant.list',
      catalogId: 'another-catalog',
    }), false);
    assert.equal(await managementOptions.authorize({
      action: 'grant.list',
      catalogId: 'iceberg',
    }), false);
    completeManagementContext.options.authorizationManagement.authorize =
      async () => true;
    assert.equal(await managementOptions.authorize({
      action: 'grant.delete',
      catalogId: 'iceberg',
    }), true);
    assert.deepEqual(
      catalogActions.map(([action]) => action),
      ['read', 'write'],
    );

    completeManagementContext.authorize = async () => {
      throw new HttpError(403, 'catalog access denied');
    };
    assert.equal(await managementOptions.authorize({
      action: 'grant.list',
      catalogId: 'iceberg',
    }), false);
    completeManagementContext.authorize = async () => {
      throw new HttpError(500, 'catalog authorization failed');
    };
    await assert.rejects(
      managementOptions.authorize({
        action: 'grant.list',
        catalogId: 'iceberg',
      }),
      { status: 500 },
    );
  } finally {
    Reflect.get = originalGet;
  }
});

test('requires action authorization for catalog management routes', async (t) => {
  const app = await startServer({
    authorizationManagement: { authorize: async () => true },
    authorize: (_principal, _action, _request, resource) =>
      resource.kind !== 'catalog',
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const response = await fetch(
    `${app.base}/management/v1/audit-events?catalogId=iceberg`,
    { headers: app.headers },
  );
  assert.equal(response.status, 403);
});

test('routes catalog role, binding, and grant management operations', async (t) => {
  const actions = [];
  const app = await startServer({
    authorizationManagement: {
      authorize: async (context) => {
        actions.push(context.action);
        return true;
      },
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const catalogPath = '/management/v1/catalog/iceberg';
  const send = (path, method = 'GET', body) => fetch(
    `${app.base}${catalogPath}${path}`,
    {
      method,
      headers: app.headers,
      ...(body !== undefined && { body: JSON.stringify(body) }),
    },
  );

  const createdRole = await send('/roles', 'POST', {
    'role-id': 'analytics_readers',
    properties: { team: 'analytics' },
  });
  assert.equal(createdRole.status, 201);
  assert.equal((await createdRole.json())['entity-version'], 1);

  const roles = await send('/roles');
  assert.equal(roles.status, 200);
  assert.deepEqual((await roles.json()).roles.map((role) => role['role-id']), [
    'analytics_readers',
  ]);

  const role = await send('/roles/analytics_readers');
  assert.equal(role.status, 200);
  assert.equal((await role.json()).properties.team, 'analytics');

  const updatedRole = await send('/roles/analytics_readers', 'PUT', {
    'current-version': 1,
    properties: { team: 'data-platform' },
  });
  assert.equal(updatedRole.status, 200);
  assert.equal((await updatedRole.json())['entity-version'], 2);

  const bindingsPath = '/roles/analytics_readers/bindings';
  assert.equal((await send(bindingsPath, 'POST', {
    'identity-role-id': 'group-8d14',
  })).status, 204);
  const bindings = await send(bindingsPath);
  assert.equal(bindings.status, 200);
  assert.deepEqual((await bindings.json()).bindings, [
    { 'identity-role-id': 'group-8d14' },
  ]);

  const grant = {
    subject: { type: 'catalog-role', id: 'analytics_readers' },
    resource: { type: 'namespace', namespace: ['analytics'] },
    action: 'table.read',
  };
  assert.equal((await send('/grants', 'POST', {
    writes: [grant],
    deletes: [],
  })).status, 204);
  const grants = await fetch(
    `${app.base}${catalogPath}/grants?resourceType=namespace&` +
      'namespace=analytics',
    { headers: app.headers },
  );
  assert.equal(grants.status, 200);
  assert.deepEqual((await grants.json()).grants.map((entry) => entry.action), [
    'table.read',
  ]);

  assert.equal((await send(
    '/roles/analytics_readers/bindings/group-8d14',
    'DELETE',
  )).status, 204);
  assert.deepEqual((await (await send(bindingsPath)).json()).bindings, []);
  assert.equal((await send('/roles/analytics_readers', 'DELETE')).status, 204);

  const wrongCatalog = await fetch(
    `${app.base}/management/v1/catalog/another/grants`,
    { headers: app.headers },
  );
  assert.equal(wrongCatalog.status, 403);
  const unsupportedMethod = await send('/roles', 'PATCH');
  assert.equal(unsupportedMethod.status, 404);
  const invalidBindingMethod = await send(
    '/roles/analytics_readers/bindings/group-8d14',
    'POST',
    {},
  );
  assert.equal(invalidBindingMethod.status, 404);

  assert.deepEqual(actions, [
    'role.create',
    'role.list',
    'role.read',
    'role.update',
    'role.binding.add',
    'role.binding.list',
    'grant.apply',
    'grant.list',
    'role.binding.remove',
    'role.binding.list',
    'role.delete',
  ]);
});

test('encodes credential refresh paths once without a catalog prefix', async (t) => {
  const app = await startServer({
    loadStorageCredentials: async () => [{
      prefix: 's3://bucket/tenant one',
      config: { 's3.session-token': 'temporary-token' },
    }],
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const createdNamespace = await createNamespace(
    app.base,
    app.headers,
    ['tenant one'],
  );
  assert.equal(createdNamespace.status, 200);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const createdTable = await fetch(
    `${app.base}/v1/namespaces/tenant%20one/tables`,
    {
      method: 'POST',
      headers: {
        ...app.headers,
        'x-iceberg-access-delegation': 'vended-credentials',
      },
      body: JSON.stringify({ name: 'events daily', schema }),
    },
  );
  assert.equal(createdTable.status, 200);
  const result = await createdTable.json();
  assert.equal(
    result.config['client.refresh-credentials-endpoint'],
    '/v1/namespaces/tenant%20one/tables/events%20daily/credentials',
  );
  const credentials = await fetch(
    `${app.base}${result.config['client.refresh-credentials-endpoint']}`,
    { headers: app.headers },
  );
  assert.equal(credentials.status, 200);
  assert.deepEqual((await credentials.json())['storage-credentials'], [{
    prefix: 's3://bucket/tenant one',
    config: { 's3.session-token': 'temporary-token' },
  }]);
});

test('forwards authorized remote signing requests for a table', async (t) => {
  const signedRequests = [];
  const app = await startServer({
    signStorageRequest: async ({
      identifier,
      tableLocation,
      signingRequest,
    }) => {
      signedRequests.push({ identifier, tableLocation, signingRequest });
      return {
        uri: `${signingRequest.uri}?signature=short-lived`,
        headers: { authorization: ['signed-storage-request'] },
      };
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
  const createdBody = await created.text();
  assert.equal(created.status, 200, createdBody);
  const table = JSON.parse(createdBody);
  const signed = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/events/sign`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        uri: 's3://bucket/analytics/events/data.parquet',
        region: 'us-east-1',
        method: 'GET',
        headers: { accept: ['application/octet-stream'] },
        provider: 's3',
      }),
    },
  );
  const signedBody = await signed.text();
  assert.equal(signed.status, 200, signedBody);
  assert.deepEqual(JSON.parse(signedBody), {
    uri: 's3://bucket/analytics/events/data.parquet?signature=short-lived',
    headers: { authorization: ['signed-storage-request'] },
  });
  assert.equal(signedRequests.length, 1);
  assert.deepEqual(signedRequests[0].identifier, {
    namespace: ['analytics'],
    name: 'events',
  });
  assert.equal(signedRequests[0].tableLocation, table.metadata.location);
  assert.equal(signedRequests[0].signingRequest.method, 'GET');
});

test(
  'keeps a saved table create successful when credential vending fails',
  async (t) => {
  const entries = new Map();
  const store = {
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
        if (existing.fingerprint !== request.fingerprint) {
          return new Response('', { status: 409 });
        }
        return existing.response.clone();
      }
      const response = await execute();
      if (response.status < 500) {
        entries.set(key, {
          fingerprint: request.fingerprint,
          response: response.clone(),
        });
      }
      return response;
    },
  };
  let vendingAttempts = 0;
  const app = await startServer({
    idempotency: { store },
    loadStorageCredentials: async () => {
      vendingAttempts += 1;
      if (vendingAttempts === 1) {
        throw new Error('credential source unavailable');
      }
      return [{
        prefix: 's3://bucket/analytics',
        config: { 's3.session-token': 'temporary-token' },
      }];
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
  const headers = {
    ...app.headers,
    'idempotency-key': '0195f866-1234-7abc-8abc-123456789abf',
    'x-iceberg-access-delegation': 'vended-credentials',
  };
  const url = `${app.base}/v1/namespaces/analytics/tables`;
  const create = () => fetch(url, {
    method: 'POST',
    headers,
    body: JSON.stringify({ name: 'credential-retry', schema }),
  });

  const first = await create();
  assert.equal(first.status, 200);
  const responseBody = await first.json();
  assert.equal(responseBody['storage-credentials'], undefined);
  assert.equal(
    responseBody.config['client.refresh-credentials-endpoint'],
    '/v1/namespaces/analytics/tables/credential-retry/credentials',
  );
  const replay = await create();
  assert.equal(replay.status, 200);
  assert.equal(vendingAttempts, 2);
  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/credential-retry`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
  },
);

test('validates REST idempotency settings and request keys', async () => {
  const store = { async run() {} };
  assert.equal(createIdempotencyContext('/warehouse', undefined), undefined);
  const defaults = createIdempotencyContext('/warehouse', { store });
  assert.equal(defaults.scope, '/warehouse');
  assert.equal(defaults.keyLifetime, 'PT30M');
  assert.equal(defaults.lifetimeMs, 30 * 60 * 1000);
  const configured = createIdempotencyContext('/warehouse', {
    store,
    scope: 'primary',
    keyLifetime: 'P1DT2H3M4.567S',
  });
  assert.equal(configured.scope, 'primary');
  assert.equal(configured.lifetimeMs, 93_784_567);

  for (const options of [
    { store: {} },
    { store, scope: '   ' },
    { store, scope: 1 },
    { store, keyLifetime: 'PT' },
    { store, keyLifetime: 'P' },
    { store, keyLifetime: 'PT0S' },
    { store, keyLifetime: 'PT0.0000000001S' },
    { store, keyLifetime: 1 },
    { store, keyLifetime: 'P99999999999999999999D' },
  ]) {
    assert.throws(() => createIdempotencyContext('/warehouse', options), {
      name: 'TypeError',
    });
  }

  const signal = new AbortController().signal;
  const request = (method, headers = {}) => {
    const value = requestFrom(['{}'], headers);
    value.method = method;
    value.url = '/v1/namespaces/analytics';
    return value;
  };
  assert.equal(
    await prepareIdempotencyRequest(
      request('POST'),
      undefined,
      4096,
      signal,
      'alice',
    ),
    undefined,
  );
  const urlFallbackRequest = request('POST', {
    'idempotency-key': '0195f866-1234-7abc-8abc-123456789abd',
  });
  delete urlFallbackRequest.url;
  assert.match((await prepareIdempotencyRequest(
    urlFallbackRequest,
    defaults,
    4096,
    signal,
    'alice',
  )).fingerprint, /^[0-9a-f]{64}$/u);
  assert.equal(
    await prepareIdempotencyRequest(
      request('PATCH', { 'idempotency-key': 'ignored' }),
      defaults,
      4096,
      signal,
      'alice',
    ),
    undefined,
  );
  assert.equal(
    await prepareIdempotencyRequest(
      request('POST'),
      defaults,
      4096,
      signal,
      'alice',
    ),
    undefined,
  );
  await assert.rejects(
    prepareIdempotencyRequest(
      request('POST', { 'idempotency-key': ['invalid'] }),
      defaults,
      4096,
      signal,
      'alice',
    ),
    { status: 400 },
  );

  const key = '0195F866-1234-7ABC-8ABC-123456789ABC';
  const preparedRequest = request('post', {
    'idempotency-key': key,
    'x-iceberg-access-delegation': ['vended-credentials', 'none'],
  });
  const prepared = await prepareIdempotencyRequest(
    preparedRequest,
    defaults,
    4096,
    signal,
    'alice',
  );
  assert.equal(prepared.key, key.toLowerCase());
  assert.match(prepared.fingerprint, /^[0-9a-f]{64}$/u);
  assert.deepEqual(
    await readBody(preparedRequest, 4096, signal),
    Buffer.from('{}'),
  );

  const emptyResponse = responseCapture();
  const idempotentContext = {
    signal,
    idempotency: {
      store: {
        async run(request, execute) {
          assert.equal(request.scope, 'scope');
          assert.equal(request.lifetimeMs, 1_000);
          return await execute();
        },
      },
      scope: 'scope',
      lifetimeMs: 1_000,
    },
    idempotencyRequest: { key: 'key', fingerprint: 'fingerprint' },
    response: emptyResponse,
    onError() {
      assert.fail('successful idempotency actions should not log errors');
    },
  };
  await runIdempotentMutation(idempotentContext, async ({ response }) => {
    response.writeHead(204, { 'x-result': ['empty', 'ok'] });
    response.end();
  });
  assert.equal(emptyResponse.statusCode, 204);
  assert.equal(emptyResponse.body.byteLength, 0);
  for (const status of [205, 304]) {
    const noBodyResponse = responseCapture();
    await runIdempotentMutation({
      ...idempotentContext,
      response: noBodyResponse,
    }, async ({ response }) => {
      response.writeHead(status);
      response.end();
    });
    assert.equal(noBodyResponse.statusCode, status);
    assert.equal(noBodyResponse.body.byteLength, 0);
  }

  let directActions = 0;
  await runIdempotentMutation({}, async () => {
    directActions += 1;
  });
  assert.equal(directActions, 1);

  let reportedError;
  const missingResponse = responseCapture();
  const missingResponseContext = {
    ...idempotentContext,
    response: missingResponse,
    onError(error) {
      reportedError = error;
    },
  };
  await runIdempotentMutation(missingResponseContext, async () => {});
  assert.equal(reportedError.icebergCode, 'INTERNAL_ERROR');
  assert.equal(missingResponse.statusCode, 500);

  const responseBeforeFailure = responseCapture();
  const failedAfterWrite = {
    ...idempotentContext,
    response: responseBeforeFailure,
    onError(error) {
      reportedError = error;
    },
  };
  await runIdempotentMutation(failedAfterWrite, async ({ response }) => {
    response.writeHead(409);
    response.end('conflict');
    throw new Error('failure after response');
  });
  assert.equal(reportedError.message, 'failure after response');
  assert.equal(responseBeforeFailure.statusCode, 409);
  assert.equal(responseBeforeFailure.body.toString(), 'conflict');

  await assert.rejects(
    runIdempotentMutation({
      ...idempotentContext,
      response: responseCapture(),
    }, async ({ response }) => {
      response.setHeader(internalIdempotencyCredentialHeader, 'present');
      response.end('not-json');
    }),
    { icebergCode: 'INTERNAL_ERROR' },
  );
  await assert.rejects(
    runIdempotentMutation({
      ...idempotentContext,
      response: responseCapture(),
    }, async ({ response }) => {
      response.setHeader(internalIdempotencyCredentialHeader, 'present');
      response.end('[]');
    }),
    { icebergCode: 'INTERNAL_ERROR' },
  );

  const encodedCredentialRequest = Buffer.from(JSON.stringify({
    identifier: { namespace: ['analytics'], name: 'events' },
    access: 'read-write',
  })).toString('base64url');
  const replayContext = (storedBody, encoded = encodedCredentialRequest, {
    requestHeaders = {},
    options = {},
  } = {}) => ({
    ...idempotentContext,
    idempotency: {
      ...idempotentContext.idempotency,
      store: {
        async run() {
          return new Response(storedBody, {
            status: 200,
            headers: { [internalIdempotencyCredentialHeader]: encoded },
          });
        },
      },
    },
    request: {
      method: 'POST',
      url: '/v1/namespaces/analytics/tables/events',
      headers: requestHeaders,
    },
    response: responseCapture(),
    options: {
      catalog: { name: 'test-catalog', warehouse: '/warehouse' },
      ...options,
    },
    url: new URL('http://catalog/v1/namespaces/analytics/tables/events'),
  });
  for (const [body, encoded] of [
    ['{}', 'not-json'],
    ['{}', Buffer.from(JSON.stringify({
      identifier: { namespace: ['analytics'], name: 'events' },
      access: 'write',
    })).toString('base64url')],
    ['not-json', encodedCredentialRequest],
    [JSON.stringify({ config: {} }), encodedCredentialRequest],
  ]) {
    await assert.rejects(
      runIdempotentMutation(replayContext(body, encoded), async () => {}),
      { icebergCode: 'INTERNAL_ERROR' },
    );
  }

  const replayMetadata = createMetadata(
    's3://bucket/analytics/events',
    { type: 'struct', 'schema-id': 0, fields: [] },
  );
  const storedTable = (config, metadataLocation) => stringifyIcebergJson({
    metadata: replayMetadata,
    config,
    ...(metadataLocation !== undefined && {
      'metadata-location': metadataLocation,
    }),
  });
  const replayWithoutConfig = replayContext(storedTable('legacy'));
  await runIdempotentMutation(replayWithoutConfig, async () => {});
  assert.equal(replayWithoutConfig.response.statusCode, 200);
  assert.equal(
    replayWithoutConfig.response.headers[
      internalIdempotencyCredentialHeader
    ],
    undefined,
  );

  let replayCredentialLoads = 0;
  const replayWithCredentials = replayContext(
    storedTable(
      { owner: 'catalog' },
      's3://bucket/analytics/events/metadata/v1.json',
    ),
    encodedCredentialRequest,
    {
      requestHeaders: { 'x-iceberg-access-delegation': 'vended-credentials' },
      options: {
        loadStorageCredentials: async () => {
          replayCredentialLoads += 1;
          return [{
            prefix: 's3://bucket/analytics',
            config: { 's3.session-token': 'temporary' },
          }];
        },
      },
    },
  );
  await runIdempotentMutation(replayWithCredentials, async () => {});
  assert.equal(replayCredentialLoads, 1);
  assert.equal(
    replayWithCredentials.response.headers['cache-control'],
    'no-store',
  );
  await assert.rejects(
    runIdempotentMutation(replayContext(
      storedTable({}, 's3://bucket/analytics/events/metadata/v1.json'),
      encodedCredentialRequest,
      {
        options: {
          loadTableEnrichment: async () => {
            throw new Error('credential replay enrichment failed');
          },
        },
      },
    ), async () => {}),
    { errorType: 'CommitStateUnknownException' },
  );
});

test('binds idempotency responses to the caller and delegation request', async (t) => {
  const entries = new Map();
  const store = {
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
        if (existing.fingerprint !== request.fingerprint) {
          return new Response(JSON.stringify({
            error: {
              message: 'Idempotency key was used for another request',
              type: 'ConflictException',
            },
          }), {
            status: 409,
            headers: { 'content-type': 'application/json' },
          });
        }
        return existing.response.clone();
      }
      const response = await execute();
      if (response.status < 500) {
        entries.set(key, {
          fingerprint: request.fingerprint,
          response: response.clone(),
        });
      }
      return response;
    },
  };
  let credentialLoads = 0;
  const app = await startServer({
    authenticate: (request) => ({
      subject: request.headers.authorization?.replace(/^Bearer\s+/iu, '') ??
        'anonymous',
    }),
    idempotency: { store },
    loadStorageCredentials: async () => {
      credentialLoads += 1;
      return [{
        prefix: 's3://bucket/analytics',
        config: { 's3.session-token': `temporary-token-${credentialLoads}` },
      }];
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const requestHeaders = (subject, key, delegation) => ({
    ...app.headers,
    authorization: `Bearer ${subject}`,
    'idempotency-key': key,
    ...(delegation && {
      'x-iceberg-access-delegation': delegation,
    }),
  });
  const namespaceBody = JSON.stringify({
    namespace: ['retry-scope'],
    properties: {},
  });
  const namespaceUrl = `${app.base}/v1/namespaces`;
  const firstCaller = await fetch(namespaceUrl, {
    method: 'POST',
    headers: requestHeaders(
      'alice',
      '0195f866-1234-7abc-8abc-123456789abc',
    ),
    body: namespaceBody,
  });
  assert.equal(firstCaller.status, 200);
  const secondCaller = await fetch(namespaceUrl, {
    method: 'POST',
    headers: requestHeaders(
      'bob',
      '0195f866-1234-7abc-8abc-123456789abc',
    ),
    body: namespaceBody,
  });
  assert.equal(secondCaller.status, 409);

  await createNamespace(app.base, app.headers, ['analytics']);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
  };
  const tableRequest = (delegation) => fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: requestHeaders(
        'alice',
        '0195f866-1234-7abc-8abc-123456789abd',
        delegation,
      ),
      body: JSON.stringify({ name: 'retry-table', schema }),
    },
  );
  const delegated = await tableRequest('vended-credentials');
  assert.equal(delegated.status, 200);
  assert.ok((await delegated.json())['storage-credentials']);
  const replay = await tableRequest('vended-credentials');
  assert.equal(replay.status, 200);
  assert.ok((await replay.json())['storage-credentials']);
  assert.equal(credentialLoads, 2);
  const nonDelegated = await tableRequest(undefined);
  assert.equal(nonDelegated.status, 409);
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
    authorize: (_principal, action, _request, resource) =>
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
  const changedUuid = await renameEvents('changed-uuid');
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
  const changedLocation = await renameEvents('changed-location');
  app.catalog.loadTable = originalLoadTable;
  assert.equal(changedLocation.status, 409);

  const originalLoadNamespace = app.catalog.loadNamespace.bind(app.catalog);
  let namespaceLoads = 0;
  app.catalog.loadNamespace = async (...args) => {
    const properties = await originalLoadNamespace(...args);
    namespaceLoads += 1;
    return namespaceLoads === 2
      ? {
          ...properties,
          location: pathToFileURL(
            join(app.warehouse, 'analytics-moved'),
          ).href,
        }
      : properties;
  };
  const changedDestination = await renameEvents('changed-namespace');
  app.catalog.loadNamespace = originalLoadNamespace;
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
  assert.equal(oldIdentifier.status, 404);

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
  assert.equal(renamed.status, 403);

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
  assert.equal(overlap.status, 409);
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
    { action: 'set-current-view-version', 'view-version-id': -1 },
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
    { action: 'set-current-view-version', 'view-version-id': -1 },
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
  assert.equal(response.status, 409);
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
    [{ name: 'events', overwrite: true }, 406],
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

  const loaded = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/imported`,
    { headers: app.headers },
  );
  assert.equal(loaded.status, 200);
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
      async loadNamespace() {
        return {};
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
      if (namespaceLoads === 3) {
        throw new IcebergError('CATALOG_NOT_FOUND', 'namespace disappeared');
      }
      return {};
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(movedNamespace, ['analytics']),
    { status: 404, errorType: 'NoSuchNamespaceException' },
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
      config: { days: 7, enabled: true, label: 'daily' },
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
    { status: 400 },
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
    { status: 400 },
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
    { status: 400 },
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
});

test('parses table commit requirements and update variants', () => {
  const requirements = parseCommitRequirements([
    { type: 'assert-create' },
    { type: 'assert-table-uuid', uuid: 'table-uuid' },
    { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': null },
    { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': 12n },
    { type: 'assert-last-assigned-field-id', 'last-assigned-field-id': 1 },
    { type: 'assert-current-schema-id', 'current-schema-id': 0 },
    {
      type: 'assert-last-assigned-partition-id',
      'last-assigned-partition-id': 1000,
    },
    { type: 'assert-default-spec-id', 'default-spec-id': 0 },
    { type: 'assert-default-sort-order-id', 'default-sort-order-id': 0 },
  ]);
  assert.equal(requirements.length, 9);
  assert.equal(requirements[2]['snapshot-id'], null);
  assert.equal(requirements[3]['snapshot-id'], 12n);

  const updates = parseTableUpdates([
    { action: 'assign-uuid', uuid: 'table-uuid' },
    ...[1, 2, 3, 4].map((formatVersion) => ({
      action: 'upgrade-format-version',
      'format-version': formatVersion,
    })),
    {
      action: 'add-schema',
      schema: {
        type: 'struct',
        'schema-id': 1,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
    },
    { action: 'set-location', location: 'file:///warehouse/next' },
    { action: 'set-properties', updates: { owner: 'catalog' } },
    { action: 'remove-properties', removals: ['owner'] },
    { action: 'set-current-schema', 'schema-id': 1 },
    { action: 'remove-schemas', 'schema-ids': [0] },
    {
      action: 'add-spec',
      spec: {
        'spec-id': 1,
        fields: [{
          'field-id': 1000,
          name: 'id_bucket',
          transform: 'bucket[16]',
          'source-id': 1,
        }],
      },
    },
    { action: 'set-default-spec', 'spec-id': 1 },
    { action: 'remove-partition-specs', 'spec-ids': [0] },
    {
      action: 'add-sort-order',
      'sort-order': {
        'order-id': 1,
        fields: [{
          'source-id': 1,
          transform: 'identity',
          direction: 'asc',
          'null-order': 'nulls-first',
        }],
      },
    },
    { action: 'set-default-sort-order', 'sort-order-id': 1 },
    {
      action: 'set-snapshot-ref',
      type: 'branch',
      'ref-name': 'main',
      'snapshot-id': 12n,
      'min-snapshots-to-keep': 3,
      'max-snapshot-age-ms': 60_000n,
      'max-ref-age-ms': 120_000n,
    },
    {
      action: 'set-snapshot-ref',
      type: 'tag',
      'ref-name': 'release',
      'snapshot-id': 12,
    },
    { action: 'remove-snapshot-ref', 'ref-name': 'release' },
    {
      action: 'add-snapshot',
      snapshot: {
        'snapshot-id': 12n,
        'timestamp-ms': 123,
        'manifest-list': 'file:///warehouse/metadata/snap.avro',
      },
    },
    { action: 'remove-snapshots', 'snapshot-ids': [12n, 13] },
    {
      action: 'set-statistics',
      statistics: {
        'snapshot-id': 12n,
        'statistics-path': 'file:///warehouse/metadata/stats.avro',
        'file-size-in-bytes': 10n,
        'file-footer-size-in-bytes': 4n,
        'blob-metadata': [{
          type: 'apache-datasketches-theta-v1',
          fields: [1],
          'snapshot-id': 12n,
          'sequence-number': 3n,
          properties: { estimator: 'theta' },
        }],
        'key-metadata': 'encrypted-statistics-key',
      },
    },
    { action: 'remove-statistics', 'snapshot-id': 12n },
    {
      action: 'set-partition-statistics',
      'partition-statistics': {
        'snapshot-id': 12n,
        'statistics-path': 'file:///warehouse/metadata/partition-stats.avro',
        'file-size-in-bytes': 8n,
      },
    },
    { action: 'remove-partition-statistics', 'snapshot-id': 12n },
    {
      action: 'add-encryption-key',
      'encryption-key': {
        'key-id': 'key-1',
        'encrypted-key-metadata': 'encrypted',
        'encrypted-by-id': 'kms-1',
        properties: { kms: 'local' },
      },
    },
    { action: 'remove-encryption-key', 'key-id': 'key-1' },
  ]);
  assert.equal(updates.length, 27);
  assert.deepEqual(
    updates.slice(1, 5).map(({ 'format-version': formatVersion }) =>
      formatVersion),
    [1, 2, 3, 4],
  );
  assert.equal(
    updates.find(({ action }) => action === 'set-snapshot-ref')?.type,
    'branch',
  );

  for (const [input, message] of [
    [null, 'requirements must be an array'],
    [[{}], 'Each commit requirement must have a type'],
    [[{ type: 'unsupported' }], 'Unsupported commit requirement'],
  ]) {
    assert.throws(
      () => parseCommitRequirements(input),
      new RegExp(message, 'u'),
    );
  }
  for (const [input, message] of [
    [null, 'updates must be an array'],
    [[null], 'Each table update must have an action'],
    [[{ action: 'unsupported' }], 'Unsupported table update'],
    [
      [{ action: 'upgrade-format-version', 'format-version': 5 }],
      'format-version',
    ],
    [[{ action: 'remove-properties', removals: [1] }], 'removals'],
    [[{ action: 'remove-schemas', 'schema-ids': ['one'] }], 'schema-ids'],
    [
      { action: 'set-snapshot-ref', type: 'invalid' },
      'updates must be an array',
    ],
    [[{ action: 'set-snapshot-ref', type: 'invalid' }], 'branch or tag'],
    [[{ action: 'add-snapshot', snapshot: {} }], 'Iceberg snapshot'],
    [[{ action: 'remove-snapshots', 'snapshot-ids': ['12'] }], 'snapshot-ids'],
    [
      [{ action: 'add-encryption-key', 'encryption-key': {} }],
      'encryption-key',
    ],
    [[{ action: 'set-statistics', statistics: {} }], 'statistics file'],
  ]) {
    assert.throws(
      () => parseTableUpdates(input),
      new RegExp(message, 'u'),
    );
  }

  assert.equal(longLike(7n), true);
  assert.equal(longLike(7), true);
  for (const candidate of [undefined, '7', 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    assert.equal(longLike(candidate), false);
    assert.throws(() => parseLong(candidate, 'long'), { status: 400 });
  }
  assert.equal(parseInteger(-1, 'integer'), -1);
  assert.throws(() => parseInteger(1n, 'integer'), { status: 400 });
  assert.deepEqual(integerArray([]), true);
  assert.equal(integerArray([1, 2]), true);
  assert.equal(integerArray([1, 1.5]), false);

  const partitionField = {
    'field-id': 1000,
    name: 'id_bucket',
    transform: 'bucket[16]',
    'source-id': 1,
  };
  assert.equal(isPartitionSpec({ 'spec-id': 0, fields: [partitionField] }),
    true);
  for (const candidate of [
    null,
    { 'spec-id': '0', fields: [] },
    { 'spec-id': 0, fields: {} },
    { 'spec-id': 0, fields: [{}] },
  ]) {
    assert.equal(isPartitionSpec(candidate), false);
  }
  assert.equal(isSortOrder({ 'order-id': 0, fields: [] }), true);
  assert.equal(isSortOrder({
    'order-id': 1,
    fields: [
      {
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      },
      {
        'source-ids': [1, 2],
        transform: 'bucket[16]',
        direction: 'desc',
        'null-order': 'nulls-last',
      },
    ],
  }), true);
  assert.equal(isSortOrder({ 'order-id': 0, fields: [{ direction: 'asc' }] }),
    false);

  const validSnapshot = {
    'snapshot-id': 1n,
    'timestamp-ms': 1,
    'manifest-list': 'file:///warehouse/metadata/snap.avro',
  };
  assert.equal(isSnapshot(validSnapshot), true);
  for (const candidate of [
    { ...validSnapshot, 'parent-snapshot-id': 'bad' },
    { ...validSnapshot, 'sequence-number': 1.5 },
    { ...validSnapshot, 'first-row-id': 'bad' },
    { ...validSnapshot, 'added-rows': 'bad' },
    { ...validSnapshot, 'schema-id': 0.5 },
    { ...validSnapshot, summary: { operation: 1 } },
    { ...validSnapshot, manifests: [] },
  ]) {
    assert.equal(isSnapshot(candidate), false);
  }
  assert.equal(isEncryptedKey({
    'key-id': 'key-1',
    'encrypted-key-metadata': 'opaque',
  }), true);
  assert.equal(isEncryptedKey({
    'key-id': 'key-1',
    'encrypted-key-metadata': 'opaque',
    'encrypted-by-id': 1,
  }), false);
  assert.equal(isEncryptedKey({
    'key-id': 'key-1',
    'encrypted-key-metadata': 'opaque',
    properties: { provider: 1 },
  }), false);

  const parsedSpec = parseCreatePartitionSpec({
    'spec-id': null,
    fields: [
      partitionField,
      { name: 'pair', transform: 'identity', 'source-ids': [1, 2] },
    ],
  });
  assert.equal(parsedSpec['spec-id'], 0);
  assert.deepEqual(parsedSpec.fields.map(({ 'field-id': fieldId }) => fieldId),
    [1000, 1001]);
  assert.equal(parseCreatePartitionSpec(undefined), undefined);
  assert.equal(parseCreatePartitionSpec(null), undefined);
  for (const candidate of [
    [],
    { 'spec-id': 'bad', fields: [] },
    { fields: [{ name: 'bad', transform: 'identity' }] },
    { fields: [{
      name: 'bad', transform: 'identity', 'source-id': 1, 'source-ids': [1],
    }] },
  ]) {
    assert.throws(() => parseCreatePartitionSpec(candidate), { status: 400 });
  }
  const sortOrder = {
    'order-id': 0,
    fields: [{
      'source-id': 1,
      transform: 'identity',
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  };
  assert.equal(parseCreateSortOrder(undefined), undefined);
  assert.equal(parseCreateSortOrder(null), undefined);
  assert.strictEqual(parseCreateSortOrder(sortOrder), sortOrder);
  assert.throws(() => parseCreateSortOrder({ fields: [] }), { status: 400 });
  const schema = { type: 'struct', 'schema-id': 0, fields: [] };
  assert.strictEqual(parseCreateSchema(schema), schema);
  assert.throws(() => parseCreateSchema({ type: 'list' }));

  assert.throws(() => parsePartitionStatisticsFile(null), { status: 400 });
  assert.throws(() => parseTableStatisticsFile({}), { status: 400 });
  assert.deepEqual(parseTableStatisticsFile({
    'snapshot-id': 12,
    'statistics-path': 'file:///warehouse/metadata/stats.avro',
    'file-size-in-bytes': 10,
    'file-footer-size-in-bytes': 4,
    'blob-metadata': [],
  }), {
    'snapshot-id': 12n,
    'statistics-path': 'file:///warehouse/metadata/stats.avro',
    'file-size-in-bytes': 10n,
    'file-footer-size-in-bytes': 4n,
    'blob-metadata': [],
  });
});

test('retries table commit conflicts and reports unknown commit state', async (t) => {
  let failTableResponse = false;
  const app = await startBackendServer({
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
  const originalCommit = app.catalog.commitTableMetadata.bind(app.catalog);
  const commitProperties = (value) => fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        requirements: [],
        updates: [{ action: 'set-properties', updates: { changed: value } }],
      }),
    },
  );

  let attempts = 0;
  app.catalog.commitTableMetadata = async (...args) => {
    attempts += 1;
    if (attempts === 1) {
      throw new IcebergError('COMMIT_CONFLICT');
    }
    return await originalCommit(...args);
  };
  const retried = await commitProperties('retried');
  app.catalog.commitTableMetadata = originalCommit;
  assert.equal(retried.status, 200);
  assert.equal(attempts, 2);

  const originalLoadTable = app.catalog.loadTable.bind(app.catalog);
  let conflictReloads = 0;
  app.catalog.loadTable = async (...args) => {
    const table = await originalLoadTable(...args);
    conflictReloads += 1;
    return conflictReloads > 1
      ? {
          ...table,
          metadata: {
            ...table.metadata,
            'table-uuid': 'a0000000-0000-4000-8000-000000000001',
          },
        }
      : table;
  };
  attempts = 0;
  app.catalog.commitTableMetadata = async () => {
    attempts += 1;
    throw new IcebergError('COMMIT_CONFLICT');
  };
  const changedUuid = await commitProperties('uuid-changed');
  app.catalog.commitTableMetadata = originalCommit;
  app.catalog.loadTable = originalLoadTable;
  assert.equal(changedUuid.status, 409);
  assert.equal(
    (await changedUuid.json()).error.type,
    'CommitFailedException',
  );
  assert.equal(attempts, 1);

  attempts = 0;
  app.catalog.commitTableMetadata = async () => {
    attempts += 1;
    throw new IcebergError('COMMIT_CONFLICT');
  };
  const exhausted = await commitProperties('exhausted');
  app.catalog.commitTableMetadata = originalCommit;
  assert.equal(exhausted.status, 409);
  assert.equal(attempts, 5);

  app.catalog.commitTableMetadata = async () => {
    throw new Error('database connection lost during commit');
  };
  const response = await commitProperties('unknown');
  app.catalog.commitTableMetadata = originalCommit;
  assert.equal(response.status, 500);
  assert.equal(
    (await response.json()).error.type,
    'CommitStateUnknownException',
  );
  failTableResponse = true;
  const lostResponse = await commitProperties('committed-response-lost');
  failTableResponse = false;
  assert.equal(lostResponse.status, 500);
  assert.equal(
    (await lostResponse.json()).error.type,
    'CommitStateUnknownException',
  );
});

test('does not cache a successful idempotent commit after client disconnect', async (t) => {
  const entries = new Map();
  const store = {
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
        return existing.clone();
      }
      const response = await execute();
      if (response.status < 500) {
        entries.set(key, response.clone());
      }
      return response;
    },
  };
  const app = await startBackendServer({ idempotency: { store } });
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
  const nextSchema = structuredClone(table.metadata.schemas[0]);
  nextSchema['schema-id'] = 1;
  let releaseCommit;
  const commitGate = new Promise((resolve) => {
    releaseCommit = resolve;
  });
  let resolveCommitStarted;
  const commitStarted = new Promise((resolve) => {
    resolveCommitStarted = resolve;
  });
  let resolveActualCommit;
  const actualCommitFinished = new Promise((resolve) => {
    resolveActualCommit = resolve;
  });
  const originalCommit = app.catalog.commitTableMetadata.bind(app.catalog);
  app.catalog.commitTableMetadata = async (
    identifier,
    baseLocation,
    metadata,
    options,
  ) => {
    resolveCommitStarted();
    const actualCommit = (async () => {
      try {
        await commitGate;
        return await originalCommit(identifier, baseLocation, metadata, {});
      } finally {
        resolveActualCommit();
      }
    })();
    const signal = options?.signal;
    if (!signal) {
      return await actualCommit;
    }
    const aborted = new Promise((resolve, reject) => {
      const rejectAborted = () => reject(
        signal.reason ?? new Error('request aborted'),
      );
      if (signal.aborted) {
        rejectAborted();
      } else {
        signal.addEventListener('abort', rejectAborted, { once: true });
      }
    });
    return await Promise.race([actualCommit, aborted]);
  };
  const key = '0195f866-1234-7abc-8abc-123456789ab1';
  const body = stringifyIcebergJson({
    requirements: [{
      type: 'assert-current-schema-id',
      'current-schema-id': 0,
    }],
    updates: [
      { action: 'add-schema', schema: nextSchema },
      { action: 'set-current-schema', 'schema-id': -1 },
    ],
  });
  const port = Number(new URL(app.base).port);
  const request = httpRequest(
    app.base + '/v1/namespaces/analytics/tables/events',
    {
      method: 'POST',
      headers: {
        ...app.headers,
        'idempotency-key': key,
        'content-length': Buffer.byteLength(body),
      },
    },
    (response) => response.resume(),
  );
  request.on('error', () => {});
  request.end(body);
  await commitStarted;
  request.destroy();
  for (let attempt = 0; attempt < 100 &&
    app.server.getMetrics().failedRequests === 0; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.ok(app.server.getMetrics().failedRequests > 0);
  releaseCommit();
  await actualCommitFinished;
  assert.equal(entries.size, 0);
  const replay = await fetch(
    `http://127.0.0.1:${port}/v1/namespaces/analytics/tables/events`,
    {
      method: 'POST',
      headers: { ...app.headers, 'idempotency-key': key },
      body,
    },
  );
  assert.equal(replay.status, 409);
  assert.equal(entries.size, 1);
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

test('decodes percent-encoded spaces in path segments', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  await createNamespace(app.base, app.headers, ['my space']);
  const loaded = await fetch(`${app.base}/v1/namespaces/my%20space`, {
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
  assert.equal(continued.status, 400);
  assert.equal((await continued.json()).error.type, 'BadRequestException');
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
  const app = await startServer({
    limits: { http: { maxRequestBodyBytes: 32 } },
  });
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

test('rejects malformed SQL request shapes before query execution', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const send = (body) => fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify(body),
  });

  const query = await send({ query: 'SELECT 1' });
  assert.equal(query.status, 200);
  assert.deepEqual((await query.json()).rows, [[1]]);

  const invalidRequests = [
    [[], 400],
    [{}, 400],
    [{ query: 'SELECT 1', mode: 'invalid' }, 400],
    [{ query: 'SELECT 1', mode: 'execute' }, 403],
    [{ query: 'SELECT 1', parameters: {} }, 400],
    [{ query: 'SELECT 1', namespace: 'analytics' }, 400],
    [{ query: 'SELECT 1', namespace: ['../analytics'] }, 400],
  ];
  for (const [body, status] of invalidRequests) {
    assert.equal((await send(body)).status, status);
  }
});

test('authorizes SQL catalog enumeration and streams the row cap', async (t) => {
  const app = await startServer({
    limits: { sql: { query: { maxResultRows: 1 } } },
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
    logger: () => {},
  });
  t.after(() => server.close());

  const starting = server.listen(0, '127.0.0.1');
  await assert.rejects(
    server.listen(0, '127.0.0.1'),
    { icebergCode: 'INVALID_OPERATION' },
  );
  await starting;
  await server.close();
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
  assert.equal((await timedOutSql.json()).error.code, 'LIMIT_EXCEEDED');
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
        logger: () => {},
      },
      secondary: {
        catalog: catalog('secondary'),
        authenticate: bearerToken(token),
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
  assert.equal(health.status, 200);
});
