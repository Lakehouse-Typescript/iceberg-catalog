import { test } from 'node:test';

import {
  HttpError,
  IcebergError,
  Readable,
  applyViewCommit,
  assert,
  assertIdentifierVacant,
  assertLiveResponse,
  assertViewLocation,
  assertViewLocations,
  assertViewStorageLocations,
  bodyIdentifier,
  cacheRequestBody,
  decodeSegment,
  empty,
  functionRouteContext,
  getIcebergErrorCode,
  icebergStatus,
  identifier,
  initialViewVersion,
  join,
  loadViewHandle,
  matchesIfNoneMatch,
  namespaceBody,
  namespaceQuery,
  namespaceSegment,
  noSuchResource,
  pathSegments,
  pathToFileURL,
  readBody,
  readJson,
  readViewMetadata,
  requestFrom,
  requiredString,
  responseCapture,
  sameIdentifier,
  sameNamespace,
  sendConfig,
  sendIcebergError,
  sendJson,
  sendView,
  stringMap,
  stringifyIcebergJson,
  tableEtag,
  tableResponse,
  tmpdir,
  validatePublishedView,
  viewCommitMetadata,
  viewDefinition,
  viewInteger,
  viewLongValue,
  viewNamespaceLocation,
  viewRecord,
  viewRequirements,
  viewSchema,
  viewStringArray,
  viewText,
  viewUpdates,
  viewUuid,
  withPrefix,
} from './support.mjs';
import {
  isFilesystemNameTooLong,
  isFilesystemNotFound,
  isSQLiteBusy,
} from '../../dist/shared/http-utils.js';
import {
  assertJsonNestingBounded,
  assertValidJsonStrings,
} from '../../dist/shared/json-safety.js';

test('covers shared HTTP body parsing and error responses', async () => {
  const cached = requestFrom([]);
  cacheRequestBody(cached, Buffer.from('cached body'));
  const cachedBody = await readBody(cached, 32);
  cachedBody[0] = 0;
  assert.equal((await readBody(cached, 32)).toString(), 'cached body');
  await assert.rejects(readBody(cached, 4), { status: 413 });

  const nonErrorAbort = new AbortController();
  nonErrorAbort.abort('request cancelled');
  const cancelledCached = requestFrom([]);
  cacheRequestBody(cancelledCached, Buffer.from('body'));
  await assert.rejects(
    readBody(cancelledCached, 32, nonErrorAbort.signal),
    { status: 408 },
  );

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
    readBody(requestFrom([], { 'content-encoding': 'gzip' }), 32),
    { status: 415 },
  );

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
  const vendorJson = requestFrom([], {
    'content-type': 'application/vnd.iceberg.catalog+json; charset=utf-8',
  });
  cacheRequestBody(vendorJson, Buffer.from('{"ok":true}'));
  assert.deepEqual(await readJson(vendorJson, 32), { ok: true });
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
  await assert.rejects(readJson(requestFrom([], {}), 0), { status: 500 });

  assert.equal(requiredString(' value ', 'name'), ' value ');
  assert.throws(() => requiredString('  ', 'name'), { status: 400 });
  assert.deepEqual(stringMap(undefined), {});
  assert.deepEqual(stringMap({ owner: 'team' }), { owner: 'team' });
  assert.throws(() => stringMap(null), { status: 400 });
  assert.throws(() => stringMap({ owner: 1 }), { status: 400 });
  assert.equal(getIcebergErrorCode(new IcebergError('COMMIT_CONFLICT')),
    'COMMIT_CONFLICT');
  assert.equal(getIcebergErrorCode(null), undefined);
  assert.equal(isSQLiteBusy({ errcode: 5 }), true);
  assert.equal(isSQLiteBusy({ errcode: 6 }), true);
  assert.equal(isSQLiteBusy({ errcode: 0x105 }), true);
  assert.equal(isSQLiteBusy({ errcode: '5' }), false);
  assert.equal(isFilesystemNameTooLong({ code: 'ENAMETOOLONG' }), true);
  assert.equal(isFilesystemNameTooLong(new Error('long path')), false);
  assert.equal(isFilesystemNotFound({ code: 'ENOENT' }), true);
  assert.equal(isFilesystemNotFound({ code: 'ENOTDIR' }), true);
  assert.equal(isFilesystemNotFound({ code: 'EACCES' }), false);
  assert.equal(assertLiveResponse instanceof Function, true);
  assert.throws(() => assertLiveResponse(responseCapture()), { status: 500 });

  const statusCases = [
    ['INVALID_ARGUMENT', 400],
    ['INVALID_METADATA', 400],
    ['INVALID_OPERATION', 400],
    ['IDEMPOTENCY_KEY_REUSED', 400],
    ['AUTHENTICATION_FAILED', 401],
    ['ACCESS_DENIED', 403],
    ['CATALOG_NOT_FOUND', 404],
    ['FILE_NOT_FOUND', 404],
    ['COMMIT_CONFLICT', 409],
    ['COMMIT_BASE_REPLACED', 409],
    ['NAMESPACE_NOT_EMPTY', 409],
    ['UNSUPPORTED_FEATURE', 406],
    ['THROTTLED', 429],
    ['DATA_SIZE_LIMIT', 413],
    ['SERVICE_UNAVAILABLE', 503],
    ['TIMEOUT', 504],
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
  const sharedErrorCases = [
    ['DATA_SIZE_LIMIT', 413, 'RequestEntityTooLargeException'],
    ['FILE_NOT_FOUND', 404, 'NotFoundException'],
    ['SCAN_PLAN_NOT_FOUND', 404, 'NoSuchPlanIdException'],
    ['THROTTLED', 429, 'TooManyRequestsException'],
    ['TIMEOUT', 504, 'GatewayTimeoutException'],
  ];
  for (const [code, status, type] of sharedErrorCases) {
    const response = responseCapture();
    sendIcebergError(response, new IcebergError(code));
    assert.equal(response.statusCode, status, code);
    assert.equal(JSON.parse(response.body).error.type, type, code);
  }
  const tooLarge = responseCapture();
  sendIcebergError(
    tooLarge,
    new HttpError(413, 'body limit', undefined, undefined, true),
  );
  assert.equal(tooLarge.headers.connection, 'close');
  assert.equal(tooLarge.shouldKeepAlive, false);
  assert.equal(JSON.parse(tooLarge.body).error.message, 'body limit');
});

test('bounds JSON nesting and checks every string for valid Unicode', () => {
  const escaped = JSON.stringify({
    text: 'braces {} brackets [] slash \\ quote "',
  });
  assert.doesNotThrow(() => assertJsonNestingBounded(escaped));
  assert.doesNotThrow(() => assertJsonNestingBounded(
    `${'['.repeat(128)}0${']'.repeat(128)}`,
  ));
  assert.throws(
    () => assertJsonNestingBounded(
      `${'['.repeat(129)}0${']'.repeat(129)}`,
    ),
    /nesting exceeds maximum depth 128/u,
  );
  assert.doesNotThrow(() => assertValidJsonStrings({
    key: 'valid pair: \ud83d\ude00',
    nested: ['plain text'],
  }));
  assert.throws(
    () => assertValidJsonStrings('unpaired high: \ud800'),
    /valid Unicode/u,
  );
  assert.throws(
    () => assertValidJsonStrings(['unpaired low: \udc00']),
    /valid Unicode/u,
  );
  assert.throws(
    () => assertValidJsonStrings({ ['unpaired key: \ud800']: 'value' }),
    /valid Unicode/u,
  );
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
    createTable() {},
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
  const tableCreation = 'POST /v1/{prefix}/namespaces/{namespace}/tables';
  const tableRegistration = 'POST /v1/{prefix}/namespaces/{namespace}/register';
  assert.ok(fullConfigBody.endpoints.includes(tableCreation));
  assert.ok(!fullConfigBody.endpoints.includes(tableRegistration));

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
  assert.ok(!basicConfigBody.endpoints.includes(tableCreation));
  assert.ok(!basicConfigBody.endpoints.includes(tableRegistration));

  const options = { catalog: featureCatalog };
  featureCatalog.softDeleteTabular = () => {};
  featureCatalog.listDeletedTabularsPage = () => {};
  const endpoints = () => {
    const config = responseCapture();
    sendConfig(config, options);
    return JSON.parse(config.body).endpoints;
  };
  assert.ok(!endpoints().includes(tableRegistration));
  featureCatalog.registerTable = () => {};
  assert.ok(endpoints().includes(tableRegistration));
  options.softDelete = false;
  assert.ok(!endpoints().includes(tableRegistration));
  assert.ok(endpoints().includes(tableCreation));
  delete options.softDelete;
  delete featureCatalog.listDeletedTabularsPage;
  assert.ok(!endpoints().includes(tableCreation));
  assert.ok(!endpoints().includes(tableRegistration));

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
  const reassignedVersion = applyViewCommit(base, [], viewUpdates([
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
  ]));
  assert.deepEqual(
    reassignedVersion.versions.map((version) => version['version-id']),
    [1, 2],
  );
  assert.throws(() => applyViewCommit(base, [], viewUpdates([
    { action: 'add-view-version', 'view-version': initialViewVersion },
    { action: 'set-current-view-version', 'view-version-id': -1 },
  ])), /Cannot select the last added view version/u);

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
    representations: [
      { type: 'sql', dialect: 'ansi', sql: 'SELECT future' },
      { type: 'sql', dialect: 'spark', sql: 'SELECT future' },
    ],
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
