import { test } from 'node:test';

import {
  IcebergError,
  assert,
  createNamespace,
  deletedTabularManagementRoute,
  functionRouteContext,
  join,
  mkdir,
  namespaceTableRoute,
  namespaceTablesRoute,
  namespaceViewsRoute,
  pathToFileURL,
  renameViewRoute,
  rm,
  startServer,
  stringifyIcebergJson,
  viewCommitMetadata,
  writeFile,
} from './support.mjs';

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
    async loadView() {
      return {
        metadata: { location: 'file:///warehouse/analytics/view-daily' },
      };
    },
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
    async tableExists() {
      return false;
    },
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

  const pythonTrue = functionRouteContext({}, tablePath, {
    method: 'DELETE',
    url: 'http://catalog/v1/namespaces/analytics/tables/events' +
      '?purgeRequested=True',
  });
  await assert.rejects(
    namespaceTableRoute(pythonTrue.context, namespace),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );
  const pythonFalse = functionRouteContext({
    async tableExists() { return false; },
  }, tablePath, {
    method: 'DELETE',
    url: 'http://catalog/v1/namespaces/analytics/tables/events' +
      '?purgeRequested=False',
  });
  await assert.rejects(
    namespaceTableRoute(pythonFalse.context, namespace),
    { status: 404, errorType: 'NoSuchTableException' },
  );

  const unsupportedDefaultDrop = functionRouteContext({
    async dropTable() {
      return true;
    },
  }, tablePath, { method: 'DELETE' });
  await assert.rejects(
    namespaceTableRoute(unsupportedDefaultDrop.context, namespace),
    { status: 406, errorType: 'UnsupportedOperationException' },
  );

  const defaultSoftDeleted = [];
  const defaultSoftDelete = functionRouteContext({
    async listTableLocations() {
      return [{
        identifier: { namespace, name: 'events' },
        location: '/warehouse/analytics/table-events',
      }];
    },
    async softDeleteTabular(...args) {
      defaultSoftDeleted.push(args);
      return { id: 'deleted-table' };
    },
  }, tablePath, { method: 'DELETE' });
  await namespaceTableRoute(defaultSoftDelete.context, namespace);
  assert.equal(defaultSoftDelete.response.status, 204);
  assert.deepEqual(defaultSoftDeleted[0].slice(0, 2), [
    { namespace, name: 'events' },
    'table',
  ]);
  assert.equal(
    defaultSoftDeleted[0][4],
    '/warehouse/analytics/table-events',
  );

  const softDeleted = [];
  const softDeleteTable = functionRouteContext({
    async loadTable() {
      return {
        metadata: { location: '/warehouse/analytics/events' },
        metadataLocation:
          '/warehouse/analytics/events/metadata/v1.metadata.json',
      };
    },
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
  }, [...viewsPath, 'daily'], { method: 'DELETE' });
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
      serverOptions: options.serverOptions ?? {
        authorizationManagement: { async authorize() { return true; } },
      },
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
      async listDeletedTabularsPage() {
        return { values: [], nextPageToken: null };
      },
      async restoreDeletedTabular() { return false; },
    }, '/deleted-1/undrop', { method: 'POST' }).context),
    { status: 404 },
  );
  const restored = route({
    async loadNamespace() { return {}; },
    async listDeletedTabularsPage() {
      return {
        values: [{
          id: 'deleted-1',
          type: 'table',
          identifier: { namespace: ['analytics'], name: 'events' },
          location: 'file:///warehouse/analytics/events',
          metadataLocation:
            'file:///warehouse/analytics/events/metadata/v1.json',
          deletedAt: 0,
          expiresAt: 1_000,
        }],
        nextPageToken: null,
      };
    },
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
  const missingManagementCallback = route({
    async listDeletedTabularsPage() {
      assert.fail('missing management authorization must deny before listing');
    },
  }, '', { serverOptions: { authorizationManagement: false } });
  await assert.rejects(
    deletedTabularManagementRoute(missingManagementCallback.context),
    { status: 403 },
  );
});
