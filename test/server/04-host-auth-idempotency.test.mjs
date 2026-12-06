import { test } from 'node:test';
import { withCatalogLocationLock } from '../../dist/catalog/security.js';

import {
  HttpError,
  assert,
  assertAllowedHost,
  authorizationManagementRoute,
  connect,
  createIdempotencyContext,
  createMetadata,
  createNamespace,
  functionRouteContext,
  icebergServer,
  internalIdempotencyCredentialHeader,
  join,
  namespaceDetailRoute,
  namespacePropertiesRoute,
  namespaceRoute,
  normalizeHost,
  parseIcebergJson,
  pathToFileURL,
  prepareIdempotencyRequest,
  readBody,
  requestFrom,
  responseCapture,
  rm,
  runIdempotentMutation,
  sendHeadersAndWaitForClose,
  startServer,
  stringifyIcebergJson,
  token,
} from './support.mjs';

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
  assert.doesNotThrow(() => assertAllowedHost(requestFor('[::1]'), {}));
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

test('limits repeated failures without blocking another bearer token', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const badAuthorization = 'Bearer invalid-token-one';
  for (let attempt = 0; attempt < 10; attempt++) {
    const response = await fetch(`${app.base}/v1/config`, {
      headers: { authorization: badAuthorization },
    });
    assert.equal(response.status, 401);
  }
  const limited = await fetch(`${app.base}/v1/config`, {
    headers: { authorization: badAuthorization },
  });
  assert.equal(limited.status, 429);

  const separateCredential = await fetch(`${app.base}/v1/config`, {
    headers: { authorization: 'Bearer invalid-token-two' },
  });
  assert.equal(separateCredential.status, 401);

  const valid = await fetch(`${app.base}/v1/config`, {
    headers: app.headers,
  });
  assert.equal(valid.status, 200);
});

test('does not limit requests while authentication is still in flight', async (t) => {
  let releaseAuthentication;
  const authenticationGate = new Promise((resolve) => {
    releaseAuthentication = resolve;
  });
  let authenticateCalls = 0;
  let tenCallsEntered;
  let eleventhCallEntered;
  const tenCalls = new Promise((resolve) => {
    tenCallsEntered = resolve;
  });
  const eleventhCall = new Promise((resolve) => {
    eleventhCallEntered = resolve;
  });
  const app = await startServer({
    authenticate: async () => {
      authenticateCalls += 1;
      if (authenticateCalls === 10) {
        tenCallsEntered();
      }
      if (authenticateCalls === 11) {
        eleventhCallEntered();
      }
      await authenticationGate;
      return undefined;
    },
  });
  t.after(async () => {
    releaseAuthentication();
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const badAuthorization = 'Bearer concurrent-invalid-token';
  const requests = Array.from({ length: 10 }, () => fetch(
    `${app.base}/v1/config`,
    { headers: { authorization: badAuthorization } },
  ));
  await tenCalls;

  const eleventhResponse = fetch(`${app.base}/v1/config`, {
    headers: { authorization: badAuthorization },
  });
  let timeout;
  const outcome = await Promise.race([
    eleventhCall.then(() => 'authenticated'),
    eleventhResponse.then((response) => `response-${response.status}`),
    new Promise((resolve) => {
      timeout = setTimeout(() => resolve('timeout'), 1_000);
    }),
  ]);
  clearTimeout(timeout);
  releaseAuthentication();

  const responses = await Promise.all([...requests, eleventhResponse]);
  assert.equal(outcome, 'authenticated');
  assert.equal(authenticateCalls, 11);
  assert.ok(responses.every((response) => response.status === 401));
});

test('scopes Fetch authentication limits only when a client address is known',
  async (t) => {
    const app = await startServer();
    t.after(async () => {
      await app.server.close();
      await rm(app.directory, { recursive: true, force: true });
    });

    const badAuthorization = 'Bearer fetch-invalid-token';
    const fetchRequest = () => new Request(`${app.base}/v1/config`, {
      headers: { authorization: badAuthorization },
    });
    for (let attempt = 0; attempt < 11; attempt += 1) {
      const response = await app.server.fetch(fetchRequest());
      assert.equal(response.status, 401);
    }

    const clientAddress = '203.0.113.42';
    for (let attempt = 0; attempt < 10; attempt += 1) {
      const response = await app.server.fetch(fetchRequest(), {
        clientAddress,
      });
      assert.equal(response.status, 401);
    }
    const limited = await app.server.fetch(fetchRequest(), { clientAddress });
    assert.equal(limited.status, 429);

    const separateClient = await app.server.fetch(fetchRequest(), {
      clientAddress: '203.0.113.43',
    });
    assert.equal(separateClient.status, 401);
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
      authorize: async () => true,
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
    authorize: ({ resource }) =>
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

test('removes custom grants when a built-in catalog role is deleted', async (t) => {
  const grants = [];
  const same = (left, right) => JSON.stringify(left) === JSON.stringify(right);
  const grantStore = {
    async grant(grant) {
      if (!grants.some((stored) => same(stored, grant))) {
        grants.push(grant);
      }
    },
    async revoke(grant) {
      const index = grants.findIndex((stored) => same(stored, grant));
      if (index < 0) {return false;}
      grants.splice(index, 1);
      return true;
    },
    async apply(changes) {
      for (const grant of changes.deletes) {await this.revoke(grant);}
      for (const grant of changes.writes) {await this.grant(grant);}
    },
    async list(catalogId) {
      return grants.filter((grant) => grant.catalogId === catalogId);
    },
    async listResource({ catalogId, resource }) {
      const values = (await this.list(catalogId)).filter((grant) =>
        same(grant.resource, resource));
      return { grants: values, nextPageToken: null };
    },
    async isAllowed() {
      return false;
    },
  };
  const app = await startServer({
    authorizationManagement: {
      grantStore,
      authorize: async () => true,
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const base = `${app.base}/management/v1/catalog/iceberg`;
  const send = (path, method = 'GET', body) => fetch(`${base}${path}`, {
    method,
    headers: app.headers,
    ...(body !== undefined && { body: JSON.stringify(body) }),
  });
  const role = { 'role-id': 'reused_role' };
  assert.equal((await send('/roles', 'POST', role)).status, 201);
  const accessGrant = {
    subject: { type: 'catalog-role', id: 'reused_role' },
    resource: { type: 'namespace', namespace: ['analytics'] },
    action: 'table.read',
  };
  assert.equal((await send('/grants', 'POST', {
    writes: [accessGrant],
    deletes: [],
  })).status, 204);

  const deleted = await send('/roles/reused_role', 'DELETE');
  assert.equal(deleted.status, 204, await deleted.clone().text());
  assert.equal((await send('/roles', 'POST', role)).status, 201);
  const restoredGrants = await send(
    '/grants?resourceType=namespace&namespace=analytics',
  );
  assert.equal(restoredGrants.status, 200);
  assert.deepEqual((await restoredGrants.json()).grants, []);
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
  const storedTable = (
    config,
    metadataLocation,
    metadata = replayMetadata,
  ) => stringifyIcebergJson({
    metadata,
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
        catalog: {
          name: 'test-catalog',
          warehouse: '/warehouse',
          async loadTable() {
            return {
              metadata: replayMetadata,
              metadataLocation:
                's3://bucket/analytics/events/metadata/v1.json',
            };
          },
        },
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
          catalog: {
            name: 'test-catalog',
            warehouse: '/warehouse',
            async loadTable() {
              return {
                metadata: replayMetadata,
                metadataLocation:
                  's3://bucket/analytics/events/metadata/v1.json',
              };
            },
          },
          loadTableEnrichment: async () => {
            throw new Error('credential replay enrichment failed');
          },
        },
      },
    ), async () => {}),
    { errorType: 'CommitStateUnknownException' },
  );

  const exactSnapshotId = 9_007_199_254_740_993n;
  const exactMetadata = structuredClone(replayMetadata);
  exactMetadata.snapshots = [{
    'snapshot-id': exactSnapshotId,
    'timestamp-ms': 1,
    'sequence-number': 1n,
    'manifest-list':
      's3://bucket/analytics/events/metadata/snap-precise.avro',
    'schema-id': 0,
    summary: { operation: 'append' },
  }];
  exactMetadata['last-sequence-number'] = 1n;
  exactMetadata['current-snapshot-id'] = exactSnapshotId;
  exactMetadata['snapshot-log'] = [{
    'timestamp-ms': 1,
    'snapshot-id': exactSnapshotId,
  }];
  if (exactMetadata.refs?.main) {
    exactMetadata.refs.main['snapshot-id'] = exactSnapshotId;
  }
  const exactMetadataLocation =
    's3://bucket/analytics/events/metadata/v2.json';
  let storedResponse;
  const exactContext = {
    ...idempotentContext,
    idempotency: {
      ...idempotentContext.idempotency,
      store: {
        async run(_request, execute) {
          storedResponse = await execute();
          return storedResponse.clone();
        },
      },
    },
    request: {
      method: 'POST',
      url: '/v1/namespaces/analytics/tables/events',
      headers: { 'x-iceberg-access-delegation': 'vended-credentials' },
    },
    options: {
      catalog: {
        name: 'test-catalog',
        warehouse: '/warehouse',
        async loadTable() {
          return {
            metadata: exactMetadata,
            metadataLocation: exactMetadataLocation,
          };
        },
      },
      async loadStorageCredentials() {
        return [{
          prefix: 's3://bucket/analytics',
          config: { 's3.session-token': 'temporary-precise' },
        }];
      },
    },
    url: new URL(
      'http://catalog/v1/namespaces/analytics/tables/events',
    ),
    response: responseCapture(),
  };
  await runIdempotentMutation(exactContext, async ({ response }) => {
    response.setHeader(
      internalIdempotencyCredentialHeader,
      encodedCredentialRequest,
    );
    response.end(stringifyIcebergJson({
      metadata: exactMetadata,
      config: { owner: 'catalog' },
      'metadata-location': exactMetadataLocation,
      'storage-credentials': [{
        prefix: 's3://bucket/analytics',
        config: { 's3.session-token': 'temporary-original' },
      }],
    }));
  });
  const cachedResponseBody = parseIcebergJson(
    await storedResponse.clone().text(),
  );
  const replayedResponseBody = parseIcebergJson(
    exactContext.response.body.toString(),
  );
  assert.equal(
    cachedResponseBody.metadata.snapshots[0]['snapshot-id'],
    exactSnapshotId,
  );
  assert.equal(
    replayedResponseBody.metadata.snapshots[0]['snapshot-id'],
    exactSnapshotId,
  );
  assert.ok(replayedResponseBody['storage-credentials']);
});

test('keeps an idempotency key while a started catalog commit finishes', async () => {
  let inFlight;
  let storedResponse;
  let executions = 0;
  const store = {
    async run(_request, execute) {
      if (storedResponse) {
        return storedResponse.clone();
      }
      if (inFlight) {
        return await (await inFlight).clone();
      }
      executions += 1;
      inFlight = execute();
      try {
        storedResponse = await inFlight;
        return storedResponse.clone();
      } finally {
        inFlight = undefined;
      }
    },
  };
  const controller = new AbortController();
  const catalog = {};
  let markCommitStarted;
  let finishCommit;
  const commitStarted = new Promise((resolve) => {
    markCommitStarted = resolve;
  });
  const commitGate = new Promise((resolve) => { finishCommit = resolve; });
  const originalContext = {
    signal: controller.signal,
    idempotency: { store, scope: 'catalog', lifetimeMs: 60_000 },
    idempotencyRequest: { key: 'key', fingerprint: 'fingerprint' },
    response: responseCapture(),
    onError(error) { throw error; },
  };
  let retries = 0;
  const first = runIdempotentMutation(originalContext, async ({
    response,
    signal,
  }) => {
    await withCatalogLocationLock(
      catalog,
      signal,
      async () => {
        markCommitStarted();
        await commitGate;
        return { metadataLocation: 'file:///warehouse/events/metadata/v2' };
      },
      undefined,
      'table-commit',
      'exclusive',
      { finishStartedAction: true },
    );
    response.writeHead(200);
    response.end('{"committed":true}');
  });
  await commitStarted;
  controller.abort(new HttpError(504, 'Request timed out'));

  const replayResponse = responseCapture();
  const replay = runIdempotentMutation({
    ...originalContext,
    signal: new AbortController().signal,
    response: replayResponse,
  }, async () => {
    retries += 1;
  });
  let firstFinished = false;
  void first.then(() => { firstFinished = true; });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(firstFinished, false);
  assert.equal(executions, 1);

  finishCommit();
  await Promise.all([first, replay]);
  assert.equal(executions, 1);
  assert.equal(retries, 0);
  assert.equal(replayResponse.statusCode, 200);
  assert.equal(replayResponse.body.toString(), '{"committed":true}');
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
      subject: request.headers.get('authorization')
        ?.replace(/^Bearer\s+/iu, '') ??
        'anonymous',
    }),
    authorize: async () => true,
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
  const renamed = await fetch(`${app.base}/v1/tables/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'retry-table' },
      destination: { namespace: ['analytics'], name: 'renamed-table' },
    }),
  });
  assert.equal(renamed.status, 204);
  const replay = await tableRequest('vended-credentials');
  assert.equal(replay.status, 200);
  assert.equal(
    parseIcebergJson(await replay.text())['storage-credentials'],
    undefined,
  );
  assert.equal(credentialLoads, 1);
  const nonDelegated = await tableRequest(undefined);
  assert.equal(nonDelegated.status, 409);
});

test('does not replay table credentials after the table is renamed', async (t) => {
  const entries = new Map();
  const store = {
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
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
    idempotency: { store },
    loadStorageCredentials: async () => {
      credentialLoads += 1;
      return [{
        prefix: 's3://bucket/analytics',
        config: { 's3.session-token': `temporary-${credentialLoads}` },
      }];
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const headers = {
    ...app.headers,
    'idempotency-key': '0195f866-1234-7abc-8abc-123456789abe',
    'x-iceberg-access-delegation': 'vended-credentials',
  };
  const body = JSON.stringify({
    name: 'events',
    schema: {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
    },
  });
  const create = () => fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers,
    body,
  });
  const first = await create();
  assert.equal(first.status, 200);
  assert.ok(parseIcebergJson(await first.text())['storage-credentials']);
  const renamed = await fetch(`${app.base}/v1/tables/rename`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      source: { namespace: ['analytics'], name: 'events' },
      destination: { namespace: ['analytics'], name: 'renamed' },
    }),
  });
  assert.equal(renamed.status, 204);

  const replay = await create();
  assert.equal(replay.status, 200);
  assert.equal(
    parseIcebergJson(await replay.text())['storage-credentials'],
    undefined,
  );
  assert.equal(credentialLoads, 1);
});
