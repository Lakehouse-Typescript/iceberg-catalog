import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createAllowAllResourceAuthorizer,
  createResourceAuthorizer,
  isPromiseLike,
} from '../../dist/catalog/server/request-authorization.js';

const identity = { subject: 'user03', roles: ['reader'] };
const table = {
  kind: 'table',
  identifier: { namespace: ['org', 'analytics'], name: 'orders' },
};

function createAuthorizer(options, request = new Request(
  'http://catalog/v1/namespaces/org/analytics/tables/orders',
)) {
  return createResourceAuthorizer(
    { catalog: { name: 'iceberg' }, ...options },
    identity,
    request,
    new AbortController().signal,
    'warehouse',
  );
}

test('maps resources to grants, resolves roles once, and records audit events',
  async () => {
    const checks = [];
    const events = [];
    const callbackChecks = [];
    let roleResolutions = 0;
    const grantStore = {
      async isAllowed(check) {
        checks.push(check);
        return true;
      },
    };
    const catalogRoleStore = {
      async resolveCatalogRoleIds(catalogId, roles) {
        roleResolutions++;
        assert.equal(catalogId, 'iceberg');
        assert.deepEqual(roles, ['reader']);
        return ['catalog-reader'];
      },
    };
    const auditStore = {
      async record(event) {
        events.push(event);
      },
    };
    const authorize = createAuthorizer({
      authorizationManagement: {
        enforceResourceGrants: true,
        grantStore,
        catalogRoleStore,
        auditStore,
      },
      authorize(context) {
        callbackChecks.push(context);
        return true;
      },
    });
    const cases = [
      ['read', { kind: 'catalog' }, 'catalog.read'],
      ['read', { kind: 'namespace', namespace: ['org', 'analytics'] },
        'table.read'],
      ['write', { kind: 'namespace', namespace: ['org', 'analytics'] },
        'namespace.write'],
      ['read', table, 'table.data.read'],
      ['write', table, 'table.data.write'],
      ['read', {
        kind: 'view',
        identifier: { namespace: ['org'], name: 'daily' },
      }, 'view.read'],
      ['write', {
        kind: 'function',
        identifier: { namespace: ['org'], name: 'normalize' },
      }, 'function.write'],
      ['read', {
        kind: 'sql', namespace: ['org', 'analytics'], mode: 'query',
      }, undefined],
    ];

    for (const [action, resource, grantAction] of cases) {
      await authorize(action, resource);
      assert.equal(callbackChecks.at(-1).grantAction, grantAction);
    }

    assert.equal(roleResolutions, 1);
    assert.deepEqual(checks.map(({ action }) => action),
      cases.slice(0, -1).map(([, , action]) => action));
    assert.ok(checks.every((check) =>
      check.catalogRoleIds?.[0] === 'catalog-reader'
    ));
    assert.deepEqual(checks[3].resources, [
      { type: 'catalog' },
      { type: 'namespace', namespace: ['org'] },
      { type: 'namespace', namespace: ['org', 'analytics'] },
      { type: 'table', identifier: table.identifier },
    ]);
    assert.deepEqual(events.map(({ action, outcome }) => [action, outcome]),
      cases.map(([, , action]) => [action ?? 'sql.query', 'allowed']));

    await authorize(
      'read',
      { kind: 'namespace', namespace: ['org', 'analytics'] },
      'namespace.custom-read',
    );
    assert.equal(checks.at(-1).action, 'namespace.custom-read');
    assert.equal(callbackChecks.at(-1).grantAction, 'namespace.custom-read');
  },
);

test('audits denied and failed checks and bypasses grants on management routes',
  async () => {
    const events = [];
    let callbackCalls = 0;
    const grantStore = {
      async isAllowed() {
        return false;
      },
    };
    const auditStore = {
      async record(event) {
        events.push(event);
      },
    };
    const management = {
      enforceResourceGrants: true,
      grantStore,
      auditStore,
    };
    const denied = createAuthorizer({
      authorizationManagement: management,
      authorize() {
        callbackCalls++;
        return true;
      },
    });
    await assert.rejects(
      denied('read', table),
      (error) => error.status === 403,
    );
    assert.equal(callbackCalls, 0);
    assert.equal(events.at(-1).outcome, 'denied');

    const failure = new Error('authorization service unavailable');
    const errored = createAuthorizer({
      authorizationManagement: {
        ...management,
        grantStore: { async isAllowed() { return true; } },
      },
      authorize() {
        throw failure;
      },
    });
    await assert.rejects(errored('read', table), (error) => error === failure);
    assert.equal(events.at(-1).outcome, 'error');

    const managementRequest = new Request(
      'http://catalog/management/v1/audit-events',
    );
    const bypass = createAuthorizer({
      authorizationManagement: management,
      authorize() {
        callbackCalls++;
        return true;
      },
    }, managementRequest);
    await bypass('read', { kind: 'catalog' });
    assert.equal(callbackCalls, 1);
    assert.equal(events.length, 2);
  },
);

test('supports legacy grants and resource grant cleanup decorations', async () => {
  const checks = [];
  const source = {
    type: 'table',
    identifier: { namespace: ['org', 'analytics'], name: 'orders' },
  };
  const destination = {
    type: 'table',
    identifier: { namespace: ['org', 'analytics'], name: 'orders_v2' },
  };
  const grants = [
    { id: 'source', resource: source },
    { id: 'destination', resource: destination },
    { id: 'namespace', resource: { type: 'namespace', namespace: ['org'] } },
  ];
  const revoked = [];
  const granted = [];
  const grantStore = {
    async isAllowed(check) {
      checks.push(check.action);
      return check.action === 'table.read';
    },
    async list() {
      return grants;
    },
    async revoke(grant) {
      revoked.push(grant.id);
      const index = grants.indexOf(grant);
      if (index >= 0) {
        grants.splice(index, 1);
      }
    },
    async grant(grant) {
      granted.push(grant);
      grants.push(grant);
    },
  };
  const authorize = createAuthorizer({
    authorizationManagement: {
      enforceResourceGrants: true,
      grantStore,
    },
    authorize: async () => true,
  });
  await authorize('read', table);
  assert.deepEqual(checks, ['table.data.read', 'table.read']);

  await authorize.removeResourceGrants(source);
  assert.deepEqual(revoked, ['source']);
  grants.push({ id: 'source-again', resource: source });
  await authorize.renameResourceGrants(source, destination);
  assert.deepEqual(revoked, ['source', 'destination', 'source-again']);
  assert.equal(granted.length, 1);
  assert.deepEqual(granted[0].resource, destination);

  const roleChecks = [];
  const roleGrantStore = {
    async isAllowedWithCatalogRoles(check, roles) {
      roleChecks.push([check.action, roles]);
      return check.action === 'table.read';
    },
  };
  const roleAware = createAuthorizer({
    authorizationManagement: {
      enforceResourceGrants: true,
      grantStore: roleGrantStore,
      catalogRoleStore: roleGrantStore,
    },
    authorize: async () => true,
  });
  await roleAware('read', table);
  assert.deepEqual(roleChecks, [
    ['table.data.read', ['reader']],
    ['table.read', ['reader']],
  ]);

  const directCalls = [];
  const directStore = {
    async removeResourceGrants(catalogId, resource) {
      directCalls.push(['remove', catalogId, resource]);
    },
    async renameResourceGrants(catalogId, from, to) {
      directCalls.push(['rename', catalogId, from, to]);
    },
  };
  const allowAll = createAllowAllResourceAuthorizer({
    catalog: { name: 'iceberg' },
    authorizationManagement: { grantStore: directStore },
  }, identity);
  await allowAll('write', table);
  await allowAll.removeResourceGrants(source);
  await allowAll.renameResourceGrants(source, destination);
  assert.deepEqual(directCalls.map(([action, catalogId]) =>
    [action, catalogId]), [
    ['remove', 'iceberg'],
    ['rename', 'iceberg'],
  ]);
  assert.notEqual(directCalls[0][2], source);
});

test('detects promise-like values', () => {
  assert.equal(isPromiseLike(Promise.resolve()), true);
  const thenable = new Proxy({}, { get: () => () => undefined });
  assert.equal(isPromiseLike(thenable), true);
  assert.equal(isPromiseLike(null), false);
  assert.equal(isPromiseLike('value'), false);
});
