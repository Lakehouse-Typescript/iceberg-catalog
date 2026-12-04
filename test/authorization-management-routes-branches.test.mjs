import assert from 'node:assert/strict';
import test from 'node:test';
import {
  authorizationManagementRoute,
} from '../dist/catalog/rest/authorization-management.js';
import { rm, startServer } from './server/support.mjs';

function context(pathname, method, management = {}) {
  return {
    request: { ...(method !== undefined && { method }) },
    response: {
      statusCode: 200,
      headersSent: false,
      shouldKeepAlive: true,
      setHeader() {},
      writeHead() {},
      end() {},
    },
    url: new URL(pathname, 'http://catalog.test'),
    options: {
      catalog: { name: 'primary' },
      authorizationManagement: management,
    },
    principal: { subject: 'test-user' },
    authorize: async () => {},
    signal: new AbortController().signal,
  };
}

test('routes only supported authorization management paths and methods',
  async () => {
    const cases = [
      ['/other/v1/project', 'GET', false],
      ['/management/v2/project', 'GET', false],
      ['/management/v1/audit-events', undefined, true],
      ['/management/v1/audit-events', 'POST', false],
      ['/management/v1/project', 'GET', true],
      ['/management/v1/project', 'POST', true],
      ['/management/v1/project', 'DELETE', false],
      ['/management/v1/project/p1', 'GET', true],
      ['/management/v1/project/p1', 'PUT', false],
      ['/management/v1/project/p1/rename', 'POST', true],
      ['/management/v1/project/p1/rename', 'GET', false],
      ['/management/v1/project/p1/warehouse', 'GET', true],
      ['/management/v1/project/p1/warehouse', 'POST', true],
      ['/management/v1/project/p1/unrecognized', 'GET', false],
      ['/management/v1/project/p1/warehouse/w1', 'GET', false],
      ['/management/v1/warehouse', 'GET', true],
      ['/management/v1/warehouse', 'POST', true],
      ['/management/v1/warehouse/w1', 'GET', true],
      ['/management/v1/warehouse/w1', 'DELETE', false],
      ['/management/v1/warehouse/w1/rename', 'POST', true],
      ['/management/v1/warehouse/w1/activate', 'POST', true],
      ['/management/v1/warehouse/w1/deactivate', 'POST', true],
      ['/management/v1/warehouse/w1/other', 'POST', false],
      ['/management/v1/warehouse/w1/rename/extra', 'POST', false],
      ['/management/v1/catalog', 'GET', false],
      ['/management/v1/catalog/c1/grants', 'GET', true],
      ['/management/v1/catalog/c1/grants', 'POST', true],
      ['/management/v1/catalog/c1/grants', 'DELETE', false],
      ['/management/v1/catalog/c1/roles', 'GET', true],
      ['/management/v1/catalog/c1/roles', 'POST', true],
      ['/management/v1/catalog/c1/roles/r1', 'GET', true],
      ['/management/v1/catalog/c1/roles/r1', 'PUT', true],
      ['/management/v1/catalog/c1/roles/r1', 'DELETE', true],
      ['/management/v1/catalog/c1/roles/r1', 'PATCH', false],
      ['/management/v1/catalog/c1/roles/r1/bindings', 'GET', true],
      ['/management/v1/catalog/c1/roles/r1/bindings', 'POST', true],
      ['/management/v1/catalog/c1/roles/r1/bindings', 'PUT', false],
      ['/management/v1/catalog/c1/roles/r1/bindings/b1', 'DELETE', true],
      ['/management/v1/catalog/c1/roles/r1/bindings/b1', 'GET', false],
      ['/management/v1/catalog/c1/roles/r1/other/b1', 'DELETE', false],
    ];

    for (const [pathname, method, matches] of cases) {
      const request = authorizationManagementRoute(
        context(pathname, method),
      );
      if (matches) {
        await assert.rejects(request, { status: 503 }, pathname);
      } else {
        assert.equal(await request, false, `${method} ${pathname}`);
      }
    }
  });

test('reports which authorization management store is missing', async () => {
  const stores = [
    {},
    { registry: {} },
    { registry: {}, grantStore: {} },
    { registry: {}, grantStore: {}, catalogRoleStore: {} },
  ];
  for (const management of stores) {
    await assert.rejects(
      authorizationManagementRoute(
        context('/management/v1/project', 'GET', management),
      ),
      { status: 503 },
    );
  }

  assert.equal(
    await authorizationManagementRoute(context(
      '/management/v1/project',
      'GET',
      false,
    )),
    false,
  );
});

test('denies management writes when no management authorization callback exists',
  async (t) => {
    const app = await startServer({ authorizationManagement: {} });
    t.after(async () => {
      await app.server.close();
      await rm(app.directory, { recursive: true, force: true });
    });

    const response = await fetch(
      `${app.base}/management/v1/catalog/iceberg/grants`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify({ writes: [], deletes: [] }),
      },
    );
    assert.equal(response.status, 403);
  });
