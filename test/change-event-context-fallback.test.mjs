import assert from 'node:assert/strict';
import * as icebergSql from 'iceberg-typescript/catalog-sql';
import test from 'node:test';

test('runs mutations without the optional SQL change-event runner', async () => {
  const originalGet = Reflect.get;
  let intercepted = false;
  Reflect.get = function (target, property, receiver) {
    if (
      target === icebergSql &&
      property === 'runWithCatalogChangeEventContext'
    ) {
      intercepted = true;
      return undefined;
    }
    return originalGet.call(Reflect, target, property, receiver);
  };

  try {
    const { runWithCatalogChangeEventContext } = await import(
      '../dist/catalog/server/change-event-context.js'
    );
    const context = {
      principal: { id: 'test-principal' },
      request: { id: 'test-request', method: 'POST', path: '/v1/tables' },
    };
    assert.equal(
      await runWithCatalogChangeEventContext({
        ...context,
        request: { ...context.request, method: 'GET' },
      }, async () => 'read'),
      'read',
    );
    assert.equal(
      await runWithCatalogChangeEventContext(context, async () => 'saved'),
      'saved',
    );
    assert.equal(intercepted, true);
  } finally {
    Reflect.get = originalGet;
  }
});
