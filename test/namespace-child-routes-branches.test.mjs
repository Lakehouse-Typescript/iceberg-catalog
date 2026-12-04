import assert from 'node:assert/strict';
import test from 'node:test';
import { namespaceChildRoutes } from
  '../dist/catalog/rest/namespace-child-routes.js';

function context(path, method, catalog = {}) {
  return {
    path,
    request: { method },
    options: { catalog },
  };
}

test('declines unsupported function and table child routes', async () => {
  const namespace = ['sales'];
  const supportedFunctionCatalog = {
    listFunctions() {},
    loadFunction() {},
  };

  assert.equal(await namespaceChildRoutes(context(
    ['namespaces', 'sales', 'functions'],
    'GET',
  ), namespace), false);
  assert.equal(await namespaceChildRoutes(context(
    ['namespaces', 'sales', 'functions'],
    'PATCH',
    supportedFunctionCatalog,
  ), namespace), false);
  assert.equal(await namespaceChildRoutes(context(
    ['namespaces', 'sales', 'tables', 'unsupported'],
    'PATCH',
  ), namespace), false);
});
