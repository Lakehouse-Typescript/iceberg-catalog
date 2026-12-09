import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { dropAuthorizedSqlTable } from '../dist/catalog/sql/authorized-drop.js';

const identifier = { namespace: ['analytics'], name: 'events' };

function sqlTable(location) {
  return {
    metadata: {
      location,
      'format-version': 2,
      snapshots: [],
      properties: {},
    },
    metadataLocation: `${location}/metadata/v1.json`,
    scanColumns() {},
  };
}

async function withWarehouse(run) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-authorized-drop-'));
  try {
    const warehouse = join(directory, 'warehouse');
    await run({
      warehouse,
      location: pathToFileURL(join(warehouse, 'analytics', 'events')).href,
    });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

function dropOptions({
  catalog,
  backend,
  softDelete,
  options,
  signal = new AbortController().signal,
  lockSet,
  authorize = async () => {},
}) {
  return dropAuthorizedSqlTable(
    catalog,
    backend,
    authorize,
    async () => {},
    undefined,
    lockSet,
    softDelete,
    signal,
    identifier,
    options,
  );
}

test('rejects SQL drops without location reservation support', async () => {
  await withWarehouse(async ({ warehouse, location }) => {
    const table = sqlTable(location);
    const calls = [];
    const catalog = {
      async loadTable() {
        return table;
      },
      async dropTable(...args) {
        calls.push(args);
        return calls.length === 1;
      },
    };
    const backend = { warehouse };

    await assert.rejects(
      dropOptions({
        catalog,
        backend,
        softDelete: false,
        options: false,
      }),
      { status: 406 },
    );
    await assert.rejects(
      dropOptions({ catalog, backend, options: {} }),
      { status: 406 },
    );
    assert.deepEqual(calls, []);
  });
});

test('reports missing purge support and incomplete SQL table metadata', async () => {
  await withWarehouse(async ({ warehouse }) => {
    const catalog = {
      async loadTable() {
        return {};
      },
      async dropTable() {
        return true;
      },
    };
    const backend = { warehouse };

    await assert.rejects(
      dropOptions({ catalog, backend, options: { purge: true } }),
      { status: 406 },
    );
    await assert.rejects(
      dropOptions({
      catalog: { ...catalog, async loadTable() { return {}; } },
        backend: {
          warehouse,
          async purgeTableScoped() { return true; },
        },
        options: { purge: true },
      }),
      { status: 503 },
    );
  });
});

test('retries scoped purge after a location change and returns its result', async () => {
  await withWarehouse(async ({ warehouse, location }) => {
    const movedLocation = `${location}-moved`;
    const locations = [location, movedLocation, movedLocation, movedLocation];
    const purges = [];
    const catalog = {
      async loadTable() {
        return sqlTable(locations.shift());
      },
      async dropTable() {
        return true;
      },
    };
    const backend = {
      warehouse,
      async purgeTableScoped(...args) {
        purges.push(args);
        return false;
      },
    };

    assert.equal(await dropOptions({
      catalog,
      backend,
      options: { purge: true },
    }), false);
    assert.equal(purges.length, 1);
    assert.equal(purges[0][1], movedLocation);
  });
});

test('removes table grants after a successful scoped purge', async () => {
  await withWarehouse(async ({ warehouse, location }) => {
    const removed = [];
    const authorize = async () => {};
    authorize.removeResourceGrants = async (resource) => {
      removed.push(resource);
    };
    const catalog = {
      async loadTable() {
        return sqlTable(location);
      },
      async dropTable() {
        return true;
      },
    };
    const backend = {
      warehouse,
      async purgeTableScoped() {
        return true;
      },
    };

    assert.equal(await dropOptions({
      catalog,
      backend,
      options: { purge: true },
      authorize,
    }), true);
    assert.deepEqual(removed, [{ type: 'table', identifier }]);
  });
});

test('rejects a purge after three consecutive location changes', async () => {
  await withWarehouse(async ({ warehouse, location }) => {
    let loads = 0;
    const catalog = {
      async loadTable() {
        loads += 1;
        return sqlTable(loads % 2 === 1 ? location : `${location}-moved`);
      },
      async dropTable() {
        return true;
      },
    };
    const backend = {
      warehouse,
      async purgeTableScoped() {
        return true;
      },
    };

    await assert.rejects(
      dropOptions({ catalog, backend, options: { purge: true } }),
      { status: 409 },
    );
    assert.equal(loads, 6);
  });
});

test('reports unsupported and invalid recoverable-deletion settings', async () => {
  await withWarehouse(async ({ warehouse, location }) => {
    const catalog = {
      async loadTable() {
        return sqlTable(location);
      },
      async dropTable() {
        return true;
      },
    };
    const backend = { warehouse };

    await assert.rejects(
      dropOptions({
        catalog,
        backend,
        softDelete: { retentionMs: 100 },
        options: {},
      }),
      { status: 406 },
    );
    await assert.rejects(
      dropOptions({
        catalog,
        backend: { ...backend, async softDeleteTabular() {} },
        softDelete: { retentionMs: Number.MAX_VALUE },
        options: {},
      }),
      { status: 400 },
    );
  });
});

test('returns false when soft deletion reports no retained record', async () => {
  await withWarehouse(async ({ warehouse, location }) => {
    let calls = 0;
    const catalog = {
      async loadTable() {
        return sqlTable(location);
      },
      async dropTable() {
        return true;
      },
    };
    const backend = {
      warehouse,
      async softDeleteTabular() {
        calls += 1;
        return undefined;
      },
    };
    const lockRequests = [];

    assert.equal(await dropOptions({
      catalog,
      backend,
      softDelete: { retentionMs: 100 },
      options: {},
      lockSet: async (_signal, action, requests) => {
        lockRequests.push(requests);
        return action();
      },
    }), false);
    assert.equal(calls, 1);
    assert.ok(lockRequests[0].length > 0);
  });
});

test('retries recoverable deletion after a location change', async () => {
  await withWarehouse(async ({ warehouse, location }) => {
    const movedLocation = `${location}-moved`;
    const locations = [location, movedLocation, movedLocation, movedLocation];
    const deletions = [];
    const catalog = {
      async loadTable() {
        return sqlTable(locations.shift());
      },
      async dropTable() {
        return true;
      },
    };
    const backend = {
      warehouse,
      async softDeleteTabular(...args) {
        deletions.push(args);
        return { id: 'deleted' };
      },
    };

    assert.equal(await dropOptions({
      catalog,
      backend,
      softDelete: { retentionMs: 100 },
      options: {},
    }), true);
    assert.equal(deletions.length, 1);
    assert.equal(deletions[0][4], movedLocation);
  });
});

test('rejects recoverable deletion after three consecutive location changes', async () => {
  await withWarehouse(async ({ warehouse, location }) => {
    let loads = 0;
    const catalog = {
      async loadTable() {
        loads += 1;
        return sqlTable(loads % 2 === 1 ? location : `${location}-moved`);
      },
      async dropTable() {
        return true;
      },
    };
    const backend = {
      warehouse,
      async softDeleteTabular() {
        return { id: 'deleted' };
      },
    };

    await assert.rejects(
      dropOptions({
        catalog,
        backend,
        softDelete: { retentionMs: 100 },
        options: {},
      }),
      { status: 409 },
    );
    assert.equal(loads, 6);
  });
});
