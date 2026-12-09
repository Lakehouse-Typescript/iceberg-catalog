import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import * as icebergMaintenance from 'iceberg-typescript/maintenance';
import { PostgreSQLCatalog } from 'iceberg-typescript/catalog-sql';
import {
  runPostgreSQLCatalogMaintenanceWorker,
  runSQLiteCatalogMaintenanceWorker,
  scopedMaintenanceCatalog,
  scopedMaintenanceFileIO,
} from '../dist/catalog/maintenance.js';

const cleanupError = /Maintenance could not validate delete locations/u;

test('scopes maintenance FileIO deletes to approved table files', async () => {
  const calls = [];
  const scope = new AsyncLocalStorage();
  const approved = new Set([
    '/approved/table',
    '/approved/table/a.parquet',
    '/approved/table/b.parquet',
    '/approved/table/async.parquet',
  ]);
  const fileIO = {
    label: 'target',
    mode: 'read-only',
    read(path) {
      return `${this.label}:${path}`;
    },
    delete(path) {
      calls.push(['delete', path]);
      return 'deleted';
    },
    deleteFiles(paths) {
      calls.push(['deleteFiles', paths]);
      return paths.length;
    },
    deletePrefix(path) {
      calls.push(['deletePrefix', path]);
      return 'deleted-prefix';
    },
    deleteFileIfUnchanged(file) {
      calls.push(['deleteFileIfUnchanged', file]);
      return true;
    },
  };
  const wrapped = scopedMaintenanceFileIO(fileIO, scope);
  const check = async (path) => approved.has(path);

  assert.equal(wrapped.mode, 'read-only');
  assert.equal(await wrapped.read('manifest'), 'target:manifest');
  assert.equal(await scope.run(check, () => wrapped.delete(
    '/approved/table/a.parquet',
  )), 'deleted');
  assert.equal(await scope.run(check, () => wrapped.deleteFiles([
    '/approved/table/a.parquet',
    '/approved/table/b.parquet',
  ])), 2);
  assert.equal(await scope.run(check, () => wrapped.deleteFiles({
    async *[Symbol.asyncIterator]() {
      yield '/approved/table/async.parquet';
    },
  })), 1);
  assert.equal(await wrapped.deleteFiles([]), 0);
  assert.equal(await scope.run(check, () => wrapped.deletePrefix(
    '/approved/table',
  )), 'deleted-prefix');
  assert.equal(await scope.run(check, () => wrapped.deleteFileIfUnchanged({
    path: '/approved/table/a.parquet',
    version: 'v1',
  })), true);
  assert.equal(calls.length, 6);
  assert.deepEqual(calls[1], [
    'deleteFiles',
    ['/approved/table/a.parquet', '/approved/table/b.parquet'],
  ]);

  await assert.rejects(
    wrapped.delete('/approved/table/a.parquet'),
    cleanupError,
  );
  await assert.rejects(wrapped.delete(12), cleanupError);
  await assert.rejects(
    scope.run(
      async () => false,
      () => wrapped.delete('/approved/table/a.parquet'),
    ),
    /outside the approved location/u,
  );
  await assert.rejects(wrapped.deleteFiles(12), cleanupError);
  await assert.rejects(
    scope.run(
      check,
      () => wrapped.deleteFiles(['/approved/table/a.parquet', 4]),
    ),
    /could not validate a delete location/u,
  );
  await assert.rejects(
    scope.run(check, () => wrapped.deleteFiles({
      async *[Symbol.asyncIterator]() {
        yield 4;
      },
    })),
    /could not validate a delete location/u,
  );
  await assert.rejects(
    scope.run(check, () => wrapped.deleteFileIfUnchanged(null)),
    cleanupError,
  );
  await assert.rejects(
    scope.run(check, () => wrapped.deletePrefix({ path: '/approved/table' })),
    cleanupError,
  );
});

test('validates table handles and scopes supported maintenance methods', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-maintenance-guard-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const tableRoot = join(directory, 'table');
  const file = pathToFileURL(join(tableRoot, 'data.parquet')).href;
  const scope = new AsyncLocalStorage();
  const methodNames = [
    'compact',
    'expireSnapshots',
    'removeOrphanFiles',
    'rewriteManifests',
    'rewritePositionDeleteFiles',
    'convertEqualityDeletes',
    'removeDanglingDeletes',
  ];
  const table = {
    metadata: { location: pathToFileURL(tableRoot).href },
    unavailableMaintenanceMethod: 7,
    ordinary() {
      return this === table;
    },
  };
  for (const name of methodNames) {
    table[name] = function maintenanceMethod() {
      return scope.getStore();
    };
  }
  const catalog = {
    warehouse: directory,
    value: 10,
    describe() {
      return this === catalog;
    },
    async loadTable(identifier) {
      assert.deepEqual(identifier, {
        namespace: ['analytics'],
        name: 'events',
      });
      return table;
    },
    purgeExpiredDeletedTabulars() {
      return scope.getStore();
    },
  };
  const wrapped = scopedMaintenanceCatalog(catalog, scope);

  assert.equal(wrapped.value, 10);
  assert.equal(wrapped.describe(), true);
  const purgeChecker = wrapped.purgeExpiredDeletedTabulars();
  assert.equal(typeof purgeChecker, 'function');
  assert.equal(await purgeChecker(file, true), true);

  const tableProxy = await wrapped.loadTable({
    namespace: ['analytics'],
    name: 'events',
  });
  assert.equal(tableProxy.unavailableMaintenanceMethod, 7);
  assert.equal(tableProxy.ordinary(), true);
  for (const name of methodNames) {
    const checker = tableProxy[name]();
    assert.equal(typeof checker, 'function', name);
    assert.equal(await checker(file, true), true, name);
  }

  for (const invalid of [
    null,
    { metadata: null },
    { metadata: { location: '' } },
  ]) {
    const invalidCatalog = scopedMaintenanceCatalog({
      warehouse: directory,
      async loadTable() {
        return invalid;
      },
    }, scope);
    await assert.rejects(
      invalidCatalog.loadTable({ namespace: ['analytics'], name: 'events' }),
      /Maintenance table (handle is invalid|has no storage root)/u,
    );
  }

  const noLoader = scopedMaintenanceCatalog({
    warehouse: directory,
    loadTable: undefined,
  }, scope);
  assert.equal(noLoader.loadTable, undefined);
});

test('handles unavailable, failing, and PostgreSQL maintenance ' +
  'workers', async (t) => {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-maintenance-worker-'),
  );
  t.after(() => rm(directory, { recursive: true, force: true }));
  const originalGet = Reflect.get;
  const originalOpen = Object.getOwnPropertyDescriptor(
    PostgreSQLCatalog,
    'open',
  );
  const failure = new Error('worker failed');
  let selectedRunner;
  let postgresRuns = 0;
  Object.defineProperty(PostgreSQLCatalog, 'open', {
    configurable: true,
    value: async () => ({}),
  });
  Reflect.get = (target, property, receiver) => {
    if (
      target === icebergMaintenance &&
      property === 'runCatalogMaintenanceWorker'
    ) {
      return selectedRunner;
    }
    if (
      target === icebergMaintenance &&
      property === 'runDeletedTabularPurgeWorker'
    ) {
      return undefined;
    }
    return receiver === undefined
      ? originalGet(target, property)
      : originalGet(target, property, receiver);
  };

  try {
    selectedRunner = undefined;
    await assert.rejects(
      runSQLiteCatalogMaintenanceWorker({
        database: join(directory, 'catalog.sqlite'),
        warehouse: join(directory, 'warehouse'),
      }),
      { icebergCode: 'UNSUPPORTED_FEATURE' },
    );

    selectedRunner = async () => { throw failure; };
    await assert.rejects(
      runSQLiteCatalogMaintenanceWorker({
        database: join(directory, 'catalog.sqlite'),
        warehouse: join(directory, 'warehouse'),
      }),
      (error) => error === failure,
    );

    selectedRunner = async (catalog, options) => {
      assert.equal(typeof catalog, 'object');
      assert.ok(options.signal instanceof AbortSignal);
      postgresRuns += 1;
    };
    await runPostgreSQLCatalogMaintenanceWorker({
      pool: {},
      warehouse: join(directory, 'postgres-warehouse'),
    });
    assert.equal(postgresRuns, 1);
  } finally {
    Reflect.get = originalGet;
    if (originalOpen) {
      Object.defineProperty(PostgreSQLCatalog, 'open', originalOpen);
    } else {
      Reflect.deleteProperty(PostgreSQLCatalog, 'open');
    }
  }
  },
);
