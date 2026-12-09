import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { AsyncLocalStorage } from 'node:async_hooks';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/catalog-sql';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  assertStorageDoesNotOverlapConfigured,
  assertStorageLocationAllowed,
  assertWarehouseRootsDoNotOverlap,
  createPostgreSQLWarehouseResolver,
  createSQLiteWarehouseResolver,
  guardWarehouseRegistry,
} from '../dist/catalog/multi-backend-helpers.js';

test('checks allowed warehouse roots and guards dynamic warehouse creation',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-warehouse-guard-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const configured = join(directory, 'configured');
    const dynamic = join(directory, 'dynamic');

    await assertWarehouseRootsDoNotOverlap({});
    await assertWarehouseRootsDoNotOverlap({
      one: { warehouse: configured },
    });
    await assertWarehouseRootsDoNotOverlap({
      one: { warehouse: configured },
      two: { warehouse: dynamic },
    });
    await assert.rejects(assertWarehouseRootsDoNotOverlap({
      one: { warehouse: configured },
      nested: { warehouse: join(configured, 'nested') },
    }), /storage roots .* overlap/u);

    await assertStorageLocationAllowed(dynamic, [directory]);
    await assert.rejects(
      assertStorageLocationAllowed(join(directory, 'outside'), []),
      /outside the configured roots/u,
    );
    await assert.rejects(
      assertStorageLocationAllowed(join(directory, 'outside'), [configured]),
      /outside the configured roots/u,
    );
    await assert.rejects(
      assertStorageLocationAllowed(
        's3://bucket/dynamic?version=1',
        ['s3://bucket'],
      ),
      /outside its table location/u,
    );
    await assertStorageDoesNotOverlapConfigured(dynamic, {
      primary: { warehouse: configured },
    });
    await assertStorageDoesNotOverlapConfigured(dynamic, {});
    await assert.rejects(
      assertStorageDoesNotOverlapConfigured(join(configured, 'nested'), {
        primary: { warehouse: configured },
      }),
      /overlaps configured warehouse "primary"/u,
    );

    const created = [];
    const registry = {
      async createWarehouse(warehouse) {
        created.push(warehouse);
        return warehouse;
      },
      resolveWarehouse(reference) {
        assert.equal(this, registry);
        return reference;
      },
    };
    const guarded = guardWarehouseRegistry(
      registry,
      [configured],
      [directory],
      new Set(['primary']),
      new Set(['primary-catalog']),
    );
    const accepted = {
      id: 'dynamic',
      storageLocation: dynamic,
    };
    assert.equal(await guarded.createWarehouse(accepted), accepted);
    assert.deepEqual(created, [accepted]);
    assert.equal(
      await guarded.resolveWarehouse('bound-method'),
      'bound-method',
    );
    await assert.rejects(guarded.createWarehouse({
      id: 'outside',
      storageLocation: '/outside/root',
    }), /outside the configured roots/u);
    await assert.rejects(guarded.createWarehouse({
      id: 'primary',
      storageLocation: dynamic,
    }), /conflicts with a configured warehouse/u);
    await assert.rejects(guarded.createWarehouse({
      id: 'primary-catalog',
      storageLocation: dynamic,
    }), /conflicts with a configured warehouse/u);
    await assert.rejects(guarded.createWarehouse({
      id: 'overlapping',
      storageLocation: join(configured, 'nested'),
    }), /overlaps a configured warehouse/u);
    const noIdWarehouse = { storageLocation: dynamic };
    assert.equal(await guardWarehouseRegistry(
      registry,
      [],
      [directory],
      new Set(),
      new Set(),
    ).createWarehouse(noIdWarehouse), noIdWarehouse);
  },
);

test('resolves active SQLite and PostgreSQL warehouses by ID and catalog name',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-warehouse-resolver-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const warehouse = {
      id: 'dynamic-1',
      projectId: 'project-1',
      name: 'dynamic',
      status: 'active',
      storageLocation: join(directory, 'dynamic'),
      catalogName: 'dynamic-catalog',
      createdAt: 1,
    };
    const inactive = { ...warehouse, id: 'inactive-1', status: 'inactive' };
    const registry = {
      async getWarehouse(id) {
        return id === 'inactive-1' ? inactive : undefined;
      },
      async resolveWarehouse(reference) {
        return reference === 'dynamic-1' ? warehouse : undefined;
      },
      async listProjects() {
        return [{ id: 'project-1', name: 'test', createdAt: 1 }];
      },
      async listWarehouses(projectId) {
        assert.equal(projectId, 'project-1');
        return [warehouse];
      },
    };
    const allowed = [];
    const serverOptions = { logger: () => {} };
    const sqliteResolver = createSQLiteWarehouseResolver({
      registry,
      database: join(directory, 'catalog.sqlite'),
      busyTimeoutMs: 500,
      fileIO: localFileIO,
      serverOptions,
      authorizationManagement: false,
      async assertStorageLocation(location) {
        allowed.push(location);
      },
    });

    assert.equal(await sqliteResolver('inactive-1'), undefined);
    assert.equal(await sqliteResolver('missing catalog'), undefined);
    const byId = await sqliteResolver('dynamic-1');
    assert.equal(byId?.id, 'dynamic-1');
    const byCatalogName = await sqliteResolver('dynamic-catalog');
    assert.equal(byCatalogName?.id, 'dynamic-1');
    assert.equal(await sqliteResolver('missing-catalog'), undefined);

    const postgresResolverWithoutWarehouse = createPostgreSQLWarehouseResolver({
      registry,
      pool: {},
      fileIO: localFileIO,
      serverOptions,
      authorizationManagement: false,
      async assertStorageLocation() {},
    });
    assert.equal(
      await postgresResolverWithoutWarehouse('inactive-1'),
      undefined,
    );
    assert.equal(
      await postgresResolverWithoutWarehouse('missing catalog'),
      undefined,
    );

    const sqliteOptions = await byId.load();
    assert.equal(sqliteOptions.closeCatalog, true);
    assert.deepEqual(sqliteOptions.scanPlanning, {});
    assert.equal(sqliteOptions.catalog.name, 'dynamic-catalog');
    assert.deepEqual(allowed, [warehouse.storageLocation]);
    await sqliteOptions.snapshotValidationCache?.close();
    sqliteOptions.catalog.close();

    const originalOpen = Object.getOwnPropertyDescriptor(
      PostgreSQLCatalog,
      'open',
    );
    let opened;
    const postgresCatalog = {
      name: 'dynamic-catalog',
      warehouse: warehouse.storageLocation,
      async dropTable() {
        return false;
      },
      async listNamespaces() {
        return [];
      },
    };
    Object.defineProperty(PostgreSQLCatalog, 'open', {
      configurable: true,
      value: async (pool, options) => {
        opened = { pool, options };
        return postgresCatalog;
      },
    });
    try {
      const pool = {
        async query() {
          throw new Error('cache database is unavailable');
        },
        async connect() {
          throw new Error('database is unavailable');
        },
      };
      const postgresResolver = createPostgreSQLWarehouseResolver({
        registry,
        pool,
        fileIO: localFileIO,
        serverOptions,
        authorizationManagement: false,
        async assertStorageLocation(location) {
          allowed.push(location);
        },
      });
      const resolution = await postgresResolver('dynamic-1');
      assert.equal(resolution?.id, 'dynamic-1');
      const postgresOptions = await resolution.load();
      assert.equal(opened.options.name, 'dynamic-catalog');
      assert.equal(opened.options.fileIO, localFileIO);
      assert.equal(postgresOptions.closeCatalog, false);
      assert.deepEqual(postgresOptions.scanPlanning, {});
      assert.equal(postgresOptions.catalog.name, postgresCatalog.name);
      assert.equal(typeof postgresOptions.catalogLocationLock, 'function');
      assert.equal(typeof postgresOptions.catalogLocationLockSet, 'function');
      assert.deepEqual(allowed, [
        warehouse.storageLocation,
        warehouse.storageLocation,
      ]);
    } finally {
      if (originalOpen) {
        Object.defineProperty(PostgreSQLCatalog, 'open', originalOpen);
      } else {
        Reflect.deleteProperty(PostgreSQLCatalog, 'open');
      }
    }
  },
);

test('cleans up catalogs when dynamic warehouse options fail to prepare',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-warehouse-setup-failure-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const warehouse = {
      id: 'dynamic-1',
      projectId: 'project-1',
      name: 'dynamic',
      status: 'active',
      storageLocation: join(directory, 'dynamic'),
      catalogName: 'dynamic-catalog',
      createdAt: 1,
    };
    const registry = {
      async getWarehouse(id) {
        return id === warehouse.id ? warehouse : undefined;
      },
      async resolveWarehouse() { return undefined; },
      async listProjects() { return []; },
    };
    const setupFailure = new Error('server options failed to prepare');
    const serverOptions = {
      logger() {},
      get scanPlanning() { throw setupFailure; },
    };

    const originalSQLiteOpen = Object.getOwnPropertyDescriptor(
      SQLiteCatalog,
      'open',
    );
    let sqliteCloseCalls = 0;
    Object.defineProperty(SQLiteCatalog, 'open', {
      configurable: true,
      value: async (_database, options) => ({
        name: options.name,
        warehouse: options.warehouse,
        async close() { sqliteCloseCalls += 1; },
      }),
    });
    try {
      const sqliteResolver = createSQLiteWarehouseResolver({
        registry,
        database: join(directory, 'dynamic.sqlite'),
        busyTimeoutMs: 500,
        fileIO: localFileIO,
        serverOptions,
        authorizationManagement: false,
        async assertStorageLocation() {},
      });
      const sqliteResolution = await sqliteResolver(warehouse.id);
      assert.ok(sqliteResolution);
      await assert.rejects(sqliteResolution.load(), (error) =>
        error === setupFailure);
      assert.equal(sqliteCloseCalls, 1);
    } finally {
      if (originalSQLiteOpen) {
        Object.defineProperty(SQLiteCatalog, 'open', originalSQLiteOpen);
      } else {
        Reflect.deleteProperty(SQLiteCatalog, 'open');
      }
    }

    const originalPostgreSQLOpen = Object.getOwnPropertyDescriptor(
      PostgreSQLCatalog,
      'open',
    );
    Object.defineProperty(PostgreSQLCatalog, 'open', {
      configurable: true,
      value: async (_pool, options) => ({
        name: options.name,
        warehouse: options.warehouse,
      }),
    });
    try {
      const postgresResolver = createPostgreSQLWarehouseResolver({
        registry,
        pool: {
          async query() { throw new Error('cache database unavailable'); },
          async connect() { throw new Error('database unavailable'); },
        },
        lockScope: new AsyncLocalStorage(),
        fileIO: localFileIO,
        serverOptions,
        authorizationManagement: false,
        async assertStorageLocation() {},
      });
      const postgresResolution = await postgresResolver(warehouse.id);
      assert.ok(postgresResolution);
      await assert.rejects(postgresResolution.load(), (error) =>
        error === setupFailure);
    } finally {
      if (originalPostgreSQLOpen) {
        Object.defineProperty(
          PostgreSQLCatalog,
          'open',
          originalPostgreSQLOpen,
        );
      } else {
        Reflect.deleteProperty(PostgreSQLCatalog, 'open');
      }
    }
  });
