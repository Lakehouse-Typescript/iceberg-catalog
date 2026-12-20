import assert from 'node:assert/strict';
import {
  createAuthorizationManagementStoreFixtures,
} from './authorization-fixtures.mjs';
import { AsyncLocalStorage } from 'node:async_hooks';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import * as icebergSql from 'iceberg-typescript/catalog-sql';
import { PostgreSQLCatalog } from 'iceberg-typescript/catalog-sql';
import { localFileIO } from 'iceberg-typescript/storage';
import { awaitWithSignal } from '../dist/shared/async-utils.js';
import {
  scopedPurgeBackend,
  sqlCatalogAdapter,
} from '../dist/catalog/catalog-adapters.js';
import {
  createPostgreSQLCatalogLocationLocks,
  postgreSQLLocationLock,
  postgreSQLLocationLockSet,
  scopedPostgreSQLPool,
  wrapPostgreSQLLocationLock,
  wrapPostgreSQLLocationLockSet,
} from '../dist/catalog/postgres-location-lock.js';
import { runWithCatalogChangeEventContext } from
  '../dist/catalog/server/change-event-context.js';
import {
  attachAuthorizationManagementCleanup,
  openPostgreSQLCatalogAuthorizationManagement,
  openSQLiteCatalogAuthorizationManagement,
} from '../dist/catalog/authorization-management.js';
import {
  createPostgreSQLCatalogServer,
  createPostgreSQLMultiWarehouseServer,
  createSQLiteCatalogServer,
  createSQLiteMultiWarehouseServer,
} from '../dist/index.js';
import { bearerToken } from '../dist/catalog/auth.js';
import {
  isWarehouseManagementActionRequest,
  isValidWarehouseRouteId,
  routeIdForRequest,
  validateWarehouseConfigSelection,
  warehouseManagementActionReference,
  warehouseReferenceForRequest,
} from '../dist/catalog/server/warehouse-routing.js';
import {
  backendValidatesTableLocationOverlaps,
  backendValidatesTableMetadata,
  inheritBackendTableMetadataValidation,
  markBackendTableLocationOverlapValidation,
  markBackendTableMetadataValidation,
} from '../dist/catalog/backend-validation.js';
import {
  logValidationCacheOpenFailure,
} from '../dist/catalog/validation-cache-logging.js';

test('uses supplied authorization stores and supports disabled management', async () => {
  const disabled = await openSQLiteCatalogAuthorizationManagement(
    './unused.sqlite',
    undefined,
    false,
  );
  assert.equal(disabled, undefined);

  const stores = {
    ...createAuthorizationManagementStoreFixtures(),
    authorize: async () => true,
  };
  const sqlite = await openSQLiteCatalogAuthorizationManagement(
    './unused.sqlite',
    undefined,
    stores,
  );
  assert.equal(sqlite.options.grantStore, stores.grantStore);
  assert.equal(sqlite.options.catalogRoleStore, stores.catalogRoleStore);
  assert.equal(sqlite.options.registry, stores.registry);
  assert.equal(sqlite.options.auditStore, stores.auditStore);
  await sqlite.close();

  const postgres = await openPostgreSQLCatalogAuthorizationManagement(
    {},
    stores,
  );
  assert.equal(postgres.options.grantStore, stores.grantStore);
  assert.equal(postgres.options.registry, stores.registry);
  await postgres.close();

  await assert.rejects(
    openSQLiteCatalogAuthorizationManagement('./unused.sqlite', undefined, {
      catalogRoleStore: {},
    }),
    /requires a matching grantStore/u,
  );

  const factoryNames = new Set([
    'SQLiteRestAuthorizationStore',
    'SQLiteCatalogRegistry',
    'SQLiteRestAuthorizationAuditStore',
    'PostgreSQLRestAuthorizationStore',
    'PostgreSQLCatalogRegistry',
    'PostgreSQLRestAuthorizationAuditStore',
  ]);
  const originalGet = Reflect.get;
  for (const candidate of [undefined, function unavailableFactory() {}]) {
    Reflect.get = (target, property, receiver) => {
      if (target === icebergSql && factoryNames.has(property)) {
        return candidate;
      }
      return receiver === undefined
        ? originalGet(target, property)
        : originalGet(target, property, receiver);
    };
    try {
      assert.equal(
        await openSQLiteCatalogAuthorizationManagement(
          './unused.sqlite',
          undefined,
        ),
        undefined,
      );
      assert.equal(
        await openPostgreSQLCatalogAuthorizationManagement({}, undefined),
        undefined,
      );
      await assert.rejects(
        openSQLiteCatalogAuthorizationManagement(
          './unused.sqlite',
          undefined,
          {},
        ),
        /unavailable in this iceberg-typescript version/u,
      );
      await assert.rejects(
        openPostgreSQLCatalogAuthorizationManagement({}, {}),
        /unavailable in this iceberg-typescript version/u,
      );
    } finally {
      Reflect.get = originalGet;
    }
  }
});

test('opens default and partially supplied authorization stores', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-auth-stores-'));
  t.after(() => rm(directory, { recursive: true, force: true }));

  const opened = await openSQLiteCatalogAuthorizationManagement(
    join(directory, 'default.sqlite'),
    1_000,
  );
  assert.ok(opened.options.registry);
  assert.ok(opened.options.grantStore);
  assert.ok(opened.options.catalogRoleStore);
  assert.ok(opened.options.auditStore);
  await opened.close();

  const suppliedStores = createAuthorizationManagementStoreFixtures();
  const { grantStore, catalogRoleStore, registry } = suppliedStores;
  const partiallySupplied = await openSQLiteCatalogAuthorizationManagement(
    join(directory, 'partial.sqlite'),
    undefined,
    { grantStore, catalogRoleStore, registry },
  );
  assert.equal(partiallySupplied.options.grantStore, grantStore);
  assert.equal(partiallySupplied.options.catalogRoleStore, catalogRoleStore);
  assert.equal(partiallySupplied.options.registry, registry);
  assert.ok(partiallySupplied.options.auditStore);
  await partiallySupplied.close();

  const openedPostgreSQLStores = [];
  const pool = {};
  const postgresStores = createAuthorizationManagementStoreFixtures();
  const postgresGrantStore = Object.assign(
    postgresStores.grantStore,
    postgresStores.catalogRoleStore,
  );
  const postgresRegistry = postgresStores.registry;
  const postgresAuditStore = postgresStores.auditStore;
  const postgreSQLFactories = [
    ['PostgreSQLRestAuthorizationStore', postgresGrantStore],
    ['PostgreSQLCatalogRegistry', postgresRegistry],
    ['PostgreSQLRestAuthorizationAuditStore', postgresAuditStore],
  ];
  const descriptors = new Map();
  for (const [name, store] of postgreSQLFactories) {
    const factory = Reflect.get(icebergSql, name);
    descriptors.set(factory, Object.getOwnPropertyDescriptor(factory, 'open'));
    Object.defineProperty(factory, 'open', {
      configurable: true,
      value: async (receivedPool) => {
        assert.equal(receivedPool, pool);
        openedPostgreSQLStores.push(name);
        return store;
      },
    });
  }
  try {
    const defaultPostgreSQL =
      await openPostgreSQLCatalogAuthorizationManagement(pool);
    assert.equal(defaultPostgreSQL.options.grantStore, postgresGrantStore);
    assert.equal(
      defaultPostgreSQL.options.catalogRoleStore,
      postgresGrantStore,
    );
    assert.equal(defaultPostgreSQL.options.registry, postgresRegistry);
    assert.equal(defaultPostgreSQL.options.auditStore, postgresAuditStore);
    assert.deepEqual(
      openedPostgreSQLStores,
      postgreSQLFactories.map(([name]) => name),
    );
    await defaultPostgreSQL.close();

    openedPostgreSQLStores.length = 0;
    const partialPostgreSQLStores =
      createAuthorizationManagementStoreFixtures();
    const partiallySuppliedPostgreSQL =
      await openPostgreSQLCatalogAuthorizationManagement(pool, {
        grantStore: partialPostgreSQLStores.grantStore,
        catalogRoleStore: partialPostgreSQLStores.catalogRoleStore,
        registry: partialPostgreSQLStores.registry,
      });
    assert.deepEqual(openedPostgreSQLStores, [
      'PostgreSQLRestAuthorizationAuditStore',
    ]);
    assert.ok(partiallySuppliedPostgreSQL.options.grantStore);
    assert.ok(partiallySuppliedPostgreSQL.options.registry);
    assert.equal(
      partiallySuppliedPostgreSQL.options.auditStore,
      postgresAuditStore,
    );
    await partiallySuppliedPostgreSQL.close();
  } finally {
    for (const [factory, descriptor] of descriptors) {
      if (descriptor) {
        Object.defineProperty(factory, 'open', descriptor);
      } else {
        Reflect.deleteProperty(factory, 'open');
      }
    }
  }
});

test('closes partially opened authorization stores in reverse on setup failure', async () => {
  const opened = [];
  const setupError = new Error('audit store setup failed');
  const registryCloseError = new Error('registry close failed');
  const authorizationCloseError = new Error('authorization close failed');
  const descriptors = new Map();
  const factories = [
    ['SQLiteRestAuthorizationStore', {
      async open() {
        return {
          async close() {
            opened.push('authorization');
            throw authorizationCloseError;
          },
        };
      },
    }],
    ['SQLiteCatalogRegistry', {
      async open() {
        return {
          async close() {
            opened.push('registry');
            throw registryCloseError;
          },
        };
      },
    }],
    ['SQLiteRestAuthorizationAuditStore', {
      async open() {
        throw setupError;
      },
    }],
  ];
  for (const [name, factory] of factories) {
    const exportedFactory = Reflect.get(icebergSql, name);
    descriptors.set(exportedFactory, Object.getOwnPropertyDescriptor(
      exportedFactory,
      'open',
    ));
    Object.defineProperty(exportedFactory, 'open', {
      configurable: true,
      value: factory.open,
    });
  }
  try {
    await assert.rejects(
      openSQLiteCatalogAuthorizationManagement('./unused.sqlite', undefined),
      (error) => {
        assert.equal(error instanceof AggregateError, true);
        assert.equal(error.errors[0], setupError);
        assert.equal(error.errors[1] instanceof AggregateError, true);
        assert.deepEqual(error.errors[1].errors, [
          registryCloseError,
          authorizationCloseError,
        ]);
        return true;
      },
    );
    assert.deepEqual(opened, ['registry', 'authorization']);
  } finally {
    for (const [factory, descriptor] of descriptors) {
      if (descriptor) {
        Object.defineProperty(factory, 'open', descriptor);
      } else {
        Reflect.deleteProperty(factory, 'open');
      }
    }
  }
});

test('keeps catalog change contexts off safe requests and supports older SQL packages', async () => {
  const context = {
    principal: { id: 'user03' },
    request: { id: 'request-1', method: 'GET', path: '/v1/namespaces' },
  };
  let actions = 0;
  assert.equal(
    await runWithCatalogChangeEventContext(context, async () => {
      actions += 1;
      return 'read';
    }),
    'read',
  );
  assert.equal(actions, 1);
  assert.equal(
    await runWithCatalogChangeEventContext({
      ...context,
      request: { ...context.request, method: 'POST' },
    }, async () => {
      actions += 1;
      return 'mutation';
    }),
    'mutation',
  );
  assert.equal(actions, 2);

  const originalGet = Reflect.get;
  Reflect.get = (target, property, receiver) => {
    if (
      target === icebergSql &&
      property === 'runWithCatalogChangeEventContext'
    ) {
      return undefined;
    }
    return receiver === undefined
      ? originalGet(target, property)
      : originalGet(target, property, receiver);
  };
  let withoutRunner;
  try {
    withoutRunner = await import(
      '../dist/catalog/server/change-event-context.js?without-runner'
    );
  } finally {
    Reflect.get = originalGet;
  }

  assert.equal(
    await withoutRunner.runWithCatalogChangeEventContext({
      ...context,
      request: { ...context.request, method: 'POST' },
    }, async () => {
      actions += 1;
      return 'older package mutation';
    }),
    'older package mutation',
  );
  assert.equal(actions, 3);
  assert.equal(
    await withoutRunner.runWithCatalogChangeEventContext({
      ...context,
      request: { ...context.request, method: 'GET' },
    }, async () => {
      actions += 1;
      return 'safe read';
    }),
    'safe read',
  );
  assert.equal(actions, 4);
});

test('routes multi-warehouse requests and validates config selections', () => {
  const catalogNames = new Map([['catalog alpha', 'alpha']]);
  const route = (url, method = 'GET') => routeIdForRequest(
    { url, method },
    'default',
    catalogNames,
  );

  assert.equal(route('/v1/config?warehouse=alpha'), 'alpha');
  assert.equal(route('/v1/config?warehouse=alpha&warehouse=beta'), 'default');
  assert.equal(route('/v1/config?warehouse=alpha', 'POST'), 'config');
  assert.equal(route('/management/v1/catalog/catalog%20alpha'), 'alpha');
  assert.equal(route('/management/v1/warehouse/catalog%20alpha'), 'alpha');
  assert.equal(route('/management/v1/catalog'), 'default');
  assert.equal(route('/management/v1/catalog/%ZZ'), 'default');
  assert.equal(
    route('/management/v1/audit-events?catalogId=catalog%20alpha'),
    'alpha',
  );
  assert.equal(
    route('/management/v1/audit-events?catalogId=unknown'),
    'default',
  );
  assert.equal(
    route('/management/v1/audit-events?catalogId=alpha&catalogId=beta'),
    'default',
  );
  assert.equal(route('/management/v1/roles'), 'default');
  assert.equal(route('/v1/alpha/namespaces'), 'alpha');
  assert.equal(route('/health'), 'default');
  assert.throws(
    () => route('http://['),
    { status: 400 },
  );

  const request = (url, method = 'GET') => ({ url, method });
  assert.equal(warehouseReferenceForRequest(
    request('/v1/config?warehouse=alpha'),
  ), 'alpha');
  assert.equal(warehouseReferenceForRequest(
    request('/v1/config?warehouse=alpha&warehouse=beta'),
  ), undefined);
  assert.equal(warehouseReferenceForRequest(
    request('/v1/alpha/namespaces'),
  ), 'alpha');
  assert.equal(warehouseReferenceForRequest(
    request('/v1/namespaces/analytics'),
  ), undefined);
  assert.equal(warehouseReferenceForRequest(
    request('/management/v1/catalog/catalog%20alpha/audit-events'),
  ), 'catalog alpha');
  assert.equal(warehouseReferenceForRequest(
    request('/management/v1/audit-events?catalogId=catalog%20alpha'),
  ), 'catalog alpha');
  assert.equal(warehouseReferenceForRequest(
    request('/management/v1/audit-events?catalogId=alpha&catalogId=beta'),
  ), undefined);
  assert.equal(warehouseReferenceForRequest(
    request('/management/v1/warehouse/warehouse%20one/tables'),
  ), 'warehouse one');
  assert.equal(warehouseReferenceForRequest(request('http://[')), undefined);

  const actionRequest = request(
    '/management/v1/warehouse/warehouse%20one/activate',
    'POST',
  );
  assert.equal(isWarehouseManagementActionRequest(actionRequest), true);
  assert.equal(
    warehouseManagementActionReference(actionRequest),
    'warehouse one',
  );
  assert.equal(isWarehouseManagementActionRequest(
    request('/management/v1/warehouse/warehouse%20one/tables'),
  ), false);
  assert.equal(isWarehouseManagementActionRequest(request('http://[')), false);
  assert.equal(warehouseManagementActionReference(request(
    '/management/v1/warehouse/warehouse%20one/activate',
  )), undefined);
  assert.equal(warehouseManagementActionReference(request(
    '/management/v1/warehouse/%ZZ/activate',
    'POST',
  )), undefined);

  assert.equal(isValidWarehouseRouteId('catalog-1'), true);
  assert.equal(isValidWarehouseRouteId(''), false);
  assert.equal(isValidWarehouseRouteId('../catalog'), false);
  assert.equal(isValidWarehouseRouteId('..'), false);
  assert.equal(isValidWarehouseRouteId('a'.repeat(129)), false);

  const selected = { id: 'alpha', defaultId: 'default' };
  validateWarehouseConfigSelection(
    selected,
    { method: 'GET' },
    new URL('http://catalog/v1/config?warehouse=alpha'),
  );
  assert.throws(
    () => validateWarehouseConfigSelection(
      selected,
      { method: 'GET' },
      new URL('http://catalog/v1/config?warehouse=alpha&warehouse=beta'),
    ),
    { status: 400 },
  );
  assert.throws(
    () => validateWarehouseConfigSelection(
      selected,
      { method: 'GET' },
      new URL('http://catalog/v1/config?warehouse=default'),
    ),
    { status: 404 },
  );
  validateWarehouseConfigSelection(
    undefined,
    { method: 'GET' },
    new URL('http://catalog/v1/config'),
  );
  validateWarehouseConfigSelection(
    selected,
    { method: 'POST' },
    new URL('http://catalog/v1/config?warehouse=default'),
  );
  validateWarehouseConfigSelection(
    { ...selected, registryManaged: true },
    { method: 'GET' },
    new URL('http://catalog/v1/config?warehouse=other'),
  );
});

test('attaches authorization cleanup once and preserves shutdown errors', async () => {
  let serverCloseCount = 0;
  let managementCloseCount = 0;
  const server = {
    async close() {
      serverCloseCount += 1;
    },
  };
  assert.equal(attachAuthorizationManagementCleanup(server, undefined), server);
  const wrapped = attachAuthorizationManagementCleanup(server, async () => {
    managementCloseCount += 1;
  });
  await Promise.all([wrapped.close(), wrapped.close()]);
  assert.equal(serverCloseCount, 1);
  assert.equal(managementCloseCount, 1);

  const serverError = new Error('server close failed');
  const managementError = new Error('management close failed');
  const failing = attachAuthorizationManagementCleanup({
    async close() {
      throw serverError;
    },
  }, async () => {
    throw managementError;
  });
  await assert.rejects(failing.close(), (error) => {
    assert.equal(error instanceof AggregateError, true);
    assert.deepEqual(error.errors, [serverError, managementError]);
    return true;
  });
});

test('built-in catalog factories reject custom adapter options', async () => {
  const factories = [
    createSQLiteCatalogServer,
    createPostgreSQLCatalogServer,
    createSQLiteMultiWarehouseServer,
    createPostgreSQLMultiWarehouseServer,
  ];
  for (const createServer of factories) {
    await assert.rejects(
      createServer({ database: ':memory:', sqlCatalog: {} }),
      {
        name: 'TypeError',
        message: 'Use createIcebergServer() or ' +
          'createIcebergMultiWarehouseServer() to set sqlCatalog',
      },
    );
  }
});

test('closes SQLite backend resources when server setup fails', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-backend-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let cacheCloseCount = 0;
  const server = await createSQLiteCatalogServer({
    database: join(directory, 'catalog.sqlite'),
    warehouse: join(directory, 'warehouse'),
    fileIO: localFileIO,
    name: 'custom-catalog',
    busyTimeoutMs: 5_000,
    strictNamespaces: true,
    snapshotValidationCache: {
      async close() {
        cacheCloseCount += 1;
      },
    },
    authorizationManagement: false,
    authenticate: bearerToken(
      'backend-test-token-0123456789abcdef0123456789',
    ),
    logger: () => {},
  });
  await server.close();
  assert.equal(cacheCloseCount, 1);

  const cacheError = new Error('cache close failed');
  await assert.rejects(createSQLiteCatalogServer({
    database: join(directory, 'failed.sqlite'),
    warehouse: join(directory, 'failed-warehouse'),
    snapshotValidationCache: {
      close() {
        throw cacheError;
      },
    },
    authorizationManagement: { catalogRoleStore: {} },
    authenticate: bearerToken(
      'backend-test-token-0123456789abcdef0123456789',
    ),
    logger: () => {},
  }), (error) => {
    assert.equal(error instanceof AggregateError, true);
    assert.equal(error.message, 'SQLite catalog server setup failed');
    assert.equal(error.errors.length, 2);
    assert.equal(error.errors[0].message,
      'A custom catalogRoleStore requires a matching grantStore');
    assert.equal(error.errors[1], cacheError);
    return true;
  });
});

test('starts a PostgreSQL backend with a supplied cache', async (t) => {
  const originalOpen = Object.getOwnPropertyDescriptor(
    PostgreSQLCatalog,
    'open',
  );
  const pool = {};
  const optionsSeen = [];
  const catalog = {
    name: 'reports',
    warehouse: '/unused/reports',
    async dropTable() {
      return false;
    },
    async listNamespaces() {
      return [];
    },
  };
  for (const method of [
    'createNamespace',
    'loadNamespace',
    'updateNamespaceProperties',
    'dropNamespace',
    'listTables',
    'tableOrViewExists',
    'loadTable',
    'createTable',
    'prepareTableMetadata',
    'commitTableMetadata',
    'commitTableMetadataTransaction',
    'renameTable',
    'registerTable',
  ]) {
    catalog[method] = async () => undefined;
  }
  Object.defineProperty(PostgreSQLCatalog, 'open', {
    configurable: true,
    value: async (receivedPool, options) => {
      optionsSeen.push({ receivedPool, options });
      return catalog;
    },
  });
  let cacheCloseCount = 0;
  let server;
  let closed = false;
  t.after(async () => {
    if (server && !closed) {
      await server.close();
    }
    if (originalOpen) {
      Object.defineProperty(PostgreSQLCatalog, 'open', originalOpen);
    } else {
      Reflect.deleteProperty(PostgreSQLCatalog, 'open');
    }
  });

  server = await createPostgreSQLCatalogServer({
    pool,
    warehouse: '/unused/reports',
    name: 'reports',
    strictNamespaces: false,
    initialize: false,
    snapshotValidationCache: {
      async close() {
        cacheCloseCount += 1;
      },
    },
    authenticate: bearerToken(
      'postgres-backend-test-0123456789abcdef0123456789',
    ),
    authorizationManagement: false,
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  const health = await fetch(`http://127.0.0.1:${address.port}/health`);
  assert.equal(health.status, 200);
  assert.equal(optionsSeen.length, 1);
  assert.notEqual(optionsSeen[0].receivedPool, pool);
  assert.equal(optionsSeen[0].options.name, 'reports');
  assert.equal(optionsSeen[0].options.strictNamespaces, false);
  assert.equal(optionsSeen[0].options.initialize, false);
  assert.equal(cacheCloseCount, 0);
  await server.close();
  closed = true;
  assert.equal(cacheCloseCount, 1);

  await assert.rejects(createPostgreSQLCatalogServer({
    pool,
    warehouse: '/unused/reports',
    authenticate: bearerToken(
      'postgres-backend-test-0123456789abcdef0123456789',
    ),
    authorizationManagement: false,
    logger: () => {},
    requestTimeoutMs: 1,
  }), /Unknown server option/u);

  await assert.rejects(createPostgreSQLCatalogServer({
    pool,
    warehouse: '/unused/reports',
    snapshotValidationCache: {
      async close() {
        throw new Error('cache cleanup failed');
      },
    },
    authenticate: bearerToken(
      'postgres-backend-test-0123456789abcdef0123456789',
    ),
    authorizationManagement: false,
    logger: () => {},
    requestTimeoutMs: 1,
  }), (error) => {
    assert.ok(error instanceof AggregateError);
    assert.equal(error.message, 'PostgreSQL catalog server setup failed');
    assert.match(error.errors[1].message, /cache cleanup failed/u);
    return true;
  });
});

test('preserves shared mode through a supplied PostgreSQL lock', async () => {
  const modes = [];
  const postgresLock = async (_signal, action, _key, mode) => {
    modes.push(['postgres', mode]);
    return await action();
  };
  const suppliedLock = async (_signal, action, _key, mode) => {
    modes.push(['supplied', mode]);
    return await action();
  };
  const lock = wrapPostgreSQLLocationLock(postgresLock, suppliedLock);
  const result = await lock(
    new AbortController().signal,
    async () => 'done',
    'namespace-location',
    'shared',
  );

  assert.equal(result, 'done');
  assert.deepEqual(modes, [
    ['supplied', 'shared'],
    ['postgres', 'shared'],
  ]);
});
test('routes PostgreSQL pool calls through the active lock scope', async () => {
  const poolCalls = [];
  const scopedCalls = [];
  let destroyCount = 0;
  const poolClient = {
    async query(text) {
      poolCalls.push(text);
      return { rows: [] };
    },
    release() {},
  };
  const scopedClient = {
    async query(text) {
      scopedCalls.push(text);
      return { rows: [] };
    },
    release() {},
  };
  const pool = {
    query: (...args) => poolClient.query(...args),
    async connect() {
      return poolClient;
    },
  };
  const scope = new AsyncLocalStorage();
  const scopedPool = scopedPostgreSQLPool(pool, scope);
  let active = true;
  const lockScope = {
    client: scopedClient,
    get active() {
      return active;
    },
    query: (...args) => scopedClient.query(...args),
    markDestroy() {
      destroyCount += 1;
    },
  };

  await scopedPool.query('outside');
  const outsideConnection = await scopedPool.connect();
  await outsideConnection.query('outside connection');

  await scope.run(lockScope, async () => {
    await scopedPool.query('inside');
    const connection = await scopedPool.connect();
    await connection.query('inside connection');
    connection.release(true);
    connection.release(false);
  });

  let releaseLateQuery;
  const lateQueryReady = new Promise((resolve) => {
    releaseLateQuery = resolve;
  });
  let lateQueries;
  await scope.run(lockScope, () => {
    lateQueries = lateQueryReady.then(async () => {
      await scopedPool.query('after lock release');
      const connection = await scopedPool.connect();
      await connection.query('after lock release connection');
    });
  });
  active = false;
  releaseLateQuery();
  await lateQueries;

  assert.deepEqual(poolCalls, [
    'outside',
    'outside connection',
    'after lock release',
    'after lock release connection',
  ]);
  assert.deepEqual(scopedCalls, ['inside', 'inside connection']);
  assert.equal(destroyCount, 1);
});

test('adapts local SQL tables and scopes table purges', async () => {
  const calls = [];
  const transactionAppends = [];
  const validStatistics = {
    'snapshot-id': 1n,
    'blob-metadata': [{
      type: 'apache-datasketches',
      'snapshot-id': 1n,
      'sequence-number': 1n,
      fields: [1],
      properties: { format: 'parquet' },
    }],
  };
  const fileIO = {
    async read() {
      return new Uint8Array();
    },
  };
  const tableMethods = new Set([
    'append', 'replacePartitions', 'deleteWhere', 'deletePositions',
    'updateWhere', 'mergeInto', 'removeOrphanFiles',
    'updateSchema', 'updateProperties', 'updateConstraints',
    'validateConstraints', 'upgrade', 'updatePartitionSpec', 'createRef',
    'removeRef',
    'fastForwardBranch', 'rollback', 'rollbackToTime', 'compact',
    'rewriteManifests', 'expireSnapshots',
  ]);
  const table = new Proxy({
    schema: { type: 'struct' },
    metadata: {
      location: '/warehouse/analytics/events',
      statistics: [
        validStatistics,
        null,
        'invalid',
        { 'snapshot-id': 'invalid' },
        { 'snapshot-id': 1, 'blob-metadata': 'invalid' },
        { 'snapshot-id': 1, 'blob-metadata': [null] },
        { 'snapshot-id': 1, 'blob-metadata': [{ type: 1 }] },
        { 'snapshot-id': 1, 'blob-metadata': [{ fields: ['invalid'] }] },
        {
          'snapshot-id': 1,
          'blob-metadata': [{ properties: { format: 1 } }],
        },
      ],
    },
    metadataLocation: new URL('file:///warehouse/analytics/metadata.json'),
    exactColumnPredicates: true,
    supportsUnmatchedNullMergeKeys: false,
    async *scanColumns(options) {
      calls.push(['scanColumns', options, this.io !== fileIO]);
      yield { id: 1 };
    },
    async *scanAppends(options) {
      calls.push(['scanAppends', options]);
      yield { snapshotId: 1n };
    },
    async *scanChanges(options) {
      calls.push(['scanChanges', options]);
      yield {
        row: { id: 1 },
        type: 'insert',
        snapshotId: 1n,
        ordinal: 0n,
        extra: 'removed by adapter',
      };
    },
    async countRows(options) {
      calls.push(['countRows', options]);
      return 2;
    },
    async *scanMetadata(name, options) {
      calls.push(['scanMetadata', name, options]);
      yield { snapshotId: 1n };
    },
  }, {
    get(target, property, receiver) {
      if (tableMethods.has(property)) {
        return async (...args) => {
          calls.push([property, ...args]);
          return table;
        };
      }
      return Reflect.get(target, property, receiver);
    },
  });
  const catalog = {
    async dropTable(...args) {
      calls.push(['dropTable', ...args]);
      return false;
    },
    async *iterateNamespaces(...args) {
      calls.push(['iterateNamespaces', ...args]);
      yield* [];
    },
    async *iterateTables(...args) {
      calls.push(['iterateTables', ...args]);
      yield* [];
    },
    async loadTable(id, options) {
      calls.push(['loadTable', id, options]);
      return table;
    },
    async loadView(...args) {
      calls.push(['loadView', ...args]);
      return { view: 'loaded' };
    },
    async createView(...args) {
      calls.push(['createView', ...args]);
      return { view: 'created' };
    },
    createNamespace(...args) {
      calls.push(['createNamespace', ...args]);
      return {};
    },
    createTable(...args) {
      calls.push(['createTable', ...args]);
      return table;
    },
    async createTransaction(id, schema, work, definition, options) {
      calls.push(['createTransaction', id, schema, definition, options]);
      await work({
        table: {
          append: async (...args) => transactionAppends.push(args),
        },
      });
      return table;
    },
  };
  const adapter = sqlCatalogAdapter(catalog, fileIO);
  const signal = new AbortController().signal;
  await adapter.listNamespaces([], { signal });
  await adapter.listTables(['analytics']);
  await adapter.createNamespace(['analytics'], { owner: 'team' }, { signal });
  assert.equal(
    await adapter.dropTable({ namespace: ['analytics'], name: 'old' }), false,
  );
  assert.equal(await adapter.dropTable(
    { namespace: ['analytics'], name: 'purged' },
    { purge: true, signal },
  ), false);
  assert.deepEqual(
    await adapter.loadView(
      { namespace: ['analytics'], name: 'view' }, { signal },
    ), {
    view: 'loaded',
  });
  assert.deepEqual(await adapter.createView(
    { namespace: ['analytics'], name: 'view' },
    { schema: { type: 'struct', fields: [] }, representations: [] },
    { signal },
  ), { view: 'created' });
  const schema = { type: 'struct', fields: [] };
  const definition = {
    constraints: [],
    formatVersion: 2,
    location: '/warehouse/analytics/new-table',
    partitionSpec: { fields: [] },
    properties: { owner: 'team' },
    signal,
  };
  await adapter.createTable({ namespace: ['analytics'], name: 'new' }, schema);
  await adapter.createTable(
    { namespace: ['analytics'], name: 'new' },
    schema,
    definition,
  );
  const transactionResult = await adapter.createTransaction(
    { namespace: ['analytics'], name: 'new' },
    schema,
    async ({ table: transactionTable }) => {
      await transactionTable.append([], { signal });
    },
    definition,
    { signal },
  );
  assert.deepEqual(transactionAppends, [[[], { signal }]]);
  assert.equal(transactionResult.metadata.location, table.metadata.location);

  const sqlTable = await adapter.loadTable({
    namespace: ['analytics'],
    name: 'events',
  }, { signal });
  assert.deepEqual(sqlTable.metadata.statistics, [validStatistics]);
  assert.equal(
    sqlTable.metadataLocation,
    'file:///warehouse/analytics/metadata.json',
  );
  const scanned = [];
  for await (const row of sqlTable.scanColumns({
    columns: ['id'],
    where: { id: 1 },
    signal,
    snapshotId: 1n,
    ref: 'main',
    asOf: 1,
    decimalRepresentation: 'string',
    readObserver: () => {},
    dataFileObserver: () => {},
    metricsReporter: () => {},
    partitionRows: true,
  })) {
    scanned.push(row);
  }
  assert.deepEqual(scanned, [{ id: 1 }]);
  assert.equal(await sqlTable.countRows(), 2);
  assert.equal(await sqlTable.countRows({ where: { id: 1 }, signal }), 2);
  const appends = [];
  for await (const row of sqlTable.scanAppends({ from: 1n, to: 2n, signal })) {
    appends.push(row);
  }
  assert.deepEqual(appends, [{ snapshotId: 1n }]);
  const changes = [];
  for await (const change of sqlTable.scanChanges({
    from: 1n, to: 2n, signal,
  })) {
    changes.push(change);
  }
  assert.deepEqual(changes, [{
    row: { id: 1 },
    type: 'insert',
    snapshotId: 1n,
    ordinal: 0n,
  }]);
  const metadataRows = [];
  for await (const row of sqlTable.scanMetadata('snapshots', {
    snapshotId: 1n,
    ref: 'main',
    asOf: 1,
    signal,
  })) {
    metadataRows.push(row);
  }
  assert.deepEqual(metadataRows, [{ snapshotId: 1n }]);
  const unreadableMetadataRows = [];
  for await (const row of sqlTable.scanMetadata('properties', { signal })) {
    unreadableMetadataRows.push(row);
  }
  assert.deepEqual(unreadableMetadataRows, []);

  for (const method of [
    'append', 'replacePartitions', 'deleteWhere', 'deletePositions',
    'updateWhere', 'mergeInto',
    'updateSchema', 'updateProperties', 'validateConstraints',
    'updatePartitionSpec', 'createRef', 'removeRef',
    'fastForwardBranch', 'rollback',
    'rollbackToTime', 'compact', 'rewriteManifests', 'expireSnapshots',
  ]) {
    await sqlTable[method]();
  }
  await sqlTable.append([], { branch: 'audit', signal });
  await sqlTable.updateConstraints([]);
  await sqlTable.upgrade(2);
  await sqlTable.removeOrphanFiles({
    olderThan: 12n,
    location: '/warehouse/analytics/events/data',
    dryRun: true,
    signal,
  });
  await assert.rejects(
    () => sqlTable.removeOrphanFiles({ olderThan: 1.5 }),
    { name: 'RangeError' },
  );
  const aborted = new AbortController();
  aborted.abort(new Error('cancelled'));
  await assert.rejects(
    sqlTable.updateConstraints([], { signal: aborted.signal }),
  );
  await assert.rejects(sqlTable.upgrade(2, { signal: aborted.signal }));

  assert.ok(calls.some(([name, options, scopedIO]) =>
    name === 'scanColumns' && options.snapshotId === 1n && scopedIO));
  assert.ok(calls.some(([name, id, options]) =>
    name === 'loadTable' && id.name === 'events' && options.signal === signal));
  assert.ok(calls.some(([name, id, options]) =>
    name === 'dropTable' && id.name === 'old' && options.purge === false));
  assert.ok(calls.some(([name, id, options]) =>
    name === 'dropTable' && id.name === 'purged' &&
    options.purge === true && options.fileIO === fileIO &&
    options.signal === signal));
  assert.ok(calls.some(([name, options]) =>
    name === 'removeOrphanFiles' && options.olderThan === 12 &&
    options.trustedLocation === table.metadata.location &&
    options.signal === signal));

  let purgeOptions;
  const purgeCatalog = {
    async dropTable(_identifier, options) {
      purgeOptions = options;
      await options.validateFiles([]);
      return true;
    },
    loadTable() {
      return 'bound method';
    },
  };
  const scopedCatalog = scopedPurgeBackend(purgeCatalog, fileIO);
  assert.equal(scopedCatalog.loadTable(), 'bound method');
  assert.equal(await scopedCatalog.purgeTableScoped(
    { namespace: ['analytics'], name: 'events' },
    '/warehouse/analytics/events',
    { signal },
  ), true);
  assert.equal(purgeOptions.purge, true);
  assert.equal(purgeOptions.signal, signal);
  const abortedPurge = new AbortController();
  abortedPurge.abort(new Error('cancelled'));
  await assert.rejects(scopedCatalog.purgeTableScoped(
    { namespace: ['analytics'], name: 'events' },
    '/warehouse/analytics/events',
    { signal: abortedPurge.signal },
  ));
});

test('anchors SQL orphan-file trust to the table location', async () => {
  const identifier = { namespace: ['analytics'], name: 'events' };
  const tableRoot = 'file:///warehouse/analytics/events';
  const received = [];
  const table = {
    metadata: {
      location: tableRoot,
      'format-version': 2,
      snapshots: [],
    },
    metadataLocation: `${tableRoot}/metadata/v1.json`,
    async removeOrphanFiles(options) {
      received.push(options);
    },
  };
  const catalog = {
    name: 'orphan-root-test',
    warehouse: '/warehouse',
    async loadTable() {
      return table;
    },
    async dropTable() {
      return true;
    },
  };
  const adapter = sqlCatalogAdapter(catalog, localFileIO);
  const sqlTable = await adapter.loadTable(identifier);
  await sqlTable.removeOrphanFiles({
    location: 'file:///warehouse/other-table',
    dryRun: true,
  });
  assert.deepEqual(received, [{
    location: 'file:///warehouse/other-table',
    dryRun: true,
    trustedLocation: tableRoot,
  }]);
});

test('acquires unique PostgreSQL locks in order and releases them in reverse', async () => {
  const calls = [];
  let destroy = false;
  const client = {
    async query(sql, values) {
      if (/pg_advisory_lock(?:_shared)?\(/u.test(sql)) {
        const modes = [...sql.matchAll(/pg_advisory_lock(_shared)?\(/gu)];
        for (const [index, match] of modes.entries()) {
          const valueOffset = Math.floor(index / 2) * 3;
          const legacy = index % 2 === 0;
          const key = legacy
            ? JSON.parse(values[valueOffset + 1])[1]
            : JSON.parse(values[valueOffset + 2])[2];
          calls.push([
            'lock',
            legacy ? 'legacy' : 'current',
            match[1] === '_shared' ? 'shared' : 'exclusive',
            key,
          ]);
        }
        return { rows: [] };
      }
      if (!sql.includes('pg_advisory_unlock')) {
        return { rows: [] };
      }
      const modes = [...sql.matchAll(/pg_advisory_unlock(_shared)?\(/gu)];
      for (const [index, match] of modes.entries()) {
        const valueOffset = Math.floor(index / 2) * 3;
        const current = index % 2 === 0;
        const key = current
          ? JSON.parse(values[valueOffset + 2])[2]
          : JSON.parse(values[valueOffset + 1])[1];
        calls.push([
          'unlock',
          current ? 'current' : 'legacy',
          match[1] === '_shared' ? 'shared' : 'exclusive',
          key,
        ]);
      }
      return { rows: [] };
    },
    release(shouldDestroy) {
      destroy = shouldDestroy;
    },
  };
  const pool = { async connect() { return client; } };
  const scope = new AsyncLocalStorage();
  const scopedPool = scopedPostgreSQLPool(pool, scope);
  const lockSet = postgreSQLLocationLockSet(pool, scope, 'catalog');
  const result = await lockSet(
    new AbortController().signal,
    async () => {
      await scopedPool.query('action query');
      const connection = await scopedPool.connect();
      connection.release(false);
      return 'complete';
    },
    [
      { key: 'z', mode: 'shared' },
      { key: 'b', mode: 'exclusive' },
      { key: 'a', mode: 'shared' },
      { key: 'b', mode: 'shared' },
      { key: 'a', mode: 'shared' },
      { key: 'z', mode: 'exclusive' },
    ],
  );

  assert.equal(result, 'complete');
  assert.deepEqual(calls, [
    ['lock', 'legacy', 'shared', 'a'],
    ['lock', 'current', 'shared', 'a'],
    ['lock', 'legacy', 'exclusive', 'b'],
    ['lock', 'current', 'exclusive', 'b'],
    ['lock', 'legacy', 'exclusive', 'z'],
    ['lock', 'current', 'exclusive', 'z'],
    ['unlock', 'current', 'exclusive', 'z'],
    ['unlock', 'legacy', 'exclusive', 'z'],
    ['unlock', 'current', 'exclusive', 'b'],
    ['unlock', 'legacy', 'exclusive', 'b'],
    ['unlock', 'current', 'shared', 'a'],
    ['unlock', 'legacy', 'shared', 'a'],
  ]);
  assert.equal(destroy, false);
});

test('uses the catalog lock for an empty set and single-lock defaults', async () => {
  const calls = [];
  const client = {
    async query(sql, values) {
      calls.push([sql, values]);
      return { rows: [] };
    },
    release() {},
  };
  const pool = { async connect() { return client; } };
  const scope = new AsyncLocalStorage();
  const lockSet = postgreSQLLocationLockSet(pool, scope, 'catalog-name');
  await lockSet(
    new AbortController().signal,
    async () => 'empty set',
    [],
  );
  const singleLock = postgreSQLLocationLock(pool, scope, 'catalog-name');
  await singleLock(new AbortController().signal, async () => 'single');

  const acquired = calls.filter(([sql]) =>
    /pg_advisory_lock\(/u.test(sql));
  assert.equal(acquired.length, 2);
  assert.ok(acquired.every(([sql]) => sql.includes('pg_advisory_lock(')));
  assert.deepEqual(acquired.map(([, values]) => [
    values[0],
    JSON.parse(values[1]),
    JSON.parse(values[2]),
  ]), [
    [
      'iceberg-catalog-table-locations',
      ['catalog-name', 'catalog'],
      ['iceberg-catalog-table-locations', 'catalog-name', 'catalog'],
    ],
    [
      'iceberg-catalog-table-locations',
      ['catalog-name', 'catalog'],
      ['iceberg-catalog-table-locations', 'catalog-name', 'catalog'],
    ],
  ]);
});

test('drains scoped PostgreSQL queries and closes the lock scope', async () => {
  const calls = [];
  let resolveHeldQuery;
  let notifyHeldQueryStarted;
  const heldQueryStarted = new Promise((resolve) => {
    notifyHeldQueryStarted = resolve;
  });
  const heldQuery = new Promise((resolve) => {
    resolveHeldQuery = resolve;
  });
  let destroyed = false;
  const client = {
    async query(sql) {
      calls.push(['client.query', sql]);
      if (sql === 'held query') {
        notifyHeldQueryStarted();
        return await heldQuery;
      }
      if (sql === 'failed query') {
        throw new Error('query failed');
      }
      return { rows: [] };
    },
    async queryNamed(name, sql, values) {
      calls.push(['client.queryNamed', name, sql, values]);
      return { rows: [] };
    },
    release(shouldDestroy) {
      destroyed = shouldDestroy;
    },
  };
  const pool = {
    async query(sql) {
      calls.push(['pool.query', sql]);
      return { rows: [] };
    },
    async queryNamed(name, sql, values) {
      calls.push(['pool.queryNamed', name, sql, values]);
      return { rows: [] };
    },
    async connect() {
      return client;
    },
  };
  const scope = new AsyncLocalStorage();
  const scopedPool = scopedPostgreSQLPool(pool, scope);
  const lockSet = postgreSQLLocationLockSet(pool, scope, 'catalog');
  let capturedScope;
  let finished = false;
  const result = lockSet(new AbortController().signal, async () => {
    capturedScope = scope.getStore();
    await scopedPool.query('scoped query');
    await scopedPool.queryNamed('scoped', 'named query', [1]);
    client.queryNamed = undefined;
    await scopedPool.queryNamed('fallback', 'fallback named query', [2]);
    await assert.rejects(scopedPool.query('failed query'), /query failed/u);
    const scopedClient = await scopedPool.connect();
    await scopedClient.queryNamed('scoped-client', 'client named query');
    scopedClient.release(true);
    void capturedScope.query('held query');
    return 'complete';
  }, [{ key: 'table', mode: 'exclusive' }]).then((value) => {
    finished = true;
    return value;
  });

  await heldQueryStarted;
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(capturedScope.active, false);
  assert.equal(finished, false);
  resolveHeldQuery({ rows: [] });
  assert.equal(await result, 'complete');
  assert.equal(destroyed, true);
  await assert.rejects(capturedScope.query('late query'), /no longer active/u);
  await assert.rejects(
    capturedScope.queryNamed('late', 'late query'),
    /no longer active/u,
  );

  await scopedPool.query('outside query');
  await scopedPool.queryNamed('outside', 'outside named query');
  const outsideClient = await scopedPool.connect();
  outsideClient.release();
  assert.ok(calls.some(([kind, sql]) =>
    kind === 'pool.query' && sql === 'outside query'));
  assert.ok(calls.some(([kind, name]) =>
    kind === 'pool.queryNamed' && name === 'outside'));
});

test('aborts while waiting for a PostgreSQL lock and releases the client', async () => {
  let destroyed;
  const client = {
    async query(sql) {
      return /pg_advisory_lock(?:_shared)?\(/u.test(sql)
        ? await new Promise(() => {})
        : { rows: [] };
    },
    release(shouldDestroy) {
      destroyed = shouldDestroy;
    },
  };
  const pool = { async connect() { return client; } };
  const lockSet = postgreSQLLocationLockSet(
    pool,
    new AsyncLocalStorage(),
    'catalog',
  );
  const controller = new AbortController();
  const reason = new Error('request cancelled');
  setTimeout(() => controller.abort(reason), 2);

  await assert.rejects(
    lockSet(controller.signal, async () => 'unreachable', [
      { key: 'table', mode: 'exclusive' },
    ]),
    reason,
  );
  assert.equal(destroyed, true);
});

test('discards PostgreSQL clients after lock query or unlock failures', async () => {
  const queryFailure = new Error('lock query failed');
  let destroyed;
  const lockClient = {
    async query() {
      throw queryFailure;
    },
    release(shouldDestroy) {
      destroyed = shouldDestroy;
    },
  };
  const lockSet = postgreSQLLocationLockSet(
    { async connect() { return lockClient; } },
    new AsyncLocalStorage(),
    'catalog',
  );
  await assert.rejects(
    lockSet(new AbortController().signal, async () => {}, [
      { key: 'table', mode: 'exclusive' },
    ]),
    queryFailure,
  );
  assert.equal(destroyed, true);

  const unlockClient = {
    async query(sql) {
      if (/pg_advisory_lock(?:_shared)?\(/u.test(sql)) {
        return { rows: [] };
      }
      throw new Error('unlock failed');
    },
    release(shouldDestroy) {
      destroyed = shouldDestroy;
    },
  };
  const unlockSet = postgreSQLLocationLockSet(
    { async connect() { return unlockClient; } },
    new AsyncLocalStorage(),
    'catalog',
  );
  assert.equal(
    await unlockSet(new AbortController().signal, async () => 'done', [
      { key: 'table', mode: 'exclusive' },
    ]),
    'done',
  );
  assert.equal(destroyed, true);
});

test('uses a supplied lock wrapper and falls back to the PostgreSQL lock', async () => {
  const calls = [];
  const postgresLock = async (_signal, action, key, mode) => {
    calls.push(['postgres', key, mode]);
    return await action();
  };
  const suppliedLock = async (_signal, action, key, mode) => {
    calls.push(['supplied', key, mode]);
    return await action();
  };
  const wrapped = wrapPostgreSQLLocationLock(postgresLock, suppliedLock);
  const direct = wrapPostgreSQLLocationLock(postgresLock, undefined);

  assert.equal(
    await wrapped(
      new AbortController().signal,
      async () => 'wrapped',
      'table',
      'shared',
    ),
    'wrapped',
  );
  assert.equal(
    await direct(new AbortController().signal, async () => 'direct', 'table'),
    'direct',
  );
  assert.deepEqual(calls, [
    ['supplied', 'table', 'shared'],
    ['postgres', 'table', 'shared'],
    ['postgres', 'table', undefined],
  ]);
});

test('wraps PostgreSQL lock sets with supplied lock providers', async () => {
  const calls = [];
  const postgresLockSet = async (_signal, action, locks) => {
    calls.push(['postgres', locks.map(({ key }) => key)]);
    return await action();
  };
  const suppliedLock = async (_signal, action, key, mode) => {
    calls.push(['lock', key, mode]);
    return await action();
  };
  const suppliedLockSet = async (_signal, action, locks) => {
    calls.push(['lock-set', locks.map(({ key }) => key)]);
    return await action();
  };
  const signal = new AbortController().signal;
  const locks = [
    { key: 'first', mode: 'shared' },
    { key: 'second', mode: 'exclusive' },
  ];

  const wrappedSet = wrapPostgreSQLLocationLockSet(
    postgresLockSet,
    suppliedLock,
    suppliedLockSet,
  );
  assert.equal(
    await wrappedSet(signal, async () => 'set result', locks),
    'set result',
  );
  const wrappedLocks = wrapPostgreSQLLocationLockSet(
    postgresLockSet,
    suppliedLock,
    undefined,
  );
  assert.equal(
    await wrappedLocks(signal, async () => 'locks result', locks),
    'locks result',
  );
  assert.equal(
    await wrappedLocks(signal, async () => 'empty result', []),
    'empty result',
  );
  const directSet = wrapPostgreSQLLocationLockSet(
    postgresLockSet,
    undefined,
    undefined,
  );
  assert.equal(
    await directSet(signal, async () => 'direct result', locks),
    'direct result',
  );

  assert.deepEqual(calls, [
    ['lock-set', ['first', 'second']],
    ['postgres', ['first', 'second']],
    ['lock', 'first', 'shared'],
    ['lock', 'second', 'exclusive'],
    ['postgres', ['first', 'second']],
    ['lock', 'catalog', 'exclusive'],
    ['postgres', []],
    ['postgres', ['first', 'second']],
  ]);
});

test('uses nested PostgreSQL lock providers ahead of top-level defaults', async () => {
  const calls = [];
  const client = {
    async query() {
      return { rows: [] };
    },
    release() {},
  };
  const pool = { async connect() { return client; } };
  const nestedLock = async (_signal, action, key, mode) => {
    calls.push(['nested-lock', key, mode]);
    return await action();
  };
  const nestedLockSet = async (_signal, action, locks) => {
    calls.push(['nested-set', locks.map(({ key }) => key)]);
    return await action();
  };
  const unusedFallback = async () => {
    calls.push(['top-level fallback']);
  };
  const locks = createPostgreSQLCatalogLocationLocks(
    pool,
    new AsyncLocalStorage(),
    'catalog',
    {
      catalogLocationLock: unusedFallback,
      catalogLocationLockSet: unusedFallback,
      locking: {
        catalogLocation: nestedLock,
        catalogLocationSet: nestedLockSet,
      },
    },
  );
  const signal = new AbortController().signal;

  assert.equal(
    await locks.catalogLocationLock(signal, async () => 'single', 'table'),
    'single',
  );
  assert.equal(
    await locks.catalogLocationLockSet(
      signal,
      async () => 'set',
      [{ key: 'other', mode: 'shared' }],
    ),
    'set',
  );
  assert.deepEqual(calls, [
    ['nested-lock', 'table', undefined],
    ['nested-set', ['other']],
  ]);
});

test('handles work rejection when the signal is already aborted', async () => {
  const controller = new AbortController();
  const abortReason = new Error('request already cancelled');
  controller.abort(abortReason);
  const lateError = new Error('authorization rejected');
  const work = Promise.reject(lateError);
  const unhandled = [];
  const onUnhandled = (error) => unhandled.push(error);
  process.on('unhandledRejection', onUnhandled);
  try {
    await assert.rejects(
      awaitWithSignal(work, controller.signal),
      (error) => error === abortReason,
    );
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(unhandled, []);
  } finally {
    process.off('unhandledRejection', onUnhandled);
  }
});

test('marks metadata-validating backends and carries that capability to wrappers', () => {
  assert.equal(backendValidatesTableMetadata(null), false);
  assert.equal(backendValidatesTableMetadata('backend'), false);
  assert.equal(backendValidatesTableMetadata({}), false);

  const backend = {};
  assert.equal(markBackendTableMetadataValidation(backend), backend);
  assert.equal(backendValidatesTableMetadata(backend), true);

  const wrapper = {};
  assert.equal(
    inheritBackendTableMetadataValidation(backend, wrapper),
    wrapper,
  );
  assert.equal(backendValidatesTableMetadata(wrapper), true);

  const plainWrapper = {};
  inheritBackendTableMetadataValidation({}, plainWrapper);
  assert.equal(backendValidatesTableMetadata(plainWrapper), false);

  const unreadable = new Proxy({}, {
    get() {
      throw new Error('property access denied');
    },
  });
  assert.equal(backendValidatesTableMetadata(unreadable), false);
});

test('marks backends that validate table location overlaps', () => {
  assert.equal(backendValidatesTableLocationOverlaps(null), false);
  assert.equal(backendValidatesTableLocationOverlaps('backend'), false);
  assert.equal(backendValidatesTableLocationOverlaps({}), false);

  const backend = {};
  assert.equal(markBackendTableLocationOverlapValidation(backend), backend);
  assert.equal(backendValidatesTableLocationOverlaps(backend), true);
  const unreadable = new Proxy({}, {
    get() {
      throw new Error('property access denied');
    },
  });
  assert.equal(backendValidatesTableLocationOverlaps(unreadable), false);
});

test('logs persistent cache failures without letting logging break startup', () => {
  const entries = [];
  logValidationCacheOpenFailure((entry) => entries.push(entry), 'SQLite');
  assert.equal(entries.length, 1);
  assert.equal(entries[0].level, 'warn');
  assert.match(entries[0].message, /SQLite snapshot validation cache/u);

  assert.doesNotThrow(() => logValidationCacheOpenFailure(() => {
    throw new Error('logger unavailable');
  }, 'PostgreSQL'));

  let stderr = '';
  const originalWrite = process.stderr.write;
  process.stderr.write = (chunk) => {
    stderr += chunk;
    return true;
  };
  try {
    logValidationCacheOpenFailure(undefined, 'SQLite');
  } finally {
    process.stderr.write = originalWrite;
  }
  assert.match(stderr, /metadata validation will continue without/u);
});
