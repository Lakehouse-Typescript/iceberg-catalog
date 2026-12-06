import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { IcebergError } from 'iceberg-typescript';
import { HttpError } from '../dist/shared/http-utils.js';
import {
  authorizedSqlCatalog,
} from '../dist/catalog/sql/authorized-catalog.js';
import {
  authorizeSqlTableRead,
  guardWritableSqlTable,
  isSqlCatalogTable,
  isTableMetadata,
  validatePublishedTable,
} from '../dist/catalog/sql/table-access.js';
import {
  emptyReadRestrictions,
  isMissingSqlTable,
} from '../dist/catalog/sql/sql-table-policy.js';
import {
  createAuthorizedSqlView,
  loadAuthorizedSqlView,
} from '../dist/catalog/sql/authorized-views.js';

test('classifies empty SQL restrictions and missing table errors', () => {
  assert.equal(emptyReadRestrictions(undefined), true);
  assert.equal(emptyReadRestrictions(null), false);
  assert.equal(emptyReadRestrictions([]), false);
  assert.equal(emptyReadRestrictions({ unknown: true }), false);
  assert.equal(emptyReadRestrictions({
    'required-column-projections': [],
  }), true);
  assert.equal(emptyReadRestrictions({
    'required-column-projections': ['id'],
  }), false);
  assert.equal(emptyReadRestrictions({
    'required-column-projections': 'id',
  }), false);
  assert.equal(emptyReadRestrictions({ 'required-row-filter': null }), true);
  assert.equal(emptyReadRestrictions({ 'required-row-filter': true }), true);
  assert.equal(emptyReadRestrictions({
    'required-row-filter': { type: 'true' },
  }), true);
  assert.equal(emptyReadRestrictions({
    'required-row-filter': { type: 'true', extra: true },
  }), false);
  assert.equal(emptyReadRestrictions({ 'required-row-filter': false }), false);
  assert.equal(emptyReadRestrictions({
    'required-row-filter': null,
    'required-column-projections': [],
  }), true);

  assert.equal(
    isMissingSqlTable(new IcebergError('CATALOG_NOT_FOUND', 'missing')),
    true,
  );
  assert.equal(
    isMissingSqlTable(new IcebergError('FILE_NOT_FOUND', 'missing')),
    true,
  );
  assert.equal(isMissingSqlTable(new HttpError(404, 'missing')), true);
  assert.equal(isMissingSqlTable(new HttpError(500, 'broken')), false);
  assert.equal(isMissingSqlTable(new Error('unexpected')), false);
});

test('checks namespace locations before SQL namespace creation', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-sql-location-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const existingLocation = pathToFileURL(join(warehouse, 'existing')).href;
    const namespaces = [['existing']];
    let created;
    const backend = {
      name: 'sql-location-test',
      warehouse,
      async listNamespaces(parent) {
        return parent.length === 0 ? namespaces : [];
      },
      async loadNamespace() {
        return { location: existingLocation };
      },
    };
    const catalog = {
      async createNamespace(...args) {
        created = args;
        return 'created';
      },
    };
    const sql = authorizedSqlCatalog(
      catalog,
      backend,
      async () => {},
      async () => {},
      undefined,
    );

    await assert.rejects(
      sql.createNamespace(
        ['new'],
        { location: existingLocation },
        { signal: new AbortController().signal },
      ),
      { status: 400 },
    );
    assert.equal(created, undefined);

    namespaces.length = 0;
    assert.equal(await sql.createNamespace(['new']), 'created');
    assert.deepEqual(created, [['new'], {}, undefined]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('hides missing SQL namespaces from callers without namespace access', async () => {
  const warehouse = '/tmp/iceberg-sql-authorization-test';
  const backend = {
    name: 'sql-authorization-test',
    warehouse,
    async listNamespaces() {
      return [];
    },
  };
  const catalog = {
    async listTables() {
      throw new HttpError(404, 'Namespace not found', 'NotFoundException');
    },
  };
  const sql = authorizedSqlCatalog(
    catalog,
    backend,
    async (_action, resource) => {
      if (resource.kind === 'namespace') {
        throw new HttpError(403, 'Forbidden', 'ForbiddenException');
      }
    },
    async () => {},
    undefined,
  );

  await assert.rejects(sql.listTables(['finance']), { status: 403 });
});

test('keeps a visible missing SQL namespace as a not-found response', async () => {
  const backend = {
    name: 'sql-authorization-test',
    warehouse: '/tmp/iceberg-sql-authorization-test',
    async listNamespaces() {
      return [];
    },
  };
  const catalog = {
    async listTables() {
      throw new HttpError(404, 'Namespace not found', 'NotFoundException');
    },
  };
  let namespaceRead = false;
  const sql = authorizedSqlCatalog(
    catalog,
    backend,
    async (_action, resource) => {
      if (resource.kind === 'namespace') {
        namespaceRead = true;
      }
    },
    async () => {},
    undefined,
  );

  await assert.rejects(sql.listTables(['missing']), { status: 404 });
  assert.equal(namespaceRead, true);
});

test('filters hidden SQL resources and authorizes empty listings', async () => {
  const reads = [];
  let includeRootNamespaces = true;
  const backend = {
    name: 'sql-filter-test',
    warehouse: '/tmp/iceberg-sql-filter-test',
    async listNamespaces(parent) {
      if (parent.length) {
        return [];
      }
      return includeRootNamespaces ? [['visible'], ['hidden']] : [];
    },
  };
  const catalog = {
    async listNamespaces(parent) {
      return await backend.listNamespaces(parent);
    },
    async listTables(namespace) {
      if (namespace[0] === 'empty') {
        return [];
      }
      return [
        { namespace: [...namespace], name: 'visible' },
        { namespace: [...namespace], name: 'hidden' },
      ];
    },
  };
  const sql = authorizedSqlCatalog(
    catalog,
    backend,
    async (action, resource) => {
      reads.push([action, resource]);
      if (resource.namespace?.[0] === 'hidden' ||
        resource.identifier?.name === 'hidden') {
        throw new HttpError(403, 'Forbidden', 'ForbiddenException');
      }
    },
    async () => {},
    undefined,
  );

  assert.deepEqual(await sql.listNamespaces([]), [['visible']]);
  assert.deepEqual(await sql.listTables(['visible']), [
    { namespace: ['visible'], name: 'visible' },
  ]);
  assert.deepEqual(await sql.listNamespaces(['visible']), []);
  assert.deepEqual(await sql.listTables(['empty']), []);

  includeRootNamespaces = false;
  assert.deepEqual(await sql.listNamespaces([]), []);
  assert.equal(reads.some(([, resource]) => resource.kind === 'catalog'), true);
  assert.equal(reads.some(([, resource]) =>
    resource.kind === 'namespace' && resource.namespace[0] === 'empty'), true);
});

test('preserves non-not-found SQL table listing errors', async () => {
  const failure = new Error('storage lookup failed');
  const sql = authorizedSqlCatalog(
    { async listTables() { throw failure; } },
    { name: 'sql-error-test', warehouse: '/tmp/iceberg-sql-error-test' },
    async () => {},
    async () => {},
    undefined,
  );

  await assert.rejects(sql.listTables(['analytics']), failure);
});

test('rejects SQL table loads without complete metadata', async () => {
  let validationCount = 0;
  const sql = authorizedSqlCatalog(
    { async loadTable() { return { metadata: {} }; } },
    { name: 'sql-load-test', warehouse: '/tmp/iceberg-sql-load-test' },
    async () => {},
    async () => { validationCount += 1; },
    undefined,
  );

  await assert.rejects(
    sql.loadTable({ namespace: ['analytics'], name: 'events' }),
    { status: 503 },
  );
  assert.equal(validationCount, 0);

  const identifier = { namespace: ['analytics'], name: 'events' };
  const metadata = {
    location: 'file:///warehouse/analytics/events',
    'format-version': 2,
    snapshots: [],
    properties: {},
  };
  const completeTable = {
    metadata,
    metadataLocation: 'file:///warehouse/analytics/events/metadata.json',
    scanColumns() {
      return 'scanned';
    },
  };
  const loadOptions = [];
  const validations = [];
  const completeSql = authorizedSqlCatalog(
    {
      async loadTable(_identifier, options) {
        loadOptions.push(options);
        return completeTable;
      },
    },
    { name: 'sql-load-test', warehouse: '/tmp/iceberg-sql-load-test' },
    async () => {},
    async (...args) => validations.push(args),
    undefined,
  );
  const signal = new AbortController().signal;
  const defaultLoad = await completeSql.loadTable(identifier);
  const signaledLoad = await completeSql.loadTable(identifier, { signal });
  assert.equal(defaultLoad.scanColumns(), 'scanned');
  assert.equal(signaledLoad.scanColumns(), 'scanned');
  assert.deepEqual(loadOptions, [undefined, { signal }]);
  assert.deepEqual(validations.map(([, , options]) => options), [
    undefined,
    { signal },
  ]);
});

test('reports when the SQL catalog cannot create namespaces', async () => {
  const sql = authorizedSqlCatalog(
    {},
    { name: 'sql-create-test', warehouse: '/tmp/iceberg-sql-create-test' },
    async () => {},
    async () => {},
    undefined,
  );

  await assert.rejects(sql.createNamespace(['analytics'], {}), {
    status: 501,
  });
});

test('rechecks the namespace location while SQL publishes a table', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-sql-location-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const originalLocation = pathToFileURL(
      join(warehouse, 'analytics'),
    ).href;
    const movedLocation = pathToFileURL(
      join(warehouse, 'moved'),
    ).href;
    let currentLocation = originalLocation;
    let created = false;
    const backend = {
      name: 'sql-location-test',
      warehouse,
      async listNamespaces() {
        return [];
      },
      async loadNamespace() {
        return { location: currentLocation };
      },
      async listTableLocations() {
        return [];
      },
    };
    const catalog = {
      async createTable() {
        created = true;
        throw new Error('table must not be published');
      },
    };
    const lock = async (_signal, action) => {
      currentLocation = movedLocation;
      return await action();
    };
    const sql = authorizedSqlCatalog(
      catalog,
      backend,
      async () => {},
      async () => {},
      lock,
    );

    await assert.rejects(
      sql.createTable(
        { namespace: ['analytics'], name: 'events' },
        { type: 'struct', fields: [] },
      ),
      /inside their namespace location/u,
    );
    assert.equal(created, false);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('applies deleted-location checks to SQL creates and table transactions', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-sql-deleted-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const namespace = join(warehouse, 'analytics');
    const location = pathToFileURL(join(namespace, 'table-events')).href;
    let createCalls = 0;
    const backend = {
      name: 'sql-deleted-location-test',
      warehouse,
      async loadNamespace() {
        return { location: pathToFileURL(namespace).href };
      },
      async listTableLocations() {
        return [];
      },
      async listDeletedTabularsPage() {
        return {
          values: [{
            id: 'deleted-event-table',
            type: 'table',
            location,
            metadataLocation: pathToFileURL(
              join(namespace, 'table-events', 'metadata', 'v1.json'),
            ).href,
          }],
          nextPageToken: null,
        };
      },
      async softDeleteTabular() {},
    };
    const catalog = {
      async createTable() {
        createCalls += 1;
        return {};
      },
      async loadTable() {
        throw new IcebergError('CATALOG_NOT_FOUND', 'table not found');
      },
      async createTransaction() {
        createCalls += 1;
        return {};
      },
    };
    const sql = authorizedSqlCatalog(
      catalog,
      backend,
      async () => {},
      async () => {},
      undefined,
    );
    const identifier = { namespace: ['analytics'], name: 'events' };
    const schema = { type: 'struct', 'schema-id': 0, fields: [] };

    await assert.rejects(
      sql.createTable(identifier, schema, { location }),
      { status: 400 },
    );
    await assert.rejects(
      sql.createTransaction(identifier, schema, async () => {}, { location }),
      { status: 400 },
    );
    assert.equal(createCalls, 0);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('uses soft deletion and scoped purge for SQL table drops', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-sql-drop-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const location = pathToFileURL(
      join(warehouse, 'analytics', 'events'),
    ).href;
    const table = {
      metadata: {
        location,
        'format-version': 2,
        snapshots: [],
        properties: {},
      },
      metadataLocation: pathToFileURL(
        join(warehouse, 'analytics', 'events', 'metadata', 'v1.json'),
      ).href,
      scanColumns() {},
    };
    const drops = [];
    const catalog = {
      async loadTable() {
        return table;
      },
      async dropTable(...args) {
        drops.push(args);
        return true;
      },
    };
    const softDeletes = [];
    const purges = [];
    const backend = {
      name: 'sql-drop-test',
      warehouse,
      async softDeleteTabular(...args) {
        softDeletes.push(args);
        return { id: 'deleted' };
      },
      async purgeTableScoped(...args) {
        purges.push(args);
        return true;
      },
    };
    let validations = 0;
    const sql = authorizedSqlCatalog(
      catalog,
      backend,
      async () => {},
      async () => { validations += 1; },
      undefined,
      undefined,
      [],
      undefined,
      undefined,
      { retentionMs: 60_000 },
    );
    const identifier = { namespace: ['analytics'], name: 'events' };
    const signal = new AbortController().signal;

    assert.equal(
      await sql.dropTable(identifier, { signal }),
      true,
    );
    assert.equal(softDeletes.length, 1);
    assert.deepEqual(softDeletes[0].slice(0, 2), [identifier, 'table']);
    assert.equal(softDeletes[0][4], location);
    assert.ok(softDeletes[0][2] > Date.now());
    assert.equal(drops.length, 0);

    assert.equal(
      await sql.dropTable(identifier, { purge: true, signal }),
      true,
    );
    assert.equal(purges.length, 1);
    assert.deepEqual(purges[0].slice(0, 2), [identifier, location]);
    assert.equal(drops.length, 0);
    assert.equal(validations, 4);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('authorizes SQL table transactions for missing and existing tables', async () => {
  const identifier = { namespace: ['analytics'], name: 'events' };
  const metadata = {
    location: 'file:///warehouse/analytics/events',
    'format-version': 2,
    snapshots: [],
    properties: {},
  };
  const table = {
    metadata,
    metadataLocation: 'file:///warehouse/analytics/events/metadata.json',
  };
  const schema = { type: 'struct', 'schema-id': 0, fields: [] };

  const runTransaction = async (existingTable) => {
    const authorizations = [];
    const validations = [];
    const transactions = [];
    const catalog = {
      name: 'sql-transaction-test',
      warehouse: '/warehouse',
      async loadNamespace() {
        return {};
      },
      async listTableLocations() {
        return [];
      },
      async loadTable() {
        if (existingTable === undefined) {
          throw new IcebergError('CATALOG_NOT_FOUND', 'table does not exist');
        }
        return existingTable;
      },
      async createTransaction(
        receivedIdentifier,
        receivedSchema,
        work,
        definition,
        options,
      ) {
        assert.strictEqual(this, catalog);
        assert.deepEqual(receivedIdentifier, identifier);
        assert.deepEqual(receivedSchema, schema);
        transactions.push({ definition, options });
        const transaction = { active: true };
        await work(transaction);
        return table;
      },
    };
    const sql = authorizedSqlCatalog(
      catalog,
      catalog,
      async (action, resource) => authorizations.push([action, resource]),
      async (...args) => validations.push(args),
      undefined,
    );
    const workCalls = [];
    const published = await sql.createTransaction(
      identifier,
      schema,
      async (transaction) => workCalls.push(transaction),
    );
    assert.deepEqual(published, table);
    assert.deepEqual(workCalls, [{ active: true }]);
    assert.equal(transactions.length, 1);
    assert.equal(
      transactions[0].definition.location,
      'file:///warehouse/analytics/table-events',
    );
    assert.equal(transactions[0].options, undefined);
    assert.deepEqual(authorizations.map(([action]) => action), [
      'write',
      'write',
      'write',
    ]);
    return validations;
  };

  assert.equal((await runTransaction(undefined)).length, 1);
  assert.equal((await runTransaction(table)).length, 2);

  const lookupFailure = new Error('table lookup failed');
  const catalog = {
    name: 'sql-transaction-test',
    warehouse: '/warehouse',
    async loadNamespace() {
      return {};
    },
    async listTableLocations() {
      return [];
    },
    async loadTable() {
      throw lookupFailure;
    },
    async createTransaction() {
      assert.fail('transactions are not started after lookup failures');
    },
  };
  const sql = authorizedSqlCatalog(
    catalog,
    catalog,
    async () => {},
    async () => {},
    undefined,
  );
  await assert.rejects(
    sql.createTransaction(identifier, schema, async () => {}),
    lookupFailure,
  );
});

test('guards SQL table methods and validates metadata property changes', async () => {
  const identifier = { namespace: ['analytics'], name: 'events' };
  const metadata = {
    location: 'file:///warehouse/analytics/events',
    'format-version': 2,
    snapshots: [],
    properties: { existing: 'yes' },
  };
  const makeTable = (methodOverrides = {}) => ({
    metadata,
    metadataLocation: 'file:///warehouse/analytics/events/metadata.json',
    scanColumns() {
      return this === table;
    },
    append() {},
    updateProperties() {},
    unsupportedOperation() {},
    ...methodOverrides,
  });
  const table = makeTable();
  assert.equal(isTableMetadata(metadata), true);
  assert.equal(isTableMetadata({ location: '/warehouse' }), false);
  assert.equal(isSqlCatalogTable(table), true);
  assert.equal(isSqlCatalogTable({ metadata, metadataLocation: 1 }), false);

  const validationCalls = [];
  const validateTable = async (...args) => validationCalls.push(args);
  await validatePublishedTable(identifier, {
    metadata,
    metadataLocation: table.metadataLocation,
  }, undefined, validateTable);
  await assert.rejects(
    validatePublishedTable(identifier, { metadata }, undefined, validateTable),
    { status: 503 },
  );

  const hidden = async () => { throw new HttpError(403, 'hidden'); };
  await assert.rejects(authorizeSqlTableRead({
    namespace: ['analytics'],
    name: 'snapshots',
  }, hidden), (error) => {
    assert.equal(error instanceof IcebergError, true);
    assert.equal(error.icebergCode, 'CATALOG_NOT_FOUND');
    return true;
  });
  const denied = new HttpError(403, 'denied');
  await assert.rejects(authorizeSqlTableRead(identifier, async () => {
    throw denied;
  }), denied);
  await authorizeSqlTableRead(identifier, async () => {});

  const authorizations = [];
  const fallbackSignal = new AbortController().signal;
  const explicitSignal = new AbortController().signal;
  let writeResult;
  let latestTable = makeTable();
  const sourceTable = makeTable({
    scanColumns() {
      return this === sourceTable;
    },
    append(...args) {
      return args;
    },
    updateProperties() {
      return writeResult;
    },
  });
  const guarded = guardWritableSqlTable(
    sourceTable,
    identifier,
    async (action, resource) => authorizations.push([action, resource]),
    validateTable,
    fallbackSignal,
    async () => latestTable,
  );

  assert.equal(guarded.scanColumns(), true);
  await assert.rejects(guarded.unsupportedOperation(), { status: 501 });

  writeResult = makeTable();
  const updateResult = await guarded.updateProperties(
    { added: 'value' },
    ['existing'],
    { signal: explicitSignal },
  );
  assert.equal(typeof updateResult.append, 'function');
  const propertyValidation = validationCalls.find(([, published]) =>
    published.metadata.properties.added === 'value');
  assert.equal(propertyValidation[2].signal, explicitSignal);
  assert.deepEqual(propertyValidation[1].metadata.properties, {
    added: 'value',
  });

  writeResult = undefined;
  await guarded.updateProperties({ bad: 1 }, [], null);
  await guarded.updateProperties({ good: 'value' }, ['bad'], null);
  assert.equal(validationCalls.some(([, published]) =>
    published.metadata.properties.bad === 1), false);
  const appendResult = await guarded.append({ signal: {} });
  assert.deepEqual(appendResult, [{ signal: {} }]);
  assert.equal(validationCalls.at(-1)[2].signal, fallbackSignal);

  latestTable = {};
  await assert.rejects(guarded.append(), { status: 503 });
  assert.deepEqual(authorizations.map(([action, resource]) => [
    action,
    resource.kind,
  ]), [
    ['write', 'namespace'],
    ['write', 'table'],
    ['write', 'namespace'],
    ['write', 'table'],
    ['write', 'namespace'],
    ['write', 'table'],
    ['write', 'namespace'],
    ['write', 'table'],
    ['write', 'namespace'],
    ['write', 'table'],
  ]);
  assert.ok(authorizations.every(([, resource]) =>
    resource.kind !== 'table' || resource.identifier === identifier));
});

test('authorizes, validates, and creates SQL views through the catalog', async () => {
  const warehouse = '/tmp/authorized-sql-view-test';
  const identifier = { namespace: ['analytics'], name: 'daily' };
  const metadataLocation =
    'file:///tmp/authorized-sql-view-test/analytics/view-daily/metadata.json';
  const view = {
    metadata: {
      location: 'file:///tmp/authorized-sql-view-test/analytics/view-daily',
    },
    metadataLocation,
  };
  const authorizations = [];
  const backend = {
    name: 'authorized-sql-view-test',
    warehouse,
    async loadNamespace() {
      return {};
    },
    async listTableLocations() {
      return [];
    },
  };
  const signal = new AbortController().signal;
  const catalog = {
    async loadView(receivedIdentifier, options) {
      assert.deepEqual(receivedIdentifier, identifier);
      assert.equal(options.signal, signal);
      return view;
    },
  };

  assert.equal(await loadAuthorizedSqlView(
    catalog,
    backend,
    identifier,
    { signal },
    async (...args) => authorizations.push(args),
    new AbortController().signal,
  ), view);
  assert.deepEqual(authorizations.map(([action]) => action), ['read', 'read']);

  await assert.rejects(
    loadAuthorizedSqlView(
      {},
      backend,
      identifier,
      undefined,
      async () => {},
      signal,
    ),
    { status: 501 },
  );
  const invalidIdentifierAuthorizations = [];
  await assert.rejects(
    loadAuthorizedSqlView(
      catalog,
      backend,
      { namespace: ['analytics'], name: '' },
      undefined,
      async (...args) => invalidIdentifierAuthorizations.push(args),
      signal,
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.deepEqual(invalidIdentifierAuthorizations, []);

  const createdCatalog = {
    async loadTable() {
      throw new IcebergError('CATALOG_NOT_FOUND', 'table not found');
    },
    async createView(receivedIdentifier, definition, options) {
      assert.deepEqual(receivedIdentifier, identifier);
      assert.equal(options, undefined);
      return {
        ...view,
        metadata: { location: definition.location },
      };
    },
  };
  const created = await createAuthorizedSqlView(
    createdCatalog,
    backend,
    async (...args) => authorizations.push(args),
    undefined,
    identifier,
    {},
    undefined,
    signal,
  );
  assert.equal(created.metadata.location,
    'file:///tmp/authorized-sql-view-test/analytics/view-daily');
  assert.deepEqual(authorizations.slice(-2).map(([action]) => action), [
    'write',
    'write',
  ]);

  await assert.rejects(
    createAuthorizedSqlView(
      {
        async loadTable() {
          return {};
        },
        async createView() {
          assert.fail('an existing table must prevent view creation');
        },
      },
      backend,
      async () => {},
      undefined,
      identifier,
      {},
      undefined,
      signal,
    ),
    { status: 409 },
  );

  const missingFromBoth = {
    async loadTable() {
      throw new IcebergError('FILE_NOT_FOUND', 'table not found');
    },
    async loadView() {
      throw new HttpError(404, 'view not found');
    },
  };
  await assert.rejects(
    createAuthorizedSqlView(
      missingFromBoth,
      backend,
      async () => {},
      undefined,
      identifier,
      {},
      undefined,
      signal,
    ),
    { status: 501 },
  );

  const abortedLookup = new AbortController();
  const abortReason = new Error('view lookup cancelled');
  await assert.rejects(
    createAuthorizedSqlView(
      {
        async loadTable() {
          abortedLookup.abort(abortReason);
          throw abortReason;
        },
      },
      backend,
      async () => {},
      undefined,
      identifier,
      {},
      undefined,
      abortedLookup.signal,
    ),
    (error) => error === abortReason,
  );
  await assert.rejects(
    loadAuthorizedSqlView(
      {
        async loadView() {
          return {
            metadata: { location: view.metadata.location },
            metadataLocation: 'file:///outside/metadata.json',
          };
        },
      },
      backend,
      identifier,
      undefined,
      async () => {},
      signal,
    ),
    { icebergCode: 'ACCESS_DENIED' },
  );

  const dropped = [];
  const unsafeBackend = {
    ...backend,
    async dropView(receivedIdentifier) {
      dropped.push(receivedIdentifier);
    },
  };
  const createsUnsafeView = {
    async loadTable() {
      throw new IcebergError('CATALOG_NOT_FOUND', 'table not found');
    },
    async createView() {
      return {
        metadata: { location: 'file:///outside/view' },
        metadataLocation: 'file:///outside/view/metadata.json',
      };
    },
  };
  await assert.rejects(
    createAuthorizedSqlView(
      createsUnsafeView,
      unsafeBackend,
      async () => {},
      undefined,
      identifier,
      {},
      undefined,
      signal,
    ),
    { icebergCode: 'ACCESS_DENIED' },
  );
  assert.deepEqual(dropped, [identifier]);

  const cleanupFailure = new Error('view cleanup failed');
  await assert.rejects(
    createAuthorizedSqlView(
      createsUnsafeView,
      {
        ...backend,
        async dropView() {
          throw cleanupFailure;
        },
      },
      async () => {},
      undefined,
      identifier,
      {},
      undefined,
      signal,
    ),
    (error) => error instanceof AggregateError &&
      error.errors.includes(cleanupFailure),
  );
});
