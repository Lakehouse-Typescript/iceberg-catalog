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
      { status: 409 },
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
    assert.equal(published, table);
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
