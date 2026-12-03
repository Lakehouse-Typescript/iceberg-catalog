// Workflow 12: one catalog server, two tenants, two warehouses.
//
// A SaaS analytics vendor hosts its customers on a shared catalog process.
// Each tenant gets its own warehouse root, and both tenants use the same
// namespace and table names (`sales.orders`), because their pipelines come
// from the same template. Clients discover their prefix through
// `GET /v1/config?warehouse=...`, load data with the TypeScript client, and
// report through `/v1/{prefix}/sql`. The workflow proves that nothing
// crosses tenants: listings, loads, ETags, metadata tables, SQL name
// resolution, storage locations, soft-deleted tables, maintenance policies,
// and catalog roles all stay inside the selected warehouse.
import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { createSQLiteMultiWarehouseServer } from '../../dist/index.js';
import {
  epochDay,
  isoDate,
  money,
  normalizeSqlRows,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const tenants = {
  acme: { seed: 1201, orders: 1_200, customers: 90 },
  globex: { seed: 1202, orders: 700, customers: 35 },
};
const firstDay = epochDay('2026-11-16');
const orders = { namespace: ['sales'], name: 'orders' };

const orderSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'order_id', required: true, type: 'long' },
    { id: 2, name: 'customer', required: true, type: 'string' },
    { id: 3, name: 'amount', required: true, type: 'decimal(12,2)' },
    { id: 4, name: 'order_day', required: true, type: 'date' },
  ],
};

function generateOrders(tenant) {
  const { seed, orders: count, customers } = tenants[tenant];
  const random = seededRandom(seed);
  return Array.from({ length: count }, (_, index) => ({
    order_id: BigInt(index + 1),
    customer: `${tenant}-c${random.integer(1, customers)}`,
    cents: BigInt(random.integer(100, 99_999)),
    day: firstDay + random.integer(0, 6),
  }));
}

function orderRow(order) {
  return {
    order_id: order.order_id,
    customer: order.customer,
    amount: money(order.cents),
    order_day: isoDate(order.day),
  };
}

function expectedDailyRevenue(rows) {
  const days = new Map();
  for (const row of rows) {
    const day = days.get(row.day) ?? { orders: 0n, cents: 0n };
    day.orders += 1n;
    day.cents += row.cents;
    days.set(row.day, day);
  }
  return [...days.entries()]
    .sort(([left], [right]) => left - right)
    .map(([day, { orders: count, cents }]) =>
      [isoDate(day), count, money(cents)]);
}

/** Wraps the multi-warehouse factory so the shared harness can start it. */
function multiWarehouseServer(options) {
  const { warehouse, database, ...rest } = options;
  return createSQLiteMultiWarehouseServer({
    ...rest,
    database,
    defaultWarehouse: 'acme',
    warehouses: {
      acme: { warehouse: join(warehouse, 'acme') },
      globex: { warehouse: join(warehouse, 'globex') },
    },
    authorizationManagement: { authorize: async () => true },
  });
}

test('12 multi-warehouse tenants share a server without sharing data', async (t) => {
  const lake = await startLakehouse(t, {
    createServer: multiWarehouseServer,
    softDelete: { retentionMs: 7 * 86_400_000 },
  });
  const data = {
    acme: generateOrders('acme'),
    globex: generateOrders('globex'),
  };
  const catalogs = {};
  const commits = { acme: [], globex: [] };
  const sqlFor = (tenant) => ({ prefix: tenant, namespace: ['sales'] });

  await t.test('discover each tenant prefix through GET /v1/config', async () => {
    const fallback = await lake.rest('GET', '/v1/config');
    assert.equal(fallback.status, 200);
    assert.equal(fallback.body.overrides.prefix, 'acme');
    for (const tenant of Object.keys(tenants)) {
      const config = await lake.rest(
        'GET',
        `/v1/config?warehouse=${tenant}`,
      );
      assert.equal(config.status, 200);
      assert.equal(config.body.overrides.prefix, tenant);
      assert.ok(config.body.endpoints.includes(
        'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}',
      ));
    }
    const unknown = await lake.rest('GET', '/v1/config?warehouse=initech');
    assert.ok(unknown.status >= 400 && unknown.status < 500);
    const twice = await lake.rest(
      'GET',
      '/v1/config?warehouse=acme&warehouse=globex',
    );
    assert.equal(twice.status, 400);
    // Without a prefix there is no implicit tenant for catalog routes.
    const unprefixed = await lake.rest('GET', '/v1/namespaces');
    assert.equal(unprefixed.status, 404);
  });

  await t.test('provision identical namespaces and tables per tenant', async () => {
    for (const tenant of Object.keys(tenants)) {
      catalogs[tenant] = await lake.connect({ warehouse: tenant });
      await catalogs[tenant].createNamespace(['sales'], {
        owner: `${tenant}-data-team`,
      });
      await catalogs[tenant].createTable(orders, orderSchema, {
        formatVersion: 2,
        partitionSpec: {
          'spec-id': 0,
          fields: [{
            'source-id': 4,
            'field-id': 1000,
            name: 'order_day',
            transform: 'identity',
          }],
        },
      });
    }
    // The default warehouse client lands in acme.
    const defaultClient = await lake.connect();
    assert.deepEqual(
      (await defaultClient.loadNamespace(['sales'])).owner,
      'acme-data-team',
    );
    assert.equal(
      (await catalogs.globex.loadNamespace(['sales'])).owner,
      'globex-data-team',
    );
  });

  await t.test('ingest both tenants concurrently through one server', async () => {
    const batchSize = 250;
    const jobs = Object.entries(data).map(async ([tenant, rows]) => {
      for (let start = 0; start < rows.length; start += batchSize) {
        const committed = await catalogs[tenant].append(
          orders,
          rows.slice(start, start + batchSize).map(orderRow),
        );
        commits[tenant].push(committed.metadata['current-snapshot-id']);
      }
    });
    await Promise.all(jobs);
    assert.equal(commits.acme.length, 5);
    assert.equal(commits.globex.length, 3);
    const shared = commits.acme.filter((id) => commits.globex.includes(id));
    assert.deepEqual(shared, []);
  });

  const report =
    'SELECT order_day, COUNT(*) AS orders, SUM(amount) AS revenue ' +
    'FROM orders GROUP BY order_day ORDER BY order_day';

  await t.test('reconcile each tenant revenue through its own SQL prefix', async () => {
    for (const tenant of Object.keys(tenants)) {
      const server = await lake.rows(report, sqlFor(tenant));
      assert.deepEqual(server, expectedDailyRevenue(data[tenant]));
      const [[customers]] = await lake.rows(
        'SELECT COUNT(*) FROM orders ' +
          `WHERE customer NOT LIKE '${tenant}-%'`,
        sqlFor(tenant),
      );
      assert.equal(customers, 0n);
    }
  });

  await t.test(
    'cross-check each tenant with an in-process SQL session',
    async () => {
      for (const tenant of Object.keys(tenants)) {
        const session = lake.clientSql(catalogs[tenant], ['sales']);
        const client = normalizeSqlRows((await session.query(report)).rows);
        assert.deepEqual(client, expectedDailyRevenue(data[tenant]));
      }
    },
  );

  await t.test('keep listings, loads, and metadata tables inside a tenant', async () => {
    const [acme, globex] = await Promise.all([
      catalogs.acme.loadTableMetadata(orders),
      catalogs.globex.loadTableMetadata(orders),
    ]);
    assert.notEqual(
      acme.metadata['table-uuid'],
      globex.metadata['table-uuid'],
    );
    assert.match(acme.metadata.location, /\/warehouse\/acme\//u);
    assert.match(globex.metadata.location, /\/warehouse\/globex\//u);
    for (const tenant of Object.keys(tenants)) {
      assert.deepEqual(
        await catalogs[tenant].listTables(['sales']),
        [orders],
      );
      const snapshots = await lake.rows(
        'SELECT snapshot_id FROM orders.snapshots ORDER BY committed_at',
        sqlFor(tenant),
      );
      assert.deepEqual(snapshots.map(([id]) => id), commits[tenant]);
      const namespaces = await lake.rows('SHOW NAMESPACES', sqlFor(tenant));
      assert.deepEqual(namespaces, [['sales']]);
    }
    // Naming the other tenant as a catalog or namespace resolves nothing.
    for (const query of [
      'SELECT COUNT(*) FROM globex.sales.orders',
      'SELECT COUNT(*) FROM orders o JOIN globex.sales.orders g ' +
        'ON o.order_id = g.order_id',
    ]) {
      const failure = await lake.sqlFailure(query, sqlFor('acme'));
      assert.equal(failure.status, 404);
    }
  });

  await t.test('never answer one tenant with another tenant ETag', async () => {
    const path = '/namespaces/sales/tables/orders';
    const acme = await lake.rest('GET', `/v1/acme${path}`);
    const etag = acme.headers.get('etag');
    assert.ok(etag);
    const cached = await lake.rest('GET', `/v1/acme${path}`, undefined, {
      headers: { 'if-none-match': etag },
    });
    assert.equal(cached.status, 304);
    const crossTenant = await lake.rest(
      'GET',
      `/v1/globex${path}`,
      undefined,
      { headers: { 'if-none-match': etag } },
    );
    assert.equal(crossTenant.status, 200);
    assert.notEqual(crossTenant.headers.get('etag'), etag);
    assert.equal(
      crossTenant.body.metadata['table-uuid'],
      (await catalogs.globex.loadTableMetadata(orders))
        .metadata['table-uuid'],
    );
  });

  await t.test('reject locations and registrations inside another tenant', async () => {
    const globex = await catalogs.globex.loadTableMetadata(orders);
    const globexRoot = join(lake.warehouse, 'globex');
    const before = await readdir(globexRoot, { recursive: true });
    const attempts = [
      () => catalogs.acme.createTable(
        { namespace: ['sales'], name: 'mirror' },
        orderSchema,
        { location: globex.metadata.location },
      ),
      () => catalogs.acme.createTable(
        { namespace: ['sales'], name: 'sibling' },
        orderSchema,
        { location: join(globexRoot, 'sales', 'sibling') },
      ),
      () => catalogs.acme.registerTable(
        { namespace: ['sales'], name: 'stolen' },
        globex.metadataLocation,
      ),
      () => catalogs.acme.createNamespace(['escape'], {
        location: `${join(lake.warehouse, 'acme')}/../globex/escape`,
      }),
    ];
    for (const attempt of attempts) {
      await assert.rejects(attempt, (error) => {
        assert.equal(error.status, 403);
        assert.doesNotMatch(error.message, /\/tmp\/|warehouse\//u);
        return true;
      });
    }
    assert.deepEqual(await catalogs.acme.listTables(['sales']), [orders]);
    assert.deepEqual(
      (await catalogs.acme.listNamespaces()).map((namespace) =>
        namespace.join('.')),
      ['sales'],
    );
    assert.deepEqual(
      (await readdir(globexRoot, { recursive: true })).sort(),
      before.sort(),
    );
  });

  await t.test('drop and undrop a table inside one warehouse only', async () => {
    const management = '/management/v1/warehouse';
    await catalogs.acme.dropTable(orders);
    const acmeDeleted = await lake.rest(
      'GET',
      `${management}/acme/deleted-tabulars`,
    );
    assert.equal(acmeDeleted.body['deleted-tabulars'].length, 1);
    const [entry] = acmeDeleted.body['deleted-tabulars'];
    assert.equal(entry['warehouse-id'], 'acme');
    const globexDeleted = await lake.rest(
      'GET',
      `${management}/globex/deleted-tabulars`,
    );
    assert.deepEqual(globexDeleted.body['deleted-tabulars'], []);

    // Globex keeps serving its own `sales.orders` while acme's is gone.
    const [[globexRows]] = await lake.rows(
      'SELECT COUNT(*) FROM orders',
      sqlFor('globex'),
    );
    assert.equal(globexRows, BigInt(data.globex.length));
    assert.equal(
      (await lake.sqlFailure('SELECT 1 FROM orders', sqlFor('acme'))).status,
      404,
    );

    const crossUndrop = await lake.rest(
      'POST',
      `${management}/globex/deleted-tabulars/${entry['deleted-id']}/undrop`,
    );
    assert.equal(crossUndrop.status, 404);
    const undrop = await lake.rest(
      'POST',
      `${management}/acme/deleted-tabulars/${entry['deleted-id']}/undrop`,
    );
    assert.equal(undrop.status, 204);
    assert.deepEqual(
      await lake.rows(
        'SELECT order_day, COUNT(*), SUM(amount) FROM orders ' +
          'GROUP BY order_day ORDER BY order_day',
        sqlFor('acme'),
      ),
      expectedDailyRevenue(data.acme),
    );
  });

  await t.test('scope maintenance policies and catalog roles per warehouse', async () => {
    const policy = await lake.rest(
      'PUT',
      '/management/v1/warehouse/acme/maintenance-policies',
      {
        type: 'system.snapshot-expiry',
        scope: { type: 'warehouse' },
        content: {
          version: '1',
          enabled: true,
          config: { 'min-snapshots-to-keep': 5 },
        },
      },
    );
    assert.equal(policy.status, 200);
    const globexPolicies = await lake.rest(
      'GET',
      '/management/v1/warehouse/globex/maintenance-policies',
    );
    assert.deepEqual(globexPolicies.body.policies, []);
    const scope = {
      type: 'table',
      identifier: { namespace: ['sales'], name: 'orders' },
    };
    for (const [tenant, expected] of [['acme', 1], ['globex', 0]]) {
      const resolved = await lake.rest(
        'POST',
        `/management/v1/warehouse/${tenant}/maintenance-policies/resolve`,
        { scope },
      );
      assert.equal(resolved.status, 200);
      assert.equal(resolved.body.policies.length, expected);
    }

    const role = await lake.rest(
      'POST',
      '/management/v1/catalog/acme/roles',
      { 'role-id': 'acme_readers' },
    );
    assert.equal(role.status, 201);
    const globexRoles = await lake.rest(
      'GET',
      '/management/v1/catalog/globex/roles',
    );
    assert.deepEqual(globexRoles.body.roles, []);
  });

  await t.test('route malformed and unknown prefixes safely', async () => {
    for (const path of [
      '/v1/ACME/namespaces',
      '/v1/initech/namespaces/sales/tables/orders',
      '/v1/acme%2Fglobex/namespaces',
      '/v1/..%2Fglobex/namespaces',
    ]) {
      const response = await lake.rest('GET', path);
      assert.ok(
        response.status >= 400 && response.status < 500,
        `${path} returned ${response.status}`,
      );
      assert.equal(response.body?.namespaces, undefined);
    }
    const unknownSql = await lake.sqlRequest('SELECT 1', {
      prefix: 'initech',
    });
    assert.ok(unknownSql.status >= 400 && unknownSql.status < 500);
    lake.assertNoServerErrors();
  });
});
