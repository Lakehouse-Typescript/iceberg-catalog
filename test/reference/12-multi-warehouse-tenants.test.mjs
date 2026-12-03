// Reference workflow 12: two tenants on one Apache Polaris server, each with
// its own Polaris catalog (warehouse), queried with Apache Spark.
//
// Same scenario as test/workflows/12-multi-warehouse-tenants.test.mjs: a
// SaaS vendor hosts customers on one catalog service, both tenants use the
// same `sales.orders` names, clients discover their prefix with
// `GET /v1/config?warehouse=...`, load with the TypeScript client, and report
// with SQL. Nothing may cross tenants: listings, loads, ETags, metadata
// tables, SQL name resolution, storage locations, drops, maintenance
// policies (Polaris policy API), and catalog roles.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import {
  epochDay,
  isoDate,
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const tenants = {
  acme: { seed: 1201, orders: 1_200, customers: 90 },
  globex: { seed: 1202, orders: 700, customers: 35 },
};
const firstDay = epochDay('2026-11-16');
const orders = { namespace: ['sales'], name: 'orders' };
const sql = { namespace: ['sales'] };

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

/** Sends an unprefixed Iceberg REST request to Polaris. */
async function raw(lake, method, path, headers = {}) {
  const response = await fetch(`${lake.base}/api/catalog${path}`, {
    method,
    headers: lake.headers(lake.adminToken, headers),
  });
  const text = await response.text();
  return {
    status: response.status,
    headers: response.headers,
    body: text ? JSON.parse(text) : undefined,
  };
}

test('12 reference: multi-tenant catalogs on one Polaris server', {
  skip: referenceSkip,
}, async (t) => {
  // Polaris catalog names are global in the shared stack.
  const suffix = randomUUID().replaceAll('-', '').slice(0, 10);
  const names = { acme: `acme_${suffix}`, globex: `globex_${suffix}` };
  const lakes = {
    acme: await startReferenceLakehouse(t, { catalogName: names.acme }),
    globex: await startReferenceLakehouse(t, { catalogName: names.globex }),
  };
  const data = {
    acme: generateOrders('acme'),
    globex: generateOrders('globex'),
  };
  const catalogs = {};
  const commits = { acme: [], globex: [] };

  await t.test('discover each tenant prefix through GET /v1/config', async () => {
    for (const tenant of Object.keys(tenants)) {
      const config = await raw(
        lakes.acme, 'GET', `/v1/config?warehouse=${names[tenant]}`,
      );
      assert.equal(config.status, 200);
      assert.equal(config.body.overrides.prefix, names[tenant]);
      assert.ok(config.body.endpoints.includes(
        'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}',
      ));
    }
    const unknown = await raw(
      lakes.acme, 'GET', '/v1/config?warehouse=initech',
    );
    assert.equal(unknown.status, 404);
    // Polaris resolves a repeated warehouse parameter to the first value
    // instead of rejecting the ambiguous request.
    const twice = await raw(
      lakes.acme,
      'GET',
      `/v1/config?warehouse=${names.acme}&warehouse=${names.globex}`,
    );
    assert.ok(twice.status === 400 ||
      twice.body.overrides.prefix === names.acme, JSON.stringify(twice));
    const unprefixed = await raw(lakes.acme, 'GET', '/v1/namespaces');
    assert.equal(unprefixed.status, 404);
  });

  await t.test('fall back to a default warehouse without a parameter', {
    skip: 'UNSUPPORTED Polaris: no default warehouse; GET /v1/config ' +
      'without ?warehouse returns 400 "Please specify a warehouse"',
  }, () => {});

  await t.test('provision identical namespaces and tables per tenant', async () => {
    for (const tenant of Object.keys(tenants)) {
      catalogs[tenant] = await lakes[tenant].connect();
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
    assert.equal(
      (await catalogs.acme.loadNamespace(['sales'])).owner,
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

  await t.test('reconcile each tenant revenue through its own catalog', async () => {
    for (const tenant of Object.keys(tenants)) {
      const server = await lakes[tenant].rows(report, sql);
      assert.deepEqual(server, expectedDailyRevenue(data[tenant]));
      const [[customers]] = await lakes[tenant].rows(
        'SELECT COUNT(*) FROM orders ' +
          `WHERE customer NOT LIKE '${tenant}-%'`,
        sql,
      );
      assert.equal(customers, 0n);
    }
  });

  await t.test('cross-check each tenant with an in-process SQL session', async () => {
    for (const tenant of Object.keys(tenants)) {
      const session = lakes[tenant].clientSql(catalogs[tenant], ['sales']);
      const client = normalizeSqlRows((await session.query(report)).rows);
      assert.deepEqual(client, expectedDailyRevenue(data[tenant]));
    }
  });

  await t.test('keep listings, loads, and metadata tables inside a tenant', async () => {
    const [acme, globex] = await Promise.all([
      catalogs.acme.loadTableMetadata(orders),
      catalogs.globex.loadTableMetadata(orders),
    ]);
    assert.notEqual(
      acme.metadata['table-uuid'],
      globex.metadata['table-uuid'],
    );
    assert.ok(acme.metadata.location.includes(`/${names.acme}/`));
    assert.ok(globex.metadata.location.includes(`/${names.globex}/`));
    for (const tenant of Object.keys(tenants)) {
      assert.deepEqual(
        await catalogs[tenant].listTables(['sales']),
        [orders],
      );
      const snapshots = await lakes[tenant].rows(
        'SELECT snapshot_id FROM sales.orders.snapshots ' +
          'ORDER BY committed_at',
        sql,
      );
      assert.deepEqual(snapshots.map(([id]) => id), commits[tenant]);
      const namespaces = await lakes[tenant].rows('SHOW NAMESPACES', sql);
      assert.deepEqual(namespaces, [['sales']]);
    }
    // Naming the other tenant's catalog resolves nothing in a session that
    // only registered this tenant's catalog.
    for (const query of [
      `SELECT COUNT(*) FROM ${names.globex}.sales.orders`,
      'SELECT COUNT(*) FROM orders o JOIN ' +
        `${names.globex}.sales.orders g ON o.order_id = g.order_id`,
    ]) {
      const failure = await lakes.acme.sqlFailure(query, sql);
      assert.equal(failure.status, 404);
    }
  });

  await t.test('never answer one tenant with another tenant ETag', async () => {
    const path = '/v1/namespaces/sales/tables/orders';
    const acme = await lakes.acme.rest('GET', path);
    const etag = acme.headers.get('etag');
    assert.ok(etag);
    const cached = await lakes.acme.rest('GET', path, undefined, {
      headers: { 'if-none-match': etag },
    });
    assert.equal(cached.status, 304);
    const crossTenant = await lakes.globex.rest('GET', path, undefined, {
      headers: { 'if-none-match': etag },
    });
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
    const globexRoot = lakes.globex.warehouse;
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
        { location: `file://${join(globexRoot, 'sales', 'sibling')}` },
      ),
      () => catalogs.acme.registerTable(
        { namespace: ['sales'], name: 'stolen' },
        globex.metadataLocation,
      ),
      () => catalogs.acme.createNamespace(['escape'], {
        location: `file://${lakes.acme.warehouse}/../${names.globex}/escape`,
      }),
    ];
    // Polaris answers 403 for disallowed table locations and 400 for a
    // custom namespace location. Its messages echo the supplied location
    // and the caller's allowed locations (already in /v1/config).
    for (const attempt of attempts) {
      await assert.rejects(attempt, (error) => {
        assert.ok([400, 403].includes(error.status), error.message);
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

  await t.test('scope maintenance policies and catalog roles per warehouse', async () => {
    const created = await lakes.acme.polaris(
      'POST', '/namespaces/sales/policies', {
        name: 'snapshot_expiry',
        type: 'system.snapshot-expiry',
        description: 'keep at least five snapshots',
        content: JSON.stringify({
          version: '2025-02-03',
          enable: true,
          config: { min_snapshot_to_keep: 5 },
        }),
      },
    );
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const attached = await lakes.acme.polaris(
      'PUT', '/namespaces/sales/policies/snapshot_expiry/mappings',
      { target: { type: 'catalog' } },
    );
    assert.equal(attached.status, 204);
    const globexPolicies = await lakes.globex.polaris(
      'GET', '/namespaces/sales/policies',
    );
    assert.equal(globexPolicies.status, 200);
    assert.deepEqual(globexPolicies.body.identifiers, []);
    for (const [tenant, expected] of [['acme', 1], ['globex', 0]]) {
      const resolved = await lakes[tenant].polaris(
        'GET', '/applicable-policies?namespace=sales&target-name=orders',
      );
      assert.equal(resolved.status, 200);
      assert.equal(resolved.body['applicable-policies'].length, expected);
    }

    const role = await lakes.acme.management(
      'POST', `/catalogs/${names.acme}/catalog-roles`,
      { catalogRole: { name: 'acme_readers' } },
    );
    assert.equal(role.status, 201);
    const globexRoles = await lakes.globex.management(
      'GET', `/catalogs/${names.globex}/catalog-roles`,
    );
    assert.deepEqual(
      globexRoles.body.roles.map(({ name }) => name),
      ['catalog_admin'],
    );
  });

  await t.test('drop a table inside one warehouse only', async () => {
    await catalogs.acme.dropTable(orders);
    const [[globexRows]] = await lakes.globex.rows(
      'SELECT COUNT(*) FROM orders',
      sql,
    );
    assert.equal(globexRows, BigInt(data.globex.length));
    assert.equal(
      (await lakes.acme.sqlFailure('SELECT 1 FROM orders', sql)).status,
      404,
    );
    assert.equal(await catalogs.acme.tableExists(orders), false);
    assert.equal(await catalogs.globex.tableExists(orders), true);
  });

  await t.test('undrop the table inside its own warehouse only', {
    skip: 'UNSUPPORTED Polaris: no soft-delete, deleted-tabulars ' +
      'listing, or undrop for Iceberg tables',
  }, () => {});

  await t.test('route malformed and unknown prefixes safely', async () => {
    for (const path of [
      `/v1/${names.acme.toUpperCase()}/namespaces`,
      '/v1/initech/namespaces/sales/tables/orders',
      `/v1/${names.acme}%2F${names.globex}/namespaces`,
      `/v1/..%2F${names.globex}/namespaces`,
    ]) {
      const response = await raw(lakes.acme, 'GET', path);
      assert.ok(
        response.status >= 400 && response.status < 500,
        `${path} returned ${response.status}`,
      );
      assert.equal(response.body?.namespaces, undefined);
    }
    await assert.rejects(
      lakes.acme.connect({ warehouse: 'initech' }),
      (error) => error.status === 404,
    );
    lakes.acme.assertNoServerErrors();
    lakes.globex.assertNoServerErrors();
  });
});
