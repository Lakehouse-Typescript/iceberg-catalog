// Workflow 10: running the catalog as a shared data platform.
//
// One server hosts a production and a development warehouse. Teams connect
// to a warehouse by name, build and test in dev, then promote data to prod
// with a copy job; the storage boundary between warehouses holds even when a
// metadata file is registered by hand. Dev also carries many feed tables, so
// listings must paginate completely. Prod publishes a semantic layer as
// Iceberg views, and the SQL endpoint sheds load with 429s when its admission
// queue is full instead of failing requests it accepted.
import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';
import { createSQLiteMultiWarehouseServer } from '../../dist/index.js';
import {
  collect,
  decodeSqlValue,
  mapLimit,
  money,
  namespacePath,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const regions = ['apac', 'emea', 'na'];

const orderSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'order_id', required: true, type: 'long' },
    { id: 2, name: 'region', required: true, type: 'string' },
    { id: 3, name: 'amount', required: true, type: 'decimal(12,2)' },
  ],
};

const viewSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'region', required: false, type: 'string' },
    { id: 2, name: 'orders', required: false, type: 'long' },
    { id: 3, name: 'revenue', required: false, type: 'decimal(22,2)' },
  ],
};

function makeOrders(random, count, firstId) {
  return Array.from({ length: count }, (_, index) => ({
    order_id: BigInt(firstId + index),
    region: random.pick(regions),
    amount: money(BigInt(random.integer(100, 99_999))),
  }));
}

function revenueByRegion(rows) {
  const totals = new Map();
  for (const row of rows) {
    const group = totals.get(row.region) ?? { orders: 0n, cents: 0n };
    group.orders += 1n;
    group.cents += BigInt(row.amount.replace('.', ''));
    totals.set(row.region, group);
  }
  return [...totals.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([region, group]) => [region, group.orders, money(group.cents)]);
}

test('10 multi-warehouse data platform: isolation, promotion, scale, views, and SQL admission', async (t) => {
  const lake = await startLakehouse(t, (directory) => ({
    createServer: createSQLiteMultiWarehouseServer,
    softDelete: { retentionMs: 7 * 86_400_000 },
    defaultWarehouse: 'prod',
    warehouses: {
      prod: { warehouse: join(directory, 'prod') },
      dev: { warehouse: join(directory, 'dev') },
    },
    limits: {
      rest: { defaultPageSize: 50, maxPageSize: 200 },
      sql: {
        maxConcurrentRequests: 2,
        maxQueuedRequests: 3,
        query: { maxResultRows: 2_000 },
      },
    },
  }));
  const prod = await lake.connect({ warehouse: 'prod' });
  const dev = await lake.connect({ warehouse: 'dev' });
  const random = seededRandom(1_010);
  const orders = { namespace: ['sales'], name: 'orders' };
  const devSql = { prefix: 'dev', namespace: ['sales'] };
  const prodSql = { prefix: 'prod', namespace: ['sales'] };
  const devOrders = makeOrders(random, 1_500, 1);

  await t.test('route clients to a warehouse through the config endpoint', async () => {
    for (const warehouse of ['prod', 'dev']) {
      const config = await lake.rest('GET',
        `/v1/config?warehouse=${warehouse}`);
      assert.equal(config.status, 200);
      assert.equal(config.body.overrides.prefix, warehouse);
    }
    const unknown = await lake.rest('GET', '/v1/config?warehouse=staging');
    assert.ok(unknown.status >= 400 && unknown.status < 500);
    const health = await fetch(`${lake.base}/health`);
    assert.equal(health.status, 200);
  });

  await t.test('keep same-named tables isolated between warehouses', async () => {
    for (const catalog of [prod, dev]) {
      await catalog.createNamespace(['sales'], { owner: 'sales-eng' });
      await catalog.createTable(orders, orderSchema, { formatVersion: 2 });
    }
    await dev.createNamespace(['scratch'], { owner: 'analyst-sandbox' });
    await dev.append(orders, devOrders);
    const [[devCount]] = await lake.rows(
      'SELECT COUNT(*) FROM orders', devSql);
    const [[prodCount]] = await lake.rows(
      'SELECT COUNT(*) FROM orders', prodSql);
    assert.deepEqual([devCount, prodCount], [1_500n, 0n]);
    assert.equal(await prod.namespaceExists(['scratch']), false);
    const crossWarehouse = await lake.sqlFailure(
      'SELECT COUNT(*) FROM scratch.anything', prodSql);
    assert.equal(crossWarehouse.status, 404);
  });

  await t.test('promote validated dev data to prod with a copy job', async () => {
    const report =
      'SELECT region, COUNT(*), SUM(amount) FROM orders ' +
      'GROUP BY region ORDER BY region';
    const devReport = await lake.rows(report, devSql);
    assert.deepEqual(devReport, revenueByRegion(devOrders));
    const copied = await collect(dev.scan(orders));
    await prod.append(orders, copied);
    assert.deepEqual(await lake.rows(report, prodSql), devReport);
    const devTable = await dev.loadTableMetadata(orders);
    const prodTable = await prod.loadTableMetadata(orders);
    assert.notEqual(prodTable.metadata.location, devTable.metadata.location);
    assert.match(prodTable.metadata.location, /\/prod\//u);
  });

  await t.test('refuse to register dev files into the prod warehouse', async () => {
    const { metadataLocation } = await dev.loadTableMetadata(orders);
    const response = await lake.rest(
      'POST', '/v1/prod/namespaces/sales/register', {
        name: 'orders_from_dev',
        'metadata-location': metadataLocation,
      });
    assert.ok(response.status >= 400 && response.status < 500,
      JSON.stringify(response.body));
    assert.equal(await prod.tableExists(
      { namespace: ['sales'], name: 'orders_from_dev' }), false);
  });

  await t.test('paginate table listings across a dev warehouse', async () => {
    // Table creation slows down as the catalog grows (about 0.5 s per table
    // at 200 tables), so this fleet is kept small to keep the suite fast.
    const domains = Array.from({ length: 4 }, (_, index) =>
      `domain_${String(index).padStart(2, '0')}`);
    for (const domain of domains) {
      await dev.createNamespace(['lake', domain], { tier: 'bronze' });
    }
    const identifiers = domains.flatMap((domain) =>
      Array.from({ length: 8 }, (_, index) => ({
        namespace: ['lake', domain],
        name: `feed_${String(index).padStart(3, '0')}`,
      })));
    await mapLimit(identifiers, 4, (identifier) =>
      dev.createTable(identifier, orderSchema, { formatVersion: 2 }));

    const namespaces = await dev.listNamespaces(['lake']);
    assert.deepEqual(namespaces.map((namespace) => namespace[1]), domains);
    const target = ['lake', 'domain_03'];
    const listing = `/v1/dev/namespaces/${namespacePath(target)}/tables`;
    const pages = [];
    let pageToken = '';
    do {
      const page = await lake.rest('GET', `${listing}?pageSize=3` +
        `&pageToken=${encodeURIComponent(pageToken)}`);
      assert.equal(page.status, 200);
      assert.ok(page.body.identifiers.length <= 3);
      pages.push(page.body.identifiers.map(({ name }) => name));
      pageToken = page.body['next-page-token'] ?? '';
    } while (pageToken);
    const listed = pages.flat();
    assert.equal(listed.length, 8);
    assert.equal(new Set(listed).size, 8);
    assert.equal(pages.length, 3);

    const viaClient = await collect(dev.iterateTables(target, {
      pageSize: 2,
    }));
    assert.deepEqual(viaClient.map(({ name }) => name).sort(),
      [...listed].sort());

    // A page token belongs to one listing and cannot page another namespace.
    const first = await lake.rest('GET', `${listing}?pageSize=3&pageToken=`);
    const foreign = await lake.rest('GET',
      `/v1/dev/namespaces/${namespacePath(['lake', 'domain_01'])}/tables` +
        `?pageSize=3&pageToken=${
          encodeURIComponent(first.body['next-page-token'])}`);
    assert.equal(foreign.status, 400);
    const shown = await lake.rows('SHOW TABLES IN lake.domain_02',
      { prefix: 'dev', namespace: ['lake'] });
    assert.equal(shown.length, 8);
  });

  const view = { namespace: ['sales'], name: 'revenue_by_region' };
  const viewSqlV1 =
    'SELECT region, COUNT(*) AS orders, SUM(amount) AS revenue ' +
    'FROM sales.orders GROUP BY region';
  const viewSqlV2 =
    'SELECT region, COUNT(*) AS orders, SUM(amount) AS revenue ' +
    'FROM sales.orders WHERE amount >= 10.00 GROUP BY region';

  await t.test('publish a semantic layer as versioned Iceberg views', async () => {
    const created = await prod.createView(view, {
      schema: viewSchema,
      representations: [{ type: 'sql', dialect: 'spark', sql: viewSqlV1 }],
      defaultNamespace: ['sales'],
      properties: { 'semantic.owner': 'finance-bi' },
    });
    assert.equal(created.metadata['current-version-id'], 1);
    await prod.replaceView(view, {
      schema: viewSchema,
      representations: [{ type: 'sql', dialect: 'spark', sql: viewSqlV2 }],
      defaultNamespace: ['sales'],
      properties: { 'semantic.owner': 'finance-bi' },
    });
    const loaded = await prod.loadView(view);
    const current = loaded.metadata.versions.find((version) =>
      version['version-id'] === loaded.metadata['current-version-id']);
    assert.equal(current.representations[0].sql, viewSqlV2);
    assert.equal(loaded.metadata['version-log'].length, 2);
    assert.deepEqual(await prod.listViews(['sales']), [view]);
    assert.deepEqual(await dev.listViews(['sales']), []);

    // A BI engine expands the view definition and runs it on the catalog.
    const expanded = await lake.rows(
      `${current.representations[0].sql} ORDER BY region`, prodSql);
    assert.deepEqual(
      expanded,
      revenueByRegion(devOrders.filter(({ amount }) =>
        BigInt(amount.replace('.', '')) >= 1_000n)),
    );

    const rolledBack = await prod.rollbackView(view, 1);
    const restored = rolledBack.metadata.versions.find((version) =>
      version['version-id'] === rolledBack.metadata['current-version-id']);
    assert.equal(restored.representations[0].sql, viewSqlV1);
  });

  await t.test('recover a dropped view from the soft-delete bin', async () => {
    await prod.dropView(view);
    assert.equal(await prod.viewExists(view), false);
    const bin = '/management/v1/warehouse/prod/deleted-tabulars';
    const listed = await lake.rest('GET', `${bin}?pageSize=10`);
    const entry = listed.body['deleted-tabulars'].find((candidate) =>
      candidate.type === 'view' && candidate.name === view.name);
    assert.ok(entry, JSON.stringify(listed.body));
    const restored = await lake.rest('POST',
      `${bin}/${entry['deleted-id']}/undrop`);
    assert.ok(restored.status < 300, JSON.stringify(restored.body));
    assert.equal(await prod.viewExists(view), true);
  });

  await t.test('shed SQL load with 429s instead of failing admitted queries', async () => {
    // Long enough to keep requests in flight while the queue fills up.
    const heavy =
      'SELECT a.region, COUNT(*) FROM orders a JOIN orders b ' +
      'ON a.region = b.region WHERE a.order_id <= 200 AND ' +
      'b.order_id <= 600 GROUP BY a.region ORDER BY a.region';
    const expected = await lake.rows(heavy, prodSql);
    const responses = await Promise.all(Array.from({ length: 12 }, () =>
      lake.sqlRequest(heavy, prodSql).then(async (response) => ({
        status: response.status,
        retryAfter: response.headers.get('retry-after'),
        body: await response.json(),
      }))));
    const accepted = responses.filter(({ status }) => status === 200);
    const shed = responses.filter(({ status }) => status === 429);
    t.diagnostic(`admitted ${accepted.length}, shed ${shed.length}`);
    assert.equal(accepted.length + shed.length, responses.length);
    assert.ok(accepted.length >= 2 && shed.length >= 1);
    for (const response of accepted) {
      assert.deepEqual(decodeSqlValue(response.body.rows), expected);
    }
    for (const response of shed) {
      assert.equal(response.retryAfter, '1');
      assert.equal(response.body.error.type, 'TooManyRequestsException');
    }
    assert.equal(expected.length, regions.length);
  });

  await t.test('enforce the result-row limit for JSON and NDJSON clients', async () => {
    const tooMany = await lake.sqlFailure(
      'SELECT * FROM orders CROSS JOIN (SELECT 1 AS copy UNION ALL ' +
        'SELECT 2 AS copy) copies',
      prodSql,
    );
    assert.equal(tooMany.error.sqlCode, 'LIMIT_EXCEEDED');
    const frames = await lake.stream(
      'SELECT * FROM orders CROSS JOIN (SELECT 1 AS copy UNION ALL ' +
        'SELECT 2 AS copy) copies',
      prodSql,
    );
    assert.equal(frames.filter(({ type }) => type === 'row').length, 2_000);
    assert.equal(frames.at(-1).type, 'error');
    assert.equal(frames.at(-1).error.sqlCode, 'LIMIT_EXCEEDED');
    const metrics = lake.server.getMetrics();
    assert.ok(metrics.requests > 0);
    assert.equal(metrics.activeSqlRequests, 0);
    lake.assertNoServerErrors();
  });
});
