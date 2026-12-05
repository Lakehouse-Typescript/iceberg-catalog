// Workflow 16: Iceberg views as the BI semantic layer.
//
// The analytics engineering team publishes curated metrics as Iceberg views
// so every engine (Spark jobs, Trino dashboards, the HTTP SQL service) shares
// one definition. Views carry one representation per SQL dialect. The SQL
// service does not expand views itself, so the dashboard layer loads a view,
// picks its Spark representation, inlines referenced views as CTEs, and runs
// the result as the caller. The workflow covers versioned replacements,
// rollback of a bad release, dialect-loss protection, name collisions with
// tables, base tables that drift or disappear underneath a view, promotion
// across namespaces, soft-delete recovery, and paging a large view catalog.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  money,
  normalizeSqlRows,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const regions = ['apac', 'emea', 'latam', 'na'];
const segments = ['enterprise', 'mid-market', 'smb'];
const orders = { namespace: ['sales'], name: 'orders' };
const customers = { namespace: ['sales'], name: 'customers' };
const revenueView = { namespace: ['bi'], name: 'revenue_by_region' };
const topView = { namespace: ['bi'], name: 'top_regions' };

const revenueSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'region', required: false, type: 'string' },
    { id: 2, name: 'revenue', required: false, type: 'decimal(22,2)' },
  ],
};

function sql(dialect, text) {
  return { type: 'sql', dialect, sql: text };
}

const revenueSpark =
  'SELECT region, SUM(amount) AS revenue FROM orders ' +
  "WHERE status <> 'cancelled' GROUP BY region";
const revenueTrino =
  'SELECT region, sum(amount) AS revenue FROM "orders" ' +
  "WHERE status <> 'cancelled' GROUP BY region";

function generate() {
  const random = seededRandom(1616);
  const customerRows = Array.from({ length: 80 }, (_, index) => ({
    customer_id: BigInt(index + 1),
    segment: random.pick(segments),
  }));
  const orderRows = Array.from({ length: 900 }, (_, index) => ({
    order_id: BigInt(index + 1),
    customer_id: BigInt(random.integer(1, customerRows.length)),
    region: random.pick(regions),
    cents: BigInt(random.integer(500, 250_000)),
    status: random.chance(0.1) ? 'cancelled' : 'complete',
  }));
  return { customerRows, orderRows };
}

function expectedRevenue(orderRows) {
  const totals = new Map();
  for (const order of orderRows) {
    if (order.status !== 'cancelled') {
      totals.set(order.region, (totals.get(order.region) ?? 0n) +
        order.cents);
    }
  }
  return [...totals.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([region, cents]) => [region, money(cents)]);
}

/**
 * Expands a view the way a BI engine would: choose the Spark representation
 * and inline every view it reads (`FROM ns.view` or `JOIN ns.view`) as a
 * CTE, recursively, so the SQL service only ever sees tables. Views in one
 * chain must share a default namespace, and cycles are rejected.
 */
async function expandView(catalog, id, path = []) {
  const key = [...id.namespace, id.name].join('.');
  if (path.includes(key)) {
    throw new Error(`View cycle: ${[...path, key].join(' -> ')}`);
  }
  const { metadata } = await catalog.loadView(id);
  const version = metadata.versions.find((candidate) =>
    candidate['version-id'] === metadata['current-version-id']);
  const spark = version.representations.find((representation) =>
    representation.dialect.toLowerCase() === 'spark');
  assert.ok(spark, `${key} has no Spark representation`);
  const namespace = version['default-namespace'];
  const ctes = [];
  let text = spark.sql;
  const references = new Set([...spark.sql.matchAll(
    /\b(?:FROM|JOIN)\s+([a-z_]\w*)\.([a-z_]\w*)\b/giu,
  )].map(([, viewNamespace, name]) => `${viewNamespace}.${name}`));
  for (const reference of references) {
    const [viewNamespace, name] = reference.split('.');
    const candidate = { namespace: [viewNamespace], name };
    if (!(await catalog.viewExists(candidate))) {
      continue;
    }
    const inner = await expandView(catalog, candidate, [...path, key]);
    assert.deepEqual(inner.namespace, namespace);
    const alias = `${viewNamespace}_${name}`;
    ctes.push(`${alias} AS (${inner.sql})`);
    text = text.replaceAll(reference, alias);
  }
  return {
    namespace,
    sql: ctes.length ? `WITH ${ctes.join(', ')} ${text}` : text,
  };
}

test('16 Iceberg views as a versioned BI semantic layer', async (t) => {
  const lake = await startLakehouse(t, {
    softDelete: { retentionMs: 7 * 86_400_000 },
  });
  const catalog = await lake.connect();
  const data = generate();
  const runView = async (id, suffix = '') => {
    const expanded = await expandView(catalog, id);
    return lake.rows(`SELECT * FROM (${expanded.sql}) v ${suffix}`, {
      namespace: expanded.namespace,
    });
  };

  await t.test('land orders and customers under the semantic layer', async () => {
    for (const namespace of ['sales', 'bi', 'staging']) {
      await catalog.createNamespace([namespace]);
    }
    await lake.execute(
      'CREATE TABLE sales.orders (order_id BIGINT NOT NULL, ' +
        'customer_id BIGINT NOT NULL, region STRING, ' +
        'amount DECIMAL(12,2), status STRING)',
      { namespace: ['sales'] },
    );
    await lake.execute(
      'CREATE TABLE sales.customers (customer_id BIGINT NOT NULL, ' +
        'segment STRING)',
      { namespace: ['sales'] },
    );
    await catalog.append(orders, data.orderRows.map((order) => ({
      order_id: order.order_id,
      customer_id: order.customer_id,
      region: order.region,
      amount: money(order.cents),
      status: order.status,
    })));
    await catalog.append(customers, data.customerRows);
    assert.equal(await catalog.countRows(orders), 900n);
  });

  await t.test('publish a multi-dialect view with the TypeScript client', async () => {
    const created = await catalog.createView(revenueView, {
      schema: revenueSchema,
      defaultNamespace: ['sales'],
      representations: [
        sql('spark', revenueSpark),
        sql('trino', revenueTrino),
      ],
      properties: { owner: 'analytics-eng', comment: 'Booked revenue' },
    });
    assert.equal(created.metadata['current-version-id'], 1);
    assert.match(created.metadata.location, /\/bi\/view-revenue_by_region$/u);
    const loaded = await catalog.loadView(revenueView);
    const [version] = loaded.metadata.versions;
    assert.deepEqual(
      version.representations.map(({ dialect }) => dialect),
      ['spark', 'trino'],
    );
    assert.deepEqual(version['default-namespace'], ['sales']);
    assert.equal(loaded.metadata.properties.owner, 'analytics-eng');
    assert.equal(await catalog.viewExists(revenueView), true);
    const head = await lake.rest(
      'HEAD',
      '/v1/namespaces/bi/views/revenue_by_region',
    );
    assert.equal(head.status, 204);
    // Views are not tables: table routes and SHOW TABLES ignore them.
    assert.equal(await catalog.tableExists(revenueView), false);
    assert.deepEqual(
      await lake.rows('SHOW TABLES', { namespace: ['bi'] }),
      [],
    );
  });

  await t.test('serve a dashboard by expanding the Spark representation', async () => {
    const expected = expectedRevenue(data.orderRows);
    assert.deepEqual(await runView(revenueView, 'ORDER BY region'), expected);
    const expanded = await expandView(catalog, revenueView);
    const session = lake.clientSql(catalog, expanded.namespace);
    const client = await session.query(
      `SELECT * FROM (${expanded.sql}) v ORDER BY region`,
    );
    assert.deepEqual(normalizeSqlRows(client.rows), expected);
  });

  await t.test('inline a view-on-view chain for the engine', async () => {
    await catalog.createView(topView, {
      schema: revenueSchema,
      defaultNamespace: ['sales'],
      representations: [sql(
        'spark',
        'SELECT region, revenue FROM bi.revenue_by_region ' +
          'ORDER BY revenue DESC LIMIT 2',
      )],
    });
    const expected = expectedRevenue(data.orderRows)
      .sort(([, left], [, right]) => Number(right) - Number(left))
      .slice(0, 2);
    assert.deepEqual(await runView(topView), expected);

    // The catalog stores view SQL verbatim, so it accepts a cycle; the
    // engine must detect it instead of recursing forever.
    const loop = (name, target) => catalog.createView(
      { namespace: ['bi'], name },
      {
        schema: revenueSchema,
        defaultNamespace: ['sales'],
        representations: [sql('spark', `SELECT * FROM bi.${target}`)],
      },
    );
    await loop('loop_a', 'loop_b');
    await loop('loop_b', 'loop_a');
    await assert.rejects(
      expandView(catalog, { namespace: ['bi'], name: 'loop_a' }),
      /View cycle: bi\.loop_a -> bi\.loop_b -> bi\.loop_a/u,
    );
  });

  await t.test('reject collisions between view and table names', async () => {
    const definition = {
      schema: revenueSchema,
      defaultNamespace: ['sales'],
      representations: [sql('spark', 'SELECT 1')],
    };
    await assert.rejects(
      catalog.createView(orders, definition),
      (error) => error.status === 409,
    );
    await assert.rejects(
      catalog.createView(revenueView, definition),
      (error) => error.status === 409,
    );
    await assert.rejects(
      catalog.createTable(revenueView, revenueSchema),
      (error) => error.status === 409,
    );
    const viaSql = await lake.sqlFailure(
      'CREATE TABLE bi.revenue_by_region (region STRING)',
      { namespace: ['bi'], mode: 'execute' },
    );
    assert.equal(viaSql.status, 409);
    assert.equal(viaSql.error.type, 'AlreadyExistsException');
    // Dialect names are case-insensitive, so SPARK duplicates spark.
    await assert.rejects(catalog.createView(
      { namespace: ['bi'], name: 'ambiguous' },
      {
        ...definition,
        representations: [sql('spark', 'SELECT 1'), sql('SPARK', 'SELECT 2')],
      },
    ));
    assert.equal(
      await catalog.viewExists({ namespace: ['bi'], name: 'ambiguous' }),
      false,
    );
  });

  await t.test('version the view and roll back a bad release', async () => {
    const withOrders = {
      ...revenueSchema,
      fields: [...revenueSchema.fields,
        { id: 3, name: 'orders', required: false, type: 'long' }],
    };
    const replaced = await catalog.replaceView(revenueView, {
      schema: withOrders,
      defaultNamespace: ['sales'],
      representations: [
        sql('spark', 'SELECT region, SUM(amount) AS revenue, ' +
          'COUNT(*) AS orders FROM orders GROUP BY region'),
        sql('trino', 'SELECT region, sum(amount) AS revenue, ' +
          'count(*) AS orders FROM "orders" GROUP BY region'),
      ],
    });
    assert.equal(replaced.metadata['current-version-id'], 2);
    assert.equal(replaced.metadata.schemas.length, 2);
    // Version 2 forgot the cancelled-order filter: revenue is inflated.
    const inflated = await runView(revenueView, 'ORDER BY region');
    assert.notDeepEqual(
      inflated.map(([region, revenue]) => [region, revenue]),
      expectedRevenue(data.orderRows),
    );

    // Dropping the Trino dialect would break Trino dashboards.
    await assert.rejects(
      catalog.replaceView(revenueView, {
        schema: revenueSchema,
        defaultNamespace: ['sales'],
        representations: [sql('spark', revenueSpark)],
      }),
      (error) => error.status === 400 && /dialect/u.test(error.message),
    );
    assert.equal(
      (await catalog.loadView(revenueView)).metadata['current-version-id'],
      2,
    );

    const rolledBack = await catalog.rollbackView(revenueView, 1);
    assert.equal(rolledBack.metadata['current-version-id'], 1);
    assert.equal(rolledBack.metadata.versions.length, 2);
    assert.deepEqual(
      rolledBack.metadata['version-log'].map((entry) =>
        entry['version-id']),
      [1, 2, 1],
    );
    assert.deepEqual(
      await runView(revenueView, 'ORDER BY region'),
      expectedRevenue(data.orderRows),
    );
    // Re-publishing the version 1 definition reuses version 1.
    const republished = await catalog.replaceView(revenueView, {
      schema: revenueSchema,
      defaultNamespace: ['sales'],
      representations: [
        sql('spark', revenueSpark),
        sql('trino', revenueTrino),
      ],
    });
    assert.equal(republished.metadata['current-version-id'], 1);
    assert.equal(republished.metadata.versions.length, 2);
  });

  await t.test('fail loudly when base tables drift under a view', async () => {
    const segmentView = { namespace: ['bi'], name: 'segment_revenue' };
    await catalog.createView(segmentView, {
      schema: revenueSchema,
      defaultNamespace: ['sales'],
      representations: [sql(
        'spark',
        'SELECT c.segment AS region, SUM(o.amount) AS revenue ' +
          'FROM orders o JOIN customers c ON o.customer_id = c.customer_id ' +
          'GROUP BY c.segment',
      )],
    });
    assert.equal((await runView(segmentView)).length, segments.length);

    await lake.execute(
      'ALTER TABLE customers RENAME COLUMN segment TO tier',
      { namespace: ['sales'] },
    );
    const expanded = await expandView(catalog, segmentView);
    const renamed = await lake.sqlFailure(expanded.sql, {
      namespace: expanded.namespace,
    });
    assert.equal(renamed.status, 400);
    assert.equal(renamed.error.sqlCode, 'COLUMN_NOT_FOUND');

    await catalog.dropTable(customers);
    const dropped = await lake.sqlFailure(expanded.sql, {
      namespace: expanded.namespace,
    });
    assert.equal(dropped.status, 404);
    // The view definition itself survives and can be repaired.
    assert.equal(await catalog.viewExists(segmentView), true);
    await catalog.replaceView(segmentView, {
      schema: revenueSchema,
      defaultNamespace: ['sales'],
      representations: [sql(
        'spark',
        "SELECT 'all' AS region, SUM(amount) AS revenue FROM orders",
      )],
    });
    const [[, total]] = await runView(segmentView);
    assert.equal(total, money(data.orderRows.reduce((sum, order) =>
      sum + order.cents, 0n)));
  });

  await t.test('promote a staging view into the bi namespace', async () => {
    const draft = { namespace: ['staging'], name: 'regional_mix' };
    const definition = {
      schema: revenueSchema,
      defaultNamespace: ['sales'],
      representations: [sql(
        'spark',
        'SELECT region, CAST(COUNT(*) AS DECIMAL(22,2)) AS revenue ' +
          'FROM orders GROUP BY region',
      )],
    };
    await catalog.createView(draft, definition);
    // Cross-namespace renames would leave the view outside its namespace.
    await assert.rejects(
      catalog.renameView(draft, { namespace: ['bi'], name: 'regional_mix' }),
      (error) => error.status === 403,
    );
    assert.equal(await catalog.viewExists(draft), true);
    assert.deepEqual(await catalog.listViews(['staging']), [draft]);

    const renamed = { namespace: ['staging'], name: 'regional_mix_v2' };
    await catalog.renameView(draft, renamed);
    assert.equal(await catalog.viewExists(draft), false);
    const promoted = { namespace: ['bi'], name: 'regional_mix' };
    await catalog.createView(promoted, definition);
    await catalog.dropView(renamed);

    const deleted = await lake.rest(
      'GET',
      '/management/v1/warehouse/iceberg/deleted-tabulars',
    );
    const entry = deleted.body['deleted-tabulars'].find((candidate) =>
      candidate.type === 'view' && candidate.name === 'regional_mix_v2');
    assert.ok(entry);
    const undrop = await lake.rest(
      'POST',
      '/management/v1/warehouse/iceberg/deleted-tabulars/' +
        `${entry['deleted-id']}/undrop`,
    );
    assert.equal(undrop.status, 204);
    assert.equal(await catalog.viewExists(renamed), true);
    assert.deepEqual(
      await runView(promoted, 'ORDER BY region'),
      await runView(renamed, 'ORDER BY region'),
    );
  });

  await t.test('page through a large view catalog', async () => {
    const existing = (await catalog.listViews(['bi'])).length;
    for (let index = 0; index < 30; index += 1) {
      await catalog.createView(
        { namespace: ['bi'], name: `kpi_${String(index).padStart(2, '0')}` },
        {
          schema: revenueSchema,
          defaultNamespace: ['sales'],
          representations: [sql('spark', revenueSpark)],
        },
      );
    }
    const all = await catalog.listViews(['bi']);
    const pages = [];
    let token = '';
    let firstToken;
    do {
      const page = await lake.rest(
        'GET',
        '/v1/namespaces/bi/views?pageSize=7&pageToken=' +
          encodeURIComponent(token),
      );
      assert.equal(page.status, 200);
      assert.ok(page.body.identifiers.length <= 7);
      pages.push(...page.body.identifiers);
      token = page.body['next-page-token'];
      firstToken ??= token;
    } while (token);
    assert.equal(pages.length, all.length);
    assert.equal(all.length, existing + 30);
    assert.deepEqual(
      pages.map(({ name }) => name),
      all.map(({ name }) => name),
    );
    assert.equal(new Set(pages.map(({ name }) => name)).size, all.length);
    const replayed = await lake.rest(
      'GET',
      '/v1/namespaces/staging/views?pageSize=7&pageToken=' +
        encodeURIComponent(firstToken),
    );
    assert.equal(replayed.status, 400);
    assert.equal(
      (await catalog.listViews(['bi'], { pageSize: 5 })).length,
      all.length,
    );
    lake.assertNoServerErrors();
  });

  await t.test('resolve catalog views by name in SQL', async () => {
    assert.deepEqual(
      await lake.rows(
        'SELECT region, revenue FROM bi.revenue_by_region ORDER BY region',
        { namespace: ['bi'] },
      ),
      expectedRevenue(data.orderRows),
    );
    const created = await lake.execute(
      'CREATE VIEW bi.order_count AS SELECT COUNT(*) AS n ' +
        'FROM sales.orders',
      { namespace: ['bi'] },
    );
    assert.equal(created.kind, 'ddl');
  });
});
