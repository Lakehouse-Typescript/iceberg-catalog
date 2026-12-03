// Reference workflow 16: Iceberg views as the BI semantic layer, on Spark
// with Polaris.
//
// The scenario of test/workflows/16: analytics engineering publishes curated
// metrics as Iceberg views with one representation per SQL dialect. Spark
// expands catalog views natively, so dashboards query views by name; the
// in-process iceberg-sql session has no view support, so it still expands
// the Spark representation itself. The workflow covers multi-dialect views
// written by the TypeScript client and read by Spark (and the reverse),
// view-on-view chains and cycles, collisions with tables, versioned
// replacements, dialect-loss protection, rollback, base tables that drift
// or disappear, promotion across namespaces, and paging a view catalog.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const regions = ['apac', 'emea', 'latam', 'na'];
const segments = ['enterprise', 'mid-market', 'smb'];
const orders = { namespace: ['sales'], name: 'orders' };
const customers = { namespace: ['sales'], name: 'customers' };
const revenueView = { namespace: ['bi'], name: 'revenue_by_region' };
const topView = { namespace: ['bi'], name: 'top_regions' };
const sales = { namespace: ['sales'] };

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
 * Expands a view for engines without view support (the in-process
 * iceberg-sql session): choose the Spark representation and inline every
 * view it reads as a CTE, recursively, rejecting cycles.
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
    const alias = `${viewNamespace}_${name}`;
    ctes.push(`${alias} AS (${inner.sql})`);
    text = text.replaceAll(reference, alias);
  }
  return {
    namespace,
    sql: ctes.length ? `WITH ${ctes.join(', ')} ${text}` : text,
  };
}

test('16 Iceberg views as a versioned BI semantic layer on Spark + Polaris', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const data = generate();
  // Spark resolves catalog views by name; no client-side expansion.
  const runView = (id, suffix = '') => lake.rows(
    `SELECT * FROM ${id.namespace.join('.')}.${id.name} ${suffix}`,
    sales,
  );

  await t.test('land orders and customers under the semantic layer', async () => {
    for (const namespace of ['sales', 'bi', 'staging']) {
      await catalog.createNamespace([namespace]);
    }
    await lake.execute(
      'CREATE TABLE sales.orders (order_id BIGINT NOT NULL, ' +
        'customer_id BIGINT NOT NULL, region STRING, ' +
        'amount DECIMAL(12,2), status STRING)',
      sales,
    );
    await lake.execute(
      'CREATE TABLE sales.customers (customer_id BIGINT NOT NULL, ' +
        'segment STRING)',
      sales,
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
    // Polaris places a view directly under its namespace location.
    assert.match(created.metadata.location, /\/bi\/revenue_by_region$/u);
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
    assert.deepEqual(await lake.rows('SHOW TABLES', { namespace: ['bi'] }),
      []);
    assert.deepEqual(
      (await lake.rows('SHOW VIEWS', { namespace: ['bi'] }))
        .map(([, name]) => name),
      ['revenue_by_region'],
    );
  });

  await t.test('serve a dashboard straight from the view', async () => {
    const expected = expectedRevenue(data.orderRows);
    assert.deepEqual(await runView(revenueView, 'ORDER BY region'), expected);
    // The in-process session has no views; it expands the definition.
    const expanded = await expandView(catalog, revenueView);
    const session = lake.clientSql(catalog, expanded.namespace);
    const client = await session.query(
      `SELECT * FROM (${expanded.sql}) v ORDER BY region`,
    );
    assert.deepEqual(normalizeSqlRows(client.rows), expected);
  });

  await t.test('resolve a view-on-view chain', async () => {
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

    // The catalog stores view SQL verbatim, so it accepts a cycle.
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

  await t.test('reject a view cycle with a clear analysis error', {
    todo: 'BUG Spark/Iceberg: resolving catalog views that reference each ' +
      'other recurses without cycle detection and dies with ' +
      'java.lang.StackOverflowError instead of an analysis error',
  }, async () => {
    const failure = await lake.sqlFailure('SELECT * FROM bi.loop_a', sales);
    lake.takeServerErrors();
    assert.equal(failure.status, 400, JSON.stringify(failure.error));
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
    assert.equal(viaSql.error.code, 'TABLE_OR_VIEW_ALREADY_EXISTS');
    // Dialect names are case-insensitive: the TypeScript client refuses
    // locally, and Polaris refuses the same request on the wire.
    await assert.rejects(catalog.createView(
      { namespace: ['bi'], name: 'ambiguous' },
      {
        ...definition,
        representations: [sql('spark', 'SELECT 1'), sql('SPARK', 'SELECT 2')],
      },
    ), /dialect/iu);
    const raw = await lake.rest('POST', '/v1/namespaces/bi/views', {
      name: 'ambiguous',
      schema: revenueSchema,
      'view-version': {
        'version-id': 1,
        'schema-id': 0,
        'timestamp-ms': Date.now(),
        summary: {},
        representations: [sql('spark', 'SELECT 1'), sql('SPARK', 'SELECT 2')],
        'default-namespace': ['sales'],
      },
      properties: {},
    });
    assert.equal(raw.status, 400);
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
    await assert.rejects(catalog.replaceView(revenueView, {
      schema: revenueSchema,
      defaultNamespace: ['sales'],
      representations: [sql('spark', revenueSpark)],
    }), /dialect/u);
    lake.takeServerErrors();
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

  await t.test('refuse a dialect-dropping replace as a client error', {
    todo: 'BUG Polaris: the dialect-loss check (Iceberg ViewMetadata, ' +
      'replace.drop-dialect.allowed=false) throws IllegalStateException, ' +
      'which Polaris answers as HTTP 500, so clients see an unknown commit ' +
      'outcome instead of a 400',
  }, async () => {
    const { metadata } = await catalog.loadView(revenueView);
    const response = await lake.rest('POST',
      '/v1/namespaces/bi/views/revenue_by_region', {
        requirements: [{ type: 'assert-view-uuid',
          uuid: metadata['view-uuid'] }],
        updates: [
          {
            action: 'add-view-version',
            'view-version': {
              'version-id': 3,
              'schema-id': 0,
              'timestamp-ms': Date.now(),
              summary: {},
              representations: [sql('spark', revenueSpark)],
              'default-namespace': ['sales'],
            },
          },
          { action: 'set-current-view-version', 'view-version-id': -1 },
        ],
      });
    lake.takeServerErrors();
    assert.equal(response.status, 400, JSON.stringify(response.body));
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

    await lake.execute('ALTER TABLE customers RENAME COLUMN segment TO tier',
      sales);
    const renamed = await lake.sqlFailure(
      'SELECT * FROM bi.segment_revenue', sales);
    assert.equal(renamed.status, 400);
    assert.match(renamed.error.code, /^UNRESOLVED_COLUMN/u);

    await catalog.dropTable(customers);
    const dropped = await lake.sqlFailure(
      'SELECT * FROM bi.segment_revenue', sales);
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
    // Polaris refuses the cross-namespace rename too: the view's location
    // stays under `staging/`, outside the new namespace.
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
    assert.deepEqual(
      await runView(promoted, 'ORDER BY region'),
      await runView(renamed, 'ORDER BY region'),
    );
    await catalog.dropView(renamed);
    assert.equal(await catalog.viewExists(renamed), false);
  });

  await t.test('recover the dropped staging view', {
    skip: 'UNSUPPORTED Polaris: no soft delete or undrop; dropping a view ' +
      'deletes its metadata files',
  }, () => {});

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
      pages.map(({ name }) => name).sort(),
      all.map(({ name }) => name).sort(),
    );
    assert.equal(new Set(pages.map(({ name }) => name)).size, all.length);
    // Polaris page tokens are not bound to a namespace; replaying one
    // elsewhere returns that namespace's own (here empty) page, not 400.
    const replayed = await lake.rest(
      'GET',
      '/v1/namespaces/staging/views?pageSize=7&pageToken=' +
        encodeURIComponent(firstToken),
    );
    assert.equal(replayed.status, 200);
    assert.ok(replayed.body.identifiers.every(({ namespace }) =>
      namespace[0] === 'staging'));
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
    await lake.execute(
      'CREATE VIEW bi.order_count AS SELECT COUNT(*) AS n ' +
        'FROM sales.orders',
      { namespace: ['bi'] },
    );
    assert.deepEqual(
      await lake.rows('SELECT n FROM bi.order_count', sales),
      [[900n]],
    );
  });

  await t.test('load a Spark-created view with the TypeScript client',
    async () => {
      const view = await catalog.loadView({ namespace: ['bi'],
        name: 'order_count' });
      const [version] = view.metadata.versions;
      assert.equal(version.representations[0].dialect, 'spark');
      assert.deepEqual(version['default-namespace'], ['bi']);
    });
});
