// Workflow 03: a slowly changing (type 2) product dimension.
//
// A merchandising feed delivers the full product catalog every day. The load
// job reads the current dimension rows through the TypeScript client, closes
// changed and discontinued versions, and appends new versions in a single
// atomic table transaction. Sales facts are then joined to the version that
// was valid when each sale happened, which differs from an "as-is" join to
// current rows whenever a product was re-categorized or re-priced.
import assert from 'node:assert/strict';
import {
  collect,
  money,
  normalizeSqlRows,
  seededRandom,
} from '../workflows/lakehouse.mjs';

const categories = ['audio', 'cameras', 'computing', 'gaming', 'home',
  'mobile', 'wearables'];
const dayMs = 86_400_000;
const firstDayMs = Date.UTC(2026, 10, 1);
const feedDays = 4;

const dimensionSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'product_key', required: true, type: 'long' },
    { id: 2, name: 'sku', required: true, type: 'string' },
    { id: 3, name: 'product_name', required: true, type: 'string' },
    { id: 4, name: 'category', required: true, type: 'string' },
    { id: 5, name: 'list_price', required: true, type: 'decimal(10,2)' },
    { id: 6, name: 'valid_from', required: true, type: 'timestamptz' },
    { id: 7, name: 'valid_to', required: false, type: 'timestamptz' },
    { id: 8, name: 'is_current', required: true, type: 'boolean' },
    { id: 9, name: 'version', required: true, type: 'int' },
  ],
};

const salesSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'sale_id', required: true, type: 'long' },
    { id: 2, name: 'sku', required: true, type: 'string' },
    { id: 3, name: 'sold_at', required: true, type: 'timestamptz' },
    { id: 4, name: 'quantity', required: true, type: 'int' },
    { id: 5, name: 'unit_price', required: true, type: 'decimal(10,2)' },
  ],
};

/** Builds one full catalog feed per day with re-categorizations, price
 * changes, discontinued products, and new launches. */
function generateFeeds() {
  const random = seededRandom(7_331);
  let current = new Map();
  let nextSku = 1;
  const launch = () => {
    const sku = `P-${String(nextSku).padStart(5, '0')}`;
    nextSku += 1;
    current.set(sku, {
      name: `Product ${sku.slice(2)}`,
      category: random.pick(categories),
      cents: BigInt(random.integer(999, 149_999)),
    });
  };
  const feeds = [];
  for (let day = 0; day < feedDays; day += 1) {
    if (day === 0) {
      for (let index = 0; index < 250; index += 1) {
        launch();
      }
    } else {
      const next = new Map();
      for (const [sku, product] of current) {
        const roll = random.next();
        if (roll < 0.03) {
          continue;
        }
        if (roll < 0.11) {
          next.set(sku, {
            ...product,
            category: random.pick(categories.filter((category) =>
              category !== product.category)),
          });
        } else if (roll < 0.23) {
          const delta = BigInt(random.integer(-2_000, 3_000)) || 100n;
          const cents = product.cents + delta;
          next.set(sku, { ...product, cents: cents > 0n ? cents : 499n });
        } else {
          next.set(sku, product);
        }
      }
      current = next;
      for (let index = 0; index < 10; index += 1) {
        launch();
      }
    }
    feeds.push(new Map(current));
  }
  return feeds;
}

/** Sales happen during each day at the price valid on that day. */
function generateSales(feeds) {
  const random = seededRandom(99);
  const sales = [];
  let saleId = 1n;
  feeds.forEach((feed, day) => {
    const skus = [...feed.keys()];
    for (let index = 0; index < 1_500; index += 1) {
      const sku = random.pick(skus);
      const product = feed.get(sku);
      sales.push({
        saleId,
        sku,
        day,
        soldAt: firstDayMs + day * dayMs + random.integer(0, dayMs - 1),
        quantity: random.integer(1, 5),
        unitCents: product.cents,
        categoryAtSale: product.category,
      });
      saleId += 1n;
    }
  });
  return sales;
}

function changed(previous, next) {
  return previous.category !== next.category ||
    previous.cents !== next.cents || previous.name !== next.name;
}

function revenueByCategory(sales, categoryOf) {
  const totals = new Map();
  for (const sale of sales) {
    const category = categoryOf(sale);
    const group = totals.get(category) ?? { count: 0n, cents: 0n };
    group.count += 1n;
    group.cents += sale.unitCents * BigInt(sale.quantity);
    totals.set(category, group);
  }
  return [...totals.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([category, group]) => [category, group.count, money(group.cents)]);
}

const pointInTimeQuery = `
  SELECT d.category, COUNT(*) AS sales,
         SUM(f.unit_price * f.quantity) AS revenue
  FROM fact_sales f
  JOIN dim_product d
    ON f.sku = d.sku
   AND f.sold_at >= d.valid_from
   AND (d.valid_to IS NULL OR f.sold_at < d.valid_to)
  GROUP BY d.category
  ORDER BY d.category`;

const noVectorization = {
  'spark.sql.iceberg.vectorization.enabled': 'false',
};

export async function runScd2ProductDimension(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const feeds = generateFeeds();
  const sales = generateSales(feeds);
  const dimension = { namespace: ['merch'], name: 'dim_product' };
  const facts = { namespace: ['merch'], name: 'fact_sales' };
  const sql = {
    namespace: ['merch'],
    ...(reference ? { sparkConf: noVectorization } : {}),
  };
  const dimensionSnapshots = [];
  let nextKey = 1n;

  await t.test('create the dimension and a month-partitioned fact table', async () => {
    await catalog.createNamespace(['merch'], { owner: 'merchandising' });
    await catalog.createTable(dimension, dimensionSchema, {
      formatVersion: 2,
    });
    await catalog.createTable(facts, salesSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 3,
          'field-id': 1000,
          name: 'sold_month',
          transform: 'month',
        }],
      },
    });
  });

  const loadFeed = async (day) => {
    const effective = new Date(firstDayMs + day * dayMs);
    const currentRows = await collect(catalog.scan(dimension, {
      where: { column: 'is_current', op: 'eq', value: true },
    }));
    const current = new Map(currentRows.map((row) => [row.sku, row]));
    const feed = feeds[day];
    const closing = [];
    const versions = [];
    for (const [sku, row] of current) {
      const next = feed.get(sku);
      const previous = {
        name: row.product_name,
        category: row.category,
        cents: BigInt(row.list_price.replace('.', '')),
      };
      if (!next || changed(previous, next)) {
        closing.push(sku);
      }
      if (next && changed(previous, next)) {
        versions.push({ sku, product: next, version: row.version + 1 });
      }
    }
    for (const [sku, product] of feed) {
      if (!current.has(sku)) {
        versions.push({ sku, product, version: 1 });
      }
    }
    const rows = versions.map(({ sku, product, version }) => {
      const key = nextKey;
      nextKey += 1n;
      return {
        product_key: key,
        sku,
        product_name: product.name,
        category: product.category,
        list_price: money(product.cents),
        valid_from: effective,
        valid_to: null,
        is_current: true,
        version,
      };
    });
    await catalog.transaction(dimension, async (transaction) => {
      if (closing.length > 0) {
        await transaction.updateWhere(
          {
            op: 'and',
            predicates: [
              { column: 'is_current', op: 'eq', value: true },
              { column: 'sku', op: 'in', values: closing },
            ],
          },
          { valid_to: effective, is_current: false },
        );
      }
      await transaction.append(rows);
    });
    return { closing: closing.length, opened: rows.length };
  };

  await t.test('load four daily feeds with one atomic commit each', async () => {
    for (let day = 0; day < feedDays; day += 1) {
      const before = await catalog.loadTableMetadata(dimension);
      const logBefore = before.metadata['metadata-log']?.length ?? 0;
      const { closing, opened } = await loadFeed(day);
      const after = await catalog.loadTableMetadata(dimension);
      // One REST commit publishes the close-out and the new versions.
      assert.equal(after.metadata['metadata-log'].length, logBefore + 1);
      dimensionSnapshots.push(after.metadata['current-snapshot-id']);
      if (day === 0) {
        assert.deepEqual([closing, opened], [0, 250]);
      } else {
        assert.ok(closing > 0 && opened > 10, `day ${day}`);
      }
      const [[currentCount]] = await lake.rows(
        'SELECT COUNT(*) FROM dim_product WHERE is_current',
        sql,
      );
      assert.equal(currentCount, BigInt(feeds[day].size));
    }
  });

  await t.test('roll back a failed load without exposing partial changes', async () => {
    const before = await catalog.loadTableMetadata(dimension);
    await assert.rejects(
      catalog.transaction(dimension, async (transaction) => {
        await transaction.updateWhere(
          { column: 'is_current', op: 'eq', value: true },
          { is_current: false },
        );
        throw new Error('upstream feed checksum mismatch');
      }),
      /checksum mismatch/u,
    );
    const after = await catalog.loadTableMetadata(dimension);
    assert.equal(after.metadataLocation, before.metadataLocation);
    const [[currentCount]] = await lake.rows(
      'SELECT COUNT(*) FROM dim_product WHERE is_current',
      sql,
    );
    assert.equal(currentCount, BigInt(feeds.at(-1).size));
  });

  await t.test('enforce SCD2 invariants with SQL checks', async () => {
    const [[multipleCurrent]] = await lake.rows(
      'SELECT COUNT(*) FROM (SELECT sku FROM dim_product ' +
        'GROUP BY sku HAVING COUNT_IF(is_current) > 1) violations',
      sql,
    );
    assert.equal(multipleCurrent, 0n);
    const [[gaps]] = await lake.rows(`
      SELECT COUNT(*) FROM (
        SELECT valid_from,
               LAG(valid_to) OVER (PARTITION BY sku ORDER BY version)
                 AS previous_to,
               version
        FROM dim_product
      ) windows
      WHERE version > 1 AND previous_to <> valid_from`, sql);
    assert.equal(gaps, 0n);
    const [[openClosed]] = await lake.rows(
      'SELECT COUNT(*) FROM dim_product WHERE ' +
        '(is_current AND valid_to IS NOT NULL) OR ' +
        '(NOT is_current AND valid_to IS NULL)',
      sql,
    );
    assert.equal(openClosed, 0n);
    const discontinued = [...feeds[0].keys()].filter((sku) =>
      !feeds.at(-1).has(sku));
    assert.ok(discontinued.length > 0);
    const [[closedOut]] = await lake.rows(
      'SELECT COUNT(DISTINCT sku) FROM dim_product WHERE sku IN (' +
        discontinued.map((sku) => `'${sku}'`).join(', ') +
        ') AND NOT is_current',
      sql,
    );
    assert.equal(closedOut, BigInt(discontinued.length));
  });

  if (reference) {
    await t.test('read TypeScript-written booleans with vectorized Spark',
      async () => {
        const [[currentCount]] = await lake.rows(
          'SELECT COUNT(*) FROM dim_product WHERE is_current',
          { namespace: ['merch'] },
        );
        assert.equal(currentCount, BigInt(feeds.at(-1).size));
      });
  }

  await t.test('land daily sales facts', async () => {
    for (let day = 0; day < feedDays; day += 1) {
      await catalog.append(facts, sales
        .filter((sale) => sale.day === day)
        .map((sale) => ({
          sale_id: sale.saleId,
          sku: sale.sku,
          sold_at: new Date(sale.soldAt),
          quantity: sale.quantity,
          unit_price: money(sale.unitCents),
        })));
    }
    assert.equal(await catalog.countRows(facts), BigInt(sales.length));
  });

  await t.test('attribute revenue to the category valid at sale time', async () => {
    const pointInTime = await lake.rows(pointInTimeQuery, sql);
    assert.deepEqual(
      pointInTime,
      revenueByCategory(sales, (sale) => sale.categoryAtSale),
    );
    const finalFeed = feeds.at(-1);
    const asIs = await lake.rows(`
      SELECT d.category, COUNT(*), SUM(f.unit_price * f.quantity)
      FROM fact_sales f JOIN dim_product d
        ON f.sku = d.sku AND d.is_current
      GROUP BY d.category ORDER BY d.category`, sql);
    assert.deepEqual(
      asIs,
      revenueByCategory(
        sales.filter((sale) => finalFeed.has(sale.sku)),
        (sale) => finalFeed.get(sale.sku).category,
      ),
    );
    assert.notDeepEqual(asIs, pointInTime);
  });

  await t.test('prove every fact matches exactly one dimension version', async () => {
    const [[joined, orphans, priceMismatches]] = await lake.rows(`
      SELECT COUNT(*),
             COUNT_IF(d.product_key IS NULL),
             COUNT_IF(d.list_price <> f.unit_price)
      FROM fact_sales f
      LEFT JOIN dim_product d
        ON f.sku = d.sku
       AND f.sold_at >= d.valid_from
       AND (d.valid_to IS NULL OR f.sold_at < d.valid_to)`, sql);
    assert.deepEqual(
      [joined, orphans, priceMismatches],
      [BigInt(sales.length), 0n, 0n],
    );
  });

  await t.test('reconstruct an earlier dimension state with the TypeScript client', async () => {
    const rows = await collect(catalog.scan(dimension, {
      snapshotId: dimensionSnapshots[1],
      where: { column: 'is_current', op: 'eq', value: true },
      columns: ['sku', 'category', 'list_price'],
    }));
    const expected = [...feeds[1].entries()]
      .map(([sku, product]) => [sku, product.category, money(product.cents)])
      .sort(([left], [right]) => left.localeCompare(right));
    assert.deepEqual(
      rows.map((row) => [row.sku, row.category, row.list_price])
        .sort(([left], [right]) => left.localeCompare(right)),
      expected,
    );
  });

  await t.test('run the same point-in-time join in an in-process SQL session', async () => {
    const session = lake.clientSql(catalog, ['merch']);
    const client = normalizeSqlRows(
      (await session.query(pointInTimeQuery)).rows,
    );
    assert.deepEqual(client, await lake.rows(pointInTimeQuery, sql));
    lake.assertNoServerErrors();
  });
}
