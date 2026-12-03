// Workflow 01: an e-commerce medallion pipeline.
//
// Hourly loaders push raw order lifecycle events into a day-partitioned
// bronze table with the TypeScript client. Event delivery is at-least-once,
// so bronze contains duplicates and late arrivals. Server-side SQL then
// builds a deduplicated silver table with window functions and a gold
// revenue mart with an idempotent partition overwrite. Every number is
// reconciled against totals computed independently from the generator.
import assert from 'node:assert/strict';
import {
  collect,
  epochDay,
  isoDate,
  money,
  normalizeSqlRows,
  seededRandom,
} from '../workflows/lakehouse.mjs';

const regions = ['apac', 'emea', 'latam', 'na-east', 'na-west'];
const skus = Array.from(
  { length: 40 },
  (_, index) => `SKU-${String(index + 1).padStart(3, '0')}`,
);
const firstDay = epochDay('2026-11-01');
const dayCount = 14;
const orderCount = 1_800;
const paidStatuses = new Set(['paid', 'shipped', 'refunded']);

const eventSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'event_id', required: true, type: 'long' },
    { id: 2, name: 'order_id', required: true, type: 'long' },
    { id: 3, name: 'customer_id', required: true, type: 'long' },
    { id: 4, name: 'region', required: true, type: 'string' },
    { id: 5, name: 'sku', required: true, type: 'string' },
    { id: 6, name: 'quantity', required: true, type: 'int' },
    { id: 7, name: 'unit_price', required: true, type: 'decimal(10,2)' },
    { id: 8, name: 'status', required: true, type: 'string' },
    { id: 9, name: 'event_ts', required: true, type: 'timestamptz' },
    { id: 10, name: 'ingest_batch', required: true, type: 'int' },
  ],
};

/**
 * Builds order lifecycles (placed, paid, shipped, refunded, cancelled), then
 * assigns each delivery to an hourly ingest batch with duplicates and late
 * arrivals, the way a message bus with at-least-once delivery behaves.
 */
function generateOrders() {
  const random = seededRandom(20261101);
  const orders = [];
  const events = [];
  let eventId = 1n;
  for (let index = 0; index < orderCount; index += 1) {
    const day = firstDay + random.integer(0, dayCount - 1);
    const placedMs = day * 86_400_000 + random.integer(0, 79_200) * 1_000;
    const order = {
      orderId: BigInt(100_000 + index),
      customerId: BigInt(random.integer(1, 650)),
      region: random.pick(regions),
      sku: random.pick(skus),
      quantity: random.integer(1, 4),
      unitCents: BigInt(random.integer(299, 24_999)),
      placedDay: day,
      status: 'placed',
    };
    const lifecycle = ['placed'];
    if (random.chance(0.08)) {
      lifecycle.push('cancelled');
    } else if (random.chance(0.93)) {
      lifecycle.push('paid');
      if (random.chance(0.85)) {
        lifecycle.push('shipped');
      }
      if (random.chance(0.06)) {
        lifecycle.push('refunded');
      }
    }
    let at = placedMs;
    lifecycle.forEach((status, step) => {
      // Each later lifecycle step happens minutes after the previous one.
      if (step > 0) {
        at += 60_000 * random.integer(1, 30);
      }
      events.push({ eventId, order, status, at });
      eventId += 1n;
    });
    order.status = lifecycle.at(-1);
    orders.push(order);
  }
  const batches = Array.from({ length: 6 }, () => []);
  for (const event of events) {
    const dayIndex = Math.floor(event.at / 86_400_000) - firstDay;
    const onTime = Math.min(4, Math.floor(dayIndex / 3));
    const batch = random.chance(0.05) ? 5 : onTime;
    batches[batch].push(event);
    if (random.chance(0.03)) {
      batches[random.integer(batch, 5)].push(event);
    }
  }
  return { orders, events, batches };
}

function bronzeRow(event, batch) {
  const { order } = event;
  return {
    event_id: event.eventId,
    order_id: order.orderId,
    customer_id: order.customerId,
    region: order.region,
    sku: order.sku,
    quantity: order.quantity,
    unit_price: money(order.unitCents),
    status: event.status,
    event_ts: new Date(event.at),
    ingest_batch: batch,
  };
}

function expectedDailyRevenue(orders) {
  const groups = new Map();
  for (const order of orders) {
    const key = `${isoDate(order.placedDay)}|${order.region}`;
    const total = order.unitCents * BigInt(order.quantity);
    const group = groups.get(key) ?? {
      orders: 0n, paid: 0n, gross: 0n, refunded: 0n,
    };
    group.orders += 1n;
    if (paidStatuses.has(order.status)) {
      group.paid += 1n;
      group.gross += total;
    }
    if (order.status === 'refunded') {
      group.refunded += total;
    }
    groups.set(key, group);
  }
  return [...groups.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, group]) => {
      const [date, region] = key.split('|');
      return [
        date,
        region,
        group.orders,
        group.paid,
        money(group.gross),
        money(group.refunded),
        money(group.gross - group.refunded),
      ];
    });
}

function expectedTopSkus(orders) {
  const revenue = new Map();
  for (const order of orders) {
    if (order.status !== 'paid' && order.status !== 'shipped') {
      continue;
    }
    const key = `${order.region}|${order.sku}`;
    revenue.set(
      key,
      (revenue.get(key) ?? 0n) + order.unitCents * BigInt(order.quantity),
    );
  }
  return regions.flatMap((region) =>
    [...revenue.entries()]
      .filter(([key]) => key.startsWith(`${region}|`))
      .map(([key, cents]) => ({ sku: key.split('|')[1], cents }))
      .sort((left, right) =>
        left.cents === right.cents
          ? left.sku.localeCompare(right.sku)
          : Number(right.cents - left.cents))
      .slice(0, 3)
      .map(({ sku, cents }, index) => [
        region, BigInt(index + 1), sku, money(cents),
      ]));
}

const silverQuery = `
  CREATE TABLE shop.silver.orders AS
  SELECT order_id, customer_id, region, sku, quantity, unit_price,
         CAST(unit_price * quantity AS DECIMAL(12,2)) AS line_total,
         status, placed_at, event_ts AS updated_at
  FROM (
    SELECT order_id, customer_id, region, sku, quantity, unit_price,
           status, event_ts,
           MIN(event_ts) OVER (PARTITION BY order_id) AS placed_at,
           ROW_NUMBER() OVER (
             PARTITION BY order_id ORDER BY event_ts DESC, event_id DESC
           ) AS position
    FROM shop.bronze.order_events
  ) latest
  WHERE position = 1`;

const goldRefreshQuery = (reference) => `
  INSERT OVERWRITE shop.gold.daily_revenue${reference ? '' : ' PARTITIONS'}
  SELECT CAST(placed_at AS DATE) AS order_date,
         region,
         COUNT(*) AS orders,
         COUNT_IF(status IN ('paid', 'shipped', 'refunded')) AS paid_orders,
         SUM(CASE WHEN status IN ('paid', 'shipped', 'refunded')
                  THEN line_total ELSE 0 END) AS gross_revenue,
         SUM(CASE WHEN status = 'refunded'
                  THEN line_total ELSE 0 END) AS refunded,
         SUM(CASE WHEN status IN ('paid', 'shipped')
                  THEN line_total ELSE 0 END) AS net_revenue
  FROM shop.silver.orders
  GROUP BY CAST(placed_at AS DATE), region`;

export async function runEcommerceMedallion(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t, reference
    ? {}
    : { sql: { writeEnabled: true } });
  const catalog = await lake.connect();
  const data = generateOrders();
  const bronze = { namespace: ['shop', 'bronze'], name: 'order_events' };
  const snapshotIds = [];
  const overwriteOptions = reference ? {
    sparkConf: { 'spark.sql.sources.partitionOverwriteMode': 'dynamic' },
  } : {};

  await t.test('provision layered namespaces with ownership metadata', async () => {
    await catalog.createNamespace(['shop'], {
      owner: 'commerce-data-eng',
      domain: 'commerce',
    });
    for (const layer of ['bronze', 'silver', 'gold']) {
      await catalog.createNamespace(['shop', layer], {
        layer,
        'retention-days': layer === 'bronze' ? '30' : '400',
      });
    }
    assert.deepEqual(
      (await catalog.listNamespaces(['shop'])).map((namespace) =>
        namespace.join('.')).sort(),
      ['shop.bronze', 'shop.gold', 'shop.silver'],
    );
    const properties = await catalog.loadNamespace(['shop', 'bronze']);
    assert.equal(properties.layer, 'bronze');
    assert.equal(properties['retention-days'], '30');
  });

  await t.test('land hourly micro-batches into a day-partitioned bronze table', async () => {
    await catalog.createTable(bronze, eventSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 9,
          'field-id': 1000,
          name: 'event_day',
          transform: 'day',
        }],
      },
      properties: {
        'write.format.default': 'parquet',
        'commit.retry.num-retries': '8',
      },
    });
    for (const [batch, events] of data.batches.entries()) {
      const committed = await catalog.append(
        bronze,
        events.map((event) => bronzeRow(event, batch)),
      );
      snapshotIds.push(committed.metadata['current-snapshot-id']);
    }
    const delivered = data.batches.reduce((sum, batch) =>
      sum + batch.length, 0);
    assert.ok(delivered > data.events.length, 'expected duplicate deliveries');

    const [[rows, uniqueEvents, orders]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT event_id), COUNT(DISTINCT order_id) ' +
        'FROM order_events',
      { namespace: bronze.namespace },
    );
    assert.equal(rows, BigInt(delivered));
    assert.equal(uniqueEvents, BigInt(data.events.length));
    assert.equal(orders, BigInt(orderCount));
  });

  await t.test('audit bronze commits through metadata tables', async () => {
    const snapshots = await lake.rows(
      `SELECT snapshot_id, operation FROM ${reference ? 'shop.bronze.' : ''}` +
        'order_events.snapshots ' +
        'ORDER BY committed_at',
      { namespace: bronze.namespace },
    );
    assert.deepEqual(
      snapshots.map(([id, operation]) => [id, operation]),
      snapshotIds.map((id) => [id, 'append']),
    );
    const partitions = await lake.rows(
      `SELECT COUNT(*), SUM(record_count) FROM ` +
        `${reference ? 'shop.bronze.' : ''}order_events.partitions`,
      { namespace: bronze.namespace },
    );
    const delivered = data.batches.flat().length;
    assert.deepEqual(partitions, [[BigInt(dayCount), BigInt(delivered)]]);
    const [[fileRecords]] = await lake.rows(
      `SELECT SUM(record_count) FROM ${reference ? 'shop.bronze.' : ''}` +
        'order_events.files',
      { namespace: bronze.namespace },
    );
    assert.equal(fileRecords, BigInt(delivered));

    // Time travel: the first hourly load is still readable as it landed.
    const [[firstLoad]] = await lake.rows(
      'SELECT COUNT(*) FROM order_events VERSION AS OF $1',
      { namespace: bronze.namespace, parameters: [snapshotIds[0]] },
    );
    assert.equal(firstLoad, BigInt(data.batches[0].length));
  });

  await t.test('build the deduplicated silver table with window functions', async () => {
    const created = await lake.execute(silverQuery, { namespace: ['shop'] });
    if (reference) {
      const [[rowsWritten]] = await lake.rows(
        'SELECT COUNT(*) FROM orders',
        { namespace: ['shop', 'silver'] },
      );
      assert.equal(rowsWritten, BigInt(orderCount));
    } else {
      assert.equal(created.kind, 'ddl');
      assert.equal(created.command, 'create-table-as');
      assert.equal(created.rowsWritten, BigInt(orderCount));
    }

    const statuses = await lake.rows(
      'SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY status',
      { namespace: ['shop', 'silver'] },
    );
    const expected = new Map();
    for (const order of data.orders) {
      expected.set(order.status, (expected.get(order.status) ?? 0n) + 1n);
    }
    assert.deepEqual(
      statuses,
      [...expected.entries()].sort(([left], [right]) =>
        left.localeCompare(right)),
    );
    const [[duplicates]] = await lake.rows(
      'SELECT COUNT(*) FROM (SELECT order_id FROM orders ' +
        'GROUP BY order_id HAVING COUNT(*) > 1) dupes',
      { namespace: ['shop', 'silver'] },
    );
    assert.equal(duplicates, 0n);
  });

  await t.test('refresh the gold revenue mart idempotently', async () => {
    await lake.execute(
      'CREATE TABLE shop.gold.daily_revenue (order_date DATE, ' +
        'region STRING, orders BIGINT, paid_orders BIGINT, ' +
        'gross_revenue DECIMAL(18,2), refunded DECIMAL(18,2), ' +
        'net_revenue DECIMAL(18,2)) PARTITIONED BY (order_date)',
      { namespace: ['shop'] },
    );
    const expected = expectedDailyRevenue(data.orders);
    const readGold = () => lake.rows(
      'SELECT order_date, region, orders, paid_orders, gross_revenue, ' +
        'refunded, net_revenue FROM daily_revenue ' +
        'ORDER BY order_date, region',
      { namespace: ['shop', 'gold'] },
    );
    const refresh = goldRefreshQuery(reference);
    await lake.execute(refresh,
      { namespace: ['shop'], ...overwriteOptions });
    assert.deepEqual(await readGold(), expected);

    // A rerun of the same job replaces partitions instead of duplicating.
    await lake.execute(refresh,
      { namespace: ['shop'], ...overwriteOptions });
    assert.deepEqual(await readGold(), expected);
    const operations = await lake.rows(
      `SELECT operation FROM ${reference ? 'shop.gold.' : ''}` +
        'daily_revenue.snapshots ORDER BY committed_at',
      { namespace: ['shop', 'gold'] },
    );
    assert.equal(operations.length, 2);
    assert.equal(operations[1][0], 'overwrite');

    const [[gross, refunded, net]] = await lake.rows(
      'SELECT SUM(gross_revenue), SUM(refunded), SUM(net_revenue) ' +
        'FROM daily_revenue',
      { namespace: ['shop', 'gold'] },
    );
    let expectedGross = 0n;
    let expectedRefunds = 0n;
    for (const order of data.orders) {
      const total = order.unitCents * BigInt(order.quantity);
      expectedGross += paidStatuses.has(order.status) ? total : 0n;
      expectedRefunds += order.status === 'refunded' ? total : 0n;
    }
    assert.equal(gross, money(expectedGross));
    assert.equal(refunded, money(expectedRefunds));
    assert.equal(net, money(expectedGross - expectedRefunds));
  });

  await t.test('rank the top products per region for merchandising', async () => {
    const ranked = await lake.rows(`
      SELECT region, position, sku, revenue FROM (
        SELECT region, sku, revenue,
               ROW_NUMBER() OVER (
                 PARTITION BY region ORDER BY revenue DESC, sku
               ) AS position
        FROM (
          SELECT region, sku, SUM(line_total) AS revenue
          FROM orders
          WHERE status IN ('paid', 'shipped')
          GROUP BY region, sku
        ) totals
      ) ranked
      WHERE position <= 3
      ORDER BY region, position`, { namespace: ['shop', 'silver'] });
    assert.deepEqual(
      ranked.map(([region, position, sku, revenue]) =>
        [region, BigInt(position), sku, revenue]),
      expectedTopSkus(data.orders),
    );
  });

  await t.test('stream silver to a downstream consumer as NDJSON', async () => {
    const frames = await lake.stream(
      'SELECT order_id, status, line_total FROM orders ORDER BY order_id',
      { namespace: ['shop', 'silver'] },
    );
    assert.equal(frames[0].type, 'columns');
    assert.deepEqual(
      frames[0].columns.map(({ name }) => name),
      ['order_id', 'status', 'line_total'],
    );
    const rows = frames.filter(({ type }) => type === 'row');
    assert.equal(rows.length, orderCount);
    assert.deepEqual(frames.at(-1), {
      type: 'complete',
      rowCount: orderCount,
    });
    const expectedFirst = [...data.orders].sort((left, right) =>
      Number(left.orderId - right.orderId))[0];
    assert.deepEqual(rows[0].values, [
      expectedFirst.orderId,
      expectedFirst.status,
      money(expectedFirst.unitCents * BigInt(expectedFirst.quantity)),
    ]);
  });

  await t.test('cross-check server SQL against an in-process client session', async () => {
    const report =
      'SELECT region, COUNT(*) AS orders, SUM(line_total) AS booked ' +
      'FROM orders GROUP BY region ORDER BY region';
    const server = await lake.rows(report, {
      namespace: ['shop', 'silver'],
    });
    const session = lake.clientSql(catalog, ['shop', 'silver']);
    const client = normalizeSqlRows((await session.query(report)).rows);
    assert.deepEqual(client, server);
    assert.equal(server.length, regions.length);
  });

  await t.test('read silver rows directly with the TypeScript client', async () => {
    const silver = { namespace: ['shop', 'silver'], name: 'orders' };
    const rows = await collect(catalog.scan(silver, {
      columns: ['order_id', 'status'],
      where: { column: 'status', op: 'eq', value: 'refunded' },
    }));
    const refunded = data.orders.filter(({ status }) =>
      status === 'refunded');
    assert.equal(rows.length, refunded.length);
    assert.deepEqual(
      rows.map((row) => row.order_id).sort((left, right) =>
        Number(left - right)),
      refunded.map(({ orderId }) => orderId),
    );
    lake.assertNoServerErrors();
  });

  await t.test(
    'scan a day-partitioned table with server-side planning',
    async () => {
      const delivered = data.batches.flat().length;
      assert.equal(await catalog.countRows(bronze), BigInt(delivered));
      const rows = await collect(catalog.scan(bronze, {
        columns: ['event_id'],
      }));
      assert.equal(rows.length, delivered);
    },
  );
}
