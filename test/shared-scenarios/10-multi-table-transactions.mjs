// Workflow 10: atomic checkout batches across orders, inventory, and
// payments.
//
// A fulfilment platform lands each checkout batch in three tables: the
// order, its stock movement, and its payment capture. Analysts join the
// tables constantly, so a batch must appear in all three or in none. The
// loader uses the TypeScript multi-table transaction API; an operations job
// tags tables through the raw REST transaction endpoint with
// optimistic-concurrency requirements. The workflow crashes the loader
// midway, races it against another writer, evolves a schema inside a
// transaction, swaps a table underneath a stale writer, drops a table
// mid-transaction, and pushes the transaction size limit.
import assert from 'node:assert/strict';
import {
  money,
  normalizeSqlRows,
  seededRandom,
} from '../workflows/lakehouse.mjs';

const ops = { namespace: ['ops'] };
const orders = { namespace: ['ops'], name: 'orders' };
const inventory = { namespace: ['ops'], name: 'inventory_moves' };
const payments = { namespace: ['ops'], name: 'payments' };
const shipments = { namespace: ['ops'], name: 'shipments' };
const checkoutTables = [orders, inventory, payments];
const skus = Array.from({ length: 40 }, (_, index) =>
  `SKU-${String(index + 1).padStart(3, '0')}`);
const initialStock = 500;

const orderFields = [
  { id: 1, name: 'order_id', required: true, type: 'long' },
  { id: 2, name: 'sku', required: true, type: 'string' },
  { id: 3, name: 'quantity', required: true, type: 'int' },
  { id: 4, name: 'amount', required: true, type: 'decimal(12,2)' },
  { id: 5, name: 'batch', required: true, type: 'int' },
];
const schemas = {
  orders: { type: 'struct', 'schema-id': 0, fields: orderFields },
  inventory_moves: {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'move_id', required: true, type: 'long' },
      { id: 2, name: 'sku', required: true, type: 'string' },
      { id: 3, name: 'delta', required: true, type: 'int' },
      { id: 4, name: 'order_id', required: false, type: 'long' },
      { id: 5, name: 'batch', required: true, type: 'int' },
    ],
  },
  payments: {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'order_id', required: true, type: 'long' },
      { id: 2, name: 'kind', required: true, type: 'string' },
      { id: 3, name: 'amount', required: true, type: 'decimal(12,2)' },
      { id: 4, name: 'batch', required: true, type: 'int' },
    ],
  },
  shipments: {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'order_id', required: true, type: 'long' },
      { id: 2, name: 'carrier', required: true, type: 'string' },
    ],
  },
};

function generateBatches(count, size) {
  const random = seededRandom(1010);
  let orderId = 500_000n;
  return Array.from({ length: count }, (_, batch) =>
    Array.from({ length: size }, () => {
      orderId += 1n;
      const quantity = random.integer(1, 3);
      return {
        orderId,
        sku: random.pick(skus),
        quantity,
        cents: BigInt(quantity * random.integer(199, 49_999)),
        batch: batch + 1,
        channel: random.pick(['web', 'ios', 'android']),
      };
    }));
}

const orderRow = (order, withChannel = false) => ({
  order_id: order.orderId,
  sku: order.sku,
  quantity: order.quantity,
  amount: money(order.cents),
  batch: order.batch,
  ...(withChannel && { channel: order.channel }),
});
const moveRow = (order) => ({
  move_id: order.orderId,
  sku: order.sku,
  delta: -order.quantity,
  order_id: order.orderId,
  batch: order.batch,
});
const captureRow = (order) => ({
  order_id: order.orderId,
  kind: 'capture',
  amount: money(order.cents),
  batch: order.batch,
});

/** Lands one checkout batch in all three tables inside a transaction. */
async function loadBatch(tx, batch, { withChannel = false } = {}) {
  await tx.table(orders).append(batch.map((order) =>
    orderRow(order, withChannel)));
  await tx.table(inventory).append(batch.map(moveRow));
  await tx.table(payments).append(batch.map(captureRow));
}

function expectedStock(committed) {
  const stock = new Map(skus.map((sku) => [sku, BigInt(initialStock)]));
  for (const order of committed) {
    stock.set(order.sku, stock.get(order.sku) - BigInt(order.quantity));
  }
  return [...stock.entries()].sort(([left], [right]) =>
    left.localeCompare(right));
}

export async function runMultiTableTransactions(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t, reference ? {} : {
    limits: { rest: { maxTransactionTables: 3 } },
  });
  const catalog = await lake.connect();
  const batches = generateBatches(7, 80);
  const committed = [];
  const chargebacks = [];

  const heads = async (ids = checkoutTables) => Promise.all(ids.map(
    async (id) => (await catalog.loadTableMetadata(id))
      .metadata['current-snapshot-id'],
  ));

  /** Cross-table invariants analysts rely on. */
  const assertConsistent = async () => {
    const [[unpaid]] = await lake.rows(
      'SELECT COUNT(*) FROM orders o LEFT JOIN payments p ' +
        "ON o.order_id = p.order_id AND p.kind = 'capture' " +
        'WHERE p.order_id IS NULL',
      ops,
    );
    assert.equal(unpaid, 0n);
    const [[orphanMoves]] = await lake.rows(
      'SELECT COUNT(*) FROM inventory_moves m LEFT JOIN orders o ' +
        'ON m.order_id = o.order_id ' +
        'WHERE m.order_id IS NOT NULL AND o.order_id IS NULL',
      ops,
    );
    assert.equal(orphanMoves, 0n);
    const [[booked, captured, chargedBack]] = await lake.rows(
      'SELECT (SELECT SUM(amount) FROM orders), ' +
        "(SELECT SUM(amount) FROM payments WHERE kind = 'capture'), " +
        "(SELECT COUNT(*) FROM payments WHERE kind = 'chargeback')",
      ops,
    );
    // SUM over no rows is NULL, not zero.
    const total = committed.length === 0
      ? null
      : money(committed.reduce((sum, order) => sum + order.cents, 0n));
    assert.equal(booked, total);
    assert.equal(captured, total);
    assert.equal(chargedBack, BigInt(chargebacks.length));
    assert.deepEqual(
      await lake.rows(
        'SELECT sku, SUM(delta) FROM inventory_moves ' +
          'GROUP BY sku ORDER BY sku',
        ops,
      ),
      expectedStock(committed),
    );
  };

  await t.test('create the operational tables and seed stock', async () => {
    if (reference) {
      const grant = await lake.management(
        'PUT',
        `/catalogs/${lake.catalogName}/catalog-roles/catalog_admin/grants`,
        { grant: { type: 'catalog', privilege: 'CATALOG_MANAGE_CONTENT' } },
      );
      assert.ok(grant.status < 300, JSON.stringify(grant.body));
    }
    await catalog.createNamespace(['ops'], { owner: 'fulfilment-data-eng' });
    for (const id of [...checkoutTables, shipments]) {
      await catalog.createTable(id, schemas[id.name], { formatVersion: 2 });
    }
    await catalog.append(inventory, skus.map((sku, index) => ({
      move_id: BigInt(index + 1),
      sku,
      delta: initialStock,
      order_id: null,
      batch: 0,
    })));
    await assertConsistent();
  });

  await t.test('commit checkout batches atomically across three tables', async () => {
    for (const batch of batches.slice(0, 3)) {
      const before = await heads();
      const results = await catalog.transaction(checkoutTables, (tx) =>
        loadBatch(tx, batch));
      committed.push(...batch);
      assert.equal(results.length, 3);
      const after = await heads();
      assert.deepEqual(
        after,
        results.map(({ metadata }) => metadata['current-snapshot-id']),
      );
      after.forEach((snapshotId, index) =>
        assert.notEqual(snapshotId, before[index]));
      await assertConsistent();
    }
  });

  await t.test('leave every table untouched when the loader crashes midway', async () => {
    const before = await heads();
    await assert.rejects(
      catalog.transaction(checkoutTables, async (tx) => {
        await tx.table(orders).append(batches[3].map((order) =>
          orderRow(order)));
        await tx.table(inventory).append(batches[3].map(moveRow));
        throw new Error('payment gateway export timed out');
      }),
      /payment gateway export timed out/u,
    );
    assert.deepEqual(await heads(), before);
    await assertConsistent();

    // The orchestrator retries the whole batch.
    await catalog.transaction(checkoutTables, (tx) =>
      loadBatch(tx, batches[3]));
    committed.push(...batches[3]);
    await assertConsistent();
  });

  await t.test('evolve a schema and load data in the same atomic commit', async () => {
    const schemaBefore = (await catalog.loadTableMetadata(orders))
      .metadata['current-schema-id'];
    await catalog.transaction(checkoutTables, async (tx) => {
      tx.table(orders).updateSchema({
        type: 'struct',
        'schema-id': schemaBefore + 1,
        fields: [
          ...orderFields,
          { id: 6, name: 'channel', required: false, type: 'string' },
        ],
      });
      await loadBatch(tx, batches[4], { withChannel: true });
    });
    committed.push(...batches[4]);
    const channels = await lake.rows(
      'SELECT batch, COUNT(*), COUNT(channel) FROM orders ' +
        'GROUP BY batch ORDER BY batch',
      ops,
    );
    assert.deepEqual(channels, [1, 2, 3, 4, 5].map((batch) => [
      batch,
      80n,
      batch === 5 ? 80n : 0n,
    ]));
    await assertConsistent();
  });

  await t.test('rebase over a concurrent writer, or fail fast without retries', async () => {
    const disputes = await lake.connect();
    const chargeback = (order) => ({
      order_id: order.orderId,
      kind: 'chargeback',
      amount: money(-order.cents),
      batch: 0,
    });
    // A disputes service appends chargebacks while the loader is staging.
    let attempts = 0;
    await catalog.transaction(checkoutTables, async (tx) => {
      attempts += 1;
      await loadBatch(tx, batches[5], { withChannel: true });
      if (attempts === 1) {
        await disputes.append(payments, [chargeback(committed[0])]);
        chargebacks.push(committed[0]);
      }
    });
    committed.push(...batches[5]);
    await assertConsistent();

    const before = await heads();
    await assert.rejects(
      catalog.transaction(checkoutTables, async (tx) => {
        await loadBatch(tx, batches[6], { withChannel: true });
        await disputes.append(payments, [chargeback(committed[1])]);
        chargebacks.push(committed[1]);
      }, { retries: 0 }),
      (error) => error.status === 409,
    );
    const after = await heads();
    // Orders and inventory never saw batch 7; payments only gained the
    // chargeback written by the other service.
    assert.deepEqual(after.slice(0, 2), before.slice(0, 2));
    assert.notEqual(after[2], before[2]);
    await assertConsistent();
  });

  const transactionCommit = (changes) =>
    lake.rest('POST', '/v1/transactions/commit', { 'table-changes': changes });
  const tagChange = async (id, value, { staleRef = false } = {}) => {
    const { metadata } = await catalog.loadTableMetadata(id);
    return {
      identifier: id,
      requirements: [
        { type: 'assert-table-uuid', uuid: metadata['table-uuid'] },
        {
          type: 'assert-ref-snapshot-id',
          ref: 'main',
          'snapshot-id': staleRef ? 1n : metadata['current-snapshot-id'],
        },
      ],
      updates: [{
        action: 'set-properties',
        updates: { 'etl.last-reconciled-batch': value },
      }],
    };
  };
  const reconciledBatch = async (id) =>
    (await catalog.loadTableMetadata(id))
      .metadata.properties['etl.last-reconciled-batch'];

  await t.test('apply nothing when one table fails its snapshot requirement', async () => {
    const stale = await transactionCommit([
      await tagChange(orders, '6'),
      await tagChange(inventory, '6'),
      await tagChange(payments, '6', { staleRef: true }),
    ]);
    assert.equal(stale.status, 409);
    assert.equal(stale.body.error.type, 'CommitFailedException');
    for (const id of checkoutTables) {
      assert.equal(await reconciledBatch(id), undefined);
    }
    const fresh = await transactionCommit(await Promise.all(
      checkoutTables.map((id) => tagChange(id, '6'))));
    assert.equal(fresh.status, 204);
    for (const id of checkoutTables) {
      assert.equal(await reconciledBatch(id), '6');
    }
  });

  await t.test('detect a table swapped underneath a stale writer', async () => {
    const staleChange = await tagChange(shipments, 'v1');
    await catalog.renameTable(shipments, {
      namespace: ['ops'],
      name: 'shipments_v1',
    });
    const location = reference
      ? `${(await catalog.loadTableMetadata({
        namespace: ['ops'],
        name: 'shipments_v1',
      })).metadata.location}-recreated`
      : undefined;
    await catalog.createTable(shipments, schemas.shipments, {
      formatVersion: 2,
      ...(location ? { location } : {}),
    });
    const swapped = await transactionCommit([
      await tagChange(orders, '7'),
      { ...staleChange, requirements: staleChange.requirements.slice(0, 1) },
    ]);
    assert.equal(swapped.status, 409);
    assert.match(swapped.body.error.message, /UUID/u);
    assert.equal(await reconciledBatch(orders), '6');
    assert.equal(await reconciledBatch(shipments), undefined);
  });

  await t.test('enforce the configured transaction size limit', reference ? {
    skip: 'Polaris does not configure a transaction table limit',
  } : {}, async () => {
    const before = await heads([...checkoutTables, shipments]);
    await assert.rejects(
      catalog.transaction([...checkoutTables, shipments], async (tx) => {
        await loadBatch(tx, batches[6], { withChannel: true });
        await tx.table(shipments).append([{
          order_id: 1n,
          carrier: 'dhl',
        }]);
      }),
      /at most 3 tables/u,
    );
    const tooLarge = await transactionCommit(await Promise.all(
      [...checkoutTables, shipments].map((id) => tagChange(id, '8'))));
    assert.equal(tooLarge.status, 413);
    assert.deepEqual(await heads([...checkoutTables, shipments]), before);
    assert.equal(await reconciledBatch(orders), '6');
  });

  await t.test('reject malformed transactions without side effects', async () => {
    await assert.rejects(
      catalog.transaction([orders, orders], (tx) =>
        tx.table(orders).append([orderRow(batches[6][0], true)])),
      /declared twice/u,
    );
    if (reference) {
      const staleSecond = await transactionCommit([
        await tagChange(orders, '9'),
        await tagChange(orders, '10', { staleRef: true }),
      ]);
      assert.equal(staleSecond.status, 409);
      assert.equal(await reconciledBatch(orders), '6');
    }
    const twice = await transactionCommit([
      await tagChange(orders, '9'),
      await tagChange(orders, '10'),
    ]);
    assert.equal(twice.status, reference ? 204 : 400);
    if (reference) {
      assert.equal(await reconciledBatch(orders), '10');
    }
    const empty = await transactionCommit([]);
    assert.equal(empty.status, 400);
    const missing = await transactionCommit([
      await tagChange(orders, '11'),
      {
        identifier: { namespace: ['ops'], name: 'refunds' },
        requirements: [],
        updates: [{ action: 'set-properties', updates: { x: '1' } }],
      },
    ]);
    assert.equal(missing.status, 404);
    assert.equal(missing.body.error.type, 'NoSuchTableException');
    assert.equal(await reconciledBatch(orders), reference ? '10' : '6');
  });

  await t.test('fail cleanly when a table is dropped mid-transaction', async () => {
    const before = await heads([orders, shipments]);
    const janitor = await lake.connect();
    await assert.rejects(
      catalog.transaction([orders, shipments], async (tx) => {
        await tx.table(orders).append([orderRow(batches[6][0], true)]);
        await tx.table(shipments).append([{
          order_id: batches[6][0].orderId,
          carrier: 'ups',
        }]);
        await janitor.dropTable(shipments, true);
      }),
      (error) => error.status === 404,
    );
    assert.deepEqual(
      (await heads([orders]))[0],
      before[0],
    );
    assert.equal(await catalog.tableExists(shipments), false);
    await assertConsistent();
  });

  await t.test('reconcile the platform from an in-process SQL session', async () => {
    const report =
      'SELECT o.batch, COUNT(*), SUM(o.amount), SUM(m.delta) ' +
      'FROM orders o JOIN inventory_moves m ON o.order_id = m.order_id ' +
      'GROUP BY o.batch ORDER BY o.batch';
    const server = await lake.rows(report, ops);
    const session = lake.clientSql(catalog, ['ops']);
    assert.deepEqual(
      normalizeSqlRows((await session.query(report)).rows),
      server,
    );
    const byBatch = new Map();
    for (const order of committed) {
      const entry = byBatch.get(order.batch) ??
        { count: 0n, cents: 0n, delta: 0n };
      entry.count += 1n;
      entry.cents += order.cents;
      entry.delta -= BigInt(order.quantity);
      byBatch.set(order.batch, entry);
    }
    assert.deepEqual(
      server,
      [...byBatch.entries()].map(([batch, entry]) =>
        [batch, entry.count, money(entry.cents), entry.delta]),
    );
    lake.assertNoServerErrors();
  });
}
