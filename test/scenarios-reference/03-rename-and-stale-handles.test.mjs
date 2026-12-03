// Reference port of test/scenarios/03-rename-and-stale-handles.test.mjs:
// table identity under renames and stale writer handles, against Apache
// Polaris with Spark SQL (Iceberg Java) as the engine.
//
// What differs from the original:
// - Polaris has no soft delete. Dropping `returns` (without purge) is a
//   hard drop that leaves its files, so the "name stays reserved until
//   undrop" check is an UNSUPPORTED subtest, and the undrop is translated
//   to its Polaris equivalent: registering the dropped table's last
//   metadata file under the old name, right after a rename.
// - Polaris derives a table's default location as `<namespace>/<name>` and
//   refuses overlapping table locations, so re-creating a renamed-away
//   name without a location is refused (403) instead of placed in a fresh
//   folder. That original subtest is UNSUPPORTED; an extra subtest keeps
//   its safety half (no two tables ever share the folder).
// - Purging needs CATALOG_MANAGE_CONTENT, which Polaris's bootstrap
//   catalog_admin role lacks, so the first step grants it.
// - Explicit table locations are `file://` URLs under the warehouse, and
//   storage listings ignore the `.crc` sidecars that Hadoop's
//   LocalFileSystem (used by Polaris and Spark) writes.
// - SQL runs on Spark; the in-process iceberg-sql session still reads the
//   Polaris tables through the TypeScript client as a cross-check.
//
// Original description: the order platform migrates `shop.orders` to a new
// layout the classic way: rename the live table to `orders_2025`, create a
// fresh `orders`, and point writers at it. Before that, the team walks the
// table through a rename chain (orders -> orders_tmp -> orders_archive ->
// orders), a case-only rename (orders -> Orders), and tries renames that
// must be refused (onto a live table, onto a view, onto a soft-deleted
// name). The hazard under test is the stale writer: an ingest job that
// loaded `orders` before the swap and commits after it. Whether it uses the
// TypeScript client, a TypeScript transaction, raw REST with
// assert-table-uuid, or raw REST without it, its rows must never appear in
// the new `orders` table, the renamed table must keep its storage and
// metadata pointer, and every load, ETag, and SQL statement must reflect
// the identity behind the name at that moment.
import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import test from 'node:test';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import {
  money,
  namespacePath,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const shop = ['shop'];
const sql = { namespace: shop };
const id = (name) => ({ namespace: shop, name });
const tablePath = (name) =>
  `/v1/namespaces/${namespacePath(shop)}/tables/${encodeURIComponent(name)}`;

const orderSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'order_id', required: true, type: 'long' },
    { id: 2, name: 'customer', required: true, type: 'string' },
    { id: 3, name: 'amount', required: true, type: 'decimal(12,2)' },
  ],
};

const show = (value) =>
  value === undefined ? 'undefined' : stringifyIcebergJson(value);

function makeOrders(random, firstId, count) {
  return Array.from({ length: count }, (_, index) => ({
    order_id: BigInt(firstId + index),
    customer: `c-${random.integer(1, 40)}`,
    cents: BigInt(random.integer(100, 99_999)),
  }));
}
const toRow = ({ order_id: orderId, customer, cents }) =>
  ({ order_id: orderId, customer, amount: money(cents) });
const totals = (rows) => [
  BigInt(rows.length),
  rows.length ? money(rows.reduce((sum, row) => sum + row.cents, 0n)) : null,
];

/** Lists every file below a table location (Hadoop .crc sidecars aside). */
async function filesUnder(location) {
  const entries = await readdir(new URL(location), {
    recursive: true,
    withFileTypes: true,
  });
  return entries.filter((entry) => entry.isFile() &&
    !entry.name.endsWith('.crc'))
    .map((entry) => `${entry.parentPath}/${entry.name}`).sort();
}

test('03 reference: rename chains, case variants, and stale writer handles', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t, {
    catalogProperties: { 'polaris.config.drop-with-purge.enabled': 'true' },
  });
  const catalog = await lake.connect();
  const random = seededRandom(3003);
  const original = makeOrders(random, 1, 60);
  const late = makeOrders(random, 1_000, 9);
  let identity;
  let droppedReturns;

  const load = (name, headers) =>
    lake.rest('GET', tablePath(name), undefined, { headers });
  const rename = (from, to) => lake.rest('POST', '/v1/tables/rename', {
    source: id(from),
    destination: id(to),
  });
  const names = async () => (await catalog.listTables(shop))
    .map(({ name }) => name).sort();
  const sqlTotals = (name) => lake.rows(
    `SELECT COUNT(*), SUM(amount) FROM \`${name}\``, sql);
  /** Identity facts that a rename must preserve. */
  const facts = async (name) => {
    const response = await load(name);
    assert.equal(response.status, 200, `${name}: ${show(response.body)}`);
    return {
      uuid: response.body.metadata['table-uuid'],
      location: response.body.metadata.location,
      metadataLocation: response.body['metadata-location'],
      etag: response.headers.get('etag'),
    };
  };
  const createAt = async (name, folder) => {
    const response = await lake.rest('POST',
      `/v1/namespaces/${namespacePath(shop)}/tables`, {
        name,
        schema: orderSchema,
        location: `file://${lake.warehouse}/shop/${folder}`,
        properties: { 'format-version': '2' },
      });
    assert.equal(response.status, 200, show(response.body));
    return response.body;
  };

  await t.test('create orders, a returns table, and a view', async () => {
    // The bootstrap catalog_admin role cannot purge tables.
    const granted = await lake.management('PUT',
      `/catalogs/${lake.catalogName}/catalog-roles/catalog_admin/grants`,
      { grant: { type: 'catalog', privilege: 'CATALOG_MANAGE_CONTENT' } });
    assert.equal(granted.status, 201, show(granted.body));
    await catalog.createNamespace(shop, { owner: 'order-platform' });
    await catalog.createTable(id('orders'), orderSchema, { formatVersion: 2 });
    await catalog.append(id('orders'), original.map(toRow));
    await catalog.createTable(id('returns'), orderSchema, {
      formatVersion: 2,
    });
    await catalog.append(id('returns'), late.slice(0, 3).map(toRow));
    await catalog.createView(id('daily_orders'), {
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'orders', required: false, type: 'long' }],
      },
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT COUNT(*) AS orders FROM shop.orders',
      }],
      defaultNamespace: shop,
    });
    identity = await facts('orders');
    assert.ok(identity.etag);
    assert.deepEqual(await sqlTotals('orders'), [totals(original)]);
  });

  await t.test('walk a rename chain back to the original name', async () => {
    const chain = ['orders', 'orders_tmp', 'orders_archive', 'orders'];
    for (let hop = 1; hop < chain.length; hop += 1) {
      const [from, to] = [chain[hop - 1], chain[hop]];
      const renamed = await rename(from, to);
      assert.equal(renamed.status, 204, show(renamed.body));
      const after = await facts(to);
      // Renames move the name only: same table, files, and metadata file.
      assert.deepEqual(
        [after.uuid, after.location, after.metadataLocation],
        [identity.uuid, identity.location, identity.metadataLocation],
      );
      assert.deepEqual(await names(), [to, 'returns'].sort());
      assert.equal((await load(from)).status, 404);
      const stale = await lake.sqlFailure(
        `SELECT COUNT(*) FROM \`${from}\``, sql);
      assert.equal(stale.status, 404, show(stale));
      assert.deepEqual(await sqlTotals(to), [totals(original)]);
    }
    // Same name, same metadata: a cached ETag is still current.
    const cached = await load('orders', { 'if-none-match': identity.etag });
    assert.equal(cached.status, 304);
  });

  await t.test('rename by case only and keep case variants apart', async () => {
    assert.equal((await rename('orders', 'Orders')).status, 204);
    assert.equal((await load('orders')).status, 404);
    const upper = await facts('Orders');
    assert.equal(upper.uuid, identity.uuid);
    assert.equal(upper.location, identity.location);
    // A new lower-case table at its own location coexists with Orders.
    const lower = await createAt('orders', 'orders-lowercase');
    assert.notEqual(lower.metadata['table-uuid'], identity.uuid);
    assert.deepEqual(await names(), ['Orders', 'orders', 'returns']);
    await catalog.append(id('orders'), late.slice(3, 5).map(toRow));
    assert.deepEqual(await sqlTotals('Orders'), [totals(original)]);
    assert.deepEqual(await sqlTotals('orders'), [totals(late.slice(3, 5))]);
    // Neither variant may be renamed onto the other.
    const clash = await rename('orders', 'Orders');
    assert.equal(clash.status, 409, show(clash.body));
    assert.equal(clash.body.error.type, 'AlreadyExistsException');
    assert.equal((await facts('Orders')).uuid, identity.uuid);
    // Restore the original layout for the next steps.
    const dropped = await lake.rest('DELETE',
      `${tablePath('orders')}?purgeRequested=true`);
    assert.equal(dropped.status, 204, show(dropped.body));
    assert.equal((await rename('Orders', 'orders')).status, 204);
    assert.equal((await facts('orders')).metadataLocation,
      identity.metadataLocation);
  });

  await t.test('refuse renames onto a table, a view, or a dropped name', async () => {
    const before = await facts('orders');
    const returnsBefore = await facts('returns');
    const expectRefused = async (from, to, status, type) => {
      const response = await rename(from, to);
      assert.equal(response.status, status, `${from} -> ${to}: ${
        show(response.body)}`);
      if (type) {
        assert.equal(response.body.error.type, type);
      }
      assert.deepEqual(await facts('orders'), before);
    };
    await expectRefused('orders', 'returns', 409, 'AlreadyExistsException');
    assert.deepEqual(await facts('returns'), returnsBefore);
    await expectRefused('orders', 'daily_orders', 409,
      'AlreadyExistsException');
    assert.equal((await catalog.loadView(id('daily_orders')))
      .metadata['current-version-id'], 1);
    await expectRefused('missing', 'orders_x', 404, 'NoSuchTableException');
    // Polaris drops for good (keeping the files); the reserved-name check
    // is the UNSUPPORTED subtest below.
    assert.equal((await lake.rest('DELETE', tablePath('returns'))).status,
      204);
    droppedReturns = returnsBefore;
    // Renaming a table onto its own name must not change anything.
    const self = await rename('orders', 'orders');
    assert.ok([204, 409].includes(self.status), show(self.body));
    assert.deepEqual(await facts('orders'), before);
    assert.deepEqual(await names(), ['orders']);
  });

  await t.test('keep a soft-deleted name reserved against renames', {
    skip: 'UNSUPPORTED Polaris: no soft delete; DELETE removes the table ' +
      'entity at once (files stay unless purged), so its name is free and ' +
      'a rename onto it succeeds (204)',
  }, async () => {
    const response = await rename('orders', 'returns');
    assert.equal(response.status, 409, show(response.body));
  });

  await t.test('restore the dropped table right after a rename', async () => {
    // Polaris has no deleted-tabulars listing or undrop; restoring a table
    // dropped without purge means registering its last metadata file.
    assert.ok(droppedReturns, 'returns was dropped in the previous step');
    const restored = await lake.rest('POST',
      `/v1/namespaces/${namespacePath(shop)}/register`, {
        name: 'returns',
        'metadata-location': new URL(droppedReturns.metadataLocation).href,
      });
    assert.equal(restored.status, 200, show(restored.body));
    assert.equal(restored.body.metadata['table-uuid'], droppedReturns.uuid);
    assert.deepEqual(await sqlTotals('returns'), [totals(late.slice(0, 3))]);
    assert.equal((await facts('orders')).uuid, identity.uuid);
  });

  await t.test('re-create the old name after renaming the table away', {
    skip: 'UNSUPPORTED Polaris: the default table location is always ' +
      '<namespace location>/<name>, so a name re-created after a rename ' +
      'lands on the renamed table\'s folder and Polaris refuses it with ' +
      '403 ("Unable to create entity at location ... because it conflicts ' +
      'with existing table") instead of choosing a fresh folder; the ' +
      'safety half runs in the next subtest',
  }, async () => {
    await catalog.createTable(id('refunds'), orderSchema, {
      formatVersion: 2,
    });
    const before = await facts('refunds');
    assert.equal((await rename('refunds', 'refunds_2025')).status, 204);
    const created = await lake.rest('POST',
      `/v1/namespaces/${namespacePath(shop)}/tables`, {
        name: 'refunds',
        schema: orderSchema,
      });
    assert.equal(created.status, 200, show(created.body));
    assert.notEqual(created.body.metadata['table-uuid'], before.uuid);
    assert.notEqual(created.body.metadata.location, before.location);
    assert.ok(!created.body.metadata.location
      .startsWith(`${before.location}/`));
    assert.equal((await facts('refunds_2025')).location, before.location);
    // The SQL path chooses its default location the same way.
    assert.equal((await rename('refunds', 'refunds_2026')).status, 204);
    await lake.execute('CREATE TABLE refunds (order_id BIGINT)', sql);
    assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM refunds', sql),
      [[0n]]);
  });

  await t.test('never re-create a renamed-away name inside its old folder', async () => {
    await catalog.createTable(id('refunds'), orderSchema, {
      formatVersion: 2,
    });
    const before = await facts('refunds');
    assert.equal((await rename('refunds', 'refunds_2025')).status, 204);
    /** Either a refusal or a new table outside the renamed one's folder. */
    const assertIsolated = async (status, detail) => {
      if (status === 200) {
        const created = await facts('refunds');
        assert.notEqual(created.uuid, before.uuid);
        assert.notEqual(created.location, before.location);
        assert.ok(!created.location.startsWith(`${before.location}/`));
      } else {
        assert.ok(status >= 400 && status < 500, `${status}: ${detail}`);
        assert.equal((await load('refunds')).status, 404);
      }
      assert.equal((await facts('refunds_2025')).location, before.location);
    };
    const created = await lake.rest('POST',
      `/v1/namespaces/${namespacePath(shop)}/tables`, {
        name: 'refunds',
        schema: orderSchema,
      });
    await assertIsolated(created.status, show(created.body));
    if (created.status === 200) {
      assert.equal((await rename('refunds', 'refunds_2026')).status, 204);
    }
    // The SQL path chooses its default location the same way.
    const viaSql = await lake.sqlRequest(
      'CREATE TABLE refunds (order_id BIGINT)', { ...sql, mode: 'execute' });
    await assertIsolated(viaSql.status, await viaSql.text());
  });

  // The swap the stale writers race against: rename the live table away
  // and create a new, empty `orders` at a fresh location.
  let swapped;
  const swap = async () => {
    const renamed = await rename('orders', 'orders_2025');
    assert.equal(renamed.status, 204, show(renamed.body));
    swapped = await createAt('orders', 'orders-v2');
  };

  await t.test('stop a TypeScript writer that committed after the swap', async () => {
    const stalePlan = await facts('orders');
    let hooked = false;
    const writer = await lake.connect({
      fetch: async (url, init) => {
        // The swap happens after the writer prepared files and metadata
        // but before its commit request reaches the catalog.
        if (!hooked && init?.method === 'POST' &&
          new URL(url).pathname.endsWith(tablePath('orders').slice(3))) {
          hooked = true;
          const body = parseIcebergJson(init.body);
          assert.ok(body.requirements.some(({ type, uuid }) =>
            type === 'assert-table-uuid' && uuid === stalePlan.uuid));
          await swap();
        }
        return fetch(url, init);
      },
    });
    await assert.rejects(
      writer.append(id('orders'), late.map(toRow)),
      (error) => ['COMMIT_BASE_REPLACED', 'COMMIT_CONFLICT']
        .includes(error.icebergCode),
    );
    assert.ok(hooked);
    assert.deepEqual(await sqlTotals('orders'), [totals([])]);
    assert.deepEqual(await sqlTotals('orders_2025'), [totals(original)]);
    const renamed = await facts('orders_2025');
    assert.equal(renamed.uuid, identity.uuid);
    assert.equal(renamed.metadataLocation, stalePlan.metadataLocation);
    // The new table's folder holds only its own metadata file.
    const files = await filesUnder(swapped.metadata.location);
    assert.deepEqual(files.map((path) => path.endsWith('.metadata.json')),
      [true]);
  });

  await t.test('stop a TypeScript transaction that spans the swap', async () => {
    const before = await facts('orders');
    await assert.rejects(
      catalog.transaction(id('orders'), async (tx) => {
        await tx.append(late.slice(0, 4).map(toRow));
        // Swap the new table away and recreate the name once more.
        assert.equal((await rename('orders', 'orders_v2_retired')).status,
          204);
        await createAt('orders', 'orders-v3');
      }),
      (error) => error.status === 409 ||
        error.icebergCode === 'COMMIT_BASE_REPLACED',
    );
    assert.deepEqual(await sqlTotals('orders'), [totals([])]);
    assert.deepEqual(await sqlTotals('orders_v2_retired'), [totals([])]);
    assert.equal((await facts('orders_v2_retired')).metadataLocation,
      before.metadataLocation);
  });

  await t.test('guard raw REST writers with assert-table-uuid', async () => {
    const stale = (await load('orders_2025')).body;
    const fresh = await facts('orders');
    const head = stale.metadata['current-snapshot-id'];
    const snapshot = stale.metadata.snapshots
      .find((entry) => entry['snapshot-id'] === head);
    const attempts = [
      [{ type: 'assert-table-uuid', uuid: identity.uuid }],
      [{ type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': head }],
    ];
    for (const requirements of attempts) {
      const response = await lake.rest('POST', tablePath('orders'), {
        requirements,
        updates: [{ action: 'set-properties',
          updates: { 'ingest.watermark': 'stale' } }],
      });
      assert.equal(response.status, 409, show(response.body));
      assert.deepEqual(await facts('orders'), fresh);
    }
    // Without requirements a stale writer can still point the new table at
    // the old table's files; the catalog must refuse foreign storage.
    const smuggled = await lake.rest('POST', tablePath('orders'), {
      requirements: [],
      updates: [
        { action: 'add-snapshot', snapshot: {
          ...snapshot,
          'parent-snapshot-id': undefined,
          'sequence-number': 1,
        } },
        { action: 'set-snapshot-ref', 'ref-name': 'main', type: 'branch',
          'snapshot-id': head },
      ],
    });
    assert.ok(smuggled.status >= 400 && smuggled.status < 500,
      `status ${smuggled.status}: ${show(smuggled.body)}`);
    assert.deepEqual(await facts('orders'), fresh);
    assert.deepEqual(await sqlTotals('orders'), [totals([])]);
    // A requirement-free property change does land on whatever table owns
    // the name now: that is why writers must assert the table UUID.
    const unguarded = await lake.rest('POST', tablePath('orders'), {
      requirements: [],
      updates: [{ action: 'set-properties',
        updates: { 'ingest.watermark': 'unguarded' } }],
    });
    assert.equal(unguarded.status, 200);
    assert.equal(unguarded.body.metadata['table-uuid'], fresh.uuid);
    const renamed = (await load('orders_2025')).body;
    assert.equal(renamed.metadata.properties['ingest.watermark'], undefined);
  });

  await t.test('answer cached loads and SQL by the identity behind the name', async () => {
    // The ETag cached for the original `orders` must not validate the new
    // table that now owns the name.
    const current = await load('orders', { 'if-none-match': identity.etag });
    assert.equal(current.status, 200);
    assert.notEqual(current.body.metadata['table-uuid'], identity.uuid);
    const renamed = await load('orders_2025',
      { 'if-none-match': identity.etag });
    assert.ok([200, 304].includes(renamed.status));
    // An in-process session resolves the name per statement.
    const session = lake.clientSql(catalog, shop);
    const count = async (name) =>
      (await session.query(`SELECT COUNT(*) AS n FROM \`${name}\``)).rows;
    assert.deepEqual(await count('orders_2025'), [[60n]]);
    assert.deepEqual(await count('orders'), [[0n]]);
    await lake.execute('INSERT INTO orders VALUES (5000, \'c-1\', 1.25)',
      sql);
    assert.deepEqual(await count('orders'), [[1n]]);
    assert.deepEqual(await sqlTotals('orders_2025'), [totals(original)]);
    const insert = await lake.sqlFailure(
      'INSERT INTO orders_tmp VALUES (1, \'c-1\', 1.00)',
      { ...sql, mode: 'execute' },
    );
    assert.equal(insert.status, 404);
    // The renamed table still lives in its original folder.
    const files = await filesUnder(identity.location);
    assert.ok(files.some((path) => path.endsWith('.parquet')));
    lake.assertNoServerErrors();
  });
});
