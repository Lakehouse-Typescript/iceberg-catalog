// Reference scenario 07: migrating a 32-bit legacy order table by type
// promotion on Apache Spark + Iceberg Java + Apache Polaris.
//
// The reference port of test/scenarios/07-type-promotion-migration.
// An ERP system wrote orders with `int` keys and quantities, `float`
// weights, and `decimal(9,2)` prices. The migration promotes them in place
// to `long`, `double`, and `decimal(18,2)` without rewriting a single file,
// then lands orders that only fit the wider types. Old files keep their
// 4-byte statistics and partition tuples, so every predicate near the 32-bit
// boundary must still find exactly the right rows, the `bucket` and
// `identity` partitions on promoted columns must keep their values (the
// spec hashes int and long identically), and float literals must compare
// with promoted float values bit for bit. Illegal changes (narrowing,
// decimal scale changes, string and int swaps, nullability tightening) must
// be refused without side effects, time travel must read the legacy types,
// and a v3 shipment table promotes `date` to `timestamp`.
//
// What differs from the catalog trio: Spark SQL replaces the catalog's SQL,
// so result types carry Spark's names (`bigint`, `decimal(9,2)`,
// `timestamp_ntz` for an Iceberg `timestamp`) and `.partitions` is
// namespace-qualified and returns the partition as a struct. The
// TypeScript client still writes the legacy and migrated orders and runs
// the schema updates; raw REST commits go to Polaris. Iceberg Java 1.12 has
// no v3 date -> timestamp promotion, so that step is skipped.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  epochDay,
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const intMin = -2_147_483_648;
const intMax = 2_147_483_647;
const floatMax = 3.4028234663852886e38;
const floatMinSubnormal = Math.fround(1.401298464324817e-45);

/** MurmurHash3 x86 32-bit over a little-endian long, as the spec buckets. */
function murmur3Long(value) {
  const bytes = new Uint8Array(8);
  new DataView(bytes.buffer).setBigInt64(0, BigInt(value), true);
  const c1 = 0xcc9e2d51;
  const c2 = 0x1b873593;
  let hash = 0;
  for (let offset = 0; offset < 8; offset += 4) {
    let k = bytes[offset] | (bytes[offset + 1] << 8) |
      (bytes[offset + 2] << 16) | (bytes[offset + 3] << 24);
    k = Math.imul(k, c1);
    k = (k << 15) | (k >>> 17);
    k = Math.imul(k, c2);
    hash ^= k;
    hash = (hash << 13) | (hash >>> 19);
    hash = (Math.imul(hash, 5) + 0xe6546b64) | 0;
  }
  hash ^= 8;
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  return hash | 0;
}

const bucket8 = (value) => (murmur3Long(value) & 0x7fffffff) % 8;

const legacySchema = {
  type: 'struct',
  'schema-id': 0,
  'identifier-field-ids': [1],
  fields: [
    { id: 1, name: 'order_id', required: true, type: 'int' },
    { id: 2, name: 'customer_id', required: false, type: 'int' },
    { id: 3, name: 'plant', required: false, type: 'int' },
    { id: 4, name: 'qty', required: false, type: 'int' },
    { id: 5, name: 'weight', required: false, type: 'float' },
    { id: 6, name: 'price', required: false, type: 'decimal(9,2)' },
    { id: 7, name: 'note', required: false, type: 'string' },
  ],
};

const legacySpec = {
  'spec-id': 0,
  fields: [
    {
      'source-id': 2, 'field-id': 1000, name: 'customer_bucket',
      transform: 'bucket[8]',
    },
    { 'source-id': 3, 'field-id': 1001, name: 'plant', transform: 'identity' },
  ],
};

/** Legacy orders: 32-bit edge values first, then seeded random rows. */
function legacyOrders(random) {
  const customers = [intMin, intMax, 0, -1, 34, ...Array.from({ length: 15 },
    () => random.integer(intMin, intMax))];
  const plants = [7, 11, intMin];
  const specialQty = [intMax, intMin, intMax - 1, 0, -1];
  const specialWeight = [
    Math.fround(0.1), Math.fround(16_777_217), floatMax, floatMinSubnormal,
    -floatMax,
  ];
  const specialCents = [999_999_999n, -999_999_999n, 1n, 10n, 0n];
  return Array.from({ length: 160 }, (_, index) => ({
    orderId: BigInt(index + 1),
    customerId: BigInt(customers[index % customers.length]),
    plant: BigInt(random.pick(plants)),
    qty: BigInt(specialQty[index] ?? random.integer(-1_000_000, 1_000_000)),
    weight: specialWeight[index] ??
      Math.fround(random.integer(0, 1_000_000) / 997),
    cents: specialCents[index] ??
      BigInt(random.integer(-999_999_999, 999_999_999)),
    note: index % 5 === 0 ? null : `legacy-${index}`,
  }));
}

/** Orders that only fit the promoted types, reusing some legacy keys. */
function migratedOrders(random, legacy) {
  const specialQty = [
    2_147_483_648n, -2_147_483_649n, 9_007_199_254_740_993n, 2n ** 40n,
  ];
  const specialWeight = [0.1, 16_777_217, 1e300, 5e-324];
  const specialCents = [
    999_999_999_999_999_999n, -999_999_999_999_999_999n, 1_000_000_000n,
  ];
  return Array.from({ length: 60 }, (_, index) => ({
    orderId: 3_000_000_000n + BigInt(index),
    customerId: index % 2 === 0
      ? legacy[index].customerId
      : 2_147_483_648n + BigInt(random.integer(0, 1_000_000)),
    plant: index % 3 === 0 ? 5_000_000_000n : legacy[index].plant,
    qty: specialQty[index] ??
      BigInt(random.integer(-5_000_000, 5_000_000)) * 1_000_003n,
    weight: specialWeight[index] ?? random.integer(0, 1_000_000) / 997,
    cents: specialCents[index] ??
      BigInt(random.integer(-999_999_999, 999_999_999)) * 1_000_007n,
    note: null,
  }));
}

function legacyRow(order) {
  return {
    order_id: Number(order.orderId),
    customer_id: Number(order.customerId),
    plant: Number(order.plant),
    qty: Number(order.qty),
    weight: order.weight,
    price: money(order.cents),
    note: order.note,
  };
}

function wideRow(order) {
  return {
    order_id: order.orderId,
    customer_id: order.customerId,
    plant: order.plant,
    qty: order.qty,
    weight: order.weight,
    price: money(order.cents),
    note: order.note,
  };
}

const compareBig = (left, right) => (left < right ? -1 : Number(left > right));
const sortedIds = (orders) => orders.map(({ orderId }) => orderId)
  .sort(compareBig);

test('07 type promotion migration from a 32-bit legacy order table', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['erp'] };
  const orders = { namespace: ['erp'], name: 'legacy_orders' };
  const random = seededRandom(707);
  const legacy = legacyOrders(random);
  const migrated = migratedOrders(random, legacy);
  const all = [...legacy, ...migrated];
  let legacySnapshot;

  const metadataLocation = async () =>
    (await catalog.loadTableMetadata(orders)).metadataLocation;

  await t.test('load 32-bit legacy orders under int, float, and decimal(9,2)', async () => {
    await catalog.createNamespace(['erp'], { owner: 'erp-migration' });
    await catalog.createTable(orders, legacySchema, {
      formatVersion: 2,
      partitionSpec: legacySpec,
    });
    // Two batches so each partition holds several files with int stats.
    await catalog.append(orders, legacy.slice(0, 80).map(legacyRow));
    await catalog.append(orders, legacy.slice(80).map(legacyRow));
    const result = await lake.query(
      'SELECT SUM(qty), MAX(qty), MIN(qty), SUM(price), MAX(weight) ' +
        'FROM legacy_orders',
      sql,
    );
    assert.deepEqual(result.types.slice(0, 3), ['bigint', 'int', 'int']);
    assert.deepEqual(result.rows, [[
      legacy.reduce((sum, { qty }) => sum + qty, 0n),
      intMax,
      intMin,
      money(legacy.reduce((sum, { cents }) => sum + cents, 0n)),
      floatMax,
    ]]);
    const [[overflowing]] = await lake.rows(
      'SELECT SUM(qty) FROM legacy_orders WHERE qty >= 2147483646', sql);
    assert.equal(overflowing, 4_294_967_293n);
    legacySnapshot = (await catalog.loadTableMetadata(orders))
      .metadata['current-snapshot-id'];
    await lake.execute(
      'ALTER TABLE legacy_orders CREATE TAG legacy_cutover', sql);
  });

  await t.test('promote int, float, and decimal columns in one commit', async () => {
    await catalog.updateSchema(orders, (update) => update
      .updateColumn('order_id', 'long')
      .updateColumn('customer_id', 'long')
      .updateColumn('plant', 'long')
      .updateColumn('qty', 'long')
      .updateColumn('weight', 'double')
      .updateColumn('price', 'decimal(18,2)'));
    const { metadata } = await catalog.loadTableMetadata(orders);
    const schema = metadata.schemas.find((item) =>
      item['schema-id'] === metadata['current-schema-id']);
    // Java accepts `decimal(18,2)` and `decimal(18, 2)` alike.
    assert.deepEqual(
      schema.fields.map(({ id, type }) => `${id}:${type.replace(' ', '')}`),
      ['1:long', '2:long', '3:long', '4:long', '5:double',
        '6:decimal(18,2)', '7:string'],
    );
    assert.deepEqual(schema['identifier-field-ids'], [1]);
    assert.equal(metadata['last-column-id'], 7);
    // The specs keep their IDs and sources: the transforms are unchanged.
    assert.deepEqual(metadata['partition-specs'].length, 1);
    const result = await lake.query(
      'SELECT order_id, customer_id, plant, qty, weight, price ' +
        'FROM legacy_orders ORDER BY order_id',
      sql,
    );
    assert.deepEqual(
      result.types.map((type) => type.replace(' ', '')),
      ['bigint', 'bigint', 'bigint', 'bigint', 'double', 'decimal(18,2)'],
    );
    assert.deepEqual(result.rows, legacy.map((order) => [
      order.orderId, order.customerId, order.plant, order.qty, order.weight,
      money(order.cents),
    ]));
  });

  await t.test('append orders that only fit the promoted types', async () => {
    await catalog.append(orders, migrated.map(wideRow));
    const [[count, qty, price, weight, minWeight]] = await lake.rows(
      'SELECT COUNT(*), SUM(qty), SUM(price), MAX(weight), ' +
        'MIN(ABS(weight)) FROM legacy_orders',
      sql,
    );
    assert.equal(count, BigInt(all.length));
    assert.equal(qty, all.reduce((sum, order) => sum + order.qty, 0n));
    assert.equal(
      price, money(all.reduce((sum, order) => sum + order.cents, 0n)));
    assert.equal(weight, 1e300);
    assert.equal(
      minWeight, Math.min(...all.map((order) => Math.abs(order.weight))));
    const [[exact]] = await lake.rows(
      'SELECT qty FROM legacy_orders WHERE order_id = 3000000002', sql);
    assert.equal(exact, 9_007_199_254_740_993n);
  });

  await t.test('never prune int-stat files for predicates beyond 32 bits', async () => {
    const cases = [
      ['qty > 2147483647', { column: 'qty', op: 'gt', value: 2_147_483_647n },
        (order) => order.qty > 2_147_483_647n],
      ['qty >= 2147483647', {
        column: 'qty', op: 'gte', value: 2_147_483_647n,
      }, (order) => order.qty >= 2_147_483_647n],
      ['qty = -2147483649', {
        column: 'qty', op: 'eq', value: -2_147_483_649n,
      }, (order) => order.qty === -2_147_483_649n],
      ['qty < -2147483648', {
        column: 'qty', op: 'lt', value: -2_147_483_648n,
      }, (order) => order.qty < -2_147_483_648n],
      ['qty <= -2147483648', {
        column: 'qty', op: 'lte', value: -2_147_483_648n,
      }, (order) => order.qty <= -2_147_483_648n],
      ['qty IN (2147483647, 2147483648)', {
        column: 'qty', op: 'in', values: [2_147_483_647n, 2_147_483_648n],
      }, (order) => [2_147_483_647n, 2_147_483_648n].includes(order.qty)],
      ['order_id > 2147483647', {
        column: 'order_id', op: 'gt', value: 2_147_483_647n,
      }, (order) => order.orderId > 2_147_483_647n],
    ];
    for (const [predicate, where, matches] of cases) {
      const expected = sortedIds(all.filter(matches));
      assert.ok(expected.length > 0, predicate);
      const rows = await lake.rows(
        `SELECT order_id FROM legacy_orders WHERE ${predicate} ` +
          'ORDER BY order_id',
        sql,
      );
      assert.deepEqual(rows.map(([id]) => id), expected, predicate);
      const scanned = await collect(catalog.scan(orders, {
        planning: 'client', columns: ['order_id'], where,
      }));
      assert.deepEqual(
        scanned.map(({ order_id: id }) => id).sort(compareBig),
        expected,
        `scan ${predicate}`,
      );
    }
    const between = await lake.rows(
      'SELECT COUNT(*) FROM legacy_orders ' +
        'WHERE qty BETWEEN 2147483640 AND 2147483650',
      sql,
    );
    assert.deepEqual(between, [[BigInt(all.filter(({ qty }) =>
      qty >= 2_147_483_640n && qty <= 2_147_483_650n).length)]]);
  });

  await t.test('keep bucket and identity partitions stable across int to long', async () => {
    const rows = await lake.rows(
      'SELECT order_id, _partition FROM legacy_orders', sql);
    const byId = new Map(all.map((order) => [order.orderId, order]));
    for (const [id, partition] of rows) {
      const order = byId.get(id);
      assert.deepEqual(partition.fields, {
        customer_bucket: bucket8(order.customerId),
        plant: order.plant,
      }, `order ${id}`);
    }
    // Old int partition tuples and new long ones merge into one partition.
    const partitions = await lake.rows(
      'SELECT partition, record_count FROM erp.legacy_orders.partitions',
      sql,
    );
    const expected = new Map();
    for (const order of all) {
      const key = JSON.stringify({
        customer_bucket: bucket8(order.customerId),
        plant: String(order.plant),
      });
      expected.set(key, (expected.get(key) ?? 0n) + 1n);
    }
    assert.deepEqual(
      new Map(partitions.map(([partition, count]) => {
        const parsed = partition.fields;
        return [JSON.stringify({
          customer_bucket: parsed.customer_bucket,
          plant: String(parsed.plant),
        }), count];
      })),
      expected,
    );
    for (const customer of [legacy[0].customerId, legacy[2].customerId, 34n]) {
      const expectedIds = sortedIds(all.filter(({ customerId }) =>
        customerId === customer));
      assert.ok(
        expectedIds.some((id) => id > 2_147_483_647n),
        `customer ${customer} has rows in both generations`,
      );
      const plan = await catalog.planTableFiles(orders, {
        planning: 'client',
        where: { column: 'customer_id', op: 'eq', value: customer },
      });
      const buckets = new Set(plan.tasks.map(({ file }) =>
        file.partition.customer_bucket));
      assert.deepEqual([...buckets], [bucket8(customer)]);
      const matched = await lake.rows(
        'SELECT order_id FROM legacy_orders WHERE customer_id = $1 ' +
          'ORDER BY order_id',
        { ...sql, parameters: [customer] },
      );
      assert.deepEqual(matched.map(([id]) => id), expectedIds);
    }
    const [[plantMin]] = await lake.rows(
      'SELECT COUNT(*) FROM legacy_orders WHERE plant = -2147483648', sql);
    assert.equal(plantMin, BigInt(all.filter(({ plant }) =>
      plant === BigInt(intMin)).length));
  });

  await t.test('compare promoted floats with float and double literals', async () => {
    const cases = [
      ['weight = CAST(0.1 AS FLOAT)', (w) => w === Math.fround(0.1)],
      ['weight = 0.1', (w) => w === 0.1],
      ['weight = 16777217', (w) => w === 16_777_217],
      ['weight = 16777216', (w) => w === 16_777_216],
      ['weight > 3.4e38', (w) => w > 3.4e38],
      ['weight > 0 AND weight < 1e-300', (w) => w > 0 && w < 1e-300],
    ];
    for (const [predicate, matches] of cases) {
      const expected = sortedIds(all.filter(({ weight }) => matches(weight)));
      assert.ok(expected.length > 0, predicate);
      const rows = await lake.rows(
        `SELECT order_id FROM legacy_orders WHERE ${predicate} ` +
          'ORDER BY order_id',
        sql,
      );
      assert.deepEqual(rows.map(([id]) => id), expected, predicate);
    }
    const scanned = await collect(catalog.scan(orders, {
      planning: 'client',
      columns: ['order_id', 'weight'],
      where: { column: 'weight', op: 'eq', value: Math.fround(0.1) },
    }));
    assert.deepEqual(scanned, [{
      order_id: 1n, weight: 0.10000000149011612,
    }]);
  });

  await t.test('reject illegal type changes without side effects', async () => {
    const before = await metadataLocation();
    const illegal = [
      ['qty', 'int'],
      ['weight', 'float'],
      ['price', 'decimal(18,3)'],
      ['price', 'decimal(17,2)'],
      ['note', 'int'],
      ['qty', 'string'],
      ['order_id', 'double'],
    ];
    for (const [column, type] of illegal) {
      await assert.rejects(
        catalog.updateSchema(orders, (update) =>
          update.updateColumn(column, type)),
        /Cannot promote/u,
        `${column} -> ${type}`,
      );
    }
    for (const statement of [
      'ALTER TABLE legacy_orders ALTER COLUMN note SET NOT NULL',
      'ALTER TABLE legacy_orders ALTER COLUMN qty TYPE INT',
    ]) {
      const failure = await lake.sqlFailure(
        statement, { ...sql, mode: 'execute' });
      assert.equal(failure.status, 400, statement);
    }
    assert.equal(await metadataLocation(), before);
    lake.assertNoServerErrors();
  });

  await t.test('time travel reads the legacy types and values', async () => {
    const tagged = await lake.query(
      "SELECT * FROM legacy_orders VERSION AS OF 'legacy_cutover' " +
        'ORDER BY order_id',
      sql,
    );
    assert.deepEqual(tagged.types, [
      'int', 'int', 'int', 'int', 'float', 'decimal(9,2)', 'string',
    ]);
    assert.deepEqual(tagged.rows, legacy.map((order) => [
      Number(order.orderId), Number(order.customerId), Number(order.plant),
      Number(order.qty), order.weight, money(order.cents), order.note,
    ]));
    const old = await collect(catalog.scan(orders, {
      snapshotId: legacySnapshot, columns: ['order_id', 'qty', 'price'],
    }));
    assert.equal(old.length, legacy.length);
    assert.ok(old.every(({ order_id: id, qty }) =>
      typeof id === 'number' && typeof qty === 'number'));
    const current = await collect(catalog.scan(orders, {
      columns: ['order_id', 'qty'],
      where: { column: 'order_id', op: 'lte', value: 3n },
    }));
    assert.deepEqual(
      current.sort((left, right) => compareBig(left.order_id, right.order_id)),
      legacy.slice(0, 3).map(({ orderId, qty }) => ({
        order_id: orderId, qty,
      })),
    );
    const session = lake.clientSql(catalog, ['erp']);
    const local = await session.query(
      "SELECT SUM(qty), MAX(price) FROM legacy_orders VERSION AS OF " +
        "'legacy_cutover'");
    assert.deepEqual(normalizeSqlRows(local.rows), [[
      legacy.reduce((sum, { qty }) => sum + qty, 0n),
      money(999_999_999n),
    ]]);
  });

  await t.test('promote a v3 date column to timestamp under a month partition', {
    skip: 'UNSUPPORTED Iceberg Java 1.12: v3 date -> timestamp promotion ' +
      'is not implemented. Polaris (Iceberg core) refuses the schema with ' +
      '400 "Invalid source type timestamp for transform: month", Spark ' +
      'ALTER COLUMN ship_date TYPE TIMESTAMP_NTZ fails with "Cannot change ' +
      'column type: ship_date: date -> timestamp", and when an unpartitioned ' +
      'table is promoted over REST the vectorized reader throws a ' +
      'ClassCastException (TimeStampMicroVector -> DateDayVector)',
  }, async () => {
    const shipments = { namespace: ['erp'], name: 'shipments' };
    await catalog.createTable(shipments, {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'shipment_id', required: true, type: 'long' },
        { id: 2, name: 'ship_date', required: false, type: 'date' },
        { id: 3, name: 'promised', required: false, type: 'date' },
      ],
    }, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2, 'field-id': 1000, name: 'ship_month',
            transform: 'month',
          },
          {
            'source-id': 3, 'field-id': 1001, name: 'promised_bucket',
            transform: 'bucket[4]',
          },
        ],
      },
    });
    const days = ['2026-03-01', '2026-03-31', '1969-12-31', '2024-02-29'];
    await catalog.append(shipments, days.map((day, index) => ({
      shipment_id: BigInt(index + 1),
      ship_date: epochDay(day),
      promised: epochDay(day) + 3,
    })));
    const before = (await catalog.loadTableMetadata(shipments))
      .metadataLocation;
    await assert.rejects(
      catalog.updateSchema(shipments, (update) =>
        update.updateColumn('promised', 'timestamp')),
      /bucket\[4\] changes partition values/u,
    );
    await assert.rejects(
      catalog.updateSchema(shipments, (update) =>
        update.updateColumn('ship_date', 'timestamptz')),
      /Cannot promote/u,
    );
    assert.equal(
      (await catalog.loadTableMetadata(shipments)).metadataLocation, before);
    await catalog.updateSchema(shipments, (update) =>
      update.updateColumn('ship_date', 'timestamp'));
    const noon = BigInt(Date.parse('2026-03-01T12:00:00Z')) * 1000n;
    await catalog.append(shipments, [{
      shipment_id: 5n, ship_date: noon, promised: epochDay('2026-03-04'),
    }]);
    const micros = (day) => BigInt(epochDay(day)) * 86_400_000_000n;
    const values = [...days.map(micros), noon];
    const checks = [
      ["ship_date >= TIMESTAMP_NTZ '2026-03-01 06:00:00'",
        (value) => value >= noon - 6n * 3_600_000_000n],
      ["ship_date = TIMESTAMP_NTZ '2026-03-31 00:00:00'",
        (value) => value === micros('2026-03-31')],
      ["ship_date < TIMESTAMP_NTZ '1970-01-01 00:00:00'",
        (value) => value < 0n],
      ["ship_date BETWEEN TIMESTAMP_NTZ '2024-02-28 23:59:59.999999' AND " +
        "TIMESTAMP_NTZ '2024-02-29 00:00:00'",
      (value) => value === micros('2024-02-29')],
    ];
    for (const [predicate, matches] of checks) {
      const expected = values.flatMap((value, index) =>
        (matches(value) ? [BigInt(index + 1)] : []));
      const rows = await lake.rows(
        `SELECT shipment_id FROM shipments WHERE ${predicate} ` +
          'ORDER BY shipment_id',
        sql,
      );
      assert.deepEqual(rows.map(([id]) => id), expected, predicate);
    }
    const result = await lake.query(
      'SELECT ship_date, _partition FROM shipments ORDER BY shipment_id',
      sql,
    );
    // Spark reads an Iceberg `timestamp` as TIMESTAMP_NTZ.
    assert.equal(result.types[0], 'timestamp_ntz');
    assert.deepEqual(result.rows.map(([value]) => value), [
      '2026-03-01T00:00:00', '2026-03-31T00:00:00', '1969-12-31T00:00:00',
      '2024-02-29T00:00:00', '2026-03-01T12:00:00',
    ]);
    assert.deepEqual(
      result.rows.map(([, partition]) => partition.fields.ship_month),
      [674, 674, -1, 649, 674],
    );
    const scanned = await collect(catalog.scan(shipments, {
      planning: 'client',
      columns: ['shipment_id'],
      where: { column: 'ship_date', op: 'gt', value: micros('2026-03-01') },
    }));
    assert.deepEqual(
      scanned.map(({ shipment_id: id }) => id).sort(compareBig),
      [2n, 5n],
    );
    lake.assertNoServerErrors();
  });

  await t.test('refuse illegal schema changes sent as raw REST commits', {
    todo: 'BUG Polaris: commitTable applies add-schema/set-current-schema ' +
      'through Iceberg core TableMetadata.Builder, which never checks the ' +
      'new schema against the old one, so long -> int and optional -> ' +
      'required commits return 200; after the long -> int commit every ' +
      'Spark read fails with a ClassCastException (IntVector -> BigIntVector)',
  }, async () => {
    const { metadata } = await catalog.loadTableMetadata(orders);
    const schema = metadata.schemas.find((item) =>
      item['schema-id'] === metadata['current-schema-id']);
    const nextId = Math.max(...metadata.schemas.map((item) =>
      item['schema-id'])) + 1;
    const changes = [
      ['qty', { type: 'int' }],
      ['note', { required: true }],
    ];
    const statuses = [];
    for (const [index, [name, change]] of changes.entries()) {
      const before = await metadataLocation();
      const response = await lake.rest(
        'POST', '/v1/namespaces/erp/tables/legacy_orders', {
          requirements: [{
            type: 'assert-current-schema-id',
            'current-schema-id': metadata['current-schema-id'],
          }],
          updates: [
            {
              action: 'add-schema',
              schema: {
                ...structuredClone(schema),
                'schema-id': nextId + index,
                fields: schema.fields.map((field) =>
                  (field.name === name ? { ...field, ...change } : field)),
              },
            },
            { action: 'set-current-schema', 'schema-id': -1 },
          ],
        });
      statuses.push(response.status);
      if (response.status === 200) {
        // Restore the valid schema so the next probe starts clean.
        await lake.rest('POST', '/v1/namespaces/erp/tables/legacy_orders', {
          requirements: [],
          updates: [{
            action: 'set-current-schema',
            'schema-id': metadata['current-schema-id'],
          }],
        });
      } else {
        assert.equal(await metadataLocation(), before);
      }
    }
    lake.takeServerErrors();
    assert.deepEqual(statuses, [400, 400]);
  });
});
