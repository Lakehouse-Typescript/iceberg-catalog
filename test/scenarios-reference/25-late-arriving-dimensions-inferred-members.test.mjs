// Reference port of test/scenarios/25-late-arriving-dimensions-inferred-
// members.test.mjs on Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs: every statement runs on Spark SQL with the Iceberg
// extensions (MERGE, tags, and the rollback procedure). A lost optimistic
// race surfaces either as a 409 commit failure or, under Iceberg's
// serializable MERGE isolation, as a ValidationException about
// conflicting files (400 from the shim); the retrying orchestrator treats
// both as a conflict, like test/reference/11. The tagged reports are
// replayed in an in-process iceberg-sql session on the Polaris tables.
//
// An order mart keys its facts on surrogate keys. Orders arrive before the
// customer and product master data, so each nightly load first MERGEs
// "inferred member" placeholders for unknown natural keys (surrogate key =
// MAX(existing) + ROW_NUMBER()), maps missing natural keys to the -1
// unknown member, and only then loads the facts. When the real product row
// arrives it overwrites its inferred member in place (SCD1); when the real
// customer row arrives it overwrites the inferred member too, while later
// changes open a new SCD2 version in one atomic MERGE (the NULL merge key
// trick). Facts must keep pointing at the right version throughout.
// Surrogate keys computed from MAX() are a read dependency that Iceberg's
// optimistic commits do not protect: a loader that read an older snapshot
// silently duplicates keys, so the team detects that with a uniqueness
// check, rolls back, and switches to hi/lo key blocks claimed through MERGE
// on a unique block key, where racing claims conflict and retry.
// Referential integrity is checked with anti-joins, and month-end reports
// are reproduced point in time from tags.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  epochDay,
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const mart = { namespace: ['mart'] };
const segments = ['enterprise', 'retail', 'smb'];
const categories = ['audio', 'garden', 'kitchen', 'toys'];
const customerIds = Array.from({ length: 40 }, (_, index) =>
  `C${String(index + 1).padStart(3, '0')}`);
const productCodes = Array.from({ length: 25 }, (_, index) =>
  `P${String(index + 1).padStart(2, '0')}`);
const blockSize = 1_000n;
const inferredFrom = '1900-01-01';

function generateFeeds() {
  const random = seededRandom(2_511);
  const stage = [];
  let orderId = 1n;
  const day = (batch, date, customers, products, count) => {
    for (let index = 0; index < count; index += 1) {
      stage.push({
        id: orderId,
        batch,
        date,
        customer: random.chance(0.08) ? null : random.pick(customers),
        product: random.chance(0.05) ? null : random.pick(products),
        quantity: random.integer(1, 4),
        cents: BigInt(random.integer(199, 49_999)),
      });
      orderId += 1n;
    }
    // C005 buys every day, so its facts span both of its versions.
    stage.push({
      id: orderId, batch, date, customer: 'C005', product: 'P01',
      quantity: 1, cents: 1_000n,
    });
    orderId += 1n;
  };
  day(1, '2026-11-01', customerIds.slice(0, 30), productCodes.slice(0, 20),
    60);
  day(2, '2026-11-02', [...customerIds.slice(0, 35), 'C040'], productCodes,
    60);
  day(3, '2026-11-03', [...customerIds.slice(0, 35), 'C040', 'C005',
    'C005', 'C031'], productCodes, 60);
  const products = [...productCodes.slice(0, 15), ...productCodes.slice(20)]
    .map((code) => ({
      code, name: `Product ${code}`, category: random.pick(categories),
    }));
  const customer = (id, batch) => ({
    id, batch, name: `Customer ${id}`, segment: random.pick(segments),
  });
  const customers = [...customerIds.slice(0, 20), ...customerIds.slice(30, 35)]
    .map((id) => customer(id, 2));
  const c005 = customers.find(({ id }) => id === 'C005');
  const c010 = customers.find(({ id }) => id === 'C010');
  const c031 = customers.find(({ id }) => id === 'C031');
  customers.push(
    { ...c005, batch: 3, segment: segments.find((segment) =>
      segment !== c005.segment) },
    { ...c031, batch: 3, name: 'Customer C031 GmbH' },
    { ...c010, batch: 3 },
    customer('C021', 3),
    customer('C040', 3),
  );
  return { stage, products, customers };
}

/** JavaScript model of both dimensions and the fact table. */
class Mart {
  constructor() {
    this.customers = [{
      sk: -1n, id: null, name: 'Unknown', segment: 'Unknown',
      inferred: false, from: inferredFrom, to: null, current: true,
    }];
    this.products = [{
      sk: -1n, code: null, name: 'Unknown', category: 'Unknown',
      inferred: false,
    }];
    this.facts = [];
  }

  static maxSk(rows) {
    return rows.reduce((max, { sk }) => (sk > max ? sk : max), -1n);
  }

  currentCustomer(id) {
    return this.customers.find((row) => row.id === id && row.current);
  }

  inferMembers(stage, batch) {
    const rows = stage.filter((order) => order.batch === batch);
    const newCustomers = [...new Set(rows.map(({ customer }) => customer))]
      .filter((id) => id !== null &&
        !this.customers.some((row) => row.id === id))
      .sort();
    let base = Mart.maxSk(this.customers);
    for (const [index, id] of newCustomers.entries()) {
      this.customers.push({
        sk: base + BigInt(index + 1), id, name: 'Unknown customer',
        segment: 'Inferred', inferred: true, from: inferredFrom, to: null,
        current: true,
      });
    }
    const newProducts = [...new Set(rows.map(({ product }) => product))]
      .filter((code) => code !== null &&
        !this.products.some((row) => row.code === code))
      .sort();
    base = Mart.maxSk(this.products);
    for (const [index, code] of newProducts.entries()) {
      this.products.push({
        sk: base + BigInt(index + 1), code, name: 'Unknown product',
        category: 'Inferred', inferred: true,
      });
    }
  }

  applyProducts(feed) {
    const base = Mart.maxSk(this.products);
    let added = 0n;
    for (const item of [...feed].sort((left, right) =>
      (left.code < right.code ? -1 : 1))) {
      const row = this.products.find(({ code }) => code === item.code);
      if (row) {
        Object.assign(row, {
          name: item.name, category: item.category, inferred: false,
        });
      } else {
        added += 1n;
        this.products.push({ sk: base + added, ...item, inferred: false });
      }
    }
  }

  applyCustomers(feed, effective) {
    const inserts = [];
    for (const item of feed) {
      const current = this.currentCustomer(item.id);
      const differs = current && (current.segment !== item.segment ||
        current.name !== item.name);
      if (current?.inferred) {
        Object.assign(current, {
          name: item.name, segment: item.segment, inferred: false,
        });
      } else if (!current || differs) {
        if (current) {
          current.to = effective;
          current.current = false;
        }
        inserts.push(item);
      }
    }
    const base = Mart.maxSk(this.customers);
    inserts.sort((left, right) => (left.id < right.id ? -1 : 1))
      .forEach((item, index) => this.customers.push({
        sk: base + BigInt(index + 1), id: item.id, name: item.name,
        segment: item.segment, inferred: false, from: effective, to: null,
        current: true,
      }));
  }

  loadFacts(stage, batch) {
    for (const order of stage.filter((row) => row.batch === batch)) {
      this.facts.push({
        ...order,
        customerSk: order.customer === null
          ? -1n
          : this.currentCustomer(order.customer).sk,
        productSk: order.product === null
          ? -1n
          : this.products.find(({ code }) => code === order.product).sk,
      });
    }
  }

  customerRows() {
    return [...this.customers]
      .sort((left, right) => Number(left.sk - right.sk))
      .map((row) => [row.sk, row.id, row.name, row.segment, row.inferred,
        row.from, row.to, row.current]);
  }

  productRows() {
    return [...this.products]
      .sort((left, right) => Number(left.sk - right.sk))
      .map((row) => [row.sk, row.code, row.name, row.category,
        row.inferred]);
  }

  revenueBy(label) {
    const groups = new Map();
    for (const fact of this.facts) {
      const key = label(fact);
      const group = groups.get(key) ?? [key, 0n, 0n];
      group[1] += 1n;
      group[2] += fact.cents;
      groups.set(key, group);
    }
    return [...groups.values()]
      .sort(([left], [right]) => (left < right ? -1 : 1))
      .map(([key, count, cents]) => [key, count, money(cents)]);
  }
}

const inferCustomers = `
  MERGE INTO dim_customer t
  USING (
    SELECT customer_id, $2 + ROW_NUMBER() OVER (ORDER BY customer_id) AS sk
    FROM (SELECT DISTINCT s.customer_id FROM stage_orders s
          LEFT ANTI JOIN dim_customer d ON d.customer_id = s.customer_id
          WHERE s.batch = $1 AND s.customer_id IS NOT NULL) missing
  ) s
  ON t.customer_id = s.customer_id
  WHEN NOT MATCHED THEN INSERT (customer_sk, customer_id, name, segment,
    is_inferred, valid_from, valid_to, is_current)
  VALUES (s.sk, s.customer_id, 'Unknown customer', 'Inferred', TRUE,
    DATE '${inferredFrom}', NULL, TRUE)`;

const inferProducts = `
  MERGE INTO dim_product t
  USING (
    SELECT product_code, $2 + ROW_NUMBER() OVER (ORDER BY product_code) AS sk
    FROM (SELECT DISTINCT s.product_code FROM stage_orders s
          LEFT ANTI JOIN dim_product d ON d.product_code = s.product_code
          WHERE s.batch = $1 AND s.product_code IS NOT NULL) missing
  ) s
  ON t.product_code = s.product_code
  WHEN NOT MATCHED THEN INSERT (product_sk, product_code, name, category,
    is_inferred)
  VALUES (s.sk, s.product_code, 'Unknown product', 'Inferred', TRUE)`;

const loadFacts = `
  INSERT INTO fact_orders
  SELECT s.order_id, s.order_date, COALESCE(c.customer_sk, -1),
         COALESCE(p.product_sk, -1), s.quantity, s.amount
  FROM stage_orders s
  LEFT JOIN dim_customer c ON c.customer_id = s.customer_id AND c.is_current
  LEFT JOIN dim_product p ON p.product_code = s.product_code
  WHERE s.batch = $1`;

/** SCD1 for products: overwrite in place, number only new codes. */
const applyProductFeed = `
  MERGE INTO dim_product t
  USING (
    SELECT f.product_code, f.name, f.category, CAST(NULL AS BIGINT) AS sk
    FROM product_feed f JOIN dim_product d ON d.product_code = f.product_code
    UNION ALL
    SELECT f.product_code, f.name, f.category,
           $1 + ROW_NUMBER() OVER (ORDER BY f.product_code) AS sk
    FROM product_feed f
    LEFT ANTI JOIN dim_product d ON d.product_code = f.product_code
  ) s
  ON t.product_code = s.product_code
  WHEN MATCHED THEN UPDATE SET name = s.name, category = s.category,
    is_inferred = FALSE
  WHEN NOT MATCHED THEN INSERT (product_sk, product_code, name, category,
    is_inferred)
  VALUES (s.sk, s.product_code, s.name, s.category, FALSE)`;

/**
 * SCD2 for customers in one MERGE: rows keyed by customer_id overwrite an
 * inferred member or close the current version; rows with a NULL merge key
 * never match and insert the new version.
 */
const applyCustomerFeed = `
  MERGE INTO dim_customer t
  USING (
    WITH feed AS (SELECT * FROM customer_feed WHERE batch = $1),
    cur AS (SELECT * FROM dim_customer WHERE is_current)
    SELECT f.customer_id AS merge_key, f.customer_id, f.name, f.segment,
           f.effective, CAST(NULL AS BIGINT) AS new_sk
    FROM feed f JOIN cur c ON c.customer_id = f.customer_id
    WHERE c.is_inferred OR c.segment <> f.segment OR c.name <> f.name
    UNION ALL
    SELECT CAST(NULL AS STRING) AS merge_key, f.customer_id, f.name,
           f.segment, f.effective,
           $2 + ROW_NUMBER() OVER (ORDER BY f.customer_id) AS new_sk
    FROM feed f LEFT JOIN cur c ON c.customer_id = f.customer_id
    WHERE c.customer_id IS NULL OR (NOT c.is_inferred
      AND (c.segment <> f.segment OR c.name <> f.name))
  ) s
  ON t.customer_id = s.merge_key
  WHEN MATCHED AND t.is_current AND t.is_inferred THEN
    UPDATE SET name = s.name, segment = s.segment, is_inferred = FALSE
  WHEN MATCHED AND t.is_current THEN
    UPDATE SET valid_to = s.effective, is_current = FALSE
  WHEN NOT MATCHED THEN INSERT (customer_sk, customer_id, name, segment,
    is_inferred, valid_from, valid_to, is_current)
  VALUES (s.new_sk, s.customer_id, s.name, s.segment, FALSE, s.effective,
    NULL, TRUE)`;

const revenueBySegment = (asOf = '') => `
  SELECT c.segment, COUNT(*), SUM(f.amount)
  FROM fact_orders${asOf} f
  JOIN dim_customer${asOf} c ON c.customer_sk = f.customer_sk
  GROUP BY c.segment ORDER BY c.segment`;

const revenueByCategory = (asOf = '') => `
  SELECT p.category, COUNT(*), SUM(f.amount)
  FROM fact_orders${asOf} f
  JOIN dim_product${asOf} p ON p.product_sk = f.product_sk
  GROUP BY p.category ORDER BY p.category`;

/**
 * Iceberg Java reports a lost optimistic race either as a commit failure
 * or, under serializable isolation, as a ValidationException about
 * conflicting files.
 */
function isConflict(status, body) {
  const error = body.error ?? {};
  const text = `${error.icebergType} ${error.message}`;
  return status === 409 ||
    /CommitFailed|conflicting|Cannot commit/iu.test(text);
}

test('25 late-arriving dimensions: inferred members, SCD1/SCD2, surrogate key races, and tags', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const { stage, products, customers } = generateFeeds();
  const model = new Mart();
  const tagged = new Map();
  const maxSk = async (table, column) => (await lake.rows(
    `SELECT MAX(${column}) FROM ${table}`, mart))[0][0];

  const runDay = async (batch) => {
    await lake.execute(inferCustomers, {
      ...mart, parameters: [batch, await maxSk('dim_customer', 'customer_sk')],
    });
    await lake.execute(inferProducts, {
      ...mart, parameters: [batch, await maxSk('dim_product', 'product_sk')],
    });
    model.inferMembers(stage, batch);
    await lake.execute(loadFacts, { ...mart, parameters: [batch] });
    model.loadFacts(stage, batch);
  };
  const tagAll = async (tag) => {
    for (const table of ['fact_orders', 'dim_customer', 'dim_product']) {
      await lake.execute(`ALTER TABLE ${table} CREATE TAG ${tag}`, mart);
    }
    tagged.set(tag, {
      segments: model.revenueBy((fact) => model.customers.find(({ sk }) =>
        sk === fact.customerSk).segment),
      categories: model.revenueBy((fact) => model.products.find(({ sk }) =>
        sk === fact.productSk).category),
    });
  };
  const assertDimensions = async () => {
    assert.deepEqual(
      await lake.rows(
        'SELECT customer_sk, customer_id, name, segment, is_inferred, ' +
          'valid_from, valid_to, is_current FROM dim_customer ' +
          'ORDER BY customer_sk',
        mart,
      ),
      model.customerRows(),
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT product_sk, product_code, name, category, is_inferred ' +
          'FROM dim_product ORDER BY product_sk',
        mart,
      ),
      model.productRows(),
    );
  };
  const assertFacts = async () => {
    assert.deepEqual(
      await lake.rows(
        'SELECT order_id, order_date, customer_sk, product_sk, quantity, ' +
          'amount FROM fact_orders ORDER BY order_id',
        mart,
      ),
      model.facts.map((fact) => [fact.id, fact.date, fact.customerSk,
        fact.productSk, fact.quantity, money(fact.cents)]),
    );
  };

  await t.test('create the star schema with unknown members', async () => {
    await catalog.createNamespace(['mart'], { owner: 'order-mart' });
    const ddl = [
      'CREATE TABLE dim_customer (customer_sk BIGINT NOT NULL, ' +
        'customer_id STRING, name STRING NOT NULL, segment STRING NOT NULL, ' +
        'is_inferred BOOLEAN NOT NULL, valid_from DATE NOT NULL, ' +
        'valid_to DATE, is_current BOOLEAN NOT NULL)',
      'CREATE TABLE dim_product (product_sk BIGINT NOT NULL, ' +
        'product_code STRING, name STRING NOT NULL, category STRING NOT ' +
        'NULL, is_inferred BOOLEAN NOT NULL)',
      'CREATE TABLE fact_orders (order_id BIGINT NOT NULL, order_date DATE ' +
        'NOT NULL, customer_sk BIGINT NOT NULL, product_sk BIGINT NOT NULL, ' +
        'quantity INT NOT NULL, amount DECIMAL(12,2) NOT NULL) ' +
        'PARTITIONED BY (days(order_date))',
      'CREATE TABLE stage_orders (order_id BIGINT NOT NULL, batch INT NOT ' +
        'NULL, order_date DATE NOT NULL, customer_id STRING, product_code ' +
        'STRING, quantity INT NOT NULL, amount DECIMAL(12,2) NOT NULL)',
      'CREATE TABLE product_feed (product_code STRING NOT NULL, ' +
        'name STRING NOT NULL, category STRING NOT NULL)',
      'CREATE TABLE customer_feed (batch INT NOT NULL, customer_id STRING ' +
        'NOT NULL, name STRING NOT NULL, segment STRING NOT NULL, ' +
        'effective DATE NOT NULL)',
      "INSERT INTO dim_customer VALUES (-1, NULL, 'Unknown', 'Unknown', " +
        `FALSE, DATE '${inferredFrom}', NULL, TRUE)`,
      "INSERT INTO dim_product VALUES (-1, NULL, 'Unknown', 'Unknown', FALSE)",
    ];
    for (const statement of ddl) {
      await lake.execute(statement, mart);
    }
    await catalog.append({ namespace: ['mart'], name: 'stage_orders' },
      stage.map((order) => ({
        order_id: order.id,
        batch: order.batch,
        order_date: epochDay(order.date),
        customer_id: order.customer,
        product_code: order.product,
        quantity: order.quantity,
        amount: money(order.cents),
      })));
    await assertDimensions();
  });

  await t.test('load day-one facts ahead of their dimensions with inferred members', async () => {
    await runDay(1);
    await assertDimensions();
    await assertFacts();
    const unkeyed = stage.filter((order) => order.batch === 1 &&
      order.customer === null).length;
    assert.ok(unkeyed > 0, 'no order without a customer on day one');
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT_IF(customer_sk = -1), COUNT_IF(product_sk = -1), ' +
          'COUNT(*) FROM fact_orders',
        mart,
      ),
      [[BigInt(unkeyed),
        BigInt(stage.filter((order) => order.batch === 1 &&
          order.product === null).length),
        61n]],
    );
    // Rerunning the inference is a no-op: every key now exists.
    await lake.execute(inferCustomers, {
      ...mart, parameters: [1, await maxSk('dim_customer', 'customer_sk')],
    });
    await assertDimensions();
    await tagAll('eod_2026_11_01');
  });

  await t.test('overwrite inferred products in place when the product feed arrives (SCD1)', async () => {
    await catalog.append({ namespace: ['mart'], name: 'product_feed' },
      products.map(({ code, name, category }) => ({
        product_code: code, name, category,
      })));
    const before = await lake.rows(
      'SELECT product_code, product_sk FROM dim_product ' +
        'WHERE product_code IS NOT NULL ORDER BY product_code',
      mart,
    );
    await lake.execute(applyProductFeed, {
      ...mart, parameters: [await maxSk('dim_product', 'product_sk')],
    });
    model.applyProducts(products);
    await assertDimensions();
    // Keys never move: day-one facts now roll up to real categories.
    const after = new Map(await lake.rows(
      'SELECT product_code, product_sk FROM dim_product ' +
        'WHERE product_code IS NOT NULL',
      mart,
    ));
    for (const [code, sk] of before) {
      assert.equal(after.get(code), sk, code);
    }
    assert.deepEqual(
      await lake.rows(revenueByCategory(), mart),
      model.revenueBy((fact) => model.products.find(({ sk }) =>
        sk === fact.productSk).category),
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT product_code FROM dim_product WHERE is_inferred ' +
          'ORDER BY product_code',
        mart,
      ),
      productCodes.slice(15, 20).map((code) => [code]),
    );
  });

  await t.test('replace inferred customers and version real changes in one SCD2 MERGE', async () => {
    await catalog.append({ namespace: ['mart'], name: 'customer_feed' },
      customers.map(({ id, batch, name, segment }) => ({
        batch,
        customer_id: id,
        name,
        segment,
        effective: epochDay(batch === 2 ? '2026-11-02' : '2026-11-03'),
      })));
    for (const batch of [2, 3]) {
      await lake.execute(applyCustomerFeed, {
        ...mart,
        parameters: [batch, await maxSk('dim_customer', 'customer_sk')],
      });
      model.applyCustomers(customers.filter((row) => row.batch === batch),
        batch === 2 ? '2026-11-02' : '2026-11-03');
      await assertDimensions();
      await runDay(batch);
      await assertDimensions();
      await assertFacts();
    }
    // Exactly one current version per customer, and versions never overlap.
    assert.deepEqual(
      await lake.rows(
        'SELECT customer_id FROM dim_customer GROUP BY customer_id ' +
          'HAVING COUNT_IF(is_current) <> 1',
        mart,
      ),
      [],
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT a.customer_sk, b.customer_sk FROM dim_customer a ' +
          'JOIN dim_customer b ON a.customer_id = b.customer_id ' +
          'AND a.customer_sk < b.customer_sk ' +
          'WHERE a.valid_from < COALESCE(b.valid_to, DATE \'9999-12-31\') ' +
          'AND b.valid_from < COALESCE(a.valid_to, DATE \'9999-12-31\')',
        mart,
      ),
      [],
    );
    const versions = await lake.rows(
      'SELECT customer_id, COUNT(*), MAX(valid_from) FROM dim_customer ' +
        'WHERE customer_id IN (\'C005\', \'C010\', \'C031\', \'C040\') ' +
        'GROUP BY customer_id ORDER BY customer_id',
      mart,
    );
    assert.deepEqual(versions, [
      ['C005', 2n, '2026-11-03'],
      ['C010', 1n, inferredFrom],
      ['C031', 2n, '2026-11-03'],
      ['C040', 1n, inferredFrom],
    ]);
    await tagAll('eod_2026_11_03');
  });

  await t.test('report point in time by surrogate key versus as-is by natural key', async () => {
    const segmentOf = (sk) => model.customers.find((row) =>
      row.sk === sk).segment;
    assert.deepEqual(
      await lake.rows(revenueBySegment(), mart),
      model.revenueBy((fact) => segmentOf(fact.customerSk)),
    );
    const asIs = await lake.rows(`
      SELECT COALESCE(cur.segment, v.segment), COUNT(*), SUM(f.amount)
      FROM fact_orders f
      JOIN dim_customer v ON v.customer_sk = f.customer_sk
      LEFT JOIN dim_customer cur
        ON cur.customer_id = v.customer_id AND cur.is_current
      GROUP BY COALESCE(cur.segment, v.segment)
      ORDER BY 1`, mart);
    const expectedAsIs = model.revenueBy((fact) => {
      const version = model.customers.find(({ sk }) => sk === fact.customerSk);
      return version.id === null
        ? version.segment
        : model.currentCustomer(version.id).segment;
    });
    assert.deepEqual(asIs, expectedAsIs);
    assert.notDeepEqual(asIs, await lake.rows(revenueBySegment(), mart));
    // C005 facts split across its two versions by order date.
    const split = await lake.rows(
      'SELECT f.order_date >= v.valid_from AND (v.valid_to IS NULL OR ' +
        'f.order_date < v.valid_to), v.is_current, COUNT(*) ' +
        'FROM fact_orders f JOIN dim_customer v ' +
        "ON v.customer_sk = f.customer_sk WHERE v.customer_id = 'C005' " +
        'GROUP BY 1, 2 ORDER BY 2',
      mart,
    );
    const c005 = model.facts.filter(({ customer }) => customer === 'C005');
    assert.deepEqual(split, [
      [true, false, BigInt(c005.filter(({ date }) =>
        date < '2026-11-03').length)],
      [true, true, BigInt(c005.filter(({ date }) =>
        date === '2026-11-03').length)],
    ]);
    assert.ok(split.every(([, , count]) => count > 0n));
  });

  await t.test('reproduce day-one and day-three reports from tags', async () => {
    for (const [tag, expected] of tagged) {
      const asOf = ` VERSION AS OF '${tag}'`;
      assert.deepEqual(await lake.rows(revenueBySegment(asOf), mart),
        expected.segments, tag);
      assert.deepEqual(await lake.rows(revenueByCategory(asOf), mart),
        expected.categories, tag);
    }
    const dayOne = tagged.get('eod_2026_11_01').segments.map(([segment]) =>
      segment);
    assert.deepEqual(dayOne, ['Inferred', 'Unknown']);
  });

  await t.test('detect surrogate keys duplicated by a loader that read a stale snapshot', async () => {
    const before = (await catalog.loadTableMetadata(
      { namespace: ['mart'], name: 'dim_product' }))
      .metadata['current-snapshot-id'];
    const fromMax = (codes, asOf) =>
      'INSERT INTO dim_product SELECT (SELECT MAX(product_sk) FROM ' +
      `dim_product${asOf}) + ROW_NUMBER() OVER (ORDER BY code), code, ` +
      "'Unknown product', 'Inferred', TRUE FROM VALUES " +
      `${codes.map((code) => `('${code}')`).join(', ')} AS v(code)`;
    // Loader A commits first; loader B computed its keys from the snapshot
    // it started on. Appends never conflict, so both commits succeed.
    await lake.execute(fromMax(['Q01', 'Q02', 'Q03'], ''), mart);
    await lake.execute(fromMax(['R01', 'R02'], ' VERSION AS OF $1'),
      { ...mart, parameters: [before] });
    const base = Mart.maxSk(model.products);
    assert.deepEqual(
      await lake.rows(
        'SELECT product_sk, COUNT(*), MIN(product_code), MAX(product_code) ' +
          'FROM dim_product GROUP BY product_sk HAVING COUNT(*) > 1 ' +
          'ORDER BY product_sk',
        mart,
      ),
      [[base + 1n, 2n, 'Q01', 'R01'], [base + 2n, 2n, 'Q02', 'R02']],
    );
    await lake.execute(
      "CALL system.rollback_to_snapshot(table => 'mart.dim_product', " +
        'snapshot_id => $1)',
      { ...mart, parameters: [before] },
    );
    await assertDimensions();
  });

  let conflicts = 0;
  /** Executes a write, retrying commit conflicts like an orchestrator. */
  const execute = async (query, parameters) => {
    for (let attempt = 1; attempt <= 30; attempt += 1) {
      const response = await lake.sqlRequest(query,
        { ...mart, mode: 'execute', parameters });
      const body = await response.json();
      if (response.status === 200) {
        return;
      }
      assert.ok(isConflict(response.status, body), JSON.stringify(body));
      conflicts += 1;
      await new Promise((resolve) => {
        setTimeout(resolve, 5 * attempt);
      });
    }
    assert.fail(`no commit after 30 attempts: ${query}`);
  };
  /** Upserts one (dimension, block) claim; a racing claim must conflict. */
  const claimQuery = (table) =>
    `MERGE INTO ${table} t USING (SELECT 'product' AS dimension, ` +
    '$1 AS block, $2 AS owner) s ON t.dimension = s.dimension ' +
    'AND t.block = s.block WHEN MATCHED THEN UPDATE SET ' +
    'owner = t.owner WHEN NOT MATCHED THEN INSERT ' +
    '(dimension, block, owner) VALUES (s.dimension, s.block, s.owner)';

  await t.test('let only one of three racing loaders claim the first block of an empty table', async () => {
    await lake.execute(
      'CREATE TABLE first_blocks (dimension STRING NOT NULL, ' +
        'block BIGINT NOT NULL, owner STRING NOT NULL)',
      mart,
    );
    const before = conflicts;
    await Promise.all(['a', 'b', 'c'].map((owner) =>
      execute(claimQuery('first_blocks'), [1n, `loader-${owner}`])));
    assert.deepEqual(
      await lake.rows(
        'SELECT block, COUNT(*) FROM first_blocks GROUP BY block', mart),
      [[1n, 1n]],
    );
    t.diagnostic(`empty-table claims retried ${conflicts - before} ` +
      'commit conflicts');
  });

  await t.test('claim hi/lo key blocks through MERGE so racing loaders never share a key', async () => {
    // Block 0 holds every key issued before the switch to hi/lo.
    await lake.execute(
      'CREATE TABLE sk_blocks (dimension STRING NOT NULL, ' +
        'block BIGINT NOT NULL, owner STRING NOT NULL)',
      mart,
    );
    await lake.execute(
      "INSERT INTO sk_blocks VALUES ('product', 0, 'legacy'), " +
        "('customer', 0, 'legacy')",
      mart,
    );
    const claimBlock = async (owner) => {
      for (let round = 0; round < 20; round += 1) {
        const [[candidate]] = await lake.rows(
          'SELECT MAX(block) + 1 FROM sk_blocks ' +
            "WHERE dimension = 'product'",
          mart,
        );
        await execute(claimQuery('sk_blocks'), [candidate, owner]);
        const [[winner]] = await lake.rows(
          "SELECT owner FROM sk_blocks WHERE dimension = 'product' " +
            'AND block = $1',
          { ...mart, parameters: [candidate] },
        );
        if (winner === owner) {
          return candidate;
        }
      }
      assert.fail(`${owner} never claimed a block`);
    };
    // Three regional loaders onboard products at once; one code is shared.
    const loaders = ['emea', 'apac', 'amer'].map((region) => ({
      owner: `loader-${region}`,
      codes: ['SHARED-1', ...Array.from({ length: 3 }, (_, index) =>
        `${region.toUpperCase()}-${index + 1}`)],
    }));
    const results = await Promise.all(loaders.map(async (loader) => {
      const block = await claimBlock(loader.owner);
      await execute(
        'MERGE INTO dim_product t USING (SELECT code, $1 * $2 + ' +
          'ROW_NUMBER() OVER (ORDER BY code) AS sk FROM VALUES ' +
          `${loader.codes.map((code) => `('${code}')`).join(', ')} AS ` +
          'v(code)) s ON t.product_code = s.code WHEN MATCHED THEN ' +
          'UPDATE SET name = t.name WHEN NOT MATCHED THEN ' +
          'INSERT (product_sk, product_code, name, category, is_inferred) ' +
          "VALUES (s.sk, s.code, 'Unknown product', 'Inferred', TRUE)",
        [block, blockSize],
      );
      return { ...loader, block };
    }));
    const blocks = results.map(({ block }) => block);
    assert.equal(new Set(blocks).size, loaders.length);
    assert.deepEqual(
      await lake.rows(
        "SELECT block, COUNT(*) FROM sk_blocks WHERE dimension = 'product' " +
          'GROUP BY block HAVING COUNT(*) > 1',
        mart,
      ),
      [],
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), COUNT(DISTINCT product_sk), ' +
          'COUNT(DISTINCT product_code) FROM dim_product',
        mart,
      ),
      [[BigInt(model.products.length + 10), BigInt(model.products.length + 10),
        BigInt(model.products.length + 9)]],
    );
    // Every new key sits inside the block of a loader that owns the code.
    const onboarded = await lake.rows(
      "SELECT product_code, product_sk FROM dim_product WHERE product_sk > $1",
      { ...mart, parameters: [Mart.maxSk(model.products)] },
    );
    assert.equal(onboarded.length, 10);
    for (const [code, sk] of onboarded) {
      const owner = results.find(({ block }) =>
        sk > block * blockSize && sk <= (block + 1n) * blockSize);
      assert.ok(owner && owner.codes.includes(code), `${code} -> ${sk}`);
    }
    t.diagnostic(`hi/lo loaders retried ${conflicts} commit conflicts`);
  });

  await t.test('check referential integrity with anti-joins', async () => {
    const orphans = async () => lake.rows(`
      SELECT f.order_id FROM fact_orders f
      LEFT ANTI JOIN dim_customer c ON c.customer_sk = f.customer_sk
      UNION ALL
      SELECT f.order_id FROM fact_orders f
      WHERE NOT EXISTS (SELECT 1 FROM dim_product p
                        WHERE p.product_sk = f.product_sk)
      ORDER BY 1`, mart);
    assert.deepEqual(await orphans(), []);
    await lake.execute(
      'INSERT INTO fact_orders VALUES (999999, DATE \'2026-11-03\', ' +
        '424242, -1, 1, 1.00), (999998, DATE \'2026-11-03\', -1, 535353, ' +
        '1, 2.00)',
      mart,
    );
    assert.deepEqual(await orphans(), [[999_998n], [999_999n]]);
    await lake.execute(
      'DELETE FROM fact_orders WHERE order_id >= 999998', mart);
    assert.deepEqual(await orphans(), []);
    await assertFacts();
    // Every unknown-member fact really had no natural key upstream.
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*) FROM fact_orders f JOIN stage_orders s ' +
          'ON s.order_id = f.order_id WHERE (f.customer_sk = -1) <> ' +
          '(s.customer_id IS NULL)',
        mart,
      ),
      [[0n]],
    );
    lake.assertNoServerErrors();
  });

  await t.test('reproduce the tagged reports in an in-process SQL session', async () => {
    const session = lake.clientSql(catalog, ['mart']);
    for (const [tag, expected] of tagged) {
      const asOf = ` VERSION AS OF '${tag}'`;
      const segmentsResult = await session.query(revenueBySegment(asOf));
      assert.deepEqual(normalizeSqlRows(segmentsResult.rows),
        expected.segments, tag);
      const categoriesResult = await session.query(revenueByCategory(asOf));
      assert.deepEqual(normalizeSqlRows(categoriesResult.rows),
        expected.categories, tag);
    }
    lake.assertNoServerErrors();
  });
});
