// Reference port of
// test/scenarios/12-dynamic-partition-overwrite-across-spec-evolution on
// Apache Polaris + Apache Spark 4 + Iceberg Java (through the Spark shim).
//
// What differs from the TypeScript-trio scenario:
// - iceberg-sql's `INSERT OVERWRITE ... PARTITIONS <query>` is Spark's
//   `INSERT OVERWRITE <table> <query>` with
//   spark.sql.sources.partitionOverwriteMode=dynamic (Iceberg Java
//   ReplacePartitions). Spark reports no row counts, so "rows written" is
//   read from the snapshot summary (`added-records`). Iceberg Java omits
//   zero counters from summaries, so a missing counter reads as '0'.
// - Spark supports the static `INSERT OVERWRITE ... PARTITION (day = ...)`
//   form that iceberg-sql refuses, so the step that refused it and emulated
//   it with a TypeScript transaction runs the static overwrite instead.
// - Spark defines a dynamic overwrite of an unpartitioned table as a
//   whole-table replacement (what the original then did with the
//   TypeScript client), so the refusal is a skipped step and the
//   replacement runs in Spark.
// - rewrite_all => TRUE is options => map('rewrite-all', 'true').
// - The overwrite/append races run Spark's overwrite through a pass-through
//   proxy in front of Polaris that holds Spark's table commit until a
//   TypeScript writer has committed, then lets Iceberg Java's commit (and
//   its retry) proceed. Each race uses its own copy of the race table.
// Original description follows.
//
// Scenario 12: a nightly dbt incremental model built with INSERT OVERWRITE.
//
// A retail platform rebuilds `daily_sales` every night from raw orders with
// the insert_overwrite strategy: the job aggregates a lookback window and
// replaces exactly the day partitions the query returns. The scenario runs
// the job the way production does: a full refresh, reruns of the same night
// (which must be idempotent), late data, a night with nothing to write, a
// day whose orders were all cancelled (the dynamic-overwrite trap: a day the
// query no longer returns keeps its stale aggregate), a NULL day, an
// unpartitioned target, an hourly event table whose spec evolved from day
// to hour partitions, and an overwrite that races an ingest append into the
// same partition. Every state is checked against a JavaScript model, and
// the snapshot log must record each replacement as an overwrite.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import test from 'node:test';
import {
  epochDay,
  isoDate,
  money,
  referenceSkip,
  seededRandom,
  sqlDate,
  startReferenceLakehouse,
  units,
} from './reference-lakehouse.mjs';

const sql = { namespace: ['retail'] };
const dynamic = {
  ...sql,
  sparkConf: { 'spark.sql.sources.partitionOverwriteMode': 'dynamic' },
};
const stores = ['ams', 'ber', 'cph', 'dub'];
const firstDay = epochDay('2026-11-20');
const days = Array.from({ length: 7 }, (_, index) => firstDay + index);
const day = (index) => isoDate(days[index]);

const nightlyColumns = 'SELECT day, store, COUNT(*) AS orders, ' +
  'SUM(amount) AS revenue FROM orders';

/** Canonical rendering of `daily_sales` rows. */
function canonical(rows) {
  return rows.map((row) => JSON.stringify(row.map((value) =>
    typeof value === 'bigint' ? String(value) : value))).sort();
}

/** Aggregates paid raw orders the way the nightly SQL does. */
function aggregate(orders, include) {
  const groups = new Map();
  for (const order of orders) {
    if (order.status !== 'paid' || !include(order.day)) {
      continue;
    }
    const key = JSON.stringify([order.day, order.store]);
    const group = groups.get(key) ?? [order.day, order.store, 0n, 0n];
    group[2] += 1n;
    group[3] += order.amount;
    groups.set(key, group);
  }
  return [...groups.values()];
}

/** Dynamic overwrite: replace exactly the days present in `result`. */
function replaceDays(model, result) {
  const replaced = new Set(result.map(([value]) => value));
  return [...model.filter(([value]) => !replaced.has(value)), ...result];
}

/**
 * A pass-through proxy in front of Polaris for Spark's REST catalog client.
 * `hold(matches)` makes the next matching POST (a table commit) wait until
 * released, so another writer can commit inside Spark's commit window.
 */
async function commitGate(t, upstream) {
  let armed;
  const log = [];
  const proxy = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) {
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    const path = request.url.split('?')[0];
    const pause = armed;
    if (pause && request.method === 'POST' && pause.matches(path)) {
      armed = undefined;
      pause.reached();
      await pause.released;
    }
    const headers = { ...request.headers };
    delete headers.host;
    delete headers['content-length'];
    const answer = await fetch(`${upstream}${request.url}`, {
      method: request.method,
      headers,
      ...(body.length > 0 && { body }),
    });
    const payload = Buffer.from(await answer.arrayBuffer());
    if (request.method === 'POST') {
      log.push({ path, status: answer.status });
    }
    const forwarded = {};
    answer.headers.forEach((value, name) => {
      if (!['content-encoding', 'content-length', 'transfer-encoding']
        .includes(name)) {
        forwarded[name] = value;
      }
    });
    response.writeHead(answer.status, forwarded);
    response.end(payload);
  });
  await new Promise((resolve) => proxy.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => {
    proxy.closeAllConnections();
    proxy.close(resolve);
  }));
  const { port } = proxy.address();
  return {
    uri: `http://127.0.0.1:${port}/api/catalog`,
    log,
    hold(matches) {
      let reached;
      let release;
      const hit = new Promise((resolve) => {
        reached = resolve;
      });
      armed = {
        matches,
        reached,
        released: new Promise((resolve) => {
          release = resolve;
        }),
      };
      return { hit, release };
    },
  };
}

test('12 reference: dynamic partition overwrite across reruns, late data, and spec evolution', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const ingest = await lake.connect();
  const random = seededRandom(1201);
  const orders = [];
  const history = [];
  let model = [];
  let nextOrder = 1n;

  const meta = (name, table) => `retail.${name}.${table}`;

  const snapshotIds = async (name) => (await lake.rows(
    `SELECT snapshot_id FROM ${meta(name, 'snapshots')}`,
    sql,
  )).flat().map(String).sort();

  const currentSnapshot = async (name) => {
    const { metadata } = await catalog.loadTableMetadata({
      namespace: sql.namespace,
      name,
    });
    return metadata.snapshots.find((snapshot) => snapshot['snapshot-id'] ===
      metadata['current-snapshot-id']);
  };

  const readSales = async (version) => (await lake.rows(
    'SELECT day, store, orders, revenue FROM daily_sales' +
      (version === undefined ? '' : ' VERSION AS OF $1'),
    { ...sql, parameters: version === undefined ? [] : [version] },
  )).map(([value, store, count, revenue]) =>
    [value, store, count, units(revenue)]);

  const reconcile = async () => {
    assert.deepEqual(canonical(await readSales()), canonical(model));
  };

  const remember = async () => {
    const snapshot = (await currentSnapshot('daily_sales'))['snapshot-id'];
    history.push({ snapshot, rows: canonical(model) });
  };

  const latestSummary = async (name) =>
    (await currentSnapshot(name)).summary;

  // Iceberg Java leaves zero counters out of snapshot summaries.
  const counter = (summary, key) => summary[key] ?? '0';

  const addOrders = async (count, chooseDay, status = () => 'paid') => {
    const batch = Array.from({ length: count }, () => ({
      id: nextOrder++,
      day: chooseDay(),
      store: random.pick(stores),
      amount: BigInt(random.integer(100, 50_000)),
      status: status(),
    }));
    // The point-of-sale feed lands through the TypeScript client.
    await ingest.append({ namespace: ['retail'], name: 'orders' },
      batch.map((order) => ({
        order_id: order.id,
        day: order.day === null ? null : epochDay(order.day),
        store: order.store,
        amount: money(order.amount),
        status: order.status,
      })));
    orders.push(...batch);
  };

  /**
   * Runs the nightly job for an inclusive window and returns the rows it
   * wrote (the new snapshot's added-records, 0 without a new snapshot).
   */
  const nightly = async (from, to) => {
    const before = (await currentSnapshot('daily_sales'))['snapshot-id'];
    await lake.execute(
      `INSERT OVERWRITE daily_sales ${nightlyColumns} ` +
        "WHERE day BETWEEN $1 AND $2 AND status = 'paid' " +
        'GROUP BY day, store',
      { ...dynamic, parameters: [sqlDate(from), sqlDate(to)] },
    );
    const after = await currentSnapshot('daily_sales');
    const rows = aggregate(orders, (value) =>
      value !== null && value >= from && value <= to);
    model = replaceDays(model, rows);
    const written = after['snapshot-id'] === before
      ? 0n
      : BigInt(counter(after.summary, 'added-records'));
    return { written, expected: BigInt(rows.length) };
  };

  await t.test('land raw orders and build the model with a full refresh', async () => {
    await catalog.createNamespace(['retail']);
    await lake.execute(
      'CREATE TABLE orders (order_id BIGINT, day DATE, store STRING, ' +
        'amount DECIMAL(10,2), status STRING) USING iceberg',
      sql,
    );
    await lake.execute(
      'CREATE TABLE daily_sales (day DATE, store STRING, orders BIGINT, ' +
        'revenue DECIMAL(12,2)) USING iceberg PARTITIONED BY (day) ' +
        "TBLPROPERTIES ('format-version' = '2')",
      sql,
    );
    await addOrders(320, () => day(random.integer(0, 6)),
      () => (random.chance(0.85) ? 'paid' : 'refunded'));
    // Point-of-sale terminals with a broken clock report no day at all.
    await addOrders(5, () => null);
    await lake.execute(
      `INSERT OVERWRITE daily_sales ${nightlyColumns} ` +
        "WHERE status = 'paid' GROUP BY day, store",
      dynamic,
    );
    model = aggregate(orders, () => true);
    await reconcile();
    const summary = await latestSummary('daily_sales');
    assert.equal(summary.operation, 'overwrite');
    assert.equal(summary['replace-partitions'], 'true');
    assert.equal(counter(summary, 'deleted-data-files'), '0');
    assert.equal(summary['added-records'], String(model.length));
    // Seven days plus the NULL day.
    assert.equal(summary['changed-partition-count'], '8');
    await remember();
  });

  await t.test('rerun the same night and replace it with identical data', async () => {
    const dayFiles = () => lake.rows(
      `SELECT file_path FROM ${meta('daily_sales', 'files')} ` +
        `WHERE partition.day = DATE '${day(6)}'`,
      sql,
    );
    const before = await dayFiles();
    for (let attempt = 0; attempt < 2; attempt += 1) {
      const { written, expected } = await nightly(day(5), day(6));
      assert.equal(written, expected);
      await reconcile();
      const summary = await latestSummary('daily_sales');
      assert.equal(summary.operation, 'overwrite');
      assert.equal(summary['replace-partitions'], 'true');
      assert.equal(summary['changed-partition-count'], '2');
      assert.equal(summary['deleted-records'], summary['added-records']);
      assert.equal(summary['deleted-data-files'], summary['added-data-files']);
      assert.equal(summary['total-records'], String(model.length));
      await remember();
    }
    // Identical content, but the partition was rewritten, not reused.
    const after = await dayFiles();
    assert.equal(after.length, before.length);
    assert.notDeepEqual(after, before);
    assert.deepEqual(history.at(-1).rows, history.at(-2).rows);
  });

  await t.test('keep a day the lookback query no longer returns', async () => {
    // Late orders arrive for day 3 and every order on day 5 is cancelled.
    await addOrders(12, () => day(3));
    await lake.execute(
      "UPDATE orders SET status = 'cancelled' WHERE day = $1",
      { ...sql, parameters: [sqlDate(day(5))] },
    );
    for (const order of orders) {
      if (order.day === day(5)) {
        order.status = 'cancelled';
      }
    }
    const staleDay5 = model.filter(([value]) => value === day(5));
    assert.ok(staleDay5.length > 0);
    const { written, expected } = await nightly(day(3), day(5));
    assert.equal(written, expected);
    // Dynamic overwrite only replaces the days in the result, so the
    // cancelled day keeps yesterday's revenue.
    assert.deepEqual(canonical(model.filter(([value]) => value === day(5))),
      canonical(staleDay5));
    await reconcile();
    await remember();
  });

  await t.test('commit nothing when the night selects zero rows', async () => {
    const before = await snapshotIds('daily_sales');
    const future = isoDate(days[6] + 30);
    const { written, expected } = await nightly(future, future);
    assert.equal(expected, 0n);
    assert.equal(written, 0n);
    assert.deepEqual(await snapshotIds('daily_sales'), before);
    await reconcile();
  });

  await t.test('refuse static PARTITION syntax', {
    skip: 'UNSUPPORTED Spark: static INSERT OVERWRITE ... PARTITION ' +
      '(day = ...) is valid Spark SQL; the next step uses it',
  }, () => {});

  await t.test('empty the day with a static partition overwrite in one commit', async () => {
    const before = await snapshotIds('daily_sales');
    // The static form deletes the day and appends whatever the day now
    // holds, in one commit. Day 5 now holds nothing.
    await lake.execute(
      'INSERT OVERWRITE daily_sales ' +
        `PARTITION (day = DATE '${day(5)}') ` +
        'SELECT store, COUNT(*), SUM(amount) FROM orders WHERE day = ' +
        `DATE '${day(5)}' AND status = 'paid' GROUP BY store`,
      sql,
    );
    model = model.filter(([value]) => value !== day(5));
    await reconcile();
    assert.equal((await snapshotIds('daily_sales')).length,
      before.length + 1);
    await remember();
  });

  await t.test('replace only the NULL-day partition', async () => {
    await addOrders(3, () => null);
    const nulls = aggregate(orders, (value) => value === null);
    await lake.execute(
      `INSERT OVERWRITE daily_sales ${nightlyColumns} ` +
        "WHERE day IS NULL AND status = 'paid' GROUP BY day, store",
      dynamic,
    );
    model = replaceDays(model, nulls);
    await reconcile();
    const summary = await latestSummary('daily_sales');
    assert.equal(summary['changed-partition-count'], '1');
    assert.equal(summary['added-records'], String(nulls.length));
    await remember();
  });

  await t.test('rescale a day by overwriting it from its own snapshot', async () => {
    // A currency correction reads the partition it replaces; the read
    // must come from the snapshot before the write, so it applies once.
    await lake.execute(
      'INSERT OVERWRITE daily_sales SELECT day, store, ' +
        'orders, revenue * 2 FROM daily_sales WHERE day = $1',
      { ...dynamic, parameters: [sqlDate(day(0))] },
    );
    model = model.map(([value, store, count, revenue]) =>
      [value, store, count, value === day(0) ? revenue * 2n : revenue]);
    await reconcile();
    await remember();
  });

  await t.test('replace truncate, bucket, and long non-BMP string partitions', async () => {
    await lake.execute(
      'CREATE TABLE sites (site STRING, code STRING, price DECIMAL(10,2), ' +
        'n INT) USING iceberg PARTITIONED BY (site, truncate(3, code), ' +
        "bucket(3, price)) TBLPROPERTIES ('format-version' = '2')",
      sql,
    );
    const sites = { namespace: ['retail'], name: 'sites' };
    // Partition values longer than metric bound truncation, sharing a
    // long prefix, and ending in characters outside the BMP or at U+FFFF.
    const prefix = 'warehouse-region-europe-west-';
    const names = ['aaa', 'mmm', 'zzz', '\u{1F600}x', '￿q']
      .map((suffix) => prefix + suffix);
    const codes = [['abcdef', '1.00'], ['abcxyz', '1.00'], ['abd', '2.00'],
      ['\u{1F600}'.repeat(4), '4.00']];
    let rows = [];
    for (const site of names) {
      const batch = codes.map(([code, price]) => ({ site, code, price, n: 1 }));
      // One append per site gives every site its own manifest and bounds.
      await catalog.append(sites, batch);
      rows.push(...batch);
    }
    const read = async () => canonical(await lake.rows(
      'SELECT site, code, price, n FROM sites', sql));
    const expected = () => canonical(rows.map(({ site, code, price, n }) =>
      [site, code, price, n]));
    assert.deepEqual(await read(), expected());
    for (const site of [...names].reverse()) {
      // truncate(3) folds 'abcdef' and 'abcxyz' into one partition; the
      // emoji code truncates to three code points, not three UTF-16 units.
      for (const [code, price] of [['abc', '1.00'],
        ['\u{1F600}'.repeat(3), '4.00']]) {
        await lake.execute(
          'INSERT OVERWRITE sites SELECT $1, $2, ' +
            `CAST(${price} AS DECIMAL(10,2)), 9`,
          { ...dynamic, parameters: [site, code] },
        );
        const sameKey = (row) => row.site === site &&
          [...row.code].slice(0, 3).join('') === code &&
          row.price === (code === 'abc' ? '1.00' : '4.00');
        const replaced = rows.filter(sameKey);
        assert.ok(replaced.length > 0);
        rows = [...rows.filter((row) => !sameKey(row)),
          { site, code, price, n: 9 }];
        assert.deepEqual(await read(), expected(), `${site} ${code}`);
      }
    }
  });

  await t.test('refuse PARTITIONS on an unpartitioned table', {
    skip: 'UNSUPPORTED Spark: no PARTITIONS keyword; a dynamic INSERT ' +
      'OVERWRITE of an unpartitioned Iceberg table is defined as a ' +
      'whole-table replacement (the next step)',
  }, () => {});

  await t.test('replace an unpartitioned table with a dynamic overwrite', async () => {
    await lake.execute(
      'CREATE TABLE store_totals (store STRING, revenue DECIMAL(12,2)) ' +
        'USING iceberg',
      sql,
    );
    await lake.execute(
      "INSERT INTO store_totals VALUES ('old', 1.00), ('older', 2.00)", sql);
    const before = await snapshotIds('store_totals');
    // An empty replacement keeps the snapshot; a non-empty one replaces
    // the whole unpartitioned table.
    await lake.execute(
      'INSERT OVERWRITE store_totals SELECT store, revenue FROM ' +
        'store_totals WHERE revenue < 0',
      dynamic,
    );
    assert.deepEqual(await snapshotIds('store_totals'), before);
    await lake.execute(
      "INSERT OVERWRITE store_totals VALUES ('ams', 10.00)", dynamic);
    assert.deepEqual(await lake.rows('SELECT * FROM store_totals', sql),
      [['ams', '10.00']]);
    const summary = await latestSummary('store_totals');
    assert.equal(summary['replace-partitions'], 'true');
    assert.equal(summary['deleted-records'], '2');
  });

  await t.test('overwrite an hour after evolving the spec from day to hour', async () => {
    await lake.execute(
      'CREATE TABLE events (ts TIMESTAMP, device STRING, reading INT) ' +
        'USING iceberg PARTITIONED BY (days(ts)) ' +
        "TBLPROPERTIES ('format-version' = '2')",
      sql,
    );
    const events = [];
    const stamp = (dayIndex, hour, minute) =>
      `${day(dayIndex)}T${String(hour).padStart(2, '0')}:` +
      `${String(minute).padStart(2, '0')}:00`;
    const load = async (count, spec) => {
      const batch = Array.from({ length: count }, (_, index) => ({
        ts: stamp(random.integer(0, 1), random.integer(0, 23),
          random.integer(0, 59)),
        device: `${spec}-${index}`,
        reading: random.integer(-50, 50),
        spec,
      }));
      // Guarantee both specs hold rows in the hour that gets replaced.
      batch[0].ts = stamp(0, 5, 1 + events.length % 50);
      await lake.execute('INSERT INTO events VALUES ' + batch.map((row) =>
        `(TIMESTAMP '${row.ts.replace('T', ' ')}', '${row.device}', ` +
        `${row.reading})`).join(', '), sql);
      events.push(...batch);
    };
    const readEvents = async () => (await lake.rows(
      'SELECT ts, device, reading FROM events', sql))
      .map((row) => JSON.stringify(row)).sort();
    const expectEvents = (rows) => rows
      .map(({ ts, device, reading }) => JSON.stringify([ts, device, reading]))
      .sort();
    await load(30, 'day');
    await lake.execute(
      'ALTER TABLE events REPLACE PARTITION FIELD ts_day WITH hours(ts)',
      sql,
    );
    await load(30, 'hour');
    const hourOf = (ts) => ts.slice(0, 13);
    const target = stamp(0, 5, 0);
    const fixes = [
      { ts: stamp(0, 5, 10), device: 'fixed', reading: 1, spec: 'hour' },
      { ts: stamp(0, 5, 40), device: 'fixed', reading: 2, spec: 'hour' },
    ];
    const overwrite = () => lake.execute(
      'INSERT OVERWRITE events SELECT * FROM VALUES ' +
        fixes.map(({ ts, device, reading }) =>
          `(TIMESTAMP '${ts.replace('T', ' ')}', '${device}', ${reading})`)
          .join(', ') + ' AS s(ts, device, reading)',
      dynamic,
    );
    await overwrite();
    // Replacement is scoped to the current spec, as in Iceberg Java's
    // ReplacePartitions: hour-spec files for 05:00 are replaced, but the
    // day-spec file that also covers 05:00 is not a partition of this spec
    // and keeps its rows, so the hour now holds old and new readings.
    const kept = events.filter(({ ts, spec }) =>
      spec === 'day' || hourOf(ts) !== hourOf(target));
    assert.deepEqual(await readEvents(), expectEvents([...kept, ...fixes]));
    const stale = kept.filter(({ ts }) => hourOf(ts) === hourOf(target));
    assert.ok(stale.length > 0, 'old-spec rows survive in the hour');

    // Compacting into the current spec makes the hour replaceable.
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'retail.events', " +
        "options => map('rewrite-all', 'true'))",
      sql,
    );
    assert.deepEqual(await lake.rows(
      `SELECT DISTINCT spec_id FROM ${meta('events', 'files')}`, sql), [[1]]);
    await overwrite();
    const rest = events.filter(({ ts }) => hourOf(ts) !== hourOf(target));
    assert.deepEqual(await readEvents(), expectEvents([...rest, ...fixes]));
  });

  await t.test('reject an overwrite that raced an append into its partition', {
    todo: 'BUG Iceberg Java: SQL dynamic INSERT OVERWRITE commits ' +
      'ReplacePartitions without conflict validation (SparkWrite ' +
      'DynamicOverwrite validates only with the isolation-level and ' +
      'validate-from-snapshot-id write options, default "no checks", ' +
      'which SQL cannot set), so after a 409 the retry also drops the ' +
      'file another writer committed into the replaced partition: the ' +
      'concurrent append is silently lost',
  }, async () => {
    const gate = await commitGate(t, lake.base);
    const outcomes = [];
    const wrong = [];

    /**
     * Holds a Spark overwrite of `targetDay` at its table commit, lets
     * `concurrent` commit, then lets the overwrite finish.
     */
    const racedOverwrite = async (name, targetDay, concurrent) => {
      const { hit, release } = gate.hold((path) =>
        path.endsWith(`/namespaces/retail/tables/${name}`));
      const statement = lake.sqlRequest(
        `INSERT OVERWRITE ${name} SELECT * FROM VALUES ` +
          `(DATE '${isoDate(targetDay)}', 'ovw', 100), ` +
          `(DATE '${isoDate(targetDay)}', 'ovw', 101) ` +
          'AS s(day, store, qty)',
        { ...dynamic, mode: 'execute', catalogConf: { uri: gate.uri } },
      ).then(async (response) => ({
        status: response.status,
        body: await response.json(),
      }));
      const first = await Promise.race([hit.then(() => 'held'), statement]);
      assert.equal(first, 'held', 'the overwrite reached its commit');
      await concurrent();
      release();
      const { status, body } = await statement;
      return status === 200
        ? 'committed'
        : new Error(`${status} ${body.error?.message}`);
    };

    const cases = [
      { label: 'append, default retries', targetDay: days[0],
        concurrent: (race) => ingest.append(race,
          [{ day: days[0], store: 'pos', qty: 7 }]),
        effect: [[day(0), 'pos', 7]], conflict: true },
      { label: 'append, no retries', retries: 0, targetDay: days[0],
        concurrent: (race) => ingest.append(race,
          [{ day: days[0], store: 'pos', qty: 7 }]),
        effect: [[day(0), 'pos', 7]], conflict: true },
      // A delete that rewrites the partition's file is a conflict too.
      { label: 'delete', targetDay: days[1],
        concurrent: (race) => ingest.deleteWhere(race,
          { op: 'eq', column: 'qty', value: 2 }),
        drop: [day(1), 'ams', 2], conflict: true },
      // An append into another day does not overlap and the overwrite
      // rebases.
      { label: 'append to another day', targetDay: days[2],
        concurrent: (race) => ingest.append(race,
          [{ day: days[3], store: 'pos', qty: 9 }]),
        effect: [[day(3), 'pos', 9]], conflict: false },
    ];
    for (const [index, race] of cases.entries()) {
      const name = `race_${index}`;
      const id = { namespace: ['retail'], name };
      await lake.execute(
        `CREATE TABLE ${name} (day DATE, store STRING, qty INT) USING ` +
          "iceberg PARTITIONED BY (day) TBLPROPERTIES ('format-version' = " +
          `'2'${race.retries === undefined ? '' : ", 'commit.retry." +
            `num-retries' = '${race.retries}'`})`,
        sql,
      );
      await catalog.append(id, [
        { day: days[0], store: 'ams', qty: 1 },
        { day: days[1], store: 'ams', qty: 2 },
      ]);
      const expected = [[day(0), 'ams', 1], [day(1), 'ams', 2],
        ...race.effect ?? []]
        .filter((row) => JSON.stringify(row) !== JSON.stringify(race.drop));
      const before = (await snapshotIds(name)).length;
      const outcome = await racedOverwrite(name, race.targetDay,
        () => race.concurrent(id));
      outcomes.push(`${race.label}: ${outcome}`);
      if (!race.conflict) {
        expected.push([isoDate(race.targetDay), 'ovw', 100],
          [isoDate(race.targetDay), 'ovw', 101]);
      }
      const actual = canonical(await lake.rows(
        `SELECT day, store, qty FROM ${name}`, sql));
      const committed = outcome === 'committed';
      if (committed === race.conflict ||
        JSON.stringify(actual) !== JSON.stringify(canonical(expected))) {
        wrong.push({ race: race.label, outcome: String(outcome), actual });
      }
      if (race.conflict && !committed) {
        assert.match(outcome.message,
          /CommitFailed|Requirement failed|conflicting|has changed/u);
        assert.equal((await snapshotIds(name)).length, before + 1);
      }
      if (!race.conflict && committed) {
        const summary = await latestSummary(name);
        assert.equal(summary.operation, 'overwrite');
        assert.equal(counter(summary, 'deleted-data-files'), '0');
      }
    }
    t.diagnostic(outcomes.join('; '));
    t.diagnostic(`commits seen by the proxy: ${JSON.stringify(gate.log
      .filter(({ path }) => !path.endsWith('/metrics'))
      .map(({ path, status }) => `${path.split('/').at(-1)} ${status}`))}`);
    assert.deepEqual(wrong, []);
  });

  await t.test('replay every recorded night with time travel', async () => {
    assert.ok(history.length >= 6);
    for (const { snapshot, rows } of history) {
      assert.deepEqual(canonical(await readSales(snapshot)), rows);
    }
    const operations = await lake.rows(
      'SELECT operation, summary FROM ' +
        `${meta('daily_sales', 'snapshots')} ORDER BY committed_at`,
      sql,
    );
    // Every dynamic overwrite is labelled as a partition replacement; the
    // static overwrite is a filter overwrite that appended nothing.
    const replaced = operations.filter(([, summary]) =>
      Object.fromEntries(summary.entries)['replace-partitions'] === 'true');
    assert.equal(replaced.length, history.length - 1);
    assert.ok(replaced.every(([operation]) => operation === 'overwrite'));
    lake.assertNoServerErrors();
  });
});
