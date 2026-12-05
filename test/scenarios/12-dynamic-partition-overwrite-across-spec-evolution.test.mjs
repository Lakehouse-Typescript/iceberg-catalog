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
import test from 'node:test';
import {
  epochDay,
  isoDate,
  money,
  seededRandom,
  sqlDate,
  startLakehouse,
  units,
} from './lakehouse.mjs';

const sql = { namespace: ['retail'] };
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

test('12 dynamic partition overwrite across reruns, late data, and spec evolution', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const ingest = await lake.connect();
  const random = seededRandom(1201);
  const orders = [];
  const history = [];
  let model = [];
  let nextOrder = 1n;

  const snapshotIds = async (name) => (await lake.rows(
    `SELECT snapshot_id FROM ${name}.snapshots`,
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

  /** Runs the nightly job for an inclusive window and returns rowsWritten. */
  const nightly = async (from, to) => {
    const result = await lake.execute(
      `INSERT OVERWRITE TABLE daily_sales PARTITIONS ${nightlyColumns} ` +
        "WHERE day BETWEEN $1 AND $2 AND status = 'paid' " +
        'GROUP BY day, store',
      { ...sql, parameters: [sqlDate(from), sqlDate(to)] },
    );
    const rows = aggregate(orders, (value) =>
      value !== null && value >= from && value <= to);
    model = replaceDays(model, rows);
    return { written: result.rowsWritten, expected: BigInt(rows.length) };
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
      `INSERT OVERWRITE TABLE daily_sales PARTITIONS ${nightlyColumns} ` +
        "WHERE status = 'paid' GROUP BY day, store",
      sql,
    );
    model = aggregate(orders, () => true);
    await reconcile();
    const summary = await latestSummary('daily_sales');
    assert.equal(summary.operation, 'overwrite');
    assert.equal(summary['replace-partitions'], 'true');
    assert.equal(summary['deleted-data-files'], '0');
    assert.equal(summary['added-records'], String(model.length));
    // Seven days plus the NULL day.
    assert.equal(summary['changed-partition-count'], '8');
    await remember();
  });

  await t.test('rerun the same night and replace it with identical data', async () => {
    const dayFiles = () => lake.rows(
      'SELECT file_path FROM daily_sales.files ' +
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

  await t.test('replace an empty day with static PARTITION overwrite', async () => {
    const before = await snapshotIds('daily_sales');
    const result = await lake.execute(
      'INSERT OVERWRITE TABLE daily_sales ' +
        `PARTITION (day = DATE '${day(5)}') ` +
        "SELECT store, COUNT(*), SUM(amount) FROM orders WHERE day = " +
        `DATE '${day(5)}' AND status = 'paid' GROUP BY store`,
      { ...sql, mode: 'execute' },
    );
    assert.equal(result.rowsWritten, 0n);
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
      `INSERT OVERWRITE daily_sales PARTITIONS ${nightlyColumns} ` +
        "WHERE day IS NULL AND status = 'paid' GROUP BY day, store",
      sql,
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
      'INSERT OVERWRITE daily_sales PARTITIONS SELECT day, store, ' +
        'orders, revenue * 2 FROM daily_sales WHERE day = $1',
      { ...sql, parameters: [sqlDate(day(0))] },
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
          'INSERT OVERWRITE sites PARTITIONS SELECT $1, $2, ' +
            `CAST(${price} AS DECIMAL(10,2)), 9`,
          { ...sql, parameters: [site, code] },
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

  await t.test('refuse PARTITIONS on an unpartitioned table but replace it from the client', async () => {
    await lake.execute(
      'CREATE TABLE store_totals (store STRING, revenue DECIMAL(12,2)) ' +
        'USING iceberg',
      sql,
    );
    await lake.execute(
      "INSERT INTO store_totals VALUES ('old', 1.00), ('older', 2.00)", sql);
    const before = await snapshotIds('store_totals');
    const failure = await lake.sqlFailure(
      'INSERT OVERWRITE store_totals PARTITIONS SELECT store, ' +
        'SUM(amount) FROM orders GROUP BY store',
      { ...sql, mode: 'execute' },
    );
    assert.deepEqual([failure.status, failure.error.sqlCode],
      [400, 'INVALID_OPERATION']);
    assert.deepEqual(await snapshotIds('store_totals'), before);
    const totals = { namespace: ['retail'], name: 'store_totals' };
    // An empty replacement keeps the snapshot; a non-empty one replaces
    // the whole unpartitioned table.
    await catalog.replacePartitions(totals, []);
    assert.deepEqual(await snapshotIds('store_totals'), before);
    await catalog.replacePartitions(totals, [
      { store: 'ams', revenue: '10.00' },
    ]);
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
      'INSERT OVERWRITE events PARTITIONS SELECT * FROM VALUES ' +
        fixes.map(({ ts, device, reading }) =>
          `(TIMESTAMP '${ts.replace('T', ' ')}', '${device}', ${reading})`)
          .join(', ') + ' AS s(ts, device, reading)',
      sql,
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
        'rewrite_all => TRUE)',
      sql,
    );
    assert.deepEqual(await lake.rows(
      'SELECT DISTINCT spec_id FROM events.files', sql), [[1]]);
    await overwrite();
    const rest = events.filter(({ ts }) => hourOf(ts) !== hourOf(target));
    assert.deepEqual(await readEvents(), expectEvents([...rest, ...fixes]));
  });

  await t.test('reject an overwrite that raced an append into its partition', async () => {
    await lake.execute(
      'CREATE TABLE race (day DATE, store STRING, qty INT) USING iceberg ' +
        "PARTITIONED BY (day) TBLPROPERTIES ('format-version' = '2')",
      sql,
    );
    const race = { namespace: ['retail'], name: 'race' };
    await catalog.append(race, [
      { day: days[0], store: 'ams', qty: 1 },
      { day: days[1], store: 'ams', qty: 2 },
    ]);
    const expected = [[day(0), 'ams', 1], [day(1), 'ams', 2]];

    /**
     * Starts an overwrite of `targetDay` whose input stalls after the first
     * row, lets `concurrent` commit, then lets the overwrite finish.
     */
    const racedOverwrite = async (targetDay, concurrent, options = {}) => {
      let release;
      let reached;
      const gate = new Promise((resolve) => {
        release = resolve;
      });
      const stalled = new Promise((resolve) => {
        reached = resolve;
      });
      async function* rows() {
        yield { day: targetDay, store: 'ovw', qty: 100 };
        reached();
        await gate;
        yield { day: targetDay, store: 'ovw', qty: 101 };
      }
      const outcome = catalog.replacePartitions(race, rows(), options)
        .then(() => 'committed', (error) => error);
      await stalled;
      await concurrent();
      release();
      return outcome;
    };
    const readRace = async () => canonical(await lake.rows(
      'SELECT day, store, qty FROM race', sql));

    // Same partition: the append must survive and the overwrite must fail.
    for (const options of [{}, { retries: 0 }]) {
      const before = (await snapshotIds('race')).length;
      const outcome = await racedOverwrite(days[0], async () => {
        await ingest.append(race, [{ day: days[0], store: 'pos', qty: 7 }]);
      }, options);
      expected.push([day(0), 'pos', 7]);
      assert.ok(outcome instanceof Error, 'the overwrite must not commit');
      assert.match(outcome.message,
        /changed in a replaced partition|Snapshot reference changed/u);
      assert.deepEqual(await readRace(), canonical(expected));
      assert.equal((await snapshotIds('race')).length, before + 1);
    }

    // A delete that rewrites the partition's file is a conflict too.
    const deleted = await racedOverwrite(days[1], async () => {
      await ingest.deleteWhere(race, { op: 'eq', column: 'qty', value: 2 });
    });
    expected.splice(1, 1);
    assert.ok(deleted instanceof Error);
    assert.deepEqual(await readRace(), canonical(expected));

    // An append into another day does not overlap and the overwrite rebases.
    const outcome = await racedOverwrite(days[2], async () => {
      await ingest.append(race, [{ day: days[3], store: 'pos', qty: 9 }]);
    });
    assert.equal(outcome, 'committed');
    expected.push([day(3), 'pos', 9], [day(2), 'ovw', 100],
      [day(2), 'ovw', 101]);
    assert.deepEqual(await readRace(), canonical(expected));
    const summary = await latestSummary('race');
    assert.equal(summary.operation, 'overwrite');
    assert.equal(summary['deleted-data-files'], '0');
  });

  await t.test('replay every recorded night with time travel', async () => {
    assert.ok(history.length >= 6);
    for (const { snapshot, rows } of history) {
      assert.deepEqual(canonical(await readSales(snapshot)), rows);
    }
    const operations = await lake.rows(
      'SELECT operation, summary FROM daily_sales.snapshots ' +
        'ORDER BY committed_at',
      sql,
    );
    // Every SQL overwrite is labelled as a partition replacement; the
    // static emulation is a delete followed by nothing to append.
    const replaced = operations.filter(([, summary]) =>
      Object.fromEntries(summary.entries)['replace-partitions'] === 'true');
    assert.equal(replaced.length, history.length - 1);
    assert.ok(replaced.every(([operation]) => operation === 'overwrite'));
    lake.assertNoServerErrors();
  });
});
