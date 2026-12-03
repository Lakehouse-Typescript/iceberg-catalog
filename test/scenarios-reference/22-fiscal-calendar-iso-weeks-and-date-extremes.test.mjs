// Reference port of test/scenarios/22-fiscal-calendar-iso-weeks-and-date-
// extremes.test.mjs on Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs: the first step probes Spark's calendar functions instead of
// iceberg-sql's (Spark has WEEKOFYEAR, DAYOFWEEK, LAST_DAY, ... but no
// EXTRACT(EPOCH)), and the SQL-generated calendar is also checked against
// Spark's native ISO week functions. DATE_TRUNC always returns a
// TIMESTAMP in Spark, which the shim encodes as UTC wall-clock text without
// a `Z`; dates past 9999 come back in java.time form (`+10000-01-01`). The
// openings table is created with the TypeScript client because Iceberg
// Java refuses redundant year/month/day transforms of one column, metadata
// tables need the namespace-qualified name, and pruning is read from the
// row count Spark's EXPLAIN COST reports for the planned Iceberg scan
// (Spark has no EXPLAIN ANALYZE; every file holds one row). Rejected
// statements carry Spark error classes; the HTTP status is the shim's.
//
// A retailer closes its books on a 4-4-5 calendar built on ISO weeks: the
// fiscal year is the ISO week-year, each quarter is 13 weeks split 4-4-5,
// and a 53-week year (2026: 2027-01-01 belongs to 2026-W53) parks the
// extra week in period 12. iceberg-sql has no WEEKOFYEAR or DAYOFWEEK, so
// the calendar dimension is generated in SQL from digit tables with
// DATE_TRUNC('week') (Monday weeks), DATEDIFF, and EXTRACT, and checked day
// by day against a JavaScript calendar. Along the way the team checks month
// end arithmetic (Jan 31 + 1 month, leap and century years), comparisons of
// dates with timestamps and strings, the first and last representable
// dates, and partition transforms on pre-epoch dates (negative ordinals).
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  epochDay,
  isoDate,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const retail = { namespace: ['retail'] };
const dayMs = 86_400_000;
const calendarStart = epochDay('2024-12-30');
const calendarDays = 1_000;

const utc = (day) => new Date(day * dayMs);
const firstOfYear = (year) => Date.UTC(year, 0, 1) / dayMs;

/** Independent calendar oracle built on JavaScript UTC dates. */
function calendarRow(day) {
  const date = utc(day);
  const year = date.getUTCFullYear();
  const month = date.getUTCMonth() + 1;
  const isoDow = ((date.getUTCDay() + 6) % 7) + 1;
  const weekStart = day - isoDow + 1;
  const thursday = weekStart + 3;
  const isoYear = utc(thursday).getUTCFullYear();
  const isoWeek = Math.floor((thursday - firstOfYear(isoYear)) / 7) + 1;
  const fiscalQuarter = Math.min(4, Math.floor((isoWeek - 1) / 13) + 1);
  const weekInQuarter = isoWeek - (fiscalQuarter - 1) * 13;
  let periodInQuarter = 3;
  if (weekInQuarter <= 4) {
    periodInQuarter = 1;
  } else if (weekInQuarter <= 8) {
    periodInQuarter = 2;
  }
  return {
    day,
    weekStart,
    isoDow,
    isoYear,
    isoWeek,
    year,
    month,
    dayOfMonth: date.getUTCDate(),
    dayOfYear: day - firstOfYear(year) + 1,
    quarter: Math.floor((month - 1) / 3) + 1,
    quarterStart: Date.UTC(year, Math.floor((month - 1) / 3) * 3, 1) / dayMs,
    monthEnd: Date.UTC(year, month, 0) / dayMs,
    fiscalQuarter,
    fiscalPeriod: (fiscalQuarter - 1) * 3 + periodInQuarter,
  };
}

const digits = 'SELECT n FROM VALUES (0), (1), (2), (3), (4), (5), (6), ' +
  '(7), (8), (9) AS d(n)';

const calendarQuery = `
  WITH digits AS (${digits}),
  days AS (
    SELECT DATE_ADD(DATE '${isoDate(calendarStart)}',
                    a.n * 100 + b.n * 10 + c.n) AS d
    FROM digits a CROSS JOIN digits b CROSS JOIN digits c
  ), weeks AS (
    SELECT d, CAST(DATE_TRUNC('week', d) AS DATE) AS week_start FROM days
  ), labeled AS (
    SELECT d, week_start,
           DATEDIFF(d, week_start) + 1 AS iso_dow,
           EXTRACT(YEAR FROM DATE_ADD(week_start, 3)) AS iso_year,
           DATEDIFF(DATE_ADD(week_start, 3),
                    CAST(DATE_TRUNC('year', DATE_ADD(week_start, 3)) AS DATE))
             DIV 7 + 1 AS iso_week,
           EXTRACT(YEAR FROM d) AS cal_year,
           EXTRACT(MONTH FROM d) AS cal_month,
           EXTRACT(DAY FROM d) AS cal_day,
           DATEDIFF(d, CAST(DATE_TRUNC('year', d) AS DATE)) + 1
             AS day_of_year,
           (EXTRACT(MONTH FROM d) - 1) DIV 3 + 1 AS cal_quarter,
           CAST(DATE_TRUNC('quarter', d) AS DATE) AS quarter_start,
           DATE_ADD(CAST(DATE_TRUNC('month', ADD_MONTHS(d, 1)) AS DATE), -1)
             AS month_end
    FROM weeks
  ), fiscal AS (
    SELECT *, LEAST(4, (iso_week - 1) DIV 13 + 1) AS fiscal_quarter
    FROM labeled
  )
  SELECT *,
         (fiscal_quarter - 1) * 3 +
           CASE WHEN iso_week - (fiscal_quarter - 1) * 13 <= 4 THEN 1
                WHEN iso_week - (fiscal_quarter - 1) * 13 <= 8 THEN 2
                ELSE 3 END AS fiscal_period
  FROM fiscal`;

const calendarColumns = 'd, week_start, iso_dow, iso_year, iso_week, ' +
  'cal_year, cal_month, cal_day, day_of_year, cal_quarter, quarter_start, ' +
  'month_end, fiscal_quarter, fiscal_period';

const expectedCalendarRow = (row) => [
  isoDate(row.day), isoDate(row.weekStart), row.isoDow, row.isoYear,
  BigInt(row.isoWeek), row.year, row.month, row.dayOfMonth, row.dayOfYear,
  BigInt(row.quarter), isoDate(row.quarterStart), isoDate(row.monthEnd),
  BigInt(row.fiscalQuarter), BigInt(row.fiscalPeriod),
];

function generateSales() {
  const random = seededRandom(445);
  const stores = ['berlin', 'izmir', 'osaka', 'quito'];
  const sales = [];
  const firstSale = Date.UTC(2025, 11, 1);
  const lastSale = Date.UTC(2027, 1, 28);
  let id = 1n;
  for (let at = firstSale; at < lastSale; at += random.integer(1, 7) *
    3_600_000 + random.integer(0, 3_599_999)) {
    sales.push({
      id, at, store: random.pick(stores),
      cents: BigInt(random.integer(-5_000, 250_000)),
    });
    id += 1n;
  }
  // Midnight edges around the 53rd week and the fiscal new year.
  for (const at of ['2026-12-27T23:59:59.999Z', '2026-12-28T00:00:00.000Z',
    '2026-12-31T23:59:59.999Z', '2027-01-03T23:59:59.999Z',
    '2027-01-04T00:00:00.000Z']) {
    sales.push({ id, at: Date.parse(at), store: 'berlin', cents: 100n });
    id += 1n;
  }
  return sales;
}

/**
 * Rows in the data files Iceberg planned for a query after pruning, from
 * the statistics of the scan relation in Spark's EXPLAIN COST.
 */
async function plannedRows(lake, query, options) {
  const [[plan]] = await lake.rows(`EXPLAIN COST ${query}`, options);
  const match = /RelationV2\[.*Statistics\(.*rowCount=(\d+)/u.exec(plan);
  assert.ok(match, plan);
  return BigInt(match[1]);
}

const openingsSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'store_id', required: true, type: 'int' },
    { id: 2, name: 'opened', required: true, type: 'date' },
  ],
};
const openingsSpec = {
  'spec-id': 0,
  fields: [['year', 'opened_year'], ['month', 'opened_month'],
    ['day', 'opened_day']].map(([transform, name], index) => ({
    'source-id': 2, 'field-id': 1_000 + index, name, transform,
  })),
};

test('22 fiscal 4-4-5 calendar, ISO week 53, month ends, and date extremes', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const oracle = Array.from({ length: calendarDays }, (_, offset) =>
    calendarRow(calendarStart + offset));
  const sales = generateSales();
  const crossChecks = [];
  const report = async (query, options = {}) => {
    const rows = await lake.rows(query, { ...retail, ...options });
    crossChecks.push({ query, rows });
    return rows;
  };

  await t.test('find out which calendar fields the engine can extract', async () => {
    await catalog.createNamespace(['retail'], { owner: 'merchandising-fp&a' });
    assert.deepEqual(
      await lake.rows(
        "SELECT EXTRACT(YEAR FROM DATE '2027-01-01'), " +
          "EXTRACT(MONTH FROM DATE '0001-02-03'), " +
          "EXTRACT(DAY FROM DATE '9999-12-31'), " +
          "EXTRACT(DAY FROM TIMESTAMP_LTZ '1969-12-31T23:59:59.999999Z')",
        retail,
      ),
      [[2027, 2, 31, 31]],
    );
    // Spark has no EPOCH field (iceberg-sql answers -86400.000);
    // UNIX_SECONDS gives the same instant.
    const epoch = await lake.sqlFailure(
      "SELECT EXTRACT(EPOCH FROM DATE '1969-12-31')", retail);
    assert.equal(epoch.status, 400);
    assert.equal(epoch.error.code, 'INVALID_EXTRACT_FIELD');
    assert.deepEqual(
      await lake.rows(
        "SELECT UNIX_SECONDS(CAST(DATE '1969-12-31' AS TIMESTAMP))", retail),
      [[-86_400n]],
    );
    // What iceberg-sql rejects with 501 exists in Spark: ISO weeks, and
    // day-of-week numbers that start on Sunday (2027-01-01 is a Friday).
    const native = [
      ["EXTRACT(WEEK FROM DATE '2027-01-01')", 53],
      ["EXTRACT(DOW FROM DATE '2027-01-01')", 6],
      ["EXTRACT(DOY FROM DATE '2027-01-01')", 1],
      ["EXTRACT(QUARTER FROM DATE '2027-01-01')", 1],
      ["WEEKOFYEAR(DATE '2027-01-01')", 53],
      ["DAYOFWEEK(DATE '2027-01-01')", 6],
      ["LAST_DAY(DATE '2024-02-10')", '2024-02-29'],
      ['MAKE_DATE(2026, 2, 28)', '2026-02-28'],
      ["MONTHS_BETWEEN(DATE '2026-03-31', DATE '2026-02-28')", 1],
    ];
    assert.deepEqual(
      await lake.rows(
        `SELECT ${native.map(([expression]) => expression).join(', ')}`,
        retail,
      ),
      [native.map(([, expected]) => expected)],
    );
    assert.deepEqual(lake.takeServerErrors(), []);
    // An unknown DATE_TRUNC unit is NULL in Spark, not an error.
    assert.deepEqual(
      await lake.rows("SELECT DATE_TRUNC('fortnight', DATE '2026-01-01')",
        retail),
      [[null]],
    );
  });

  await t.test('generate the calendar dimension in SQL and check it day by day', async () => {
    // Spark reports no status for a CTAS; execute() requires success.
    await lake.execute(`CREATE TABLE dim_date AS ${calendarQuery}`, retail);
    const rows = await report(
      `SELECT ${calendarColumns} FROM dim_date ORDER BY d`);
    assert.equal(rows.length, calendarDays);
    assert.deepEqual(rows, oracle.map(expectedCalendarRow));
    // Spark's native ISO functions agree with the generated calendar.
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*) FROM dim_date WHERE WEEKOFYEAR(d) <> iso_week ' +
          'OR EXTRACT(YEAROFWEEK FROM d) <> iso_year ' +
          'OR EXTRACT(DAYOFWEEK_ISO FROM d) <> iso_dow ' +
          'OR LAST_DAY(d) <> month_end',
        retail,
      ),
      [[0n]],
    );
    // Weeks start on Monday; only the cut-off final week is short.
    assert.deepEqual(
      await lake.rows(
        'SELECT iso_year, iso_week, COUNT(*) FROM dim_date ' +
          'GROUP BY iso_year, iso_week HAVING COUNT(*) <> 7',
        retail,
      ),
      [[2027, 38n, 6n]],
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT DISTINCT pmod(DATEDIFF(week_start, DATE \'0001-01-01\'), 7) ' +
          'FROM dim_date',
        retail,
      ),
      [[0]],
    );
  });

  await t.test('put 2027-01-01 into ISO week 53 of 2026', async () => {
    const edges = await report(
      'SELECT d, iso_dow, iso_year, iso_week, fiscal_period FROM dim_date ' +
        "WHERE d BETWEEN '2026-12-27' AND '2027-01-04' ORDER BY d");
    assert.deepEqual(edges, [
      ['2026-12-27', 7, 2026, 52n, 12n],
      ['2026-12-28', 1, 2026, 53n, 12n],
      ['2026-12-29', 2, 2026, 53n, 12n],
      ['2026-12-30', 3, 2026, 53n, 12n],
      ['2026-12-31', 4, 2026, 53n, 12n],
      ['2027-01-01', 5, 2026, 53n, 12n],
      ['2027-01-02', 6, 2026, 53n, 12n],
      ['2027-01-03', 7, 2026, 53n, 12n],
      ['2027-01-04', 1, 2027, 1n, 1n],
    ]);
    // 2024-12-30 already belongs to 2025-W01.
    const years = await report(
      'SELECT iso_year, MIN(d), MAX(d), MAX(iso_week), COUNT(*) ' +
        'FROM dim_date GROUP BY iso_year ORDER BY iso_year');
    const expected = [...new Set(oracle.map(({ isoYear }) => isoYear))]
      .map((year) => {
        const days = oracle.filter(({ isoYear }) => isoYear === year);
        return [year, isoDate(days[0].day), isoDate(days.at(-1).day),
          BigInt(Math.max(...days.map(({ isoWeek }) => isoWeek))),
          BigInt(days.length)];
      });
    assert.deepEqual(years, expected);
    assert.deepEqual(years.slice(0, 2), [
      [2025, '2024-12-30', '2025-12-28', 52n, 364n],
      [2026, '2025-12-29', '2027-01-03', 53n, 371n],
    ]);
  });

  await t.test('start weeks on Monday across year, epoch, and calendar edges', async () => {
    const cases = [
      ["DATE '2027-01-01'", '2026-12-28T00:00:00'],
      ["DATE '1970-01-01'", '1969-12-29T00:00:00'],
      ["DATE '0001-01-01'", '0001-01-01T00:00:00'],
      ["DATE '0001-01-07'", '0001-01-01T00:00:00'],
      ["DATE '9999-12-31'", '9999-12-27T00:00:00'],
      ["DATE '2024-02-29'", '2024-02-26T00:00:00'],
      ["TIMESTAMP '1969-12-31 23:59:59.999999'", '1969-12-29T00:00:00'],
      ["TIMESTAMP '1970-01-05 00:00:00'", '1970-01-05T00:00:00'],
    ];
    for (const [value, expected] of cases) {
      assert.deepEqual(
        await lake.rows(`SELECT DATE_TRUNC('week', ${value})`, retail),
        [[expected]],
        value,
      );
    }
    // Truncation floors pre-epoch instants instead of rounding toward zero.
    // DATE_TRUNC returns TIMESTAMP_LTZ, encoded as UTC text without `Z`.
    assert.deepEqual(
      await lake.rows(
        "SELECT DATE_TRUNC('DD', TIMESTAMP '1969-12-31 12:00:00.5'), " +
          "DATE_TRUNC('MON', DATE '2026-05-17'), " +
          "DATE_TRUNC('yy', DATE '2026-05-17'), " +
          "DATE_TRUNC('quarter', DATE '0001-12-31'), " +
          "DATE_TRUNC('week', TIMESTAMP_LTZ '2027-01-03T23:59:59Z')",
        retail,
      ),
      [['1969-12-31T00:00:00', '2026-05-01T00:00:00', '2026-01-01T00:00:00',
        '0001-10-01T00:00:00', '2026-12-28T00:00:00']],
    );
  });

  await t.test('roll month ends with ADD_MONTHS and INTERVAL arithmetic', async () => {
    const cases = [
      ["ADD_MONTHS(DATE '2026-01-31', 1)", '2026-02-28'],
      ["ADD_MONTHS(DATE '2024-01-31', 1)", '2024-02-29'],
      ["ADD_MONTHS(DATE '2100-01-31', 1)", '2100-02-28'],
      ["ADD_MONTHS(DATE '2000-01-31', 1)", '2000-02-29'],
      ["ADD_MONTHS(DATE '2024-02-29', 12)", '2025-02-28'],
      ["ADD_MONTHS(DATE '2024-02-29', 48)", '2028-02-29'],
      // Spark 3+ no longer snaps a month end to the next month end.
      ["ADD_MONTHS(DATE '2023-02-28', 1)", '2023-03-28'],
      ["ADD_MONTHS(DATE '2026-03-31', -1)", '2026-02-28'],
      // Month arithmetic is not associative.
      ["ADD_MONTHS(ADD_MONTHS(DATE '2026-01-31', 1), 1)", '2026-03-28'],
      ["ADD_MONTHS(DATE '2026-01-31', 2)", '2026-03-31'],
      ["DATE '2026-01-31' + INTERVAL 1 MONTH", '2026-02-28'],
      ["DATE '2024-02-29' + INTERVAL 1 YEAR", '2025-02-28'],
      ["DATE '2024-03-31' - INTERVAL '1' MONTH", '2024-02-29'],
      ["DATE '2026-12-31' + INTERVAL '1-2' YEAR TO MONTH", '2028-02-29'],
      ["DATE_ADD(DATE '2024-02-28', 1)", '2024-02-29'],
      ["DATE_ADD(DATE '2100-02-28', 1)", '2100-03-01'],
    ];
    const rows = await lake.rows(
      `SELECT ${cases.map(([expression]) => expression).join(', ')}`, retail);
    assert.deepEqual(rows, [cases.map(([, expected]) => expected)]);
    // The calendar's month_end column agrees with JavaScript every day,
    // and the last day of every month is its own month end.
    const monthEnds = await report(
      'SELECT cal_year, cal_month, MAX(d), MAX(month_end), ' +
        'COUNT(DISTINCT month_end) FROM dim_date ' +
        "WHERE d < '2027-09-01' GROUP BY cal_year, cal_month " +
        'ORDER BY cal_year, cal_month');
    const months = new Map();
    for (const row of oracle.filter(({ day }) =>
      day < epochDay('2027-09-01'))) {
      months.set(`${row.year}-${row.month}`, row);
    }
    assert.deepEqual(monthEnds, [...months.values()].map((row) => [
      row.year, row.month, isoDate(row.monthEnd), isoDate(row.monthEnd), 1n,
    ]));
    const februaries = monthEnds.filter(([, month]) => month === 2)
      .map(([year, , last]) => [year, last]);
    assert.deepEqual(februaries,
      [[2025, '2025-02-28'], [2026, '2026-02-28'], [2027, '2027-02-28']]);
  });

  await t.test('compare dates with timestamps and strings the Spark way', async () => {
    const [[...flags]] = await lake.rows(
      "SELECT DATE '2026-12-31' = '2026-12-31', " +
        "DATE '2026-12-31' = '2026-12-31T10:00:00', " +
        "DATE '2026-12-31' < '2027-01-01', " +
        "DATE '2026-12-31' = TIMESTAMP '2026-12-31 00:00:00', " +
        "DATE '2026-12-31' < TIMESTAMP '2026-12-31 00:00:01', " +
        "DATE '2026-12-31' IN ('2026-12-31', '2027-01-01'), " +
        "CAST('2026-1-5' AS DATE) = DATE '2026-01-05', " +
        "CAST(' 2026-02-03 ' AS DATE) = DATE '2026-02-03', " +
        "CAST('2026' AS DATE) = DATE '2026-01-01', " +
        "DATEDIFF(TIMESTAMP '2026-12-31 23:59:59', DATE '2026-12-30') = 1",
      retail,
    );
    assert.deepEqual(flags, Array(10).fill(true));
    // Strings select calendar rows without an explicit cast, including
    // through BETWEEN and a typed date parameter.
    assert.deepEqual(
      await lake.rows(
        "SELECT COUNT(*) FROM dim_date WHERE d BETWEEN '2026-12-28' AND " +
          "'2027-01-03' AND d <> $1",
        { ...retail, parameters: [{ $type: 'date', value: '2027-01-01' }] },
      ),
      [[6n]],
    );
    for (const literal of ["'garbage'", "'2026-02-30'", "'2026-13-01'"]) {
      const failure = await lake.sqlFailure(
        `SELECT COUNT(*) FROM dim_date WHERE d = ${literal}`, retail);
      assert.ok(failure.status >= 400 && failure.status < 500, literal);
      assert.equal(failure.error.code, 'CAST_INVALID_INPUT', literal);
    }
    assert.deepEqual(
      await lake.rows(
        "SELECT TRY_CAST('2026-02-30' AS DATE), TRY_CAST('2025-02-29' AS " +
          "DATE), TRY_CAST('2024-02-29' AS DATE)",
        retail,
      ),
      [[null, null, '2024-02-29']],
    );
  });

  await t.test('close 4-4-5 periods with a 53-week fiscal year', async () => {
    await lake.execute(
      'CREATE TABLE sales (sale_id BIGINT NOT NULL, sold_at TIMESTAMP_LTZ ' +
        'NOT NULL, store STRING NOT NULL, amount_cents BIGINT NOT NULL) ' +
        'PARTITIONED BY (months(sold_at))',
      retail,
    );
    await catalog.append({ namespace: ['retail'], name: 'sales' },
      sales.map(({ id, at, store, cents }) => ({
        sale_id: id,
        sold_at: new Date(at),
        store,
        amount_cents: cents,
      })));
    const periods = await report(`
      WITH daily AS (
        SELECT CAST(sold_at AS DATE) AS sale_day, COUNT(*) AS sales,
               SUM(amount_cents) AS cents
        FROM sales GROUP BY CAST(sold_at AS DATE)
      )
      SELECT c.iso_year, c.fiscal_quarter, c.fiscal_period,
             COUNT(*) AS days, COALESCE(SUM(s.sales), 0) AS sales,
             COALESCE(SUM(s.cents), 0) AS cents
      FROM dim_date c
      LEFT JOIN daily s ON s.sale_day = c.d
      WHERE c.iso_year = 2026
      GROUP BY c.iso_year, c.fiscal_quarter, c.fiscal_period
      ORDER BY c.fiscal_period`);
    const byDay = new Map();
    for (const sale of sales) {
      const day = Math.floor(sale.at / dayMs);
      const entry = byDay.get(day) ?? { count: 0n, cents: 0n };
      entry.count += 1n;
      entry.cents += sale.cents;
      byDay.set(day, entry);
    }
    const expected = new Map();
    for (const row of oracle.filter(({ isoYear }) => isoYear === 2026)) {
      const key = row.fiscalPeriod;
      const entry = expected.get(key) ?? [2026, BigInt(row.fiscalQuarter),
        BigInt(row.fiscalPeriod), 0n, 0n, 0n];
      entry[3] += 1n;
      entry[4] += byDay.get(row.day)?.count ?? 0n;
      entry[5] += byDay.get(row.day)?.cents ?? 0n;
      expected.set(key, entry);
    }
    assert.deepEqual(periods, [...expected.values()]);
    // 4-4-5 weeks per quarter, and period 12 absorbs week 53.
    assert.deepEqual(periods.map(([, , , days]) => days),
      [28n, 28n, 35n, 28n, 28n, 35n, 28n, 28n, 35n, 28n, 28n, 42n]);
    const edges = await lake.rows(
      'SELECT s.sale_id, c.iso_year, c.iso_week, c.fiscal_period FROM ' +
        '(SELECT sale_id, CAST(sold_at AS DATE) AS sale_day FROM sales ' +
        'WHERE sale_id > $1) s JOIN dim_date c ON c.d = s.sale_day ' +
        'ORDER BY s.sale_id',
      { ...retail, parameters: [sales.at(-6).id] },
    );
    const last = sales.at(-1).id;
    assert.deepEqual(edges, [
      [last - 4n, 2026, 52n, 12n],
      [last - 3n, 2026, 53n, 12n],
      [last - 2n, 2026, 53n, 12n],
      [last - 1n, 2026, 53n, 12n],
      [last, 2027, 1n, 1n],
    ]);
  });

  await t.test('partition pre-epoch store openings by years, months, and days', async () => {
    // Iceberg Java refuses year, month, and day of one column as redundant
    // partitions, so the TypeScript client creates the same spec.
    const redundant = await lake.sqlFailure(
      'CREATE TABLE openings (store_id INT NOT NULL, opened DATE NOT NULL) ' +
        'PARTITIONED BY (years(opened), months(opened), days(opened))',
      { ...retail, mode: 'execute' },
    );
    assert.equal(redundant.status, 400);
    assert.match(redundant.error.message, /redundant partition/u);
    await catalog.createTable({ namespace: ['retail'], name: 'openings' },
      openingsSchema, { formatVersion: 2, partitionSpec: openingsSpec });
    const openings = ['1969-12-31', '1970-01-01', '1969-01-01', '1968-12-31',
      '1968-02-29', '1900-03-01', '0001-01-01', '9999-12-31'];
    await catalog.append({ namespace: ['retail'], name: 'openings' },
      openings.map((day, index) => ({
        store_id: index + 1,
        opened: epochDay(day),
      })));
    const files = await lake.rows(
      'SELECT file_path, partition FROM retail.openings.files', retail);
    assert.deepEqual(
      await lake.rows(
        'SELECT DISTINCT record_count FROM retail.openings.files', retail),
      [[1n]],
    );
    const ordinal = (day) => {
      const date = utc(epochDay(day));
      return {
        year: date.getUTCFullYear() - 1970,
        month: (date.getUTCFullYear() - 1970) * 12 + date.getUTCMonth(),
      };
    };
    const byPath = files.map(([path, partition]) => {
      const segments = path.split('/').slice(-4, -1);
      return [segments.join('/'), partition.fields];
    }).sort(([left], [right]) => (left < right ? -1 : 1));
    assert.deepEqual(byPath, [...openings].sort().map((day) => [
      `opened_year=${day.slice(0, 4)}/opened_month=${day.slice(0, 7)}/` +
        `opened_day=${day}`,
      {
        opened_year: ordinal(day).year,
        opened_month: ordinal(day).month,
        opened_day: day,
      },
    ]));
    assert.deepEqual(byPath.find(([path]) => path.includes('1969-12-31'))[1],
      { opened_year: -1, opened_month: -1, opened_day: '1969-12-31' });

    // Date predicates prune by the negative ordinals; a timestamp
    // comparison is evaluated per row, so it only has to be correct.
    const cases = [
      ["opened < '1970-01-01'", (day) => day < '1970-01-01'],
      ["opened BETWEEN '1968-01-01' AND '1969-01-01'",
        (day) => day >= '1968-01-01' && day <= '1969-01-01'],
      ["opened >= DATE '0001-01-01' AND opened < DATE '0002-01-01'",
        (day) => day < '0002-01-01'],
      ["opened = '1968-02-29'", (day) => day === '1968-02-29'],
      ["opened > TIMESTAMP '1969-12-31 12:00:00'", (day) => day >= '1970',
        false],
    ];
    for (const [where, matches, prunes = true] of cases) {
      const expected = openings
        .map((day, index) => [index + 1, day])
        .filter(([, day]) => matches(day))
        .map(([id]) => [id]);
      assert.deepEqual(
        await lake.rows(
          `SELECT store_id FROM openings WHERE ${where} ORDER BY store_id`,
          retail,
        ),
        expected,
        where,
      );
      // One row per file: the planned rows are the files read.
      const filesRead = await plannedRows(lake,
        `SELECT store_id FROM openings WHERE ${where}`, retail);
      if (prunes) {
        assert.equal(filesRead, BigInt(expected.length), where);
      }
    }
  });

  await t.test('store and read the first and last representable dates', async () => {
    await lake.execute(
      'CREATE TABLE extremes (id INT NOT NULL, d DATE)', retail);
    await lake.execute(
      "INSERT INTO extremes VALUES (1, DATE '0001-01-01'), " +
        "(2, DATE '9999-12-31'), (3, DATE '1969-12-31'), (4, NULL), " +
        "(5, DATE '0001-01-01' - 1)",
      retail,
    );
    assert.deepEqual(
      await report(
        'SELECT id, d, EXTRACT(YEAR FROM d), EXTRACT(MONTH FROM d), ' +
          'EXTRACT(DAY FROM d) FROM extremes ORDER BY d DESC'),
      [
        [2, '9999-12-31', 9999, 12, 31],
        [3, '1969-12-31', 1969, 12, 31],
        [1, '0001-01-01', 1, 1, 1],
        [5, '0000-12-31', 0, 12, 31],
        [4, null, null, null, null],
      ],
    );
    assert.deepEqual(
      await lake.rows(
        "SELECT DATEDIFF(MAX(d), MIN(d)), MIN(d), MAX(d) FROM extremes " +
          'WHERE id <= 2',
        retail,
      ),
      [[epochDay('9999-12-31') - epochDay('0001-01-01'), '0001-01-01',
        '9999-12-31']],
    );
    const scanned = await collect(catalog.scan(
      { namespace: ['retail'], name: 'extremes' }));
    assert.deepEqual(
      scanned.map(({ id, d }) => [id, d]).sort(([a], [b]) => a - b),
      [[1, -719_162], [2, 2_932_896], [3, -1], [4, null], [5, -719_163]],
    );
    for (const value of ['0001-01-01', '9999-12-31', '0000-12-31']) {
      const rows = await lake.rows(
        'SELECT id FROM extremes WHERE d = $1',
        { ...retail, parameters: [{ $type: 'date', value }] },
      );
      assert.equal(rows.length, 1, value);
    }
    lake.assertNoServerErrors();
  });

  await t.test('send a date past 9999-12-31 back as a parameter', async () => {
    const [[next]] = await lake.rows(
      "SELECT DATE_ADD(DATE '9999-12-31', 1)", retail);
    // java.time's expanded year; the catalog codec writes +010000-01-01.
    assert.equal(next, '+10000-01-01');
    await lake.execute(
      'CREATE TABLE far_future (id INT NOT NULL, d DATE NOT NULL)', retail);
    await lake.execute(
      "INSERT INTO far_future VALUES (6, DATE_ADD(DATE '9999-12-31', 1))",
      retail,
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT id FROM far_future WHERE d = $1',
        { ...retail, parameters: [{ $type: 'date', value: next }] },
      ),
      [[6]],
    );
  });

  await t.test('reproduce the calendar reports in an in-process SQL session', async () => {
    const session = lake.clientSql(catalog, ['retail']);
    for (const { query, rows } of crossChecks) {
      const result = await session.query(query);
      assert.deepEqual(normalizeSqlRows(result.rows), rows, query);
    }
    lake.assertNoServerErrors();
  });
});
