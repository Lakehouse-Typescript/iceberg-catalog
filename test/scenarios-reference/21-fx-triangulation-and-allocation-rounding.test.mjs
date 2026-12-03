// Reference port of test/scenarios/21-fx-triangulation-and-allocation-
// rounding.test.mjs on Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs from the TypeScript-trio scenario: SQL runs on Spark SQL
// (ANSI mode) through the reference shim, so result types use Spark's names
// (`bigint`, not `long`), a CTAS reports no `status`, and overflow errors
// carry Spark's error classes and SQLSTATEs instead of the catalog's
// codec codes (the HTTP status of a rejected statement is the shim's
// mapping, so only a client error is required). The AVG oracle was wrong:
// Spark divides the DECIMAL(38,18) sum at the result scale 22 (verified on
// Spark 4.1.4), so the port expects the exact quotient. The in-process
// iceberg-sql session now replays the Spark reports on the Polaris tables.
//
// A treasury team settles card payments captured in USD into five payout
// currencies whose minor units differ (JPY 0, USD 2, BHD and KWD 3, CLF 4).
// Vendor FX rates arrive as DECIMAL(38,18). The team triangulates EUR→JPY
// through USD and compares it with the vendor's direct cross rate, converts
// payments with Spark's decimal precision rules (which silently round a
// DECIMAL(38,18) product to six places before the payout rounding, so a
// value can be rounded twice), measures how far the sum of rounded lines
// drifts from the rounded sum, and splits invoice totals across lines with
// the largest-remainder method so every minor unit reconciles, refunds
// included. Every figure is recomputed with BigInt; overflow must raise an
// error instead of wrapping or turning into a silent NULL.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  epochDay,
  isoDate,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const treasury = { namespace: ['treasury'] };
const rateScale = 18;
const minorUnits = { USD: 2, JPY: 0, BHD: 3, KWD: 3, CLF: 4 };
const payoutCurrencies = Object.keys(minorUnits);
const firstDay = epochDay('2026-11-01');
const dayCount = 30;
// A crafted day whose rates sit just below a rounding boundary.
const trapDay = epochDay('2026-12-01');
const maxRate = '99999999999999999999.999999999999999999';

/** Formats a scaled BigInt as an exact decimal string. */
function decimal(value, scale) {
  const sign = value < 0n ? '-' : '';
  const digits = (value < 0n ? -value : value)
    .toString()
    .padStart(scale + 1, '0');
  return scale === 0
    ? `${sign}${digits}`
    : `${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

/** Rescales with ROUND_HALF_UP (ties away from zero), Spark's rule. */
function roundHalfUp(value, fromScale, toScale) {
  if (toScale >= fromScale) {
    return value * 10n ** BigInt(toScale - fromScale);
  }
  const divisor = 10n ** BigInt(fromScale - toScale);
  const absolute = value < 0n ? -value : value;
  const rounded = (absolute + divisor / 2n) / divisor;
  return value < 0n ? -rounded : rounded;
}

/** Divides two scaled integers and rounds the quotient half up. */
function divideHalfUp(numerator, denominator) {
  const negative = (numerator < 0n) !== (denominator < 0n);
  const top = numerator < 0n ? -numerator : numerator;
  const bottom = denominator < 0n ? -denominator : denominator;
  const quotient = (top * 2n + bottom) / (bottom * 2n);
  return negative ? -quotient : quotient;
}

const rate = (whole, random) => BigInt(whole) * 10n ** 18n +
  BigInt(random.integer(0, 999_999)) * 10n ** 12n +
  BigInt(random.integer(0, 999_999)) * 10n ** 6n +
  BigInt(random.integer(0, 999_999));

function generateRates() {
  const random = seededRandom(20261101);
  const rates = [];
  const push = (day, base, quote, value) =>
    rates.push({ day, base, quote, value });
  for (let offset = 0; offset < dayCount; offset += 1) {
    const day = firstDay + offset;
    const eurUsd = rate(1, random) + 50_000_000_000_000_000n;
    const usdJpy = rate(random.integer(140, 159), random);
    // The vendor quotes its own cross rate with a small spread.
    const direct = roundHalfUp(eurUsd * usdJpy, 36, rateScale) +
      BigInt(random.integer(-5_000, 5_000)) * 10n ** 9n;
    push(day, 'EUR', 'USD', eurUsd);
    push(day, 'USD', 'JPY', usdJpy);
    push(day, 'EUR', 'JPY', direct);
    push(day, 'USD', 'USD', 10n ** 18n);
    push(day, 'USD', 'BHD', 376_000_000_000_000_000n);
    push(day, 'USD', 'KWD', rate(0, random) % 10n ** 16n +
      300_000_000_000_000_000n);
    push(day, 'USD', 'CLF', rate(0, random) % 10n ** 15n +
      25_000_000_000_000_000n);
  }
  // 1.00 USD lands at 150.4999996 JPY: six-place rounding turns it into a
  // tie that rounds up. KWD and BHD carry exact ties at the third decimal.
  push(trapDay, 'USD', 'JPY', 150_499_999_600_000_000_000n);
  push(trapDay, 'USD', 'KWD', 307_499_999_600_000_000n);
  push(trapDay, 'USD', 'BHD', 375_500_000_000_000_000n);
  push(trapDay, 'USD', 'CLF', 26_123_456_789_012_346n);
  push(trapDay, 'USD', 'USD', 10n ** 18n);
  return rates;
}

function generatePayments() {
  const random = seededRandom(4242);
  const payments = [];
  for (let index = 0; index < 3_000; index += 1) {
    const refund = random.chance(0.12);
    const cents = BigInt(random.integer(1, 2_500_000));
    payments.push({
      id: BigInt(index + 1),
      day: firstDay + random.integer(0, dayCount - 1),
      cents: refund ? -cents : cents,
      target: random.pick(payoutCurrencies),
    });
  }
  const traps = [
    [100n, 'JPY'], [-100n, 'JPY'], [100n, 'KWD'], [-100n, 'KWD'],
    [100n, 'BHD'], [-100n, 'BHD'], [12_345n, 'CLF'], [-1n, 'USD'],
  ];
  traps.forEach(([cents, target], index) => payments.push({
    id: BigInt(900_001 + index), day: trapDay, cents, target,
  }));
  return payments;
}

function generateInvoices() {
  const random = seededRandom(777);
  const currencies = ['USD', 'JPY', 'KWD', 'CLF'];
  const invoices = [
    // Equal thirds and their refund mirror: the extra minor unit goes to
    // the first line on the tie.
    { id: 1n, currency: 'USD', minor: 10_000n, weights: [1, 1, 1] },
    { id: 2n, currency: 'USD', minor: -10_000n, weights: [1, 1, 1] },
    { id: 3n, currency: 'USD', minor: 1n, weights: [1, 1, 1] },
    { id: 4n, currency: 'JPY', minor: 0n, weights: [5, 3] },
    { id: 5n, currency: 'KWD', minor: -2n, weights: [1, 1, 1, 1, 1] },
    { id: 6n, currency: 'CLF', minor: 99_999n, weights: [7, 0, 3] },
  ];
  for (let id = 7; id <= 60; id += 1) {
    const amount = BigInt(random.integer(1, 5_000_000));
    invoices.push({
      id: BigInt(id),
      currency: random.pick(currencies),
      minor: random.chance(0.2) ? -amount : amount,
      weights: Array.from({ length: random.integer(1, 7) }, () =>
        random.integer(1, 9)),
    });
  }
  return invoices;
}

/** Largest-remainder allocation, ties broken by line number. */
function allocate(minor, weights) {
  const sign = minor < 0n ? -1n : 1n;
  const total = minor < 0n ? -minor : minor;
  const weightSum = BigInt(weights.reduce((sum, weight) => sum + weight, 0));
  const shares = weights.map((weight, index) => ({
    line: index + 1,
    floor: total * BigInt(weight) / weightSum,
    remainder: total * BigInt(weight) % weightSum,
  }));
  let leftover = total - shares.reduce((sum, { floor }) => sum + floor, 0n);
  const order = [...shares].sort((left, right) =>
    (left.remainder === right.remainder
      ? left.line - right.line
      : Number(right.remainder - left.remainder)));
  for (const share of order) {
    if (leftover === 0n) {
      break;
    }
    share.floor += 1n;
    leftover -= 1n;
  }
  return shares.map(({ floor }) => sign * floor);
}

const conversionQuery = `
  WITH converted AS (
    SELECT p.payment_id, p.target, p.amount_usd * r.rate AS raw
    FROM payments p
    JOIN fx_rates r
      ON r.rate_date = p.pay_date AND r.base = 'USD' AND r.quote = p.target
  )
  SELECT payment_id, target, raw,
         CASE target
           WHEN 'JPY' THEN ROUND(raw, 0)
           WHEN 'USD' THEN ROUND(raw, 2)
           WHEN 'BHD' THEN ROUND(raw, 3)
           WHEN 'KWD' THEN ROUND(raw, 3)
           ELSE ROUND(raw, 4)
         END AS settled
  FROM converted
  ORDER BY payment_id`;

const triangulationQuery = `
  SELECT e.rate_date, e.rate * j.rate AS triangulated, x.rate AS direct,
         e.rate * j.rate - x.rate AS gap,
         CAST(e.rate AS DECIMAL(19,18)) * CAST(j.rate AS DECIMAL(21,18))
           AS narrowed
  FROM fx_rates e
  JOIN fx_rates j
    ON j.rate_date = e.rate_date AND j.base = 'USD' AND j.quote = 'JPY'
  JOIN fx_rates x
    ON x.rate_date = e.rate_date AND x.base = 'EUR' AND x.quote = 'JPY'
  WHERE e.base = 'EUR' AND e.quote = 'USD'
  ORDER BY e.rate_date`;

const allocationQuery = `
  WITH lines AS (
    SELECT l.invoice_id, l.line_no, l.weight, m.unit,
           CASE WHEN i.total < 0 THEN -1 ELSE 1 END AS direction,
           CAST(ABS(i.total) * m.factor AS BIGINT) AS minor,
           SUM(l.weight) OVER (PARTITION BY l.invoice_id) AS weight_sum
    FROM invoice_lines l
    JOIN invoices i ON i.invoice_id = l.invoice_id
    JOIN minor_units m ON m.currency = i.currency
  ), shares AS (
    SELECT invoice_id, line_no, direction, unit, minor,
           minor * weight DIV weight_sum AS floor_minor,
           minor * weight % weight_sum AS remainder
    FROM lines
  ), ranked AS (
    SELECT invoice_id, line_no, direction, unit, floor_minor,
           minor - SUM(floor_minor) OVER (PARTITION BY invoice_id)
             AS leftover,
           ROW_NUMBER() OVER (PARTITION BY invoice_id
                              ORDER BY remainder DESC, line_no) AS place
    FROM shares
  )
  SELECT invoice_id, line_no,
         direction * (floor_minor + CASE WHEN place <= leftover THEN 1
                                         ELSE 0 END) * unit AS allocated
  FROM ranked`;

test('21 FX triangulation, minor-unit rounding, and largest-remainder allocation', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const rates = generateRates();
  const payments = generatePayments();
  const invoices = generateInvoices();
  const rateOf = new Map(rates.map(({ day, base, quote, value }) =>
    [`${day}:${base}:${quote}`, value]));
  const positions = [];
  const crossChecks = [];
  const report = async (query) => {
    const result = await lake.query(query, treasury);
    crossChecks.push({ query, rows: result.rows });
    return result;
  };

  /** Spark's conversion: the product is rounded to six places first. */
  const expectedConversion = (payment) => {
    const product = payment.cents *
      rateOf.get(`${payment.day}:USD:${payment.target}`);
    const raw = roundHalfUp(product, 2 + rateScale, 6);
    const settled = roundHalfUp(raw, 6, minorUnits[payment.target]);
    return { product, raw, settled };
  };

  await t.test('publish 18-digit FX rates and read every digit back', async () => {
    await catalog.createNamespace(['treasury'], { owner: 'treasury-ops' });
    await lake.execute(
      'CREATE TABLE fx_rates (rate_date DATE NOT NULL, base STRING NOT ' +
        'NULL, quote STRING NOT NULL, rate DECIMAL(38,18) NOT NULL) ' +
        'PARTITIONED BY (months(rate_date))',
      treasury,
    );
    await lake.execute(
      'CREATE TABLE payments (payment_id BIGINT NOT NULL, pay_date DATE ' +
        'NOT NULL, amount_usd DECIMAL(18,2) NOT NULL, target STRING NOT NULL)',
      treasury,
    );
    await catalog.append({ namespace: ['treasury'], name: 'fx_rates' },
      rates.map(({ day, base, quote, value }) => ({
        rate_date: day,
        base,
        quote,
        rate: decimal(value, rateScale),
      })));
    await catalog.append({ namespace: ['treasury'], name: 'payments' },
      payments.map(({ id, day, cents, target }) => ({
        payment_id: id,
        pay_date: day,
        amount_usd: decimal(cents, 2),
        target,
      })));
    const { types, rows } = await lake.query(
      'SELECT rate_date, base, quote, rate FROM fx_rates ' +
        'ORDER BY rate_date, base, quote',
      treasury,
    );
    assert.deepEqual(types, ['date', 'string', 'string', 'decimal(38,18)']);
    const expected = rates
      .map(({ day, base, quote, value }) =>
        [isoDate(day), base, quote, decimal(value, rateScale)])
      .sort((left, right) => (left.join() < right.join() ? -1 : 1));
    assert.deepEqual(rows, expected);
    // The full 38-digit range survives a cast and a typed parameter.
    assert.deepEqual(
      await lake.rows(
        `SELECT CAST('${maxRate}' AS DECIMAL(38,18)) = $1`,
        { ...treasury, parameters: [{ $type: 'decimal', value: maxRate }] },
      ),
      [[true]],
    );
  });

  await t.test('triangulate EUR to JPY through USD at Spark result precision', async () => {
    const { types, rows } = await report(triangulationQuery);
    // DECIMAL(38,18) * DECIMAL(38,18) needs 77 digits; Spark keeps 32
    // integer digits and only six decimals. Narrower operands keep 33.
    assert.deepEqual(types, ['date', 'decimal(38,6)', 'decimal(38,18)',
      'decimal(38,6)', 'decimal(38,33)']);
    const expected = [];
    for (let offset = 0; offset < dayCount; offset += 1) {
      const day = firstDay + offset;
      const product = rateOf.get(`${day}:EUR:USD`) *
        rateOf.get(`${day}:USD:JPY`);
      const triangulated = roundHalfUp(product, 36, 6);
      const direct = rateOf.get(`${day}:EUR:JPY`);
      const gap = roundHalfUp(triangulated * 10n ** 12n - direct, 18, 6);
      expected.push([
        isoDate(day),
        decimal(triangulated, 6),
        decimal(direct, rateScale),
        decimal(gap, 6),
        decimal(roundHalfUp(product, 36, 33), 33),
      ]);
    }
    assert.deepEqual(rows, expected);
    assert.ok(expected.some(([, , , gap]) => gap !== '0.000000'),
      'the vendor spread never showed up');
  });

  await t.test('settle payments in each currency minor unit after Spark double rounding', async () => {
    const { types, rows } = await report(conversionQuery);
    // CASE widens the ROUND results: 33 integer digits and four decimals.
    assert.deepEqual(types, ['bigint', 'string', 'decimal(38,6)',
      'decimal(37,4)']);
    const expected = [...payments]
      .sort((left, right) => Number(left.id - right.id))
      .map((payment) => {
        const { raw, settled } = expectedConversion(payment);
        return [
          payment.id,
          payment.target,
          decimal(raw, 6),
          decimal(roundHalfUp(settled, minorUnits[payment.target], 4), 4),
        ];
      });
    assert.deepEqual(rows, expected);

    const traps = new Map(rows
      .filter(([id]) => id > 900_000n)
      .map(([id, target, , settled]) => [`${id}:${target}`, settled]));
    // 150.4999996 rounds to 150.500000 first, so the yen rounds up; the
    // exact product would have rounded down to 150.
    assert.equal(traps.get('900001:JPY'), '151.0000');
    assert.equal(traps.get('900002:JPY'), '-151.0000');
    assert.equal(traps.get('900003:KWD'), '0.3080');
    assert.equal(traps.get('900004:KWD'), '-0.3080');
    // 0.3755 BHD is an exact tie: half up means away from zero.
    assert.equal(traps.get('900005:BHD'), '0.3760');
    assert.equal(traps.get('900006:BHD'), '-0.3760');
    assert.equal(traps.get('900007:CLF'), '3.2249');
    assert.equal(traps.get('900008:USD'), '-0.0100');

    // Narrowing the operands keeps the exact product, so the payout is
    // rounded once.
    const exact = await lake.rows(
      'SELECT p.payment_id, ROUND(CAST(p.amount_usd AS DECIMAL(12,2)) * ' +
        'CAST(r.rate AS DECIMAL(24,18)), 0) FROM payments p JOIN fx_rates r ' +
        "ON r.rate_date = p.pay_date AND r.base = 'USD' AND " +
        "r.quote = p.target WHERE p.target = 'JPY' AND p.pay_date = $1 " +
        'ORDER BY p.payment_id',
      { ...treasury, parameters: [{ $type: 'date', value: isoDate(trapDay) }] },
    );
    assert.deepEqual(exact, [[900_001n, '150'], [900_002n, '-150']]);
  });

  await t.test('measure the drift between the sum of rounded and the rounded sum', async () => {
    const { types, rows } = await report(`
      WITH converted AS (
        SELECT p.pay_date, p.amount_usd * r.rate AS raw
        FROM payments p
        JOIN fx_rates r ON r.rate_date = p.pay_date AND r.base = 'USD'
         AND r.quote = p.target
        WHERE p.target = 'JPY'
      )
      SELECT pay_date, COUNT(*), SUM(ROUND(raw, 0)) AS line_total,
             ROUND(SUM(raw), 0) AS rounded_total,
             SUM(ROUND(raw, 0)) - ROUND(SUM(raw), 0) AS drift
      FROM converted GROUP BY pay_date ORDER BY pay_date`);
    assert.deepEqual(types, ['date', 'bigint', 'decimal(38,0)',
      'decimal(33,0)', 'decimal(38,0)']);
    const days = new Map();
    for (const payment of payments) {
      if (payment.target !== 'JPY') {
        continue;
      }
      const { raw, settled } = expectedConversion(payment);
      const day = days.get(payment.day) ??
        { count: 0n, lines: 0n, raw: 0n };
      day.count += 1n;
      day.lines += settled;
      day.raw += raw;
      days.set(payment.day, day);
    }
    const expected = [...days.entries()]
      .sort(([left], [right]) => left - right)
      .map(([day, { count, lines, raw }]) => {
        const rounded = roundHalfUp(raw, 6, 0);
        return [isoDate(day), count, decimal(lines, 0), decimal(rounded, 0),
          decimal(lines - rounded, 0)];
      });
    assert.deepEqual(rows, expected);
    const drift = expected.reduce((sum, row) => sum + BigInt(row[4]), 0n);
    assert.ok(expected.some((row) => row[4] !== '0'),
      'rounding each line never drifted from the rounded total');
    assert.equal(
      rows.reduce((sum, row) => sum + BigInt(row[4]), 0n),
      drift,
    );
  });

  await t.test('allocate invoice totals with the largest remainder so every minor unit reconciles', async () => {
    await lake.execute(
      'CREATE TABLE minor_units (currency STRING NOT NULL, ' +
        'factor DECIMAL(5,0) NOT NULL, unit DECIMAL(5,4) NOT NULL)',
      treasury,
    );
    await lake.execute(
      "INSERT INTO minor_units VALUES ('USD', 100, 0.01), " +
        "('JPY', 1, 1), ('KWD', 1000, 0.001), ('CLF', 10000, 0.0001)",
      treasury,
    );
    await lake.execute(
      'CREATE TABLE invoices (invoice_id BIGINT NOT NULL, ' +
        'currency STRING NOT NULL, total DECIMAL(18,4) NOT NULL)',
      treasury,
    );
    await lake.execute(
      'CREATE TABLE invoice_lines (invoice_id BIGINT NOT NULL, ' +
        'line_no INT NOT NULL, weight INT NOT NULL)',
      treasury,
    );
    const exponent = { USD: 2, JPY: 0, KWD: 3, CLF: 4 };
    await catalog.append({ namespace: ['treasury'], name: 'invoices' },
      invoices.map(({ id, currency, minor }) => ({
        invoice_id: id,
        currency,
        total: decimal(roundHalfUp(minor, exponent[currency], 4), 4),
      })));
    await catalog.append({ namespace: ['treasury'], name: 'invoice_lines' },
      invoices.flatMap(({ id, weights }) => weights.map((weight, index) => ({
        invoice_id: id,
        line_no: index + 1,
        weight,
      }))));

    // Spark reports no status for a CTAS; execute() requires success.
    await lake.execute(
      `CREATE TABLE allocations AS ${allocationQuery}`, treasury);
    const { types, rows } = await report(
      'SELECT invoice_id, line_no, allocated FROM allocations ' +
        'ORDER BY invoice_id, line_no');
    assert.deepEqual(types, ['bigint', 'int', 'decimal(26,4)']);
    const expected = invoices.flatMap(({ id, currency, minor, weights }) =>
      allocate(minor, weights).map((share, index) => [
        id,
        index + 1,
        decimal(roundHalfUp(share, exponent[currency], 4), 4),
      ]));
    assert.deepEqual(rows, expected);
    assert.deepEqual(rows.filter(([id]) => id <= 3n), [
      [1n, 1, '33.3400'], [1n, 2, '33.3300'], [1n, 3, '33.3300'],
      [2n, 1, '-33.3400'], [2n, 2, '-33.3300'], [2n, 3, '-33.3300'],
      [3n, 1, '0.0100'], [3n, 2, '0.0000'], [3n, 3, '0.0000'],
    ]);

    const unbalanced = await lake.rows(
      'SELECT a.invoice_id FROM allocations a JOIN invoices i ' +
        'ON i.invoice_id = a.invoice_id GROUP BY a.invoice_id, i.total ' +
        'HAVING SUM(a.allocated) <> i.total',
      treasury,
    );
    assert.deepEqual(unbalanced, []);
    // A naive split rounds each share and loses or invents minor units.
    const [[naiveBroken]] = await lake.rows(`
      SELECT COUNT(*) FROM (
        SELECT i.invoice_id
        FROM invoice_lines l JOIN invoices i ON i.invoice_id = l.invoice_id
        JOIN (SELECT invoice_id, SUM(weight) AS weight_sum
              FROM invoice_lines GROUP BY invoice_id) w
          ON w.invoice_id = l.invoice_id
        WHERE i.currency = 'USD'
        GROUP BY i.invoice_id, i.total
        HAVING SUM(ROUND(i.total * l.weight / w.weight_sum, 2)) <> i.total
      ) broken`, treasury);
    // DECIMAL(29,4) / BIGINT is DECIMAL(38,13) in Spark: the share is
    // rounded at 13 places, then ROUND takes it to cents.
    const naiveExpected = invoices.filter(({ currency, minor, weights }) => {
      if (currency !== 'USD') {
        return false;
      }
      const sum = BigInt(weights.reduce((total, weight) => total + weight, 0));
      const rounded = weights.reduce((total, weight) => total + roundHalfUp(
        divideHalfUp(minor * 100n * BigInt(weight) * 10n ** 9n, sum), 13, 2),
      0n);
      return rounded !== minor;
    }).length;
    assert.equal(naiveBroken, BigInt(naiveExpected));
    assert.ok(naiveExpected > 0, 'naive rounding happened to reconcile');
  });

  await t.test('derive Spark result types at the 38-digit edge', async () => {
    const tiny = '0.000000000000000005';
    const probes = [
      [`CAST('1.000000000000000001' AS DECIMAL(38,18)) * ` +
        `CAST('1.000000000000000001' AS DECIMAL(38,18))`,
      'decimal(38,6)', '1.000000'],
      [`CAST('${maxRate}' AS DECIMAL(38,18)) * CAST(1 AS DECIMAL(38,18))`,
        'decimal(38,6)', '100000000000000000000.000000'],
      ['CAST(-2 AS DECIMAL(38,18)) / CAST(3 AS DECIMAL(38,18))',
        'decimal(38,6)', '-0.666667'],
      // Adding two DECIMAL(38,18) values keeps 17 decimals in Spark.
      [`CAST('${tiny}' AS DECIMAL(38,18)) + CAST(0 AS DECIMAL(38,18))`,
        'decimal(38,17)', '0.00000000000000001'],
      [`CAST('-${tiny}' AS DECIMAL(38,18)) - CAST(0 AS DECIMAL(38,18))`,
        'decimal(38,17)', '-0.00000000000000001'],
      [`CAST('${maxRate}' AS DECIMAL(38,18)) + ` +
        `CAST('0.000000000000000001' AS DECIMAL(38,18))`,
      'decimal(38,17)', '100000000000000000000.00000000000000000'],
      ['CAST(10 AS DECIMAL(10,2)) / CAST(3 AS DECIMAL(3,0))',
        'decimal(14,6)', '3.333333'],
      ['CAST(1 AS DECIMAL(10,2)) / CAST(3 AS DECIMAL(10,2))',
        'decimal(23,13)', '0.3333333333333'],
      ["CAST('12.345' AS DECIMAL(38,18)) % CAST('0.1' AS DECIMAL(5,4))",
        'decimal(19,18)', '0.045000000000000000'],
      ["CAST('-7.5' AS DECIMAL(4,1)) % 2", 'decimal(2,1)', '-1.5'],
      ['CAST(1 AS DECIMAL(38,37)) * 10', 'decimal(38,34)',
        `10.${'0'.repeat(34)}`],
      ['ROUND(CAST(1234.5678 AS DECIMAL(8,4)), -2)', 'decimal(5,0)', '1200'],
      ['CAST(-1234 AS DECIMAL(18,0)) * 0.01', 'decimal(21,2)', '-12.34'],
    ];
    for (const [expression, type, value] of probes) {
      const { types, rows } = await lake.query(
        `SELECT ${expression}`, treasury);
      assert.deepEqual([types[0], rows[0][0]], [type, value], expression);
    }
  });

  await t.test('raise errors at decimal overflow instead of wrapping or nulling', async () => {
    // Spark's error class for each overflow; all carry SQLSTATE 22003
    // (numeric value out of range), the catalog's NUMERIC_OUT_OF_RANGE.
    const valueOutOfRange = 'NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION';
    const overflows = [
      [`CAST('${maxRate}' AS DECIMAL(38,18)) * ` +
        `CAST('${maxRate}' AS DECIMAL(38,18))`, valueOutOfRange],
      ["CAST(CAST('123.456' AS DECIMAL(10,3)) AS DECIMAL(4,2))",
        valueOutOfRange],
      ["CAST('-99.995' AS DECIMAL(4,2))", valueOutOfRange],
      ['CAST(CAST(99999999999999999999 AS DECIMAL(20,0)) AS BIGINT)',
        'CAST_OVERFLOW'],
      ["CAST('1e40' AS DECIMAL(38,0))", 'NUMERIC_OUT_OF_SUPPORTED_RANGE'],
      ['SELECT SUM(rate * rate) FROM fx_rates', valueOutOfRange],
    ];
    await lake.execute(
      "INSERT INTO fx_rates VALUES (DATE '2026-12-31', 'XXX', 'YYY', " +
        `CAST('${maxRate}' AS DECIMAL(38,18)))`,
      treasury,
    );
    for (const [expression, code] of overflows) {
      const query = expression.startsWith('SELECT')
        ? expression
        : `SELECT ${expression}`;
      const failure = await lake.sqlFailure(query, treasury);
      assert.ok(failure.status >= 400 && failure.status < 500, query);
      assert.equal(failure.error.code, code, query);
      assert.match(failure.error.message, /SQLSTATE: 22003/u, query);
    }
    await lake.execute("DELETE FROM fx_rates WHERE base = 'XXX'", treasury);
    // TRY_CAST and try_divide are the only paths that may yield NULL.
    assert.deepEqual(
      await lake.rows(
        "SELECT TRY_CAST(CAST('123.456' AS DECIMAL(10,3)) AS DECIMAL(4,2)), " +
          "TRY_CAST('1e40' AS DECIMAL(38,0)), TRY_CAST('n/a' AS " +
          'DECIMAL(10,2)), try_divide(CAST(1 AS DECIMAL(10,2)), 0)',
        treasury,
      ),
      [[null, null, null, null]],
    );
    const zero = await lake.sqlFailure(
      'SELECT amount_usd / (amount_usd - amount_usd) FROM payments',
      treasury,
    );
    assert.ok(zero.status >= 400 && zero.status < 500);
    assert.equal(zero.error.code, 'DIVIDE_BY_ZERO');
    assert.match(zero.error.message, /SQLSTATE: 22012/u);
    const malformed = await lake.sqlFailure(
      "SELECT CAST('12,50' AS DECIMAL(10,2))", treasury);
    assert.ok(malformed.status >= 400 && malformed.status < 500);
    assert.equal(malformed.error.code, 'CAST_INVALID_INPUT');
    lake.assertNoServerErrors();
  });

  await t.test('aggregate five thousand DECIMAL(38,18) positions exactly', async () => {
    const random = seededRandom(5_000);
    const desks = ['fx-emea', 'fx-apac', 'fx-amer', 'rates', 'treasury'];
    for (let index = 0; index < 5_000; index += 1) {
      const whole = BigInt(random.integer(0, 999_999_999));
      const fraction = (BigInt(random.integer(0, 999_999_999)) *
        1_000_000_000n) + BigInt(random.integer(0, 999_999_999));
      const value = whole * 10n ** 18n + fraction;
      positions.push({
        id: BigInt(index + 1),
        desk: random.pick(desks),
        quantity: random.chance(0.4) ? -value : value,
      });
    }
    await lake.execute(
      'CREATE TABLE positions (position_id BIGINT NOT NULL, desk STRING ' +
        'NOT NULL, quantity DECIMAL(38,18) NOT NULL)',
      treasury,
    );
    // Three appends so the aggregate merges several files.
    for (const slice of [positions.slice(0, 1_700),
      positions.slice(1_700, 3_300), positions.slice(3_300)]) {
      await catalog.append({ namespace: ['treasury'], name: 'positions' },
        slice.map(({ id, desk, quantity }) => ({
          position_id: id,
          desk,
          quantity: decimal(quantity, rateScale),
        })));
    }
    const { types, rows } = await report(
      'SELECT desk, COUNT(*), SUM(quantity), MIN(quantity), MAX(quantity) ' +
        'FROM positions GROUP BY desk ORDER BY desk');
    assert.deepEqual(types, ['string', 'bigint', 'decimal(38,18)',
      'decimal(38,18)', 'decimal(38,18)']);
    const expected = desks.slice().sort().map((desk) => {
      const values = positions.filter((row) => row.desk === desk)
        .map(({ quantity }) => quantity);
      const sum = values.reduce((total, value) => total + value, 0n);
      const min = values.reduce((low, value) => (value < low ? value : low));
      const max = values.reduce((high, value) =>
        (value > high ? value : high));
      return [desk, BigInt(values.length), decimal(sum, rateScale),
        decimal(min, rateScale), decimal(max, rateScale)];
    });
    assert.deepEqual(rows, expected);
    const total = positions.reduce((sum, { quantity }) => sum + quantity, 0n);
    // A running total over all 5,000 rows ends at the grand total.
    assert.deepEqual(
      await lake.rows(
        'SELECT running FROM (SELECT position_id, SUM(quantity) OVER ' +
          '(ORDER BY position_id ROWS BETWEEN UNBOUNDED PRECEDING AND ' +
          'CURRENT ROW) AS running FROM positions) w ' +
          'WHERE position_id = 5000',
        treasury,
      ),
      [[decimal(total, rateScale)]],
    );
    const average = await lake.query(
      'SELECT AVG(quantity) FROM positions', treasury);
    assert.deepEqual(average.types, ['decimal(38,22)']);
  });

  await t.test('average DECIMAL(38,18) positions the way Spark does', async () => {
    // ORACLE FIX: the original expected the quotient rounded at scale 18
    // and padded to 22. Spark 4.1.4 divides the sum by the count at the
    // result scale 22 (half up), so every digit is significant.
    const total = positions.reduce((sum, { quantity }) => sum + quantity, 0n);
    const spark = divideHalfUp(total * 10_000n, BigInt(positions.length));
    assert.deepEqual(
      await lake.rows('SELECT AVG(quantity) FROM positions', treasury),
      [[decimal(spark, 22)]],
    );
    assert.deepEqual(
      await lake.rows(
        "SELECT AVG(x) FROM VALUES (CAST('0.000000000000000001' AS " +
          'DECIMAL(38,18))), (CAST(0 AS DECIMAL(38,18))) AS v(x)',
        treasury,
      ),
      [['0.0000000000000000005000']],
    );
    // A repeating quotient fills all 22 places.
    assert.deepEqual(
      await lake.rows(
        'SELECT AVG(x) FROM VALUES (CAST(1 AS DECIMAL(38,18))), ' +
          '(CAST(0 AS DECIMAL(38,18))), (CAST(0 AS DECIMAL(38,18))) AS v(x)',
        treasury,
      ),
      [['0.3333333333333333333333']],
    );
  });

  await t.test('divide safely with try_divide at the declared decimal scale', async () => {
    const { types, rows } = await lake.query(
      'SELECT try_divide(CAST(1 AS DECIMAL(10,2)), ' +
        'CAST(3 AS DECIMAL(10,2))), ' +
        'CAST(1 AS DECIMAL(10,2)) / CAST(3 AS DECIMAL(10,2))',
      treasury,
    );
    assert.deepEqual(types, ['decimal(23,13)', 'decimal(23,13)']);
    assert.deepEqual(rows, [['0.3333333333333', '0.3333333333333']]);
    // Splitting every payment three ways must agree with plain division.
    const [[disagreements]] = await lake.rows(
      'SELECT COUNT_IF(try_divide(amount_usd, CAST(3 AS DECIMAL(18,2))) ' +
        '<> amount_usd / CAST(3 AS DECIMAL(18,2))) FROM payments',
      treasury,
    );
    assert.equal(disagreements, 0n);
  });

  await t.test('reproduce the treasury reports in an in-process SQL session', async () => {
    const session = lake.clientSql(catalog, ['treasury']);
    for (const { query, rows } of crossChecks) {
      const result = await session.query(query);
      assert.deepEqual(normalizeSqlRows(result.rows), rows, query);
    }
    lake.assertNoServerErrors();
  });
});
