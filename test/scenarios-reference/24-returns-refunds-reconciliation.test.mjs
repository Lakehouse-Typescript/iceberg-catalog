// Reference port of test/scenarios/24-returns-refunds-
// reconciliation.test.mjs on Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs: every report runs on Spark SQL and is replayed in an
// in-process iceberg-sql session over the same Polaris tables (as the
// original does against the catalog's SQL route). Spark reports no write
// summary for MERGE, and metadata tables need the namespace-qualified
// name. Everything else, including the cardinality-violation check, runs
// unchanged.
//
// Finance closes November 2026. Orders are captured in USD and EUR;
// customers receive partial refunds, full refunds, returns that exceed the
// sale (shipping refunded on top), chargebacks, refunds paid in another
// currency, and a voided refund that the source system writes as -0.00.
// The payment service provider (PSP) sends a settlement file with exact
// duplicate lines, fee lines without an order, malformed lines without any
// key, a capture for an order the ledger never saw, and a few amounts that
// are off by a cent. The team reconciles the PSP against the order ledger
// with a FULL OUTER JOIN where NULL keys exist on both sides, applies the
// file (and its re-delivery) idempotently with MERGE, rolls refunds up with
// GROUPING SETS, and closes the month with a tag only once every keyed
// order balances to the cent. Every figure is recomputed with BigInt.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const finance = { namespace: ['finance'] };
const ratesE8 = { USD: 100_000_000n, EUR: 108_530_000n };
const novemberStart = Date.UTC(2026, 10, 1);
const fileId = 'psp-2026-11-30';

/** Rescales with ROUND_HALF_UP (ties away from zero), Spark's rule. */
function roundHalfUp(value, fromScale, toScale) {
  const divisor = 10n ** BigInt(fromScale - toScale);
  const absolute = value < 0n ? -value : value;
  const rounded = (absolute + divisor / 2n) / divisor;
  return value < 0n ? -rounded : rounded;
}

/** ROUND(amount * usd_rate, 2) with a DECIMAL(18,8) rate. */
const toUsd = (cents, currency) =>
  roundHalfUp(cents * ratesE8[currency], 10, 2);

function generateBooks() {
  const random = seededRandom(20261130);
  const orders = [];
  const refunds = [];
  let refundId = 1n;
  const refund = (order, kind, cents, currency = order.currency) => {
    refunds.push({
      id: refundId, order: order.id, kind, currency, cents,
      bookedAt: order.at + random.integer(1, 20) * 86_400_000,
    });
    refundId += 1n;
  };
  for (let id = 1n; id <= 300n; id += 1n) {
    const order = {
      id,
      at: novemberStart + random.integer(0, 20 * 86_400 - 1) * 1_000,
      channel: random.pick(['web', 'app', null]),
      currency: random.chance(0.2) ? 'EUR' : 'USD',
      cents: BigInt(random.integer(500, 200_000)),
    };
    orders.push(order);
    const roll = random.next();
    if (roll < 0.25) {
      refund(order, 'partial', -BigInt(random.integer(1,
        Number(order.cents) - 1)));
    } else if (roll < 0.30) {
      refund(order, 'full', -order.cents);
    } else if (roll < 0.33) {
      refund(order, 'return', -(order.cents +
        BigInt(random.integer(1, 2_000))));
    } else if (roll < 0.36) {
      refund(order, 'partial', -BigInt(random.integer(1, 500)));
      refund(order, 'chargeback', -order.cents);
    } else if (roll < 0.39 && order.currency === 'USD') {
      // Paid back in euros by the marketplace support team.
      refund(order, 'partial', -BigInt(random.integer(100, 5_000)), 'EUR');
    }
  }
  // A voided refund arrives as negative zero, another as plain zero.
  refund(orders[9], 'void', 0n);
  refunds.at(-1).negativeZero = true;
  refund(orders[10], 'void', 0n);
  return { orders, refunds };
}

function generateSettlementFile(orders, refunds) {
  const random = seededRandom(777);
  const lines = [];
  const unsettled = new Set();
  const mismatched = new Set();
  const push = (ref, order, type, cents) => lines.push({
    ref, order, type, cents, lineNo: lines.length + 1,
  });
  for (const order of orders) {
    if (random.chance(0.08)) {
      unsettled.add(order.id);
      continue;
    }
    let cents = toUsd(order.cents, order.currency);
    if (random.chance(0.04)) {
      mismatched.add(order.id);
      cents += random.chance(0.5) ? 1n : -1n;
    }
    push(`CAP-${order.id}`, order.id, 'capture', cents);
  }
  for (const item of refunds) {
    if (unsettled.has(item.order)) {
      continue;
    }
    const prefix = item.kind === 'chargeback' ? 'CB' : 'REF';
    push(`${prefix}-${item.id}`, item.order, item.kind,
      toUsd(item.cents, item.currency));
  }
  for (let fee = 1; fee <= 6; fee += 1) {
    push(`FEE-${fee}`, null, 'fee', -BigInt(random.integer(50, 900)));
  }
  push('CAP-999999', 999_999n, 'capture', 4_200n);
  push(null, null, 'unknown', 1_234n);
  push(null, null, 'unknown', -99n);
  // The PSP's exporter repeats a handful of lines verbatim.
  for (const index of [3, 40, 41, 77, 150]) {
    push(lines[index].ref, lines[index].order, lines[index].type,
      lines[index].cents);
  }
  return { lines, unsettled, mismatched };
}

const settleKey = "COALESCE(psp_ref, CONCAT('line:', file_id, ':', " +
  'CAST(line_no AS STRING)))';

const dedupedFile = `
  SELECT settle_key, psp_ref, order_id, line_type, amount, file_id
  FROM (
    SELECT ${settleKey} AS settle_key, psp_ref, order_id, line_type, amount,
           file_id,
           ROW_NUMBER() OVER (PARTITION BY ${settleKey} ORDER BY line_no)
             AS copy
    FROM settlement_file WHERE file_id = $1
  ) numbered
  WHERE copy = 1`;

const mergeFile = `
  MERGE INTO settlements t
  USING (${dedupedFile}) s
  ON t.settle_key = s.settle_key
  WHEN MATCHED AND t.amount IS DISTINCT FROM s.amount THEN
    UPDATE SET amount = s.amount, file_id = s.file_id
  WHEN NOT MATCHED THEN
    INSERT (settle_key, psp_ref, order_id, line_type, amount, file_id)
    VALUES (s.settle_key, s.psp_ref, s.order_id, s.line_type, s.amount,
            s.file_id)`;

const reconciliation = (asOf = '') => `
  WITH refund_usd AS (
    SELECT r.order_id, SUM(ROUND(r.amount * f.usd_rate, 2)) AS refunded
    FROM refunds${asOf} r JOIN fx f ON f.currency = r.currency
    GROUP BY r.order_id
  ), ledger AS (
    SELECT o.order_id,
           ROUND(o.gross * f.usd_rate, 2) + COALESCE(r.refunded, 0)
             AS expected
    FROM orders${asOf} o
    JOIN fx f ON f.currency = o.currency
    LEFT JOIN refund_usd r ON r.order_id = o.order_id
    UNION ALL
    SELECT order_id, amount FROM ledger_adjustments
  ), psp AS (
    SELECT order_id, SUM(amount) AS settled
    FROM settlements${asOf} GROUP BY order_id
  )
  SELECT COALESCE(l.order_id, p.order_id) AS order_id, l.expected, p.settled,
         CASE
           WHEN l.order_id IS NULL AND p.order_id IS NULL
                AND p.settled IS NULL THEN 'unkeyed_ledger'
           WHEN l.order_id IS NULL AND p.order_id IS NULL THEN 'unkeyed_psp'
           WHEN p.order_id IS NULL THEN 'missing_in_psp'
           WHEN l.order_id IS NULL THEN 'missing_in_ledger'
           WHEN l.expected IS DISTINCT FROM p.settled THEN 'mismatch'
           ELSE 'matched'
         END AS status
  FROM ledger l FULL OUTER JOIN psp p ON l.order_id = p.order_id`;

const summary = (asOf = '') => `
  SELECT status, COUNT(*), SUM(expected), SUM(settled)
  FROM (${reconciliation(asOf)}) recon
  GROUP BY status ORDER BY status`;

test('24 returns, refunds, and PSP reconciliation for a balanced month-end close', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const { orders, refunds } = generateBooks();
  const file = generateSettlementFile(orders, refunds);
  const adjustments = [
    { id: 1n, order: null, cents: -1_500n },
    { id: 2n, order: null, cents: 250n },
  ];
  let session;
  /** Runs a report on the server and in an in-process SQL session. */
  const report = async (query, parameters = []) => {
    const rows = await lake.rows(query, { ...finance, parameters });
    session ??= lake.clientSql(catalog, ['finance']);
    const local = await session.query(query, { parameters });
    assert.deepEqual(normalizeSqlRows(local.rows), rows,
      `in-process session disagrees: ${query}`);
    return rows;
  };

  const refundsByOrder = () => {
    const totals = new Map();
    for (const item of refunds) {
      totals.set(item.order, (totals.get(item.order) ?? 0n) +
        toUsd(item.cents, item.currency));
    }
    return totals;
  };
  const expectedLedger = () => {
    const refunded = refundsByOrder();
    return orders.map((order) => ({
      order: order.id,
      cents: toUsd(order.cents, order.currency) +
        (refunded.get(order.id) ?? 0n),
    }));
  };
  /** Reconciliation oracle over the deduplicated settlement lines. */
  const expectedSummary = (settledLines) => {
    const psp = new Map();
    for (const line of settledLines) {
      psp.set(line.order, (psp.get(line.order) ?? 0n) + line.cents);
    }
    const groups = new Map();
    const add = (status, expected, settled) => {
      const group = groups.get(status) ??
        { count: 0n, expected: null, settled: null };
      group.count += 1n;
      if (expected !== null) {
        group.expected = (group.expected ?? 0n) + expected;
      }
      if (settled !== null) {
        group.settled = (group.settled ?? 0n) + settled;
      }
      groups.set(status, group);
    };
    for (const { order, cents } of expectedLedger()) {
      if (!psp.has(order)) {
        add('missing_in_psp', cents, null);
      } else {
        add(psp.get(order) === cents ? 'matched' : 'mismatch', cents,
          psp.get(order));
      }
    }
    const known = new Set(orders.map(({ id }) => id));
    for (const [order, cents] of psp) {
      if (order === null) {
        add('unkeyed_psp', null, cents);
      } else if (!known.has(order)) {
        add('missing_in_ledger', null, cents);
      }
    }
    for (const { cents } of adjustments) {
      add('unkeyed_ledger', cents, null);
    }
    return [...groups.entries()].sort(([left], [right]) =>
      (left < right ? -1 : 1)).map(([status, group]) => [status,
      group.count,
      group.expected === null ? null : money(group.expected),
      group.settled === null ? null : money(group.settled)]);
  };
  const dedupedLines = (lines) => {
    const seen = new Map();
    for (const line of lines) {
      const key = line.ref ?? `line:${fileId}:${line.lineNo}`;
      if (!seen.has(key)) {
        seen.set(key, line);
      }
    }
    return [...seen.values()];
  };

  await t.test('load orders, refunds, chargebacks, and FX rates', async () => {
    await catalog.createNamespace(['finance'], { owner: 'finance-close' });
    await lake.execute(
      'CREATE TABLE orders (order_id BIGINT NOT NULL, ordered_at ' +
        'TIMESTAMP_LTZ NOT NULL, channel STRING, currency STRING NOT NULL, ' +
        'gross DECIMAL(18,2) NOT NULL)',
      finance,
    );
    await lake.execute(
      'CREATE TABLE refunds (refund_id BIGINT NOT NULL, order_id BIGINT ' +
        'NOT NULL, kind STRING NOT NULL, currency STRING NOT NULL, ' +
        'amount DECIMAL(18,2) NOT NULL, booked_at TIMESTAMP_LTZ NOT NULL)',
      finance,
    );
    await lake.execute(
      'CREATE TABLE fx (currency STRING NOT NULL, ' +
        'usd_rate DECIMAL(18,8) NOT NULL)',
      finance,
    );
    await lake.execute(
      'CREATE TABLE ledger_adjustments (adjustment_id BIGINT NOT NULL, ' +
        'order_id BIGINT, amount DECIMAL(18,2) NOT NULL)',
      finance,
    );
    await lake.execute(
      "INSERT INTO fx VALUES ('USD', 1.00000000), ('EUR', 1.08530000)",
      finance,
    );
    await catalog.append({ namespace: ['finance'], name: 'orders' },
      orders.map((order) => ({
        order_id: order.id,
        ordered_at: new Date(order.at),
        channel: order.channel,
        currency: order.currency,
        gross: money(order.cents),
      })));
    await catalog.append({ namespace: ['finance'], name: 'refunds' },
      refunds.map((item) => ({
        refund_id: item.id,
        order_id: item.order,
        kind: item.kind,
        currency: item.currency,
        amount: item.negativeZero ? '-0.00' : money(item.cents),
        booked_at: new Date(item.bookedAt),
      })));
    await catalog.append(
      { namespace: ['finance'], name: 'ledger_adjustments' },
      adjustments.map(({ id, order, cents }) => ({
        adjustment_id: id, order_id: order, amount: money(cents),
      })));
    const counts = await lake.rows(
      'SELECT kind, COUNT(*), SUM(amount) FROM refunds GROUP BY kind ' +
        'ORDER BY kind',
      finance,
    );
    const byKind = new Map();
    for (const { kind, cents } of refunds) {
      const entry = byKind.get(kind) ?? [kind, 0n, 0n];
      entry[1] += 1n;
      entry[2] += cents;
      byKind.set(kind, entry);
    }
    assert.deepEqual(counts, [...byKind.values()]
      .sort(([left], [right]) => (left < right ? -1 : 1))
      .map(([kind, count, cents]) => [kind, count, money(cents)]));
    assert.ok(byKind.has('chargeback') && byKind.has('return'));
  });

  await t.test('treat a voided -0.00 refund as zero everywhere', async () => {
    const voided = refunds.filter(({ kind }) => kind === 'void')
      .map(({ id }) => id);
    assert.deepEqual(
      await report(
        'SELECT refund_id, amount, CAST(amount AS STRING), amount = 0, ' +
          'amount IS DISTINCT FROM 0, -amount, amount <=> -amount ' +
          "FROM refunds WHERE kind = 'void' ORDER BY refund_id"),
      voided.map((id) => [id, '0.00', '0.00', true, false, '0.00', true]),
    );
    assert.deepEqual(
      await report(
        "SELECT amount, COUNT(*) FROM refunds WHERE kind = 'void' " +
          'GROUP BY amount'),
      [['0.00', 2n]],
    );
    assert.deepEqual(
      await report(
        "SELECT COUNT(DISTINCT amount), MIN(amount), MAX(amount), " +
          "SUM(amount) FROM refunds WHERE kind = 'void'"),
      [[1n, '0.00', '0.00', '0.00']],
    );
    const scanned = await collect(catalog.scan(
      { namespace: ['finance'], name: 'refunds' },
      { where: { column: 'kind', op: 'eq', value: 'void' } },
    ));
    assert.deepEqual(scanned.map(({ amount }) => amount), ['0.00', '0.00']);
    // A typed -0.00 parameter matches both rows as well.
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*) FROM refunds WHERE amount = $1',
        { ...finance, parameters: [{ $type: 'decimal', value: '-0.00' }] },
      ),
      [[2n]],
    );
  });

  await t.test('net every order and flag refunds that exceed the sale', async () => {
    const rows = await report(`
      SELECT o.order_id, ROUND(o.gross * f.usd_rate, 2) AS gross_usd,
             COALESCE(SUM(ROUND(r.amount * rf.usd_rate, 2)), 0) AS refunded,
             ROUND(o.gross * f.usd_rate, 2) +
               COALESCE(SUM(ROUND(r.amount * rf.usd_rate, 2)), 0) AS net
      FROM orders o
      JOIN fx f ON f.currency = o.currency
      LEFT JOIN refunds r ON r.order_id = o.order_id
      LEFT JOIN fx rf ON rf.currency = r.currency
      GROUP BY o.order_id, o.gross, f.usd_rate
      HAVING ROUND(o.gross * f.usd_rate, 2) +
        COALESCE(SUM(ROUND(r.amount * rf.usd_rate, 2)), 0) < 0
      ORDER BY o.order_id`);
    const refunded = refundsByOrder();
    const expected = orders
      .map((order) => {
        const gross = toUsd(order.cents, order.currency);
        const back = refunded.get(order.id) ?? 0n;
        return [order.id, money(gross), money(back), money(gross + back)];
      })
      .filter(([, , , net]) => net.startsWith('-'));
    assert.deepEqual(rows, expected);
    assert.ok(expected.length >= 5, 'too few over-refunded orders');
    // Cross-currency refunds are converted before netting, never summed
    // in their own currency.
    const foreign = refunds.filter(({ order, currency }) =>
      orders[Number(order) - 1].currency !== currency);
    assert.ok(foreign.length > 0);
    const [[foreignCount, foreignUsd]] = await report(
      'SELECT COUNT(*), SUM(ROUND(r.amount * f.usd_rate, 2)) FROM refunds r ' +
        'JOIN orders o ON o.order_id = r.order_id JOIN fx f ' +
        'ON f.currency = r.currency WHERE r.currency <> o.currency');
    assert.equal(foreignCount, BigInt(foreign.length));
    assert.equal(foreignUsd, money(foreign.reduce((sum, item) =>
      sum + toUsd(item.cents, item.currency), 0n)));
  });

  await t.test('aggregate empty groups to NULL and to zero with COALESCE', async () => {
    assert.deepEqual(
      await report(
        'SELECT SUM(amount), COUNT(*), COUNT(amount), AVG(amount), ' +
          'MAX(amount), COALESCE(SUM(amount), 0), ' +
          "SUM(COALESCE(amount, 0)) FROM refunds WHERE kind = 'goodwill'"),
      [[null, 0n, 0n, null, null, '0.00', null]],
    );
    assert.deepEqual(
      await report(
        "SELECT kind, SUM(amount) FROM refunds WHERE kind = 'goodwill' " +
          'GROUP BY kind'),
      [],
    );
    assert.deepEqual(
      await report(
        "SELECT SUM(amount) FILTER (WHERE kind = 'goodwill'), " +
          "COUNT(*) FILTER (WHERE kind = 'goodwill'), " +
          '(SELECT SUM(amount) FROM refunds WHERE order_id = -1), ' +
          'COUNT(*) FROM refunds'),
      [[null, 0n, null, BigInt(refunds.length)]],
    );
    // GROUPING SETS over an empty input return no subtotal rows at all.
    assert.deepEqual(
      await report(
        'SELECT kind, SUM(amount) FROM refunds WHERE order_id < 0 ' +
          'GROUP BY GROUPING SETS ((kind), ())'),
      [],
    );
    const refunded = refundsByOrder();
    const withoutRefunds = orders.filter(({ id }) => !refunded.has(id));
    assert.deepEqual(
      await report(`
        SELECT COUNT(*), COUNT(r.total), COUNT_IF(COALESCE(r.total, 0) = 0)
        FROM orders o
        LEFT JOIN (SELECT order_id, SUM(amount) AS total FROM refunds
                   GROUP BY order_id) r ON r.order_id = o.order_id
        WHERE r.total IS NULL`),
      [[BigInt(withoutRefunds.length), 0n, BigInt(withoutRefunds.length)]],
    );
  });

  await t.test('land a settlement file with duplicates and NULL keys', async () => {
    await lake.execute(
      'CREATE TABLE settlement_file (file_id STRING NOT NULL, line_no INT ' +
        'NOT NULL, psp_ref STRING, order_id BIGINT, line_type STRING NOT ' +
        'NULL, amount DECIMAL(18,2) NOT NULL)',
      finance,
    );
    await catalog.append({ namespace: ['finance'], name: 'settlement_file' },
      file.lines.map((line) => ({
        file_id: fileId,
        line_no: line.lineNo,
        psp_ref: line.ref,
        order_id: line.order,
        line_type: line.type,
        amount: money(line.cents),
      })));
    const duplicates = await report(
      'SELECT psp_ref, COUNT(*), COUNT(DISTINCT amount) FROM settlement_file ' +
        'WHERE psp_ref IS NOT NULL GROUP BY psp_ref HAVING COUNT(*) > 1 ' +
        'ORDER BY psp_ref');
    const counts = new Map();
    for (const { ref } of file.lines) {
      if (ref !== null) {
        counts.set(ref, (counts.get(ref) ?? 0n) + 1n);
      }
    }
    assert.deepEqual(duplicates, [...counts.entries()]
      .filter(([, count]) => count > 1n)
      .sort(([left], [right]) => (left < right ? -1 : 1))
      .map(([ref, count]) => [ref, count, 1n]));
    assert.equal(duplicates.length, 5);
    assert.deepEqual(
      await report(
        'SELECT COUNT(*), COUNT(psp_ref), COUNT(order_id), ' +
          'COUNT_IF(psp_ref IS NULL AND order_id IS NULL) ' +
          'FROM settlement_file'),
      [[
        BigInt(file.lines.length),
        BigInt(file.lines.filter(({ ref }) => ref !== null).length),
        BigInt(file.lines.filter(({ order }) => order !== null).length),
        2n,
      ]],
    );
  });

  await t.test('apply the settlement file and its re-delivery idempotently with MERGE', async () => {
    await lake.execute(
      'CREATE TABLE settlements (settle_key STRING NOT NULL, psp_ref STRING, ' +
        'order_id BIGINT, line_type STRING NOT NULL, ' +
        'amount DECIMAL(18,2) NOT NULL, file_id STRING NOT NULL)',
      finance,
    );
    const deduped = dedupedLines(file.lines);
    // Spark returns no write summary; execute() requires success.
    await lake.execute(mergeFile, { ...finance, parameters: [fileId] });
    const contents = async () => lake.rows(
      'SELECT settle_key, psp_ref, order_id, line_type, amount, file_id ' +
        'FROM settlements ORDER BY settle_key',
      finance,
    );
    const loaded = await contents();
    assert.deepEqual(loaded.map(([key, , , , amount]) => [key, amount]),
      deduped.map((line) => [line.ref ?? `line:${fileId}:${line.lineNo}`,
        money(line.cents)]).sort(([left], [right]) =>
        (left < right ? -1 : 1)));
    const state = async () => lake.rows(
      'SELECT COUNT(*), SUM(amount), COUNT(DISTINCT settle_key) ' +
        'FROM settlements',
      finance,
    );
    const expectedState = [[BigInt(deduped.length),
      money(deduped.reduce((sum, { cents }) => sum + cents, 0n)),
      BigInt(deduped.length)]];
    assert.deepEqual(await state(), expectedState);

    // Merging the raw file is a cardinality violation now that its
    // repeated lines match the same settled row, and nothing is written.
    const raw = await lake.sqlFailure(
      'MERGE INTO settlements t USING settlement_file s ' +
        'ON t.psp_ref = s.psp_ref WHEN MATCHED THEN UPDATE SET ' +
        'amount = s.amount WHEN NOT MATCHED THEN INSERT (settle_key, ' +
        'psp_ref, order_id, line_type, amount, file_id) VALUES ' +
        "(COALESCE(s.psp_ref, 'x'), s.psp_ref, s.order_id, s.line_type, " +
        's.amount, s.file_id)',
      { ...finance, mode: 'execute' },
    );
    assert.equal(raw.status, 400);
    assert.deepEqual(await contents(), loaded);

    // The PSP re-delivers the identical file twice: the landing table now
    // holds every line three times, the settlements stay unchanged.
    for (let delivery = 0; delivery < 2; delivery += 1) {
      await catalog.append(
        { namespace: ['finance'], name: 'settlement_file' },
        file.lines.map((line) => ({
          file_id: fileId,
          line_no: line.lineNo,
          psp_ref: line.ref,
          order_id: line.order,
          line_type: line.type,
          amount: money(line.cents),
        })));
      await lake.execute(mergeFile, { ...finance, parameters: [fileId] });
      assert.deepEqual(await state(), expectedState);
      assert.deepEqual(await contents(), loaded);
    }
    // Keying on the nullable psp_ref instead would re-insert the two
    // malformed lines on every delivery: NULL never matches NULL.
    const [[nullRefs]] = await lake.rows(
      'SELECT COUNT(*) FROM (SELECT DISTINCT line_no FROM settlement_file ' +
        'WHERE psp_ref IS NULL AND order_id IS NULL) lines',
      finance,
    );
    assert.equal(nullRefs, 2n);
    await lake.execute(
      'CREATE TABLE naive_settlements (psp_ref STRING, ' +
        'amount DECIMAL(18,2) NOT NULL)',
      finance,
    );
    const naive = 'MERGE INTO naive_settlements t USING (SELECT DISTINCT ' +
      'psp_ref, amount FROM settlement_file WHERE psp_ref IS NULL) s ' +
      'ON t.psp_ref = s.psp_ref WHEN NOT MATCHED THEN INSERT ' +
      '(psp_ref, amount) VALUES (s.psp_ref, s.amount)';
    for (let delivery = 1; delivery <= 3; delivery += 1) {
      await lake.execute(naive, finance);
      assert.deepEqual(
        await lake.rows('SELECT COUNT(*) FROM naive_settlements', finance),
        [[BigInt(2 * delivery)]],
      );
    }
  });

  await t.test('reconcile PSP settlements against the ledger with a FULL OUTER JOIN', async () => {
    const deduped = dedupedLines(file.lines);
    assert.deepEqual(await report(summary()), expectedSummary(deduped));
    const mismatches = await report(
      `SELECT order_id, expected, settled FROM (${reconciliation()}) recon ` +
        "WHERE status = 'mismatch' ORDER BY order_id");
    assert.deepEqual(mismatches.map(([order]) => order),
      [...file.mismatched].sort((left, right) => Number(left - right)));
    for (const [, expected, settled] of mismatches) {
      const gap = BigInt(expected.replace('.', '')) -
        BigInt(settled.replace('.', ''));
      assert.ok(gap === 1n || gap === -1n, `${expected} vs ${settled}`);
    }
    // A NULL-safe join pairs every NULL-keyed ledger row with the PSP's
    // NULL group, which hides two unkeyed rows behind false matches.
    const [[plain]] = await lake.rows(
      `SELECT COUNT(*) FROM (${reconciliation()}) recon`, finance);
    const [[nullSafe, nullPairs]] = await lake.rows(
      `SELECT COUNT(*), COUNT_IF(order_id IS NULL AND expected IS NOT NULL ` +
        'AND settled IS NOT NULL) FROM (' +
        reconciliation().replace('ON l.order_id = p.order_id',
          'ON l.order_id <=> p.order_id') + ') recon',
      finance,
    );
    assert.equal(plain - nullSafe, 1n);
    assert.equal(nullPairs, BigInt(adjustments.length));
  });

  const rollupGroupingSets = `
      FROM refunds r JOIN orders o ON o.order_id = r.order_id
      GROUP BY GROUPING SETS ((r.currency, o.channel, r.kind),
                              (r.currency, o.channel), (r.currency), ())`;
  /** Refund rollup oracle; checks the NULL channel rows as well. */
  const assertRollup = (rows) => {
    const channelOf = new Map(orders.map(({ id, channel }) => [id, channel]));
    const groups = new Map();
    const add = (key, cents) => {
      const group = groups.get(JSON.stringify(key)) ?? { count: 0n, cents: 0n };
      group.count += 1n;
      group.cents += cents;
      groups.set(JSON.stringify(key), group);
    };
    for (const item of refunds) {
      const channel = channelOf.get(item.order);
      add([1, item.currency, channel, 0], item.cents);
      add([3, item.currency, null, 1], item.cents);
      add([7, null, null, 1], item.cents);
    }
    const compare = (left, right) => {
      for (const index of [0, 1, 2]) {
        const [a, b] = [left[index], right[index]];
        if (a === b) {
          continue;
        }
        if (a === null) {
          return -1;
        }
        if (b === null) {
          return 1;
        }
        return a < b ? -1 : 1;
      }
      return 0;
    };
    const expected = [...groups.entries()]
      .map(([key, group]) => [...JSON.parse(key), group])
      .sort(compare)
      .map(([level, currency, channel, total, group]) => [currency, channel,
        total, BigInt(level), group.count, money(group.cents)]);
    assert.deepEqual(rows, expected);
    // A real NULL channel (marketplace) is a level-1 row with
    // GROUPING(channel) = 0, distinct from the level-3 currency subtotal.
    assert.ok(rows.some(([, channel, total, level]) =>
      channel === null && total === 0 && level === 1n));
    assert.ok(rows.some(([, channel, total, level]) =>
      channel === null && total === 1 && level === 3n));
  };

  await t.test('roll refunds up with GROUPING SETS and keep NULL channels apart', {
    todo: 'BUG Spark: GROUPING()/GROUPING_ID() in the HAVING clause of ' +
      'GROUPING SETS/ROLLUP fails with UNRESOLVED_COLUMN when the grouping ' +
      'column (r.kind) is not in the SELECT list; it resolves once the ' +
      'column is selected, and a plain GROUP BY accepts HAVING on an ' +
      'unselected grouping column',
  }, async () => {
    assertRollup(await report(`
      SELECT r.currency, o.channel, GROUPING(o.channel) AS channel_total,
             GROUPING_ID(r.currency, o.channel, r.kind) AS level,
             COUNT(*) AS refunds, SUM(r.amount) AS amount
      ${rollupGroupingSets}
      HAVING GROUPING(r.kind) = 1 AND COUNT(*) > 0
      ORDER BY level, r.currency NULLS FIRST, o.channel NULLS FIRST`));
  });

  await t.test('roll refunds up with GROUPING SETS, filtering the kind flag outside', async () => {
    // Same rollup with GROUPING(r.kind) selected and filtered in an outer
    // query, the form Spark can resolve.
    assertRollup(await report(`
      SELECT currency, channel, channel_total, level, refunds, amount
      FROM (
        SELECT r.currency, o.channel, GROUPING(o.channel) AS channel_total,
               GROUPING_ID(r.currency, o.channel, r.kind) AS level,
               GROUPING(r.kind) AS kind_total,
               COUNT(*) AS refunds, SUM(r.amount) AS amount
        ${rollupGroupingSets}
      ) rollup
      WHERE kind_total = 1 AND refunds > 0
      ORDER BY level, currency NULLS FIRST, channel NULLS FIRST`));
  });

  await t.test('close the books only when every keyed order balances to the cent', async () => {
    const corrections = file.lines
      .filter(({ type, order }) => type === 'capture' &&
        file.mismatched.has(order))
      .map((line) => {
        const order = orders[Number(line.order) - 1];
        return { ...line, cents: toUsd(order.cents, order.currency) };
      });
    const correctionFile = `${fileId}-corrections`;
    await catalog.append({ namespace: ['finance'], name: 'settlement_file' },
      corrections.map((line, index) => ({
        file_id: correctionFile,
        line_no: index + 1,
        psp_ref: line.ref,
        order_id: line.order,
        line_type: line.type,
        amount: money(line.cents),
      })));
    await lake.execute(mergeFile, { ...finance, parameters: [correctionFile] });
    assert.deepEqual(
      await lake.rows(
        'SELECT psp_ref, amount FROM settlements WHERE file_id = $1 ' +
          'ORDER BY psp_ref',
        { ...finance, parameters: [correctionFile] },
      ),
      corrections.map(({ ref, cents }) => [ref, money(cents)])
        .sort(([left], [right]) => (left < right ? -1 : 1)),
    );
    const corrected = dedupedLines(file.lines).map((line) =>
      corrections.find(({ ref }) => ref === line.ref) ?? line);
    const closed = expectedSummary(corrected);
    assert.deepEqual(await report(summary()), closed);
    assert.ok(!closed.some(([status]) => status === 'mismatch'));

    // Every keyed ledger order is either settled to the cent or carried
    // as an open receivable; the control total ties out exactly.
    const ledgerTotal = expectedLedger()
      .reduce((sum, { cents }) => sum + cents, 0n);
    const [[keyed, settledPart, openPart]] = await lake.rows(
      'SELECT SUM(expected), SUM(CASE WHEN status = \'matched\' THEN ' +
        'settled END), SUM(CASE WHEN status = \'missing_in_psp\' THEN ' +
        `expected END) FROM (${reconciliation()}) recon ` +
        'WHERE order_id IS NOT NULL',
      finance,
    );
    assert.equal(keyed, money(ledgerTotal));
    assert.equal(
      BigInt(settledPart.replace('.', '')) +
        BigInt(openPart.replace('.', '')),
      ledgerTotal,
    );

    for (const table of ['orders', 'refunds', 'settlements']) {
      await lake.execute(
        `ALTER TABLE ${table} CREATE TAG close_2026_11`, finance);
    }
    await lake.execute(
      'ALTER TABLE settlements SET TBLPROPERTIES ' +
        "('finance.closed-through' = '2026-11')",
      finance,
    );

    // A chargeback lands after the close: today's view changes, the
    // tagged close does not.
    const victim = orders.find(({ id }) => !file.unsettled.has(id) &&
      !refunds.some(({ order }) => order === id));
    const lateId = BigInt(refunds.length + 1);
    await lake.execute(
      'INSERT INTO refunds VALUES ($1, $2, \'chargeback\', $3, $4, ' +
        "TIMESTAMP_LTZ '2026-12-02T09:00:00Z')",
      { ...finance, parameters: [lateId, victim.id, victim.currency,
        { $type: 'decimal', value: money(-victim.cents) }] },
    );
    const [[currentMismatches]] = await lake.rows(
      `SELECT COUNT_IF(status = 'mismatch') FROM (${reconciliation()}) r`,
      finance,
    );
    assert.equal(currentMismatches, 1n);
    assert.deepEqual(
      await report(summary(" VERSION AS OF 'close_2026_11'")),
      closed,
    );
    const { metadata } = await catalog.loadTableMetadata(
      { namespace: ['finance'], name: 'settlements' });
    assert.equal(metadata.properties['finance.closed-through'], '2026-11');
    assert.deepEqual(
      await lake.rows(
        'SELECT name, type FROM finance.settlements.refs ' +
          "WHERE type = 'TAG'",
        finance,
      ),
      [['close_2026_11', 'TAG']],
    );
    lake.assertNoServerErrors();
  });

  await t.test('reproduce the tagged close from a fresh in-process session', async () => {
    const fresh = lake.clientSql(await lake.connect(), ['finance']);
    const deduped = dedupedLines(file.lines);
    const result = await fresh.query(summary(" VERSION AS OF 'close_2026_11'"));
    const closed = expectedSummary(deduped.map((line) =>
      (line.type === 'capture' && file.mismatched.has(line.order)
        ? { ...line, cents: toUsd(orders[Number(line.order) - 1].cents,
          orders[Number(line.order) - 1].currency) }
        : line)));
    assert.deepEqual(normalizeSqlRows(result.rows), closed);
    lake.assertNoServerErrors();
  });
});
