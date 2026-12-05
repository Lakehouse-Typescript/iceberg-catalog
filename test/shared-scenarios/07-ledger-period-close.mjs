// Workflow 07: a double-entry general ledger with a month-end close.
//
// Sub-ledgers post balanced journals in several currencies. Each line keeps
// its transaction amount as DECIMAL(18,2) and its base-currency amount as
// DECIMAL(38,10) so foreign-exchange conversions stay exact. Controllers
// close October with a tag, keep posting November, book a late October
// accrual after the close, and restate the ledger with a rollback when a
// broken batch slips in. Auditors must be able to reproduce the closed
// trial balance from the tag forever, even after compaction and snapshot
// expiration. Every figure is reconciled against BigInt arithmetic, and
// precision limits must raise errors instead of returning wrong numbers.
import assert from 'node:assert/strict';
import {
  normalizeSqlRows,
  seededRandom,
} from '../workflows/lakehouse.mjs';

const gl = { namespace: ['gl'] };
const ledger = { namespace: ['gl'], name: 'journal_lines' };
const accounts = ['accrued_expenses', 'cash', 'cogs', 'fx_gain_loss',
  'inventory', 'opex', 'payables', 'receivables', 'revenue'];
const rateScale = 8;
const baseScale = 10;
const maxDecimal18 = 999_999_999_999_999_999n;
const maxDecimal38 = 10n ** 38n - 1n;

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
  const divisor = 10n ** BigInt(fromScale - toScale);
  const absolute = value < 0n ? -value : value;
  const rounded = (absolute + divisor / 2n) / divisor;
  return value < 0n ? -rounded : rounded;
}

/** Rescales with ROUND_HALF_EVEN, the banker's rounding alternative. */
function roundHalfEven(value, fromScale, toScale) {
  const divisor = 10n ** BigInt(fromScale - toScale);
  const absolute = value < 0n ? -value : value;
  let quotient = absolute / divisor;
  const remainder = absolute % divisor;
  if (remainder * 2n > divisor ||
    (remainder * 2n === divisor && quotient % 2n === 1n)) {
    quotient += 1n;
  }
  return value < 0n ? -quotient : quotient;
}

function rateFor(random, currency) {
  switch (currency) {
    case 'EUR':
      return BigInt(random.integer(105_000_000, 112_000_000));
    case 'GBP':
      return BigInt(random.integer(124_000_000, 130_000_000));
    case 'JPY':
      return BigInt(random.integer(640_000, 700_000));
    default:
      return 100_000_000n;
  }
}

/**
 * Generates balanced journals. Every journal uses one currency and one
 * rate, so its base-currency lines balance exactly as well.
 */
function generateJournals(random, { period, firstId, count, startMs }) {
  const journals = [];
  for (let index = 0; index < count; index += 1) {
    const currency = random.pick(['USD', 'USD', 'EUR', 'GBP', 'JPY']);
    const rate = rateFor(random, currency);
    const debitCount = random.integer(1, 3);
    const creditCount = random.integer(1, 2);
    const debits = Array.from({ length: debitCount }, () =>
      BigInt(random.integer(1, 5_000_000)));
    const total = debits.reduce((sum, cents) => sum + cents, 0n);
    const credits = [];
    let remaining = total;
    for (let line = 0; line < creditCount - 1; line += 1) {
      const part = remaining / 2n;
      credits.push(-part);
      remaining -= part;
    }
    credits.push(-remaining);
    const postedAt = startMs + index * 7_919_000;
    journals.push([...debits, ...credits].map((cents, line) => ({
      journalId: BigInt(firstId + index),
      lineNo: line + 1,
      period,
      postedAt,
      account: random.pick(accounts),
      currency,
      cents,
      rate,
      base: cents * rate,
    })));
  }
  return journals;
}

function toRow(line) {
  return {
    journal_id: line.journalId,
    line_no: line.lineNo,
    period: line.period,
    posted_at: new Date(line.postedAt),
    account: line.account,
    currency: line.currency,
    amount: decimal(line.cents, 2),
    fx_rate: decimal(line.rate, rateScale),
    base_amount: decimal(line.base, baseScale),
  };
}

function trialBalance(lines, period) {
  const balances = new Map();
  for (const line of lines) {
    if (line.period === period) {
      balances.set(line.account,
        (balances.get(line.account) ?? 0n) + line.base);
    }
  }
  return [...balances.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([account, base]) => [account, decimal(base, baseScale)]);
}

function reportedBalance(lines, period) {
  return trialBalance(lines, period).map(([account, base]) => {
    const [whole, fraction] = base.replace('-', '').split('.');
    const scaled = BigInt(whole + fraction) *
      (base.startsWith('-') ? -1n : 1n);
    return [account, decimal(roundHalfUp(scaled, baseScale, 2), 2)];
  });
}

const trialBalanceQuery =
  'SELECT account, SUM(base_amount) FROM journal_lines';

export async function runLedgerPeriodClose(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(20261031);
  const octoberStart = Date.UTC(2026, 9, 1, 6);
  const octoberBatches = [0, 1, 2, 3].map((week) => generateJournals(random, {
    period: '2026-10',
    firstId: 10_000 + week * 1_000,
    count: 55,
    startMs: octoberStart + week * 7 * 86_400_000,
  }).flat());
  const novemberBatch = generateJournals(random, {
    period: '2026-11',
    firstId: 20_000,
    count: 70,
    startMs: Date.UTC(2026, 10, 1, 6),
  }).flat();
  const posted = [];
  let closeSnapshot;
  let closedBalances;

  const queryBalances = (period, version) => lake.rows(
    `${trialBalanceQuery}${version ? ' VERSION AS OF $2' : ''} ` +
      'WHERE period = $1 GROUP BY account ORDER BY account',
    { ...gl, parameters: version ? [period, version] : [period] },
  );
  const unbalancedJournals = async () => (await lake.rows(
    'SELECT COUNT(*) FROM (SELECT journal_id FROM journal_lines ' +
      'GROUP BY journal_id ' +
      'HAVING SUM(amount) <> 0 OR SUM(base_amount) <> 0) unbalanced',
    gl,
  ))[0][0];

  await t.test('open the ledger with exact decimal columns', async () => {
    await catalog.createNamespace(['gl'], {
      owner: 'finance-data-eng',
      'data-classification': 'confidential',
    });
    const created = await lake.execute(
      'CREATE TABLE journal_lines (journal_id BIGINT NOT NULL, ' +
        'line_no INT NOT NULL, period STRING NOT NULL, ' +
        'posted_at TIMESTAMP_LTZ NOT NULL, account STRING NOT NULL, ' +
        'currency STRING NOT NULL, amount DECIMAL(18,2) NOT NULL, ' +
        'fx_rate DECIMAL(18,8) NOT NULL, ' +
        'base_amount DECIMAL(38,10) NOT NULL)' +
        `${reference ? ' USING iceberg' : ''} PARTITIONED BY (period)`,
      gl,
    );
    if (!reference) {
      assert.equal(created.status, 'applied');
    }
    const { metadata } = await catalog.loadTableMetadata(ledger);
    const schema = metadata.schemas.find((candidate) =>
      candidate['schema-id'] === metadata['current-schema-id']);
    assert.deepEqual(
      schema.fields.map(({ name, type }) => [name, type]).slice(6),
      [
        ['amount', 'decimal(18, 2)'],
        ['fx_rate', 'decimal(18, 8)'],
        ['base_amount', 'decimal(38, 10)'],
      ],
    );
  });

  await t.test('post October in weekly sub-ledger batches', async () => {
    for (const batch of octoberBatches) {
      await catalog.append(ledger, batch.map(toRow));
      posted.push(...batch);
    }
    assert.equal(await unbalancedJournals(), 0n);
    assert.deepEqual(
      await queryBalances('2026-10'),
      trialBalance(posted, '2026-10'),
    );
    // Debits equal credits across the whole ledger, to the 10th decimal.
    const [[amountTotal, baseTotal]] = await lake.rows(
      'SELECT SUM(amount), SUM(base_amount) FROM journal_lines',
      gl,
    );
    assert.equal(amountTotal, '0.00');
    assert.equal(baseTotal, decimal(0n, baseScale));
  });

  await t.test('close October with a tag', async () => {
    closeSnapshot = (await catalog.loadTableMetadata(ledger))
      .metadata['current-snapshot-id'];
    closedBalances = trialBalance(posted, '2026-10');
    await lake.execute(
      'ALTER TABLE journal_lines CREATE TAG close_2026_10 ' +
        'AS OF VERSION $1',
      { ...gl, parameters: [closeSnapshot] },
    );
    await lake.execute(
      'ALTER TABLE journal_lines SET TBLPROPERTIES ' +
        "('gl.closed-through' = '2026-10')",
      gl,
    );
    const refs = await lake.rows(
      `SELECT name, type, snapshot_id FROM ${reference ? 'gl.' : ''}` +
        'journal_lines.refs ' +
        'ORDER BY name',
      gl,
    );
    assert.deepEqual(refs, [
      ['close_2026_10', 'TAG', closeSnapshot],
      ['main', 'BRANCH', closeSnapshot],
    ]);
    assert.deepEqual(
      await queryBalances('2026-10', 'close_2026_10'),
      closedBalances,
    );
  });

  await t.test('post November and a late October accrual after the close', async () => {
    await catalog.append(ledger, novemberBatch.map(toRow));
    posted.push(...novemberBatch);
    // The accrual belongs to October but is booked on November 3rd.
    const accrual = [
      ['opex', 123_456n],
      ['accrued_expenses', -123_456n],
    ].map(([account, cents], index) => ({
      journalId: 29_999n,
      lineNo: index + 1,
      period: '2026-10',
      postedAt: Date.UTC(2026, 10, 3, 9),
      account,
      currency: 'USD',
      cents,
      rate: 100_000_000n,
      base: cents * 100_000_000n,
    }));
    await catalog.append(ledger, accrual.map(toRow));
    posted.push(...accrual);

    assert.equal(await unbalancedJournals(), 0n);
    const current = await queryBalances('2026-10');
    assert.deepEqual(current, trialBalance(posted, '2026-10'));
    assert.notDeepEqual(current, closedBalances);
    assert.deepEqual(
      await queryBalances('2026-10', 'close_2026_10'),
      closedBalances,
    );
    assert.deepEqual(
      await queryBalances('2026-11'),
      trialBalance(posted, '2026-11'),
    );
    // Controllers report in cents; the ledger rounds half away from zero.
    assert.deepEqual(
      await lake.rows(
        'SELECT account, CAST(SUM(base_amount) AS DECIMAL(18,2)) ' +
          'FROM journal_lines WHERE period = $1 ' +
          'GROUP BY account ORDER BY account',
        { ...gl, parameters: ['2026-11'] },
      ),
      reportedBalance(posted, '2026-11'),
    );
  });

  await t.test('detect a broken batch and restate the ledger with a rollback', async () => {
    const beforeBatch = (await catalog.loadTableMetadata(ledger))
      .metadata['current-snapshot-id'];
    // A sub-ledger replays one journal and posts another that does not
    // balance in either currency.
    await lake.execute(
      'INSERT INTO journal_lines VALUES ' +
        "(90001, 1, '2026-11', TIMESTAMP '2026-11-20T10:00:00Z', " +
        "'cash', 'USD', 100.00, 1.00000000, 100.0000000000), " +
        "(90001, 2, '2026-11', TIMESTAMP '2026-11-20T10:00:00Z', " +
        "'revenue', 'USD', -99.99, 1.00000000, -99.9900000000)",
      gl,
    );
    const replayed = novemberBatch.filter(({ journalId }) =>
      journalId === 20_000n);
    await catalog.append(ledger, replayed.map(toRow));
    assert.equal(await unbalancedJournals(), 1n);
    const [[duplicateLines]] = await lake.rows(
      'SELECT COUNT(*) FROM (SELECT journal_id, line_no ' +
        'FROM journal_lines GROUP BY journal_id, line_no ' +
        'HAVING COUNT(*) > 1) duplicates',
      gl,
    );
    assert.equal(duplicateLines, BigInt(replayed.length));

    const restated = await lake.execute(
      "CALL system.rollback_to_snapshot(table => 'gl.journal_lines', " +
        'snapshot_id => $1)',
      { ...gl, parameters: [beforeBatch] },
    );
    if (reference) {
      assert.equal(restated.rows[0][1], beforeBatch);
    } else {
      assert.equal(restated.kind, 'maintenance');
    }
    assert.equal(
      (await catalog.loadTableMetadata(ledger))
        .metadata['current-snapshot-id'],
      beforeBatch,
    );
    assert.equal(await unbalancedJournals(), 0n);
    assert.deepEqual(
      await queryBalances('2026-11'),
      trialBalance(posted, '2026-11'),
    );
    assert.deepEqual(
      await queryBalances('2026-10', 'close_2026_10'),
      closedBalances,
    );
  });

  await t.test('round half-cent revaluations half away from zero', async () => {
    await lake.execute(
      'CREATE TABLE fx_revaluation (line INT NOT NULL, ' +
        'base_amount DECIMAL(38,10) NOT NULL)' +
        (reference ? ' USING iceberg' : ''),
      gl,
    );
    const ties = [50_000_000n, 150_000_000n, 250_000_000n, -50_000_000n,
      -250_000_000n, 26_750_000_000n, 12_450_000_000n, 99_850_000_000n];
    await catalog.append(
      { namespace: ['gl'], name: 'fx_revaluation' },
      ties.map((base, index) => ({
        line: index,
        base_amount: decimal(base, baseScale),
      })),
    );
    const rows = await lake.rows(
      'SELECT CAST(base_amount AS DECIMAL(18,2)), ' +
        'ROUND(base_amount, 2) FROM fx_revaluation ORDER BY line',
      gl,
    );
    const halfUp = ties.map((base) =>
      decimal(roundHalfUp(base, baseScale, 2), 2));
    assert.deepEqual(rows, halfUp.map((value) => [value, value]));
    // These ties separate HALF_UP from banker's rounding.
    const bankers = ties.map((base) =>
      decimal(roundHalfEven(base, baseScale, 2), 2));
    assert.deepEqual(
      halfUp.filter((value, index) => value !== bankers[index]),
      ['0.01', '0.03', '-0.01', '-0.03', '1.25', '9.99'],
    );

    // SQL store assignment rounds a literal with extra scale half up,
    // while the TypeScript writer refuses to drop scale silently.
    await lake.execute(
      'INSERT INTO fx_revaluation VALUES (100, 0.00000000005), ' +
        '(101, -0.00000000005)',
      gl,
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT base_amount FROM fx_revaluation WHERE line >= 100 ' +
          'ORDER BY line',
        gl,
      ),
      [['0.0000000001'], ['-0.0000000001']],
    );
    await assert.rejects(
      catalog.append(ledger, [{
        ...toRow(novemberBatch[0]),
        amount: '10.005',
      }]),
      /exceeds the scale of decimal\(18, 2\)/u,
    );
  });

  await t.test('raise errors at decimal precision limits instead of wrapping', async () => {
    await lake.execute(
      'CREATE TABLE treasury_positions (desk STRING NOT NULL, ' +
        'notional DECIMAL(18,2) NOT NULL, ' +
        'exposure DECIMAL(38,10) NOT NULL)' +
        (reference ? ' USING iceberg' : ''),
      gl,
    );
    const positions = { namespace: ['gl'], name: 'treasury_positions' };
    await catalog.append(positions, Array.from({ length: 5 }, (_, index) => ({
      desk: `desk-${index}`,
      notional: decimal(maxDecimal18, 2),
      exposure: decimal(index < 2 ? maxDecimal38 : 0n, baseScale),
    })));

    // SUM widens DECIMAL(18,2) to DECIMAL(28,2), so five maximal
    // notionals still add up exactly.
    const notional = await lake.query(
      'SELECT SUM(notional) FROM treasury_positions',
      gl,
    );
    assert.deepEqual(notional.types, ['decimal(28,2)']);
    assert.deepEqual(notional.rows, [[decimal(maxDecimal18 * 5n, 2)]]);

    // DECIMAL(38,10) cannot widen further; two maximal exposures overflow.
    const overflow = await lake.sqlFailure(
      'SELECT SUM(exposure) FROM treasury_positions',
      gl,
    );
    assert.equal(overflow.status, 422);
    if (reference) {
      assert.match(overflow.error.code, /OVERFLOW|OUT_OF_RANGE/u);
    } else {
      assert.equal(overflow.error.sqlCode, 'NUMERIC_OUT_OF_RANGE');
    }
    const [[single]] = await lake.rows(
      "SELECT SUM(exposure) FROM treasury_positions WHERE desk = 'desk-0'",
      gl,
    );
    assert.equal(single, decimal(maxDecimal38, baseScale));

    const before = (await catalog.loadTableMetadata(positions))
      .metadata['current-snapshot-id'];
    const tooWide = await lake.sqlFailure(
      'INSERT INTO treasury_positions VALUES ' +
        "('desk-x', 1.00, 99999999999999999999999999999)",
      { ...gl, mode: 'execute' },
    );
    if (reference) {
      assert.ok(tooWide.status >= 400 && tooWide.status < 500,
        JSON.stringify(tooWide));
    } else {
      assert.equal(tooWide.status, 400);
    }
    await assert.rejects(
      catalog.append(positions, [{
        desk: 'desk-y',
        notional: '10000000000000000.00',
        exposure: '0',
      }]),
      /exceeds the precision of decimal\(18, 2\)/u,
    );
    assert.equal(
      (await catalog.loadTableMetadata(positions))
        .metadata['current-snapshot-id'],
      before,
    );
  });

  await t.test('reproduce the closed books after compaction and expiration', async () => {
    const filesBefore = (await lake.rows(
      `SELECT COUNT(*) FROM ${reference ? 'gl.' : ''}journal_lines.files`,
      gl,
    ))[0][0];
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'gl.journal_lines', " +
        (reference
          ? "options => map('rewrite-all', 'true'))"
          : 'rewrite_all => TRUE)'),
      gl,
    );
    await lake.execute(
      "CALL system.rewrite_manifests(table => 'gl.journal_lines')",
      gl,
    );
    const [[filesAfter]] = await lake.rows(
      `SELECT COUNT(*) FROM ${reference ? 'gl.' : ''}journal_lines.files`,
      gl,
    );
    assert.ok(filesAfter < filesBefore,
      `expected fewer files after compaction: ${filesBefore} -> ` +
        `${filesAfter}`);

    await lake.execute(
      "CALL system.expire_snapshots(table => 'gl.journal_lines', " +
        'older_than => $1, retain_last => 1)',
      {
        ...gl,
        parameters: [{
          $type: 'timestamp',
          value: '2099-01-01T00:00:00.000000Z',
          withTimeZone: true,
        }],
      },
    );
    const snapshots = await lake.rows(
      `SELECT snapshot_id FROM ${reference ? 'gl.' : ''}` +
        'journal_lines.snapshots',
      gl,
    );
    const current = (await catalog.loadTableMetadata(ledger))
      .metadata['current-snapshot-id'];
    // Only main's head and the snapshot the close tag protects survive.
    assert.deepEqual(
      snapshots.map(([snapshotId]) => snapshotId).sort(),
      [closeSnapshot, current].sort(),
    );
    assert.deepEqual(
      await queryBalances('2026-10', 'close_2026_10'),
      closedBalances,
    );
    assert.deepEqual(
      await queryBalances('2026-10'),
      trialBalance(posted, '2026-10'),
    );
    assert.equal(await unbalancedJournals(), 0n);
    lake.assertNoServerErrors();
  });

  await t.test('audit the closed tag from an in-process SQL session', async () => {
    const session = lake.clientSql(catalog, ['gl']);
    const result = await session.query(
      `${trialBalanceQuery} VERSION AS OF 'close_2026_10' ` +
        "WHERE period = '2026-10' GROUP BY account ORDER BY account",
    );
    assert.deepEqual(normalizeSqlRows(result.rows), closedBalances);
  });
}
