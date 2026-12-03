// Reference port of test/scenarios/16-bitemporal-insurance-policies.test.mjs
// on Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs from the TypeScript-trio scenario: SQL runs on Spark SQL
// (ANSI mode) through the reference shim, which returns timestamps as UTC
// wall-clock text without a `Z`, so `instant()` parses them as UTC. Metadata
// tables are qualified with the namespace (`ins.coverage.snapshots`), since
// Spark does not resolve `coverage.snapshots` against the current namespace.
// TIMESTAMP AS OF before the first snapshot fails with Iceberg's
// IllegalArgumentException (a client error from the shim) instead of the
// catalog's SNAPSHOT_NOT_FOUND. Spark has no TABLE_CHANGES, so the
// cancellation check reads Iceberg's changelog view between the snapshots
// of the two tags. The in-process iceberg-sql session replays the Spark
// reports on the Polaris tables.
//
// An insurer keeps every policy version with a half-open valid-time interval
// [valid_from, valid_to), where 9999-12-31 means "until further notice".
// Transaction time comes from Iceberg itself: each month-end close is one
// MERGE commit and is pinned with a tag, so the actuaries can ask "what did
// we believe at the February close about coverage on 15 January?".
//
// The book is messy on purpose: mid-term endorsements, two endorsements on
// the same day (a zero-length interval), a January endorsement discovered
// in March, a policy cancelled ab initio, a lapse with a real gap, and a bad
// restatement that nests one interval inside another so that a LAG-only
// overlap check misses it. Premium is earned per month pro-rated by days
// with a 366-day leap-year divisor, using exact decimals. Every answer is
// recomputed from an in-memory model of each belief.
import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  epochDay,
  isoDate,
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  sqlTimestamp,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const dayMs = 86_400_000;

/** Reads a timestamp with or without an explicit UTC designator. */
function instant(text) {
  return Date.parse(/(?:Z|[+-]\d\d:\d\d)$/u.test(text) ? text : `${text}Z`);
}
const openEnded = epochDay('9999-12-31');
const products = ['home', 'motor', 'pet', 'travel'];
const closes = ['close-2024-01', 'close-2024-02', 'close-2024-03',
  'close-2024-04'];
// Valid-time probes: the retro date, the leap day, the same-day change,
// interval ends, and the day before the open-ended sentinel.
const probeDates = ['2023-12-15', '2024-01-10', '2024-01-15', '2024-01-31',
  '2024-02-14', '2024-02-20', '2024-02-29', '2024-03-01', '2024-03-31',
  '2024-06-30', '2025-01-31', '9999-12-30'];
const roles = {
  sameDay: 3n,
  retro: 5n,
  voided: 8n,
  nested: 11n,
  lapsed: 13n,
  leapDay: 17n,
  lateJanuary: 23n,
};
const endorsed = [2n, 4n, 6n, 9n];

const coverageFields = [
  { id: 1, name: 'policy_id', required: true, type: 'long' },
  { id: 2, name: 'version_no', required: true, type: 'int' },
  { id: 3, name: 'product', required: true, type: 'string' },
  { id: 4, name: 'sum_insured', required: true, type: 'decimal(14,2)' },
  { id: 5, name: 'annual_premium', required: true, type: 'decimal(12,2)' },
  { id: 6, name: 'valid_from', required: true, type: 'date' },
  { id: 7, name: 'valid_to', required: true, type: 'date' },
  { id: 8, name: 'change_reason', required: true, type: 'string' },
];

const coverageSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: coverageFields,
};

const changeSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 101, name: 'batch', required: true, type: 'int' },
    { id: 102, name: 'op', required: true, type: 'string' },
    ...coverageFields,
  ],
};

function addYear(day) {
  const date = new Date(day * dayMs);
  const [year, month, dayOfMonth] = [date.getUTCFullYear(),
    date.getUTCMonth(), date.getUTCDate()];
  // A policy that incepts on 29 February expires on 28 February.
  const next = month === 1 && dayOfMonth === 29
    ? Date.UTC(year + 1, 1, 28)
    : Date.UTC(year + 1, month, dayOfMonth);
  return next / dayMs;
}

function generatePolicies() {
  const random = seededRandom(20240229);
  const policies = new Map();
  for (let id = 1n; id <= 40n; id += 1n) {
    const inception = epochDay('2023-11-01') + random.integer(0, 150);
    policies.set(id, {
      id,
      product: random.pick(products),
      inception,
      expiry: random.chance(0.3) ? openEnded : addYear(inception),
      sumCents: BigInt(random.integer(50, 900)) * 100_000n,
      premiumCents: BigInt(random.integer(15_000, 480_000)),
    });
  }
  const pin = (id, inception, open = false) => {
    Object.assign(policies.get(id), {
      inception: epochDay(inception),
      expiry: open ? openEnded : addYear(epochDay(inception)),
    });
  };
  pin(roles.sameDay, '2023-12-01');
  pin(roles.retro, '2023-12-20');
  pin(roles.voided, '2023-12-10');
  pin(roles.nested, '2024-01-05', true);
  pin(roles.lapsed, '2023-11-15');
  pin(roles.leapDay, '2024-02-29');
  pin(roles.lateJanuary, '2024-01-31');
  endorsed.forEach((id, index) => pin(id, isoDate(epochDay('2023-11-20') +
    index * 9)));
  return policies;
}

function version(policy, number, from, to, sumCents, premiumCents, reason) {
  return {
    policy_id: policy.id,
    version_no: number,
    product: policy.product,
    sum_insured: money(sumCents),
    annual_premium: money(premiumCents),
    valid_from: from,
    valid_to: to,
    change_reason: reason,
  };
}

const keyOf = (row) => `${row.policy_id}/${row.version_no}`;
const cents = (text) => BigInt(text.replace('.', ''));

/** Builds the change set of each month-end close, in valid-time terms. */
function planCloses(policies) {
  const random = seededRandom(4_2024);
  const book = new Map();
  const upsert = (row) => ({ op: 'upsert', ...row });
  const firstVersion = (policy) => version(policy, 1, policy.inception,
    policy.expiry, policy.sumCents, policy.premiumCents, 'new');
  const incepting = (from, to) => [...policies.values()]
    .filter((policy) => policy.inception >= epochDay(from) &&
      policy.inception <= epochDay(to))
    .map((policy) => upsert(firstVersion(policy)));
  const current = (id) => [...book.values()]
    .filter((row) => row.policy_id === id)
    .sort((left, right) => right.version_no - left.version_no)[0];
  const batches = [];
  const commit = (changes) => {
    for (const change of changes) {
      const { op, ...row } = change;
      if (op === 'delete') {
        book.delete(keyOf(row));
      } else {
        book.set(keyOf(row), row);
      }
    }
    batches.push({ changes, belief: [...book.values()] });
  };

  commit(incepting('2023-11-01', '2024-01-31'));

  const february = incepting('2024-02-01', '2024-02-29');
  for (const id of endorsed) {
    const policy = policies.get(id);
    const latest = current(id);
    const effective = epochDay('2024-02-01') + random.integer(0, 27);
    february.push(
      upsert({ ...latest, valid_to: effective }),
      upsert(version(policy, 2, effective, latest.valid_to,
        cents(latest.sum_insured) * 5n / 4n,
        cents(latest.annual_premium) * 11n / 10n, 'endorsement')),
    );
  }
  {
    // Two endorsements effective on the same day: the first one never
    // covers a single day.
    const policy = policies.get(roles.sameDay);
    const latest = current(roles.sameDay);
    const day = epochDay('2024-02-14');
    february.push(
      upsert({ ...latest, valid_to: day }),
      upsert(version(policy, 2, day, day, policy.sumCents * 2n,
        policy.premiumCents * 2n, 'endorsement')),
      upsert(version(policy, 3, day, latest.valid_to,
        policy.sumCents * 3n / 2n, policy.premiumCents * 3n / 2n,
        'endorsement')),
    );
  }
  commit(february);

  const march = incepting('2024-03-01', '2024-03-31');
  {
    // A January endorsement that nobody keyed in until March.
    const policy = policies.get(roles.retro);
    const latest = current(roles.retro);
    const day = epochDay('2024-01-15');
    march.push(
      upsert({ ...latest, valid_to: day }),
      upsert(version(policy, 2, day, latest.valid_to,
        policy.sumCents * 3n / 2n, policy.premiumCents * 6n / 5n,
        'correction')),
    );
  }
  for (const row of [...book.values()]
    .filter((entry) => entry.policy_id === roles.voided)) {
    march.push({ op: 'delete', ...row });
  }
  {
    // A bad restatement nests v2 and v3 inside the still-open v1.
    const policy = policies.get(roles.nested);
    march.push(
      upsert(version(policy, 2, epochDay('2024-02-10'),
        epochDay('2024-03-10'), policy.sumCents, policy.premiumCents,
        'restatement')),
      upsert(version(policy, 3, epochDay('2024-03-10'),
        epochDay('2024-04-10'), policy.sumCents, policy.premiumCents,
        'restatement')),
    );
  }
  {
    // A lapse from 20 February and a reinstatement on 1 March.
    const policy = policies.get(roles.lapsed);
    const latest = current(roles.lapsed);
    march.push(
      upsert({ ...latest, valid_to: epochDay('2024-02-20') }),
      upsert(version(policy, 2, epochDay('2024-03-01'), latest.valid_to,
        policy.sumCents, policy.premiumCents, 'reinstatement')),
    );
  }
  commit(march);

  {
    // Repair the nested restatement: close v1, extend v3 to the old end.
    const v1 = book.get(`${roles.nested}/1`);
    const v3 = book.get(`${roles.nested}/3`);
    commit([
      upsert({ ...v1, valid_to: epochDay('2024-02-10') }),
      upsert({ ...v3, valid_to: v1.valid_to }),
    ]);
  }
  return batches;
}

function sortRows(rows) {
  return rows.sort((left, right) => {
    for (let index = 0; index < left.length; index += 1) {
      const [a, b] = [left[index], right[index]];
      if (a !== b) {
        return a < b ? -1 : 1;
      }
    }
    return 0;
  });
}

function beliefGrid(belief) {
  return probeDates.map((date) => {
    const day = epochDay(date);
    const covering = belief.filter((row) =>
      row.valid_from <= day && day < row.valid_to);
    return [
      date,
      BigInt(covering.length),
      BigInt(new Set(covering.map((row) => row.policy_id)).size),
      money(covering.reduce((sum, row) => sum + cents(row.sum_insured), 0n)),
    ];
  });
}

function fingerprint(belief) {
  return [
    BigInt(belief.length),
    money(belief.reduce((sum, row) => sum + cents(row.sum_insured), 0n)),
    isoDate(Math.max(...belief.map((row) => row.valid_from))),
  ];
}

function classify(from, boundary) {
  if (boundary === null) {
    return 'first';
  }
  if (from < boundary) {
    return 'overlap';
  }
  return from > boundary ? 'gap' : 'contiguous';
}

function intervalAnomalies(belief) {
  const byPolicy = new Map();
  for (const row of belief) {
    const list = byPolicy.get(row.policy_id) ?? [];
    list.push(row);
    byPolicy.set(row.policy_id, list);
  }
  const anomalies = [];
  for (const [policy, list] of byPolicy) {
    list.sort((left, right) => left.valid_from - right.valid_from ||
      left.valid_to - right.valid_to || left.version_no - right.version_no);
    let previousTo = null;
    let reach = null;
    for (const row of list) {
      const byLag = classify(row.valid_from, previousTo);
      const byReach = classify(row.valid_from, reach);
      const empty = row.valid_from === row.valid_to;
      if (empty || ['overlap', 'gap'].includes(byLag) ||
        ['overlap', 'gap'].includes(byReach)) {
        anomalies.push([policy, row.version_no, isoDate(row.valid_from),
          isoDate(row.valid_to), byLag, byReach, empty]);
      }
      previousTo = row.valid_to;
      reach = reach === null ? row.valid_to : Math.max(reach, row.valid_to);
    }
  }
  return sortRows(anomalies);
}

function scaled(value, scale) {
  const sign = value < 0n ? '-' : '';
  const digits = String(value < 0n ? -value : value)
    .padStart(scale + 1, '0');
  return `${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

/** Rounds a non-negative rational half-up, like Spark decimal division. */
function divideHalfUp(numerator, denominator) {
  return (numerator * 2n + denominator) / (denominator * 2n);
}

const reportMonths = Array.from({ length: 14 }, (_, index) =>
  Date.UTC(2024, index, 1) / dayMs);

/**
 * Spark types `decimal(12,2) * int / int` as decimal(34,13): every slice is
 * rounded half-up to 13 places, the month sums exactly, and ROUND(..., 2)
 * rounds once more.
 */
function earnedByMonth(belief) {
  return reportMonths.map((start) => {
    const date = new Date(start * dayMs);
    const end = Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 1) /
      dayMs;
    const year = date.getUTCFullYear();
    const yearDays = BigInt((Date.UTC(year + 1, 0, 1) -
      Date.UTC(year, 0, 1)) / dayMs);
    const policies = new Set();
    let days = 0n;
    let earned = 0n;
    for (const row of belief) {
      const overlap = Math.min(row.valid_to, end) -
        Math.max(row.valid_from, start);
      if (row.valid_from >= row.valid_to || overlap <= 0) {
        continue;
      }
      policies.add(row.policy_id);
      days += BigInt(overlap);
      earned += divideHalfUp(cents(row.annual_premium) * BigInt(overlap) *
        10n ** 11n, yearDays);
    }
    return [isoDate(start), BigInt(policies.size), days, scaled(earned, 13),
      money(divideHalfUp(earned, 10n ** 11n))];
  });
}

const gridQuery = `
  SELECT d.as_of,
         COUNT(c.policy_id) AS versions,
         COUNT(DISTINCT c.policy_id) AS policies,
         COALESCE(SUM(c.sum_insured), 0) AS exposure
  FROM VALUES ${probeDates.map((date) => `(DATE '${date}')`).join(', ')}
       AS d(as_of)
  LEFT JOIN coverage VERSION AS OF $1 AS c
    ON c.valid_from <= d.as_of AND d.as_of < c.valid_to
  GROUP BY d.as_of
  ORDER BY d.as_of`;

const fingerprintQuery = (clause) => `
  SELECT COUNT(*), SUM(sum_insured), MAX(valid_from)
  FROM coverage ${clause}`;

const anomalyQuery = `
  WITH ordered AS (
    SELECT policy_id, version_no, valid_from, valid_to,
           LAG(valid_to) OVER (
             PARTITION BY policy_id
             ORDER BY valid_from, valid_to, version_no) AS previous_to,
           MAX(valid_to) OVER (
             PARTITION BY policy_id
             ORDER BY valid_from, valid_to, version_no
             ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS reach
    FROM coverage VERSION AS OF $1 AS c
  ), classified AS (
    SELECT policy_id, version_no, valid_from, valid_to,
           CASE WHEN previous_to IS NULL THEN 'first'
                WHEN valid_from < previous_to THEN 'overlap'
                WHEN valid_from > previous_to THEN 'gap'
                ELSE 'contiguous' END AS by_lag,
           CASE WHEN reach IS NULL THEN 'first'
                WHEN valid_from < reach THEN 'overlap'
                WHEN valid_from > reach THEN 'gap'
                ELSE 'contiguous' END AS by_reach,
           valid_from = valid_to AS empty
    FROM ordered
  )
  SELECT * FROM classified
  WHERE empty OR by_lag IN ('overlap', 'gap')
     OR by_reach IN ('overlap', 'gap')
  ORDER BY policy_id, version_no`;

const restatementQuery = `
  WITH believed_feb AS (
    SELECT policy_id, version_no, valid_from, valid_to, sum_insured
    FROM coverage VERSION AS OF 'close-2024-02' AS c
  ), believed_mar AS (
    SELECT policy_id, version_no, valid_from, valid_to, sum_insured
    FROM coverage VERSION AS OF 'close-2024-03' AS c
  ), changed AS (
    SELECT 'restated' AS kind, n.* FROM (
      SELECT * FROM believed_mar EXCEPT SELECT * FROM believed_feb) n
    UNION ALL
    SELECT 'retracted' AS kind, o.* FROM (
      SELECT * FROM believed_feb EXCEPT SELECT * FROM believed_mar) o
  )
  SELECT kind, policy_id, version_no, valid_from, valid_to, sum_insured
  FROM changed
  WHERE valid_from < DATE '2024-02-01' AND valid_to > DATE '2024-01-01'
  ORDER BY policy_id, version_no, kind`;

const earnedQuery = (divisor) => `
  WITH RECURSIVE months(month_start) AS (
    SELECT DATE '2024-01-01'
    UNION ALL
    SELECT ADD_MONTHS(month_start, 1) FROM months
    WHERE month_start < DATE '2025-02-01'
  ), slices AS (
    SELECT m.month_start, c.policy_id, c.annual_premium,
           DATEDIFF(LEAST(c.valid_to, ADD_MONTHS(m.month_start, 1)),
                    GREATEST(c.valid_from, m.month_start)) AS days,
           CAST(DATE_TRUNC('YEAR', m.month_start) AS DATE) AS year_start
    FROM months m
    JOIN coverage VERSION AS OF $1 AS c
      ON c.valid_from < ADD_MONTHS(m.month_start, 1)
     AND m.month_start < c.valid_to
     AND c.valid_from < c.valid_to
  ), priced AS (
    SELECT month_start, policy_id, days,
           annual_premium * days / ${divisor} AS earned
    FROM slices
  )
  SELECT month_start, COUNT(DISTINCT policy_id) AS policies,
         SUM(days) AS policy_days, SUM(earned) AS earned,
         ROUND(SUM(earned), 2) AS earned_rounded
  FROM priced
  GROUP BY month_start
  ORDER BY month_start`;

const yearDays = 'DATEDIFF(ADD_MONTHS(year_start, 12), year_start)';
const leapCase = "CASE WHEN year_start = DATE '2024-01-01' THEN 366 " +
  'ELSE 365 END';

test('16 bitemporal insurance policies: valid time, transaction time, restatements, earned premium', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const policies = generatePolicies();
  const batches = planCloses(policies);
  const beliefs = batches.map(({ belief }) => belief);
  const coverage = { namespace: ['ins'], name: 'coverage' };
  const changes = { namespace: ['ins'], name: 'coverage_changes' };
  const sql = { namespace: ['ins'] };
  const ddl = { ...sql, mode: 'execute' };
  const tagged = new Map();
  const crossChecks = [];
  const report = async (query, parameters = []) => {
    const rows = await lake.rows(query, { ...sql, parameters });
    crossChecks.push({ query, parameters, rows });
    return rows;
  };
  const snapshotCount = async () => (await lake.rows(
    'SELECT COUNT(*) FROM ins.coverage.snapshots', sql))[0][0];

  const close = async (index) => {
    const before = await snapshotCount();
    if (index === 0) {
      await catalog.append(coverage, batches[0].changes
        .map(({ op, ...row }) => {
          assert.equal(op, 'upsert');
          return row;
        }));
    } else {
      await catalog.append(changes, batches[index].changes
        .map((change) => ({ batch: index + 1, ...change })));
      await lake.execute(`
        MERGE INTO coverage t
        USING (SELECT * FROM coverage_changes WHERE batch = $1) s
        ON t.policy_id = s.policy_id AND t.version_no = s.version_no
        WHEN MATCHED AND s.op = 'delete' THEN DELETE
        WHEN MATCHED THEN UPDATE SET
          product = s.product, sum_insured = s.sum_insured,
          annual_premium = s.annual_premium, valid_from = s.valid_from,
          valid_to = s.valid_to, change_reason = s.change_reason
        WHEN NOT MATCHED AND s.op = 'upsert' THEN INSERT
          (policy_id, version_no, product, sum_insured, annual_premium,
           valid_from, valid_to, change_reason)
          VALUES (s.policy_id, s.version_no, s.product, s.sum_insured,
                  s.annual_premium, s.valid_from, s.valid_to,
                  s.change_reason)`, { ...sql, parameters: [index + 1] });
    }
    // One close is one snapshot on the transaction-time axis.
    assert.equal(await snapshotCount(), before + 1n);
    await lake.execute(
      `ALTER TABLE coverage CREATE TAG \`${closes[index]}\``, ddl);
    const [[snapshotId, committedAt]] = await lake.rows(
      'SELECT s.snapshot_id, s.committed_at FROM ins.coverage.refs r ' +
        'JOIN ins.coverage.snapshots s ON s.snapshot_id = r.snapshot_id ' +
        'WHERE r.name = $1',
      { ...sql, parameters: [closes[index]] },
    );
    tagged.set(closes[index], { snapshotId, committedAt });
    // Keep commit timestamps at least a few milliseconds apart.
    await delay(5);
  };

  await t.test('load the January book and tag the first close', async () => {
    await catalog.createNamespace(['ins'], { owner: 'actuarial' });
    await catalog.createTable(coverage, coverageSchema, { formatVersion: 2 });
    await catalog.createTable(changes, changeSchema, { formatVersion: 2 });
    await close(0);
    const rows = await lake.rows(
      'SELECT policy_id, version_no, valid_from, valid_to FROM coverage ' +
        'ORDER BY policy_id, version_no',
      sql,
    );
    assert.deepEqual(rows, beliefs[0]
      .map((row) => [row.policy_id, row.version_no, isoDate(row.valid_from),
        isoDate(row.valid_to)])
      .sort((left, right) => Number(left[0] - right[0])));
    assert.ok(rows.some(([, , , to]) => to === '9999-12-31'));
    assert.ok(rows.some(([id, , from]) =>
      id === roles.lateJanuary && from === '2024-01-31'));
  });

  await t.test('commit the February, March and April closes as single MERGE snapshots', async () => {
    for (let index = 1; index < closes.length; index += 1) {
      await close(index);
    }
    const [[current]] = await lake.rows(
      "SELECT snapshot_id FROM ins.coverage.refs WHERE name = 'main'", sql);
    assert.equal(current, tagged.get('close-2024-04').snapshotId);
    const leap = await lake.rows(
      'SELECT valid_from, valid_to FROM coverage WHERE policy_id = $1',
      { ...sql, parameters: [roles.leapDay] },
    );
    // Inception on the leap day, expiry on 28 February of the next year.
    assert.deepEqual(leap, [['2024-02-29', '2025-02-28']]);
  });

  await t.test('answer what each close believed about coverage on each date', async () => {
    for (const [index, tag] of closes.entries()) {
      const rows = await report(gridQuery, [tag]);
      assert.deepEqual(rows, beliefGrid(beliefs[index]), tag);
    }
    const asOf = (index, date) => beliefGrid(beliefs[index])
      .find(([day]) => day === date);
    // The backdated January endorsement changes the 15 January answer
    // between the February and March closes, but not the 10 January one.
    assert.notDeepEqual(asOf(1, '2024-01-15'), asOf(2, '2024-01-15'));
    // Only open-ended policies cover the day before the sentinel.
    assert.ok(asOf(3, '9999-12-30')[2] > 0n);
    // The nested restatement double counts exposure at the March close.
    const doubled = (index) => beliefGrid(beliefs[index])
      .filter(([, versions, policyCount]) => versions !== policyCount);
    assert.ok(doubled(2).length > 0);
    assert.deepEqual(doubled(3), []);
  });

  await t.test('resolve transaction time with TIMESTAMP AS OF at, between and before commits', async () => {
    for (const [index, tag] of closes.entries()) {
      const { committedAt } = tagged.get(tag);
      const at = instant(committedAt);
      const [exact] = await lake.rows(
        fingerprintQuery('TIMESTAMP AS OF $1'),
        { ...sql, parameters: [sqlTimestamp(committedAt)] },
      );
      assert.deepEqual(exact, fingerprint(beliefs[index]), tag);
      const justBefore = sqlTimestamp(new Date(at - 1).toISOString());
      if (index === 0) {
        const failure = await lake.sqlFailure(
          fingerprintQuery('TIMESTAMP AS OF $1'),
          { ...sql, parameters: [justBefore] },
        );
        // Iceberg's SnapshotUtil rejects the time; the shim maps it to 400.
        assert.equal(failure.status, 400);
        assert.match(failure.error.message,
          /Cannot find a snapshot older than/u);
        continue;
      }
      const [previous] = await lake.rows(
        fingerprintQuery('TIMESTAMP AS OF $1'),
        { ...sql, parameters: [justBefore] },
      );
      assert.deepEqual(previous, fingerprint(beliefs[index - 1]), tag);
      const earlier = instant(tagged.get(closes[index - 1]).committedAt);
      const midpoint = new Date(Math.floor((earlier + at) / 2))
        .toISOString();
      const [between] = await lake.rows(
        fingerprintQuery(`TIMESTAMP AS OF '${midpoint}'`), sql);
      assert.deepEqual(between, fingerprint(beliefs[index - 1]), tag);
    }
    const [[latest]] = await lake.rows(
      fingerprintQuery("TIMESTAMP AS OF '9999-12-31T00:00:00Z'"), sql);
    assert.equal(latest, BigInt(beliefs[3].length));
  });

  await t.test('find overlaps, gaps and empty intervals with LAG versus a running max', async () => {
    const atMarch = await report(anomalyQuery, ['close-2024-03']);
    assert.deepEqual(atMarch, intervalAnomalies(beliefs[2]));
    const nested = atMarch.filter(([id]) => id === roles.nested);
    // LAG compares neighbours only and misses v3 nested in v1; the running
    // maximum of earlier valid_to values catches it.
    assert.deepEqual(nested.map(([, number, , , byLag, byReach]) =>
      [number, byLag, byReach]),
    [[2, 'overlap', 'overlap'], [3, 'contiguous', 'overlap']]);
    assert.deepEqual(
      atMarch.filter(([id]) => id === roles.lapsed)
        .map(([, number, , , byLag]) => [number, byLag]),
      [[2, 'gap']],
    );
    // Same-day back-to-back endorsements leave an empty, contiguous v2.
    assert.deepEqual(
      atMarch.filter(([id]) => id === roles.sameDay),
      [[roles.sameDay, 2, '2024-02-14', '2024-02-14', 'contiguous',
        'contiguous', true]],
    );
    const atApril = await report(anomalyQuery, ['close-2024-04']);
    assert.deepEqual(atApril, intervalAnomalies(beliefs[3]));
    assert.ok(!atApril.some(([, , , , byLag, byReach]) =>
      byLag === 'overlap' || byReach === 'overlap'));
  });

  await t.test('list January facts restated between the February and March closes', async () => {
    const rows = await report(restatementQuery);
    const tuple = (row) => [row.policy_id, row.version_no,
      isoDate(row.valid_from), isoDate(row.valid_to), row.sum_insured];
    const index = (belief) => new Map(belief.map((row) =>
      [tuple(row).join('|'), tuple(row)]));
    const [february, march] = [index(beliefs[1]), index(beliefs[2])];
    const only = (left, right, kind) => [...left]
      .filter(([key]) => !right.has(key))
      .map(([, row]) => [kind, ...row]);
    const expected = [
      ...only(march, february, 'restated'),
      ...only(february, march, 'retracted'),
    ]
      .filter(([, , , from, to]) => from < '2024-02-01' && to > '2024-01-01')
      .sort((left, right) => Number(left[1] - right[1]) ||
        left[2] - right[2] || (left[0] < right[0] ? -1 : 1));
    assert.deepEqual(rows, expected);
    const touched = new Set(rows.map(([, id]) => id));
    assert.deepEqual([...touched].sort((a, b) => Number(a - b)),
      [roles.retro, roles.voided, roles.lapsed]);
  });

  await t.test('earn premium per month pro-rated by days across the leap year', async () => {
    const result = await lake.query(earnedQuery(yearDays),
      { ...sql, parameters: ['close-2024-04'] });
    assert.equal(result.types[3], 'decimal(38,13)');
    assert.deepEqual(result.rows, earnedByMonth(beliefs[3]));
    crossChecks.push({
      query: earnedQuery(yearDays),
      parameters: ['close-2024-04'],
      rows: result.rows,
    });
    const february = await report(earnedQuery(yearDays), ['close-2024-02']);
    assert.deepEqual(february, earnedByMonth(beliefs[1]));
    // The restatement moved January's earned premium.
    assert.notEqual(february[0][4], result.rows[0][4]);
  });

  await t.test('type a CASE leap-year divisor like Spark does', async () => {
    const reference = await lake.query(earnedQuery(yearDays),
      { ...sql, parameters: ['close-2024-04'] });
    const withCase = await lake.query(earnedQuery(leapCase),
      { ...sql, parameters: ['close-2024-04'] });
    assert.deepEqual(withCase.types, reference.types);
    assert.deepEqual(withCase.rows, reference.rows);
  });

  await t.test('keep an ab initio cancellation visible only to earlier closes', async () => {
    const counts = [];
    for (const tag of closes) {
      const [[count]] = await lake.rows(
        'SELECT COUNT(*) FROM coverage VERSION AS OF $1 AS c ' +
          'WHERE policy_id = $2',
        { ...sql, parameters: [tag, roles.voided] },
      );
      counts.push(count);
    }
    assert.deepEqual(counts, [1n, 1n, 0n, 0n]);
    // TABLE_CHANGES(coverage, 'close-2024-02', 'close-2024-03') on Spark:
    // Iceberg's changelog view over the tagged snapshot range.
    const changed = await lake.rows(
      'SELECT policy_id, version_no, _change_type FROM coverage_changes_view ' +
        'WHERE policy_id = $1',
      {
        ...sql,
        parameters: [roles.voided],
        setup: ['CALL system.create_changelog_view(' +
          "table => 'ins.coverage', options => map(" +
          `'start-snapshot-id', '${tagged.get('close-2024-02').snapshotId}', ` +
          `'end-snapshot-id', '${tagged.get('close-2024-03').snapshotId}'), ` +
          "changelog_view => 'coverage_changes_view')"],
      },
    );
    assert.deepEqual(changed, [[roles.voided, 1, 'DELETE']]);
    const earned = (rows) => rows.find(([month]) =>
      month === '2024-01-01')[4];
    const voidedOnly = (belief) => belief.filter((row) =>
      row.policy_id === roles.voided);
    assert.notEqual(earned(earnedByMonth(voidedOnly(beliefs[1]))), '0.00');
    assert.deepEqual(voidedOnly(beliefs[3]), []);
  });

  await t.test('never expose a half-applied two-step correction on the transaction-time axis', async () => {
    const policy = policies.get(roles.lateJanuary);
    const head = beliefs[3].find((row) =>
      row.policy_id === roles.lateJanuary);
    const effective = epochDay('2024-05-01');
    const before = await snapshotCount();
    await catalog.transaction(coverage, async (transaction) => {
      await transaction.updateWhere(
        {
          op: 'and',
          predicates: [
            { column: 'policy_id', op: 'eq', value: roles.lateJanuary },
            { column: 'version_no', op: 'eq', value: 1 },
          ],
        },
        { valid_to: effective },
      );
      await transaction.append([version(policy, 2, effective,
        head.valid_to, policy.sumCents, policy.premiumCents * 2n,
        'endorsement')]);
    });
    const snapshots = await lake.rows(
      'SELECT snapshot_id, committed_at, operation ' +
        'FROM ins.coverage.snapshots ORDER BY committed_at',
      sql,
    );
    assert.equal(BigInt(snapshots.length), before + 2n);
    const [intermediate, final] = snapshots.slice(-2);
    const [[current]] = await lake.rows(
      "SELECT snapshot_id FROM ins.coverage.refs WHERE name = 'main'", sql);
    assert.equal(current, final[0]);
    // The policy is covered on 1 June before and after the correction; only
    // the never-published intermediate snapshot has a hole there.
    const coveredOnJune = await lake.rows(
      'SELECT COUNT(*) FROM coverage TIMESTAMP AS OF $1 ' +
        "WHERE policy_id = $2 AND valid_from <= DATE '2024-06-01' " +
        "AND DATE '2024-06-01' < valid_to",
      { ...sql, parameters: [sqlTimestamp(intermediate[1]),
        roles.lateJanuary] },
    );
    assert.deepEqual(coveredOnJune, [[1n]]);
    const history = await lake.rows(
      'SELECT snapshot_id FROM ins.coverage.history', sql);
    assert.ok(!history.some(([id]) => id === intermediate[0]),
      'history lists a snapshot that was never current');
  });

  await t.test('reproduce the reports in an in-process SQL session', async () => {
    // iceberg-sql over Polaris plans the scans on the client; every Spark
    // report must come out the same. Differences are collected first.
    const session = lake.clientSql(catalog, ['ins']);
    assert.ok(crossChecks.length >= 7);
    const differences = [];
    for (const { query, parameters, rows } of crossChecks) {
      try {
        const local = await session.query(query, { parameters });
        assert.deepEqual(normalizeSqlRows(local.rows), rows);
      } catch (error) {
        differences.push(`${query.trim().slice(0, 60)}: ${error.message
          .split('\n')[0]}`);
      }
    }
    assert.deepEqual(differences, []);
    lake.assertNoServerErrors();
  });
});
