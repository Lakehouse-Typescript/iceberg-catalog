// Workflow 06: write-audit-publish for nightly payment settlements.
//
// A settlement feed lands once per night. Instead of appending straight to
// the table analysts read, the loader writes each night to an `audit`
// branch, runs data-quality checks against that branch, and only then
// fast-forwards `main`. A night with fixable issues is remediated on the
// branch with SQL UPDATE and DELETE; a night that fails the checks is
// tagged for forensics and the branch is reset, so `main` never exposes it.
// A hotfix that lands on `main` while a night is under audit must block the
// fast-forward instead of being silently merged. Ref naming edge cases
// (numeric-looking names, branch and tag collisions) close the workflow.
import assert from 'node:assert/strict';
import {
  money,
  normalizeSqlRows,
  seededRandom,
} from '../workflows/lakehouse.mjs';

const currencies = ['EUR', 'GBP', 'USD'];
const merchantIds = Array.from({ length: 30 }, (_, index) => 101 + index);
const nights = ['2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27'];
const backfillDay = '2026-11-23';
const pay = { namespace: ['pay'] };
const settlements = { namespace: ['pay'], name: 'settlements' };
const merchants = { namespace: ['pay'], name: 'merchants' };

const settlementSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'settlement_id', required: true, type: 'long' },
    { id: 2, name: 'merchant_id', required: false, type: 'int' },
    { id: 3, name: 'settled_on', required: true, type: 'date' },
    { id: 4, name: 'amount', required: true, type: 'decimal(12,2)' },
    { id: 5, name: 'currency', required: true, type: 'string' },
    { id: 6, name: 'batch', required: true, type: 'string' },
  ],
};

const merchantSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'merchant_id', required: true, type: 'int' },
    { id: 2, name: 'name', required: true, type: 'string' },
  ],
};

/** Generates one night of clean settlements with consecutive IDs. */
function generateNight(random, day, firstId, count) {
  return Array.from({ length: count }, (_, index) => ({
    settlement_id: BigInt(firstId + index),
    merchant_id: random.pick(merchantIds),
    settled_on: day,
    cents: BigInt(random.integer(100, 250_000)),
    currency: random.pick(currencies),
    batch: `night-${day}`,
  }));
}

function toRow(settlement) {
  return {
    settlement_id: settlement.settlement_id,
    merchant_id: settlement.merchant_id,
    settled_on: settlement.settled_on,
    amount: money(settlement.cents),
    currency: settlement.currency,
    batch: settlement.batch,
  };
}

/** Builds every feed the workflow will receive, defects included. */
function generateFeeds() {
  const random = seededRandom(20261124);
  const backfill = generateNight(random, backfillDay, 1, 400);
  const feeds = nights.map((day, index) =>
    generateNight(random, day, 1_000 * (index + 1), 250 + index * 10));

  // Night 2 has problems the loader may fix on the branch: a partner sent
  // some currencies in lower case and a few zero-amount test settlements.
  const fixable = feeds[1];
  for (const index of [3, 17, 40, 41, 90, 200]) {
    fixable[index].currency = fixable[index].currency.toLowerCase();
  }
  for (const index of [5, 60, 61, 250]) {
    fixable[index].cents = 0n;
  }

  // Night 3 is broken beyond repair: missing merchants, settlement IDs that
  // collide with published history, refunds booked as negative
  // settlements, and merchants that do not exist.
  const broken = feeds[2];
  for (const index of [2, 4, 6, 8]) {
    broken[index].merchant_id = null;
  }
  for (const [index, reused] of [[10, 7n], [11, 1_005n], [12, 2_010n]]) {
    broken[index].settlement_id = reused;
  }
  for (const index of [20, 21]) {
    broken[index].cents = -broken[index].cents;
  }
  for (const index of [30, 31, 32, 33, 34]) {
    broken[index].merchant_id = 999;
  }
  return { backfill, feeds };
}

/** The data-quality metrics computed independently from the generator. */
function expectedQuality(rows) {
  const ids = new Map();
  for (const row of rows) {
    ids.set(row.settlement_id, (ids.get(row.settlement_id) ?? 0) + 1);
  }
  const known = new Set(merchantIds);
  return {
    rows: BigInt(rows.length),
    nullMerchants: BigInt(rows.filter((row) =>
      row.merchant_id === null).length),
    negativeAmounts: BigInt(rows.filter((row) => row.cents < 0n).length),
    zeroAmounts: BigInt(rows.filter((row) => row.cents === 0n).length),
    badCurrencies: BigInt(rows.filter((row) =>
      !currencies.includes(row.currency)).length),
    duplicateKeys: BigInt([...ids.values()].filter((count) =>
      count > 1).length),
    orphanMerchants: BigInt(rows.filter((row) =>
      row.merchant_id !== null && !known.has(row.merchant_id)).length),
  };
}

const clean = {
  nullMerchants: 0n,
  negativeAmounts: 0n,
  zeroAmounts: 0n,
  badCurrencies: 0n,
  duplicateKeys: 0n,
  orphanMerchants: 0n,
};

function expectedDailyTotals(rows) {
  const days = new Map();
  for (const row of rows) {
    const day = days.get(row.settled_on) ?? { count: 0n, cents: 0n };
    day.count += 1n;
    day.cents += row.cents;
    days.set(row.settled_on, day);
  }
  return [...days.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([day, totals]) => [day, totals.count, money(totals.cents)]);
}

const dailyTotalsQuery =
  'SELECT settled_on, COUNT(*), SUM(amount) FROM settlements';

export async function runWriteAuditPublish(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const { backfill, feeds } = generateFeeds();
  const published = [...backfill];
  let quarantinedSnapshot;
  let abandonedSnapshot;

  const mainSnapshot = async () =>
    (await catalog.loadTableMetadata(settlements))
      .metadata['current-snapshot-id'];
  const refSnapshot = async (name) =>
    (await catalog.loadTableMetadata(settlements))
      .metadata.refs[name]?.['snapshot-id'];

  /** Runs the audit suite against a branch or tag with time travel. */
  const audit = async (ref) => {
    const parameters = [ref];
    const [[rows, nullMerchants, negativeAmounts, zeroAmounts,
      badCurrencies]] = await lake.rows(
      'SELECT COUNT(*), COUNT_IF(merchant_id IS NULL), ' +
        'COUNT_IF(amount < 0), COUNT_IF(amount = 0), ' +
        "COUNT_IF(currency NOT IN ('EUR', 'GBP', 'USD')) " +
        'FROM settlements VERSION AS OF $1',
      { ...pay, parameters },
    );
    const [[duplicateKeys]] = await lake.rows(
      'SELECT COUNT(*) FROM (SELECT settlement_id ' +
        'FROM settlements VERSION AS OF $1 ' +
        'GROUP BY settlement_id HAVING COUNT(*) > 1) duplicates',
      { ...pay, parameters },
    );
    const [[orphanMerchants]] = await lake.rows(
      'SELECT COUNT(*) FROM settlements VERSION AS OF $1 s ' +
        'LEFT JOIN merchants m ON s.merchant_id = m.merchant_id ' +
        'WHERE s.merchant_id IS NOT NULL AND m.merchant_id IS NULL',
      { ...pay, parameters },
    );
    return {
      rows,
      nullMerchants,
      negativeAmounts,
      zeroAmounts,
      badCurrencies,
      duplicateKeys,
      orphanMerchants,
    };
  };

  const readMain = () => lake.rows(
    `${dailyTotalsQuery} GROUP BY settled_on ORDER BY settled_on`,
    pay,
  );

  await t.test('publish the merchant dimension and the initial backfill', async () => {
    await catalog.createNamespace(['pay'], { owner: 'payments-data-eng' });
    await catalog.createTable(merchants, merchantSchema);
    await catalog.append(merchants, merchantIds.map((merchantId) => ({
      merchant_id: merchantId,
      name: `merchant-${merchantId}`,
    })));
    await catalog.createTable(settlements, settlementSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 3,
          'field-id': 1000,
          name: 'settled_on',
          transform: 'identity',
        }],
      },
    });
    await catalog.append(settlements, backfill.map(toRow));
    assert.deepEqual(await readMain(), expectedDailyTotals(published));
    assert.deepEqual(
      await audit('main'),
      { ...clean, rows: BigInt(backfill.length) },
    );
  });

  await t.test('stage night 1 on an audit branch and publish it with SQL', async () => {
    await lake.execute('ALTER TABLE settlements CREATE BRANCH audit', pay);
    const before = await mainSnapshot();
    assert.equal(await refSnapshot('audit'), before);

    await catalog.append(settlements, feeds[0].map(toRow), {
      branch: 'audit',
    });
    // Dashboards keep reading main while the night is under audit.
    assert.equal(await mainSnapshot(), before);
    assert.deepEqual(await readMain(), expectedDailyTotals(published));
    assert.deepEqual(
      await audit('audit'),
      expectedQuality([...published, ...feeds[0]]),
    );
    assert.deepEqual(
      await audit('audit'),
      { ...clean, rows: BigInt(published.length + feeds[0].length) },
    );

    await lake.execute(
      "CALL system.fast_forward(table => 'pay.settlements', " +
        "branch => 'main', to => 'audit')",
      pay,
    );
    published.push(...feeds[0]);
    assert.equal(await mainSnapshot(), await refSnapshot('audit'));
    assert.deepEqual(await readMain(), expectedDailyTotals(published));
  });

  await t.test('remediate night 2 on the branch before publishing it', async () => {
    const before = await mainSnapshot();
    await catalog.append(settlements, feeds[1].map(toRow), {
      branch: 'audit',
    });
    const staged = [...published, ...feeds[1]];
    const findings = await audit('audit');
    assert.deepEqual(findings, expectedQuality(staged));
    assert.equal(findings.badCurrencies, 6n);
    assert.equal(findings.zeroAmounts, 4n);

    // Fix the partner's lower-case currencies and drop test settlements,
    // writing only to the audit branch.
    const fixed = await lake.execute(
      `UPDATE ${reference ? 'pay.' : ''}settlements.branch_audit ` +
        'SET currency = UPPER(currency) ' +
        "WHERE currency IN ('eur', 'gbp', 'usd')",
      pay,
    );
    if (!reference) {
      assert.equal(fixed.kind, 'write');
    }
    await lake.execute(
      `DELETE FROM ${reference ? 'pay.' : ''}settlements.branch_audit ` +
        'WHERE amount = 0',
      pay,
    );
    assert.equal(await mainSnapshot(), before);
    assert.deepEqual(await readMain(), expectedDailyTotals(published));

    const remediated = feeds[1]
      .filter(({ cents }) => cents !== 0n)
      .map((row) => ({ ...row, currency: row.currency.toUpperCase() }));
    assert.deepEqual(
      await audit('audit'),
      expectedQuality([...published, ...remediated]),
    );
    assert.deepEqual(
      await audit('audit'),
      { ...clean, rows: BigInt(published.length + remediated.length) },
    );

    await catalog.fastForwardBranch(settlements, 'main', 'audit');
    published.push(...remediated);
    assert.deepEqual(await readMain(), expectedDailyTotals(published));
  });

  await t.test('quarantine night 3 after it fails the audit', async () => {
    const before = await mainSnapshot();
    await catalog.append(settlements, feeds[2].map(toRow), {
      branch: 'audit',
    });
    const findings = await audit('audit');
    assert.deepEqual(
      findings,
      expectedQuality([...published, ...feeds[2]]),
    );
    assert.deepEqual(
      {
        nullMerchants: findings.nullMerchants,
        duplicateKeys: findings.duplicateKeys,
        negativeAmounts: findings.negativeAmounts,
        orphanMerchants: findings.orphanMerchants,
      },
      {
        nullMerchants: 4n,
        duplicateKeys: 3n,
        negativeAmounts: 2n,
        orphanMerchants: 5n,
      },
    );

    // Keep the rejected snapshot under a tag for the incident review, then
    // point the branch back at main for the next night.
    quarantinedSnapshot = await refSnapshot('audit');
    await catalog.createRef(
      settlements,
      'quarantine-2026-11-26',
      quarantinedSnapshot,
      'tag',
    );
    await catalog.setRef(settlements, 'audit', before, 'branch');
    assert.equal(await refSnapshot('audit'), before);
    assert.equal(await mainSnapshot(), before);
    assert.deepEqual(await readMain(), expectedDailyTotals(published));
    assert.deepEqual(
      await audit('audit'),
      { ...clean, rows: BigInt(published.length) },
    );
    const [[evidence]] = await lake.rows(
      'SELECT COUNT(*) FROM settlements ' +
        "VERSION AS OF 'quarantine-2026-11-26' WHERE batch = $1",
      { ...pay, parameters: [`night-${nights[2]}`] },
    );
    assert.equal(evidence, BigInt(feeds[2].length));

    // The quarantined commit never became part of main's lineage.
    const history = await lake.rows(
      'SELECT snapshot_id, is_current_ancestor ' +
        `FROM ${reference ? 'pay.' : ''}settlements.history`,
      pay,
    );
    assert.ok(history.every(([snapshotId, ancestor]) =>
      snapshotId !== quarantinedSnapshot && ancestor === true));
  });

  await t.test('refuse to fast-forward when a hotfix moved main during the audit', async () => {
    await catalog.append(settlements, feeds[3].map(toRow), {
      branch: 'audit',
    });
    // An on-call engineer lands a hotfix directly on main from another
    // process while night 4 waits for review.
    const hotfixRandom = seededRandom(77);
    const hotfix = generateNight(hotfixRandom, nights[2], 9_000, 12)
      .map((row) => ({ ...row, batch: 'hotfix-2026-11-26' }));
    const oncall = await lake.connect();
    await oncall.append(settlements, hotfix.map(toRow));
    published.push(...hotfix);
    const mainAfterHotfix = await mainSnapshot();

    const failure = await lake.sqlFailure(
      "CALL system.fast_forward(table => 'pay.settlements', " +
        "branch => 'main', to => 'audit')",
      { ...pay, mode: 'execute' },
    );
    assert.equal(failure.status, 400);
    if (reference) {
      assert.match(failure.error.message, /main is not an ancestor/u);
    } else {
      assert.equal(failure.error.sqlCode, 'INVALID_OPERATION');
    }
    await assert.rejects(
      catalog.fastForwardBranch(settlements, 'main', 'audit'),
      /not an ancestor/u,
    );
    // Nothing from night 4 leaked into main, and the hotfix is intact.
    assert.equal(await mainSnapshot(), mainAfterHotfix);
    assert.deepEqual(await readMain(), expectedDailyTotals(published));

    // Rebase: reset the branch onto the new main, reload, audit, publish.
    abandonedSnapshot = await refSnapshot('audit');
    await catalog.setRef(settlements, 'audit', mainAfterHotfix, 'branch');
    await catalog.append(settlements, feeds[3].map(toRow), {
      branch: 'audit',
    });
    assert.deepEqual(
      await audit('audit'),
      { ...clean, rows: BigInt(published.length + feeds[3].length) },
    );
    await lake.execute(
      "CALL system.fast_forward(table => 'pay.settlements', " +
        "branch => 'main', to => 'audit')",
      pay,
    );
    published.push(...feeds[3]);
    assert.deepEqual(await readMain(), expectedDailyTotals(published));
  });

  await t.test('handle numeric-looking ref names and ref name collisions', async () => {
    await lake.execute(
      'ALTER TABLE settlements CREATE BRANCH `release-2026`',
      pay,
    );
    const [[releaseRows]] = await lake.rows(
      "SELECT COUNT(*) FROM settlements VERSION AS OF 'release-2026'",
      pay,
    );
    assert.equal(releaseRows, BigInt(published.length));

    // Numeric-looking text selects a snapshot ID when present. When no such
    // snapshot exists, iceberg-sql resolves the matching branch or tag.
    await catalog.createRef(settlements, '2026', await mainSnapshot(), 'tag');
    if (reference) {
      const numeric = await lake.sqlFailure(
        "SELECT COUNT(*) FROM settlements VERSION AS OF '2026'",
        pay,
      );
      assert.equal(numeric.status, 400);
      assert.match(numeric.error.message, /Cannot find snapshot with ID 2026/u);
    } else {
      const [[numericRefRows]] = await lake.rows(
        "SELECT COUNT(*) FROM settlements VERSION AS OF '2026'",
        pay,
      );
      assert.equal(numericRefRows, BigInt(published.length));
    }

    const refsBefore = (await catalog.loadTableMetadata(settlements))
      .metadata.refs;
    const collision = await lake.sqlFailure(
      'ALTER TABLE settlements CREATE TAG audit',
      { ...pay, mode: 'execute' },
    );
    assert.equal(collision.status, 409);
    await assert.rejects(
      catalog.createRef(settlements, 'audit', await mainSnapshot(), 'tag'),
      /already exists/u,
    );
    const skipped = await lake.execute(
      'ALTER TABLE settlements CREATE BRANCH IF NOT EXISTS audit',
      pay,
    );
    if (!reference) {
      assert.equal(skipped.status, 'skipped');
    }
    await assert.rejects(
      catalog.removeRef(settlements, 'main'),
      /non-main/u,
    );
    assert.deepEqual(
      (await catalog.loadTableMetadata(settlements)).metadata.refs,
      refsBefore,
    );
    const refs = await lake.rows(
      `SELECT name, type FROM ${reference ? 'pay.' : ''}` +
        'settlements.refs ORDER BY name',
      pay,
    );
    assert.deepEqual(refs, [
      ['2026', 'TAG'],
      ['audit', 'BRANCH'],
      ['main', 'BRANCH'],
      ['quarantine-2026-11-26', 'TAG'],
      ['release-2026', 'BRANCH'],
    ]);
  });

  const report =
    `${dailyTotalsQuery} GROUP BY settled_on ORDER BY settled_on`;

  await t.test('reconcile published settlements and main lineage', async () => {
    assert.deepEqual(
      await lake.rows(report, pay),
      expectedDailyTotals(published),
    );
    // Every state main ever pointed at lies on its current ancestry, and
    // neither rejected attempt does.
    const parents = new Map(await lake.rows(
      `SELECT snapshot_id, parent_id FROM ${reference ? 'pay.' : ''}` +
        'settlements.snapshots',
      pay,
    ));
    const ancestry = new Set();
    for (
      let snapshotId = await mainSnapshot();
      snapshotId !== null && snapshotId !== undefined;
      snapshotId = parents.get(snapshotId)
    ) {
      ancestry.add(snapshotId);
    }
    const history = await lake.rows(
      `SELECT snapshot_id FROM ${reference ? 'pay.' : ''}` +
        'settlements.history',
      pay,
    );
    assert.equal(history.length, 5);
    assert.ok(history.every(([snapshotId]) => ancestry.has(snapshotId)));
    assert.equal(ancestry.has(quarantinedSnapshot), false);
    assert.equal(ancestry.has(abandonedSnapshot), false);
    const [[duplicates]] = await lake.rows(
      'SELECT COUNT(*) FROM (SELECT settlement_id FROM settlements ' +
        'GROUP BY settlement_id HAVING COUNT(*) > 1) duplicates',
      pay,
    );
    assert.equal(duplicates, 0n);
    lake.assertNoServerErrors();
  });

  await t.test(
    'cross-check main with an in-process SQL session',
    async () => {
      const session = lake.clientSql(catalog, ['pay']);
      assert.deepEqual(
        normalizeSqlRows((await session.query(report)).rows),
        expectedDailyTotals(published),
      );
    },
  );

  await t.test('stage a night with SQL INSERT INTO the audit branch', async () => {
    await lake.execute(
      'CREATE TABLE late_settlements (settlement_id BIGINT NOT NULL, ' +
        'amount DECIMAL(12,2))',
      pay,
    );
    await lake.execute(
      'INSERT INTO late_settlements VALUES (1, 10.00), (2, 20.00)',
      pay,
    );
    await lake.execute(
      'ALTER TABLE late_settlements CREATE BRANCH audit',
      pay,
    );
    await lake.execute(
      `INSERT INTO ${reference ? 'pay.' : ''}` +
        'late_settlements.branch_audit VALUES (3, 30.00)',
      pay,
    );
    const [[mainRows]] = await lake.rows(
      'SELECT COUNT(*) FROM late_settlements',
      pay,
    );
    const [[auditRows]] = await lake.rows(
      "SELECT COUNT(*) FROM late_settlements VERSION AS OF 'audit'",
      pay,
    );
    assert.deepEqual([mainRows, auditRows], [2n, 3n]);
  });
}
