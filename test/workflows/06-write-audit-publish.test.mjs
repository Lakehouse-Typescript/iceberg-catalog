// Workflow 06: write-audit-publish (WAP) for nightly payment batches.
//
// Each nightly batch is staged on its own branch, so dashboards that read
// `main` never see unaudited data. SQL data-quality checks run against the
// branch; a passing batch is fast-forwarded into main and a failing batch is
// discarded. A month-end tag freezes the books, a bad publish is rolled back
// to the tag, and a batch whose branch fell behind a hotfix is published by
// cherry-picking the audited snapshot.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  money,
  normalizeSqlRows,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const currencies = ['EUR', 'GBP', 'USD'];
const statuses = ['authorized', 'captured', 'settled'];

const transactionSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'txn_id', required: true, type: 'long' },
    { id: 2, name: 'merchant_id', required: false, type: 'int' },
    { id: 3, name: 'card_bin', required: true, type: 'string' },
    { id: 4, name: 'amount', required: true, type: 'decimal(12,2)' },
    { id: 5, name: 'currency', required: true, type: 'string' },
    { id: 6, name: 'status', required: true, type: 'string' },
    { id: 7, name: 'txn_ts', required: true, type: 'timestamptz' },
    { id: 8, name: 'batch', required: true, type: 'string' },
  ],
};

function makeBatch(random, batch, count, state, defects = {}) {
  const rows = [];
  for (let index = 0; index < count; index += 1) {
    state.nextId += 1n;
    rows.push({
      txn_id: state.nextId,
      merchant_id: random.integer(1, 400),
      card_bin: String(random.integer(400_000, 559_999)),
      amount: money(BigInt(random.integer(100, 250_000))),
      currency: random.pick(currencies),
      status: random.pick(statuses),
      txn_ts: new Date(state.clock + index * 1_000),
      batch,
    });
  }
  state.clock += 86_400_000;
  for (let index = 0; index < (defects.nullMerchants ?? 0); index += 1) {
    rows[index * 3].merchant_id = null;
  }
  for (let index = 0; index < (defects.negativeAmounts ?? 0); index += 1) {
    rows[index * 5 + 1].amount = '-12.34';
  }
  for (let index = 0; index < (defects.replayedIds ?? 0); index += 1) {
    rows[index * 7 + 2].txn_id = BigInt(index + 1);
  }
  for (let index = 0; index < (defects.badCurrency ?? 0); index += 1) {
    rows[index * 11 + 4].currency = 'XXX';
  }
  return rows;
}

test('06 write-audit-publish for nightly payment batches with branches and tags', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(60_606);
  const state = { nextId: 0n, clock: Date.UTC(2026, 9, 1) };
  const table = { namespace: ['payments'], name: 'transactions' };
  const sql = { namespace: ['payments'] };
  let mainRows = 0;

  const mainSnapshot = async () =>
    (await catalog.loadTableMetadata(table)).metadata['current-snapshot-id'];
  const count = async (ref) => {
    const [[rows]] = await lake.rows(
      ref === undefined
        ? 'SELECT COUNT(*) FROM transactions'
        : `SELECT COUNT(*) FROM transactions VERSION AS OF '${ref}'`,
      sql,
    );
    return Number(rows);
  };

  /** The data-quality gate that every staged batch must pass. */
  const audit = async (branch, batch) => {
    const [[rows, nullMerchants, nonPositive, badCurrency]] =
      await lake.rows(`
        SELECT COUNT(*),
               COUNT_IF(merchant_id IS NULL),
               COUNT_IF(amount <= 0),
               COUNT_IF(currency NOT IN ('EUR', 'GBP', 'USD'))
        FROM transactions VERSION AS OF '${branch}'
        WHERE batch = '${batch}'`, sql);
    const [[duplicateIds]] = await lake.rows(`
      SELECT COUNT(*) FROM (
        SELECT txn_id FROM transactions VERSION AS OF '${branch}'
        GROUP BY txn_id HAVING COUNT(*) > 1
      ) duplicates`, sql);
    return {
      rows: Number(rows),
      nullMerchants: Number(nullMerchants),
      nonPositive: Number(nonPositive),
      badCurrency: Number(badCurrency),
      duplicateIds: Number(duplicateIds),
    };
  };
  const passes = (report) => report.rows > 0 && report.nullMerchants === 0 &&
    report.nonPositive === 0 && report.badCurrency === 0 &&
    report.duplicateIds === 0;

  /** Stages a batch on a branch, audits it, and publishes or discards. */
  const writeAuditPublish = async (batch, rows) => {
    const branch = `etl_${batch}`;
    await lake.execute(`ALTER TABLE transactions CREATE BRANCH ${branch}`, sql);
    await catalog.append(table, rows, { branch });
    assert.equal(await count(), mainRows, 'main must not see staged rows');
    const report = await audit(branch, batch);
    if (passes(report)) {
      await lake.execute(
        `CALL system.fast_forward('transactions', 'main', '${branch}')`,
        sql,
      );
      mainRows += rows.length;
    }
    await catalog.removeRef(table, branch);
    return report;
  };

  await t.test('bootstrap the table with the historical backfill', async () => {
    await catalog.createNamespace(['payments'], { owner: 'payments-data' });
    await catalog.createTable(table, transactionSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 2,
          'field-id': 1000,
          name: 'merchant_bucket',
          transform: 'bucket[8]',
        }],
      },
      properties: { 'write.wap.enabled': 'true' },
    });
    const history = makeBatch(random, 'backfill', 2_000, state);
    await catalog.append(table, history);
    mainRows = history.length;
    assert.equal(await count(), mainRows);
  });

  await t.test('publish a clean nightly batch through a branch', async () => {
    const before = await mainSnapshot();
    const report = await writeAuditPublish(
      '20261101', makeBatch(random, '20261101', 900, state));
    assert.deepEqual(report, {
      rows: 900, nullMerchants: 0, nonPositive: 0, badCurrency: 0,
      duplicateIds: 0,
    });
    assert.equal(await count(), mainRows);
    const { metadata } = await catalog.loadTableMetadata(table);
    const published = metadata.snapshots.find((snapshot) =>
      snapshot['snapshot-id'] === metadata['current-snapshot-id']);
    assert.equal(published['parent-snapshot-id'], before);
    assert.deepEqual(Object.keys(metadata.refs), ['main']);
  });

  await t.test('quarantine a defective batch without touching main', async () => {
    const before = await mainSnapshot();
    const report = await writeAuditPublish('20261102', makeBatch(
      random, '20261102', 900, state,
      { nullMerchants: 4, negativeAmounts: 3, replayedIds: 6, badCurrency: 2 },
    ));
    assert.deepEqual(report, {
      rows: 900, nullMerchants: 4, nonPositive: 3, badCurrency: 2,
      duplicateIds: 6,
    });
    assert.equal(await mainSnapshot(), before);
    assert.equal(await count(), mainRows);
    const [[leaked]] = await lake.rows(
      "SELECT COUNT(*) FROM transactions WHERE batch = '20261102'", sql);
    assert.equal(leaked, 0n);
  });

  await t.test('publish the redelivered batch after the upstream fix', async () => {
    const report = await writeAuditPublish(
      '20261102', makeBatch(random, '20261102', 950, state));
    assert.ok(passes(report));
    assert.equal(await count(), mainRows);
  });

  let closeSnapshot;
  let closeRows;
  await t.test('freeze the books with a month-end tag', async () => {
    await lake.execute(
      'ALTER TABLE transactions CREATE TAG close_2026_11', sql);
    closeSnapshot = await mainSnapshot();
    closeRows = mainRows;
    const refs = await lake.rows(
      'SELECT name, type, snapshot_id FROM transactions.refs ORDER BY name',
      sql,
    );
    assert.deepEqual(refs, [
      ['close_2026_11', 'TAG', closeSnapshot],
      ['main', 'BRANCH', closeSnapshot],
    ]);
  });

  await t.test('roll back a bad publish to the month-end tag', async () => {
    // A batch with wrong FX conversion passed the generic checks.
    const report = await writeAuditPublish(
      '20261201', makeBatch(random, '20261201', 700, state));
    assert.ok(passes(report));
    assert.equal(await count(), closeRows + 700);
    await catalog.rollback(table, closeSnapshot);
    mainRows = closeRows;
    assert.equal(await mainSnapshot(), closeSnapshot);
    assert.equal(await count(), closeRows);
    assert.equal(await count('close_2026_11'), closeRows);
  });

  await t.test('cherry-pick an audited batch after a hotfix moved main', async () => {
    const batch = '20261201';
    const branch = `etl_${batch}_v2`;
    await lake.execute(`ALTER TABLE transactions CREATE BRANCH ${branch}`, sql);
    const staged = await catalog.append(
      table, makeBatch(random, batch, 700, state), { branch });
    const stagedSnapshot = staged.metadata.refs[branch]['snapshot-id'];
    assert.ok(passes(await audit(branch, batch)));

    // An operator hotfix lands on main while the batch is being audited.
    await catalog.append(table, makeBatch(random, 'hotfix', 25, state));
    mainRows += 25;
    const fastForward = await lake.sqlFailure(
      `CALL system.fast_forward('transactions', 'main', '${branch}')`,
      { ...sql, mode: 'execute' },
    );
    assert.ok(fastForward.status >= 400 && fastForward.status < 500,
      JSON.stringify(fastForward));

    await catalog.cherryPick(table, stagedSnapshot);
    await catalog.removeRef(table, branch);
    mainRows += 700;
    assert.equal(await count(), mainRows);
    const [[hotfix, published]] = await lake.rows(
      "SELECT COUNT_IF(batch = 'hotfix'), COUNT_IF(batch = '20261201') " +
        'FROM transactions',
      sql,
    );
    assert.deepEqual([hotfix, published], [25n, 700n]);
  });

  await t.test('serve the frozen month-end books to finance readers', async () => {
    const totals =
      'SELECT currency, COUNT(*), SUM(amount) FROM transactions ' +
      "VERSION AS OF 'close_2026_11' GROUP BY currency ORDER BY currency";
    const server = await lake.rows(totals, sql);
    const session = lake.clientSql(catalog, ['payments']);
    assert.deepEqual(normalizeSqlRows((await session.query(totals)).rows),
      server);
    assert.equal(
      server.reduce((sum, [, rows]) => sum + rows, 0n),
      BigInt(closeRows),
    );
    const tagged = await collect(catalog.scan(table, {
      ref: 'close_2026_11',
      columns: ['batch'],
    }));
    assert.deepEqual(
      [...new Set(tagged.map(({ batch }) => batch))].sort(),
      ['20261101', '20261102', 'backfill'],
    );
    const refs = await lake.rows(
      'SELECT name, type FROM transactions.refs ORDER BY name', sql);
    assert.deepEqual(refs, [['close_2026_11', 'TAG'], ['main', 'BRANCH']]);
    lake.assertNoServerErrors();
  });
});
