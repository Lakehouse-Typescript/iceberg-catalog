// Reference workflow 27: incremental downstream consumers with exactly-once
// delivery, on Apache Spark + Iceberg Java + Apache Polaris.
//
// Same payments scenario as test/workflows/27. The producer appends,
// charges back (copy-on-write deletes), voids a merchant (row rewrites), and
// compacts through the TypeScript client on Polaris.
//
// - billing reads the changelog with the TypeScript client and commits its
//   balance deltas, watermark property, and run log in one Polaris
//   multi-table transaction.
// - intake counts gross payments ever received. Spark SQL has no
//   TABLE_APPENDS, so intake reads Iceberg's changelog view
//   (`create_changelog_view` with start/end snapshot options) and keeps the
//   INSERT rows of append snapshots, then fast-forwards its checkpoint
//   branch with the Spark procedure.
// - reconciliation never runs and falls behind snapshot expiration.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
  units,
} from './reference-lakehouse.mjs';

const merchants = Array.from({ length: 8 }, (_, index) =>
  `m-${String(index + 1).padStart(2, '0')}`);
const firstMs = Date.UTC(2026, 10, 28);

const paymentSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'payment_id', required: true, type: 'long' },
    { id: 2, name: 'merchant', required: true, type: 'string' },
    { id: 3, name: 'amount', required: true, type: 'decimal(12,2)' },
    { id: 4, name: 'status', required: true, type: 'string' },
    { id: 5, name: 'created_at', required: true, type: 'timestamptz' },
  ],
};

const balanceSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'merchant', required: true, type: 'string' },
    { id: 2, name: 'amount_delta', required: true, type: 'decimal(18,2)' },
    { id: 3, name: 'source_snapshot', required: true, type: 'long' },
  ],
};

const runSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'run_id', required: true, type: 'int' },
    { id: 2, name: 'from_snapshot', required: false, type: 'long' },
    { id: 3, name: 'to_snapshot', required: true, type: 'long' },
    { id: 4, name: 'inserts', required: true, type: 'long' },
    { id: 5, name: 'deletes', required: true, type: 'long' },
  ],
};

/** The source system: every payment and its current state. */
class PaymentLedger {
  constructor() {
    this.random = seededRandom(20261128);
    this.nextId = 1n;
    this.current = new Map();
    this.gross = new Map();
  }

  batch(size) {
    const rows = [];
    for (let index = 0; index < size; index += 1) {
      const row = {
        payment_id: this.nextId,
        merchant: this.random.pick(merchants),
        amount: money(this.random.integer(100, 250_000)),
        status: 'captured',
        created_at: new Date(firstMs +
          this.random.integer(0, 3 * 86_400 - 1) * 1_000),
      };
      this.nextId += 1n;
      rows.push(row);
      this.current.set(row.payment_id, row);
      const gross = this.gross.get(row.merchant) ?? { count: 0n, cents: 0n };
      gross.count += 1n;
      gross.cents += units(row.amount);
      this.gross.set(row.merchant, gross);
    }
    return rows;
  }

  chargeBack(ids) {
    for (const id of ids) {
      this.current.delete(id);
    }
  }

  voidMerchant(merchant) {
    for (const row of this.current.values()) {
      if (row.merchant === merchant) {
        row.amount = '0.00';
        row.status = 'voided';
      }
    }
  }

  balances() {
    const totals = new Map();
    for (const row of this.current.values()) {
      totals.set(row.merchant,
        (totals.get(row.merchant) ?? 0n) + units(row.amount));
    }
    return [...totals.entries()]
      .filter(([, cents]) => cents !== 0n)
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([merchant, cents]) => [merchant, money(cents)]);
  }

  grossTotals() {
    return [...this.gross.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([merchant, { count, cents }]) => [merchant, count, money(cents)]);
  }
}

/** Spark changelog view over (from, to], created in the query's session. */
const changelog = (from, to, view = 'payment_changes') =>
  'CALL system.create_changelog_view(table => \'pay.payments\', ' +
  `options => map('start-snapshot-id', '${from}', ` +
  `'end-snapshot-id', '${to}'), changelog_view => '${view}')`;

const appendedRows =
  'SELECT c.merchant, COUNT(*), SUM(c.amount) FROM payment_changes c ' +
  'JOIN pay.payments.snapshots s ON s.snapshot_id = c._commit_snapshot_id ' +
  "WHERE c._change_type = 'INSERT' AND s.operation = 'append' " +
  'GROUP BY c.merchant';

test('27 reference: incremental consumers on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const ledger = new PaymentLedger();
  const payments = { namespace: ['pay'], name: 'payments' };
  const balance = { namespace: ['billing'], name: 'merchant_balance' };
  const runs = { namespace: ['billing'], name: 'consumer_runs' };
  const producerSnapshots = [];
  const intakeTally = new Map();
  let billingRuns = 0;

  const produce = async (label, write) => {
    const response = await write();
    const snapshotId = response.metadata['current-snapshot-id'];
    producerSnapshots.push({ label, snapshotId });
    return snapshotId;
  };

  /** Billing: changelog -> balance deltas, atomically with its watermark. */
  const runBilling = async ({ crash = false } = {}) => {
    const output = await catalog.loadTableMetadata(balance);
    const watermark = output.metadata.properties['billing.source-snapshot'];
    const source = await catalog.loadTableMetadata(payments);
    const head = source.metadata['current-snapshot-id'];
    if (watermark === String(head)) {
      return { skipped: true };
    }
    const from = watermark === 'none' ? undefined : BigInt(watermark);
    const changes = await collect(catalog.scanChanges(payments, {
      ...(from !== undefined && { fromSnapshotExclusive: from }),
      toSnapshot: head,
      columns: ['merchant', 'amount'],
    }));
    const deltas = new Map();
    let inserts = 0n;
    let deletes = 0n;
    for (const change of changes) {
      const sign = change.type === 'DELETE' ? -1n : 1n;
      inserts += sign > 0n ? 1n : 0n;
      deletes += sign < 0n ? 1n : 0n;
      deltas.set(change.row.merchant,
        (deltas.get(change.row.merchant) ?? 0n) +
          sign * units(change.row.amount));
    }
    const rows = [...deltas.entries()]
      .filter(([, cents]) => cents !== 0n)
      .map(([merchant, cents]) => ({
        merchant,
        amount_delta: money(cents),
        source_snapshot: head,
      }));
    await catalog.transaction([balance, runs], async (transaction) => {
      if (rows.length) {
        await transaction.table(balance).append(rows);
      }
      transaction.table(balance).updateProperties({
        'billing.source-snapshot': String(head),
      });
      await transaction.table(runs).append([{
        run_id: billingRuns + 1,
        from_snapshot: from ?? null,
        to_snapshot: head,
        inserts,
        deletes,
      }]);
      if (crash) {
        throw new Error('billing pod OOMKilled before commit');
      }
    });
    billingRuns += 1;
    return { skipped: false, inserts, deletes };
  };

  /** Intake: appended rows since its branch checkpoint, then advance it. */
  const runIntake = async () => {
    const { metadata } = await catalog.loadTableMetadata(payments);
    const checkpoint = metadata.refs['intake-checkpoint']['snapshot-id'];
    const head = metadata['current-snapshot-id'];
    if (checkpoint !== head) {
      const rows = await lake.rows(appendedRows, {
        namespace: ['pay'],
        setup: [changelog(checkpoint, head)],
      });
      for (const [merchant, count, total] of rows) {
        const tally = intakeTally.get(merchant) ?? { count: 0n, cents: 0n };
        tally.count += count;
        tally.cents += units(total);
        intakeTally.set(merchant, tally);
      }
    }
    await lake.execute(
      "CALL system.fast_forward(table => 'pay.payments', " +
        "branch => 'intake-checkpoint', to => 'main')",
      { namespace: ['pay'] },
    );
  };

  const assertBalancesMatchSource = async () => {
    const derived = await lake.rows(
      'SELECT merchant, SUM(amount_delta) FROM merchant_balance ' +
        'GROUP BY merchant HAVING SUM(amount_delta) <> 0 ORDER BY merchant',
      { namespace: ['billing'] },
    );
    const source = await lake.rows(
      'SELECT merchant, SUM(amount) FROM payments GROUP BY merchant ' +
        'HAVING SUM(amount) <> 0 ORDER BY merchant',
      { namespace: ['pay'] },
    );
    assert.deepEqual(source, ledger.balances());
    assert.deepEqual(derived, source);
  };

  await t.test('create the source, the consumer outputs, and the run log', async () => {
    await catalog.createNamespace(['pay'], { owner: 'payments-core' });
    await catalog.createNamespace(['billing'], { owner: 'billing-eng' });
    await catalog.createTable(payments, paymentSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 2,
          'field-id': 1000,
          name: 'merchant',
          transform: 'identity',
        }],
      },
    });
    await catalog.createTable(balance, balanceSchema, {
      formatVersion: 2,
      properties: { 'billing.source-snapshot': 'none' },
    });
    await catalog.createTable(runs, runSchema, { formatVersion: 2 });
  });

  await t.test('bootstrap from the first two producer commits', async () => {
    const first = await produce('append', () =>
      catalog.append(payments, ledger.batch(40)));
    await produce('append', () => catalog.append(payments, ledger.batch(30)));
    await lake.execute(
      `ALTER TABLE pay.payments CREATE BRANCH \`intake-checkpoint\` ` +
        `AS OF VERSION ${first}`,
      { namespace: ['pay'] },
    );
    await catalog.createRef(payments, 'recon-checkpoint', first, 'branch');
    const [[count]] = await lake.rows(
      'SELECT COUNT(*) FROM payments VERSION AS OF $1',
      { namespace: ['pay'], parameters: [first] },
    );
    assert.equal(count, 40n);
    for (const [merchant, rows, total] of await lake.rows(
      'SELECT merchant, COUNT(*), SUM(amount) FROM payments ' +
        'VERSION AS OF $1 GROUP BY merchant',
      { namespace: ['pay'], parameters: [first] },
    )) {
      intakeTally.set(merchant, { count: rows, cents: units(total) });
    }
    const result = await runBilling();
    assert.deepEqual([result.inserts, result.deletes], [70n, 0n]);
    await runIntake();
    await assertBalancesMatchSource();
  });

  await t.test('apply chargebacks exactly once despite a consumer crash', async () => {
    await produce('append', () => catalog.append(payments, ledger.batch(25)));
    const chargebacks = [3n, 17n, 41n, 77n, 90n, 91n];
    ledger.chargeBack(chargebacks);
    await produce('overwrite', () => catalog.deleteWhere(payments, {
      column: 'payment_id',
      op: 'in',
      values: chargebacks,
    }));

    const before = await catalog.loadTableMetadata(balance);
    const runsBefore = await catalog.loadTableMetadata(runs);
    await assert.rejects(runBilling({ crash: true }), /OOMKilled/u);
    const after = await catalog.loadTableMetadata(balance);
    const runsAfter = await catalog.loadTableMetadata(runs);
    assert.equal(after.metadataLocation, before.metadataLocation);
    assert.equal(runsAfter.metadataLocation, runsBefore.metadataLocation);

    const retried = await runBilling();
    assert.deepEqual([retried.inserts, retried.deletes], [25n, 6n]);
    await runIntake();
    await assertBalancesMatchSource();
  });

  await t.test('ignore compaction and follow row rewrites', async () => {
    await produce('append', () => catalog.append(payments, ledger.batch(20)));
    await produce('replace', () => catalog.compact(payments, {
      selection: { rewriteAll: true, minInputFiles: 1 },
    }));
    const compacted = await runBilling();
    assert.deepEqual([compacted.inserts, compacted.deletes], [20n, 0n]);

    ledger.voidMerchant('m-07');
    const voided = [...ledger.current.values()]
      .filter((row) => row.merchant === 'm-07').length;
    await produce('overwrite', () => catalog.updateWhere(
      payments,
      { column: 'merchant', op: 'eq', value: 'm-07' },
      { amount: '0.00', status: 'voided' },
    ));
    await produce('append', () => catalog.append(payments, ledger.batch(15)));
    const rewritten = await runBilling();
    assert.deepEqual(
      [rewritten.inserts, rewritten.deletes],
      [BigInt(voided + 15), BigInt(voided)],
    );
    await runIntake();
    await assertBalancesMatchSource();
  });

  await t.test('skip a run when nothing new has landed', async () => {
    await produce('append', () => catalog.append(payments, ledger.batch(10)));
    await produce('append', () => catalog.append(payments, ledger.batch(5)));
    assert.equal((await runBilling()).skipped, false);
    const before = await catalog.loadTableMetadata(balance);
    assert.deepEqual(await runBilling(), { skipped: true });
    const after = await catalog.loadTableMetadata(balance);
    assert.equal(after.metadataLocation, before.metadataLocation);
    await runIntake();
    await runIntake();
    await assertBalancesMatchSource();
  });

  await t.test('prove the billing run log is gap-free and exactly once', async () => {
    const log = await lake.rows(
      'SELECT run_id, from_snapshot, to_snapshot, inserts, deletes ' +
        'FROM consumer_runs ORDER BY run_id',
      { namespace: ['billing'] },
    );
    assert.equal(log.length, billingRuns);
    for (let index = 1; index < log.length; index += 1) {
      assert.equal(log[index][1], log[index - 1][2], `run ${index + 1}`);
    }
    assert.equal(log[0][1], null);
    const head = producerSnapshots.at(-1).snapshotId;
    assert.equal(log.at(-1)[2], head);
    const { metadata } = await catalog.loadTableMetadata(balance);
    assert.equal(metadata.properties['billing.source-snapshot'], String(head));
    const operations = await lake.rows(
      'SELECT operation FROM pay.payments.snapshots ORDER BY committed_at',
      { namespace: ['pay'] },
    );
    assert.deepEqual(
      operations.map(([operation]) => operation),
      producerSnapshots.map(({ label }) => label),
    );
  });

  await t.test('count gross intake once despite deletes and rewrites', async () => {
    assert.deepEqual(
      [...intakeTally.entries()]
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([merchant, { count, cents }]) =>
          [merchant, count, money(cents)]),
      ledger.grossTotals(),
    );
    const { metadata } = await catalog.loadTableMetadata(payments);
    assert.equal(
      metadata.refs['intake-checkpoint']['snapshot-id'],
      metadata['current-snapshot-id'],
    );
  });

  await t.test('reject empty and reversed changelog ranges', async () => {
    const [middle, head] = [producerSnapshots[5].snapshotId,
      producerSnapshots.at(-1).snapshotId];
    assert.deepEqual(await collect(catalog.scanAppends(payments, {
      fromSnapshotExclusive: middle,
      toSnapshot: middle,
    })), []);
    await assert.rejects(
      collect(catalog.scanAppends(payments, {
        fromSnapshotExclusive: head,
        toSnapshot: middle,
      })),
      /not an ancestor/u,
    );
    // Iceberg Java requires the start to be a strict parent ancestor, so an
    // empty (head, head] range is rejected instead of returning no rows;
    // consumers must skip a run themselves when nothing has landed.
    const empty = await lake.sqlFailure(
      'SELECT COUNT(*) FROM payment_changes',
      { namespace: ['pay'], setup: [changelog(head, head)] },
    );
    assert.equal(empty.status, 400);
    assert.match(empty.error.message, /not a parent ancestor/u);
    const reversed = await lake.sqlFailure(
      'SELECT COUNT(*) FROM payment_changes',
      { namespace: ['pay'], setup: [changelog(head, middle)] },
    );
    assert.equal(reversed.status, 400, JSON.stringify(reversed.error));
    assert.match(reversed.error.message, /ancestor/u);
  });

  await t.test('read appends between checkpoints with Spark SQL', async () => {
    const [from, to] = [producerSnapshots[1].snapshotId,
      producerSnapshots[2].snapshotId];
    const [[count]] = await lake.rows(
      "SELECT COUNT(*) FROM payment_changes WHERE _change_type = 'INSERT'",
      { namespace: ['pay'], setup: [changelog(from, to)] },
    );
    assert.equal(count, 25n);
    // The in-process iceberg-sql session agrees on the same range.
    const local = await lake.clientSql(catalog, ['pay']).query(
      'SELECT COUNT(*) FROM TABLE_APPENDS(payments, $1, $2)',
      { parameters: [from, to] },
    );
    assert.deepEqual(normalizeSqlRows(local.rows), [[25n]]);
  });

  await t.test('log the same status the SQL client received', {
    skip: 'HARNESS: checks the catalog server request log; the reference ' +
      'stack has no equivalent log to compare',
  }, () => {});

  await t.test('fail cleanly when a lagging checkpoint outlives expiration', async () => {
    await lake.execute(
      "CALL system.expire_snapshots(table => 'pay.payments', " +
        'older_than => $1, retain_last => 3)',
      {
        namespace: ['pay'],
        parameters: [{
          $type: 'timestamp',
          value: new Date(Date.now() + 1_000).toISOString(),
          withTimeZone: true,
        }],
      },
    );
    const { metadata } = await catalog.loadTableMetadata(payments);
    const retained = new Set(metadata.snapshots.map((snapshot) =>
      snapshot['snapshot-id']));
    const lagging = metadata.refs['recon-checkpoint']['snapshot-id'];
    assert.ok(retained.has(lagging));
    assert.ok(!retained.has(producerSnapshots[3].snapshotId));
    await assert.rejects(
      collect(catalog.scanAppends(payments, {
        fromSnapshotExclusive: lagging,
        toSnapshot: metadata['current-snapshot-id'],
      })),
      /not an ancestor/u,
    );
    const lagged = await lake.sqlFailure(
      'SELECT COUNT(*) FROM payment_changes',
      {
        namespace: ['pay'],
        setup: [changelog(lagging, metadata['current-snapshot-id'])],
      },
    );
    assert.ok(lagged.status >= 400 && lagged.status < 500,
      JSON.stringify(lagged));
    const expired = producerSnapshots[2].snapshotId;
    assert.ok(!retained.has(expired));
    const failure = await lake.sqlFailure(
      'SELECT COUNT(*) FROM payments VERSION AS OF $1',
      { namespace: ['pay'], parameters: [expired] },
    );
    assert.ok(failure.status >= 400 && failure.status < 500,
      JSON.stringify(failure));
    assert.deepEqual(await runBilling(), { skipped: true });
    await assertBalancesMatchSource();
    lake.assertNoServerErrors();
  });
});
