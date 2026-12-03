// Workflow 07: a double-entry general ledger with multi-table commits.
//
// Every journal batch writes its lines and its control header to two tables.
// The posting service uses the catalog's multi-table transaction endpoint so
// readers never see lines without a header or a header without its lines.
// Several posting workers race on the same tables, a failing worker must
// leave nothing behind, and a stale commit requirement must reject the whole
// transaction. At every point the books must balance.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  mapLimit,
  money,
  normalizeSqlRows,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const accounts = ['1000-cash', '1100-receivables', '2000-payables',
  '2100-tax-payable', '4000-revenue', '5000-cogs', '6000-opex'];

const linesSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'batch_id', required: true, type: 'long' },
    { id: 2, name: 'line_no', required: true, type: 'int' },
    { id: 3, name: 'account', required: true, type: 'string' },
    { id: 4, name: 'debit', required: true, type: 'decimal(18,2)' },
    { id: 5, name: 'credit', required: true, type: 'decimal(18,2)' },
    { id: 6, name: 'posted_at', required: true, type: 'timestamptz' },
  ],
};

const batchesSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'batch_id', required: true, type: 'long' },
    { id: 2, name: 'source', required: true, type: 'string' },
    { id: 3, name: 'line_count', required: true, type: 'int' },
    { id: 4, name: 'control_total', required: true, type: 'decimal(18,2)' },
    { id: 5, name: 'posted_at', required: true, type: 'timestamptz' },
  ],
};

function split(random, total, parts) {
  const cuts = new Set();
  while (cuts.size < parts - 1) {
    cuts.add(BigInt(random.integer(1, Number(total) - 1)));
  }
  const points = [0n, ...[...cuts].sort((left, right) =>
    Number(left - right)), total];
  return points.slice(1).map((point, index) => point - points[index]);
}

/** Builds balanced journal batches: debits always equal credits. */
function journalBatch(random, batchId, source, postedAt) {
  const total = BigInt(random.integer(1_000, 5_000_000));
  const debits = split(random, total, random.integer(1, 4));
  const credits = split(random, total, random.integer(1, 4));
  const lines = [
    ...debits.map((cents) => ({ cents, side: 'debit' })),
    ...credits.map((cents) => ({ cents, side: 'credit' })),
  ].map(({ cents, side }, index) => ({
    batch_id: batchId,
    line_no: index + 1,
    account: random.pick(accounts),
    debit: money(side === 'debit' ? cents : 0n),
    credit: money(side === 'credit' ? cents : 0n),
    posted_at: postedAt,
  }));
  return {
    header: {
      batch_id: batchId,
      source,
      line_count: lines.length,
      control_total: money(total),
      posted_at: postedAt,
    },
    lines,
    total,
  };
}

function trialBalance(posted) {
  const balances = new Map();
  for (const { lines } of posted) {
    for (const line of lines) {
      const value = BigInt(line.debit.replace('.', '')) -
        BigInt(line.credit.replace('.', ''));
      balances.set(line.account, (balances.get(line.account) ?? 0n) + value);
    }
  }
  return [...balances.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([account, cents]) => [account, money(cents)]);
}

test('07 double-entry ledger with atomic multi-table commits and concurrent posters', async (t) => {
  const lake = await startLakehouse(t, {
    limits: { rest: { maxTransactionTables: 2 } },
  });
  const catalog = await lake.connect();
  const random = seededRandom(7_007);
  const lines = { namespace: ['ledger'], name: 'journal_lines' };
  const batches = { namespace: ['ledger'], name: 'journal_batches' };
  const auditLog = { namespace: ['ledger'], name: 'posting_audit' };
  const sql = { namespace: ['ledger'] };
  const posted = [];
  let nextBatch = 1n;

  const post = (source, count) => {
    const journal = Array.from({ length: count }, () => {
      const batchId = nextBatch;
      nextBatch += 1n;
      return journalBatch(random, batchId, source,
        new Date(Date.UTC(2026, 10, 30, 12) + Number(batchId) * 1_000));
    });
    return {
      journal,
      commit: () => catalog.transaction([lines, batches], async (work) => {
        await work.table(lines).append(journal.flatMap(({ lines: rows }) =>
          rows));
        await work.table(batches).append(journal.map(({ header }) =>
          header));
      }, { retries: 20 }),
    };
  };

  const assertBooksBalance = async () => {
    const [[debits, credits]] = await lake.rows(
      'SELECT SUM(debit), SUM(credit) FROM journal_lines', sql);
    assert.equal(debits, credits, 'debits must equal credits');
    const [[mismatched, orphanLines, orphanHeaders]] = await lake.rows(`
      SELECT
        (SELECT COUNT(*) FROM journal_batches b
           JOIN (SELECT batch_id, COUNT(*) AS line_total,
                        SUM(debit) AS debit_total,
                        SUM(credit) AS credit_total
                 FROM journal_lines GROUP BY batch_id) l
             ON b.batch_id = l.batch_id
          WHERE b.line_count <> l.line_total
             OR b.control_total <> l.debit_total
             OR l.debit_total <> l.credit_total),
        (SELECT COUNT(DISTINCT batch_id) FROM journal_lines l
          WHERE NOT EXISTS (SELECT 1 FROM journal_batches b
                             WHERE b.batch_id = l.batch_id)),
        (SELECT COUNT(*) FROM journal_batches b
          WHERE NOT EXISTS (SELECT 1 FROM journal_lines l
                             WHERE l.batch_id = b.batch_id))`, sql);
    assert.deepEqual([mismatched, orphanLines, orphanHeaders], [0n, 0n, 0n]);
    const [[headerCount]] = await lake.rows(
      'SELECT COUNT(*) FROM journal_batches', sql);
    assert.equal(headerCount, BigInt(posted.length));
  };

  await t.test('provision ledger tables and confirm atomic commit support', async () => {
    await catalog.createNamespace(['ledger'], {
      owner: 'finance-engineering',
      'compliance.sox': 'in-scope',
    });
    await catalog.createTable(lines, linesSchema, { formatVersion: 2 });
    await catalog.createTable(batches, batchesSchema, { formatVersion: 2 });
    await catalog.createTable(auditLog, {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'message', required: true, type: 'string' }],
    }, { formatVersion: 2 });
    const config = await lake.rest('GET', '/v1/config');
    assert.ok(config.body.endpoints.includes(
      'POST /v1/{prefix}/transactions/commit'));
  });

  await t.test('post journal batches atomically across lines and headers', async () => {
    for (let run = 0; run < 12; run += 1) {
      const { journal, commit } = post('erp-close', 20);
      const [lineTable, batchTable] = await commit();
      posted.push(...journal);
      assert.ok(lineTable.metadata['current-snapshot-id']);
      assert.ok(batchTable.metadata['current-snapshot-id']);
    }
    await assertBooksBalance();
  });

  await t.test('leave both tables untouched when a posting worker fails', async () => {
    const before = await Promise.all([lines, batches].map((id) =>
      catalog.loadTableMetadata(id)));
    const { journal } = post('erp-close', 5);
    await assert.rejects(
      catalog.transaction([lines, batches], async (work) => {
        await work.table(lines).append(journal.flatMap(({ lines: rows }) =>
          rows));
        throw new Error('header service unavailable');
      }),
      /header service unavailable/u,
    );
    const after = await Promise.all([lines, batches].map((id) =>
      catalog.loadTableMetadata(id)));
    assert.deepEqual(
      after.map(({ metadataLocation }) => metadataLocation),
      before.map(({ metadataLocation }) => metadataLocation),
    );
    await assertBooksBalance();
  });

  await t.test('reject a transaction whose requirement is stale', async () => {
    const [lineTable, batchTable] = await Promise.all([lines, batches].map(
      (id) => catalog.loadTableMetadata(id)));
    const staleSnapshot = lineTable.metadata.snapshots[0]['snapshot-id'];
    assert.notEqual(staleSnapshot, lineTable.metadata['current-snapshot-id']);
    const response = await lake.rest('POST', '/v1/transactions/commit', {
      'table-changes': [
        {
          identifier: lines,
          requirements: [{
            type: 'assert-ref-snapshot-id',
            ref: 'main',
            'snapshot-id': staleSnapshot,
          }],
          updates: [{
            action: 'set-properties',
            updates: { 'ledger.locked-period': '2026-10' },
          }],
        },
        {
          identifier: batches,
          requirements: [{
            type: 'assert-ref-snapshot-id',
            ref: 'main',
            'snapshot-id': batchTable.metadata['current-snapshot-id'],
          }],
          updates: [{
            action: 'set-properties',
            updates: { 'ledger.locked-period': '2026-10' },
          }],
        },
      ],
    });
    assert.equal(response.status, 409);
    assert.equal(response.body.error.type, 'CommitFailedException');
    for (const id of [lines, batches]) {
      const { metadata } = await catalog.loadTableMetadata(id);
      assert.equal(metadata.properties['ledger.locked-period'], undefined);
    }
  });

  await t.test('enforce the configured transaction size limit', async () => {
    const response = await lake.rest('POST', '/v1/transactions/commit', {
      'table-changes': [lines, batches, auditLog].map((identifier) => ({
        identifier,
        requirements: [],
        updates: [{
          action: 'set-properties',
          updates: { 'ledger.reviewed': 'true' },
        }],
      })),
    });
    assert.equal(response.status, 413);
    for (const id of [lines, batches, auditLog]) {
      const { metadata } = await catalog.loadTableMetadata(id);
      assert.equal(metadata.properties['ledger.reviewed'], undefined);
    }
  });

  await t.test('keep the books balanced while three posting workers race', async () => {
    // Racing commits on the same tables conflict and are rebased by the
    // client, so this stays small to keep the suite fast.
    const runs = Array.from({ length: 6 }, (_, index) =>
      post(`subledger-${index % 3}`, 6));
    const outcomes = await mapLimit(runs, 3, async ({ journal, commit }) => {
      try {
        await commit();
        return { journal, committed: true };
      } catch (error) {
        return { journal, committed: false, error };
      }
    });
    for (const outcome of outcomes) {
      if (outcome.committed) {
        posted.push(...outcome.journal);
      } else {
        assert.equal(outcome.error.status, 409, String(outcome.error));
      }
    }
    const committed = outcomes.filter(({ committed: done }) => done).length;
    t.diagnostic(`concurrent posting runs committed: ${committed}/6`);
    assert.ok(committed >= 1);
    await assertBooksBalance();
  });

  await t.test('produce the month-end trial balance', async () => {
    const report =
      'SELECT account, SUM(debit) - SUM(credit) AS balance ' +
      'FROM journal_lines GROUP BY account ORDER BY account';
    const server = await lake.rows(report, sql);
    assert.deepEqual(server, trialBalance(posted));
    const session = lake.clientSql(catalog, ['ledger']);
    assert.deepEqual(normalizeSqlRows((await session.query(report)).rows),
      server);
    const [[net]] = await lake.rows(
      'SELECT SUM(debit - credit) FROM journal_lines', sql);
    assert.equal(net, '0.00');
    const [[headers, controlTotal]] = await lake.rows(
      'SELECT COUNT(*), SUM(control_total) FROM journal_batches', sql);
    assert.equal(headers, BigInt(posted.length));
    assert.equal(controlTotal, money(posted.reduce((sum, { total }) =>
      sum + total, 0n)));
    lake.assertNoServerErrors();
  });
});
