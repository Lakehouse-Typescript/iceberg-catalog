// Reference port of test/scenarios/18-event-sourcing-replay.test.mjs on
// Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs from the TypeScript-trio scenario: SQL runs on Spark SQL
// (ANSI mode) through the reference shim, which reports no row counts
// (CTAS and INSERT counts come from the snapshot's `added-records`) and
// needs namespace-qualified metadata tables. Spark has no TABLE_CHANGES or
// TABLE_APPENDS: the incremental projection reads Iceberg's changelog view
// (`create_changelog_view` over (start, end] snapshot ids) and the
// appends-only consumer keeps the INSERT rows of `append` snapshots. The
// in-process iceberg-sql replay of those reports runs the original
// TABLE_CHANGES / TABLE_APPENDS queries on the same Polaris snapshots, and
// differences are checked in the last subtest. `rewrite_data_files` takes
// `options => map('rewrite-all', 'true')`. The shim maps Iceberg's commit
// ValidationException to 400, so the racing writers treat it like the
// catalog's 409.
//
// Scenario 18: replaying a bank-account event store.
//
// Producers append domain events with a per-account sequence number. The
// delivery pipeline is at-least-once and unordered: batches arrive with
// higher sequence numbers before lower ones, some events are delivered
// twice, a lagging replica emits a conflicting event for an existing
// sequence number, a few events are lost for good, and one account's
// "opened" event only shows up in a late batch.
//
// The balance projection deduplicates deliveries, resolves conflicts
// first-writer-wins, and only applies the contiguous prefix of each
// account's sequence. A poison event (a rogue test withdrawal that won the
// first-writer rule) is later removed with a row-level delete and the
// projection is rebuilt with MERGE. A second, incremental projection folds
// TABLE_CHANGES between snapshots and is compared with full recomputation,
// while an appends-only consumer misses the delete. Finally, writers race
// to append the next sequence number of one account through MERGE with
// retries and must never both win the same number.
import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  mapLimit,
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
  units,
} from './reference-lakehouse.mjs';

const accounts = Array.from({ length: 12 }, (_, index) =>
  `acct-${String(index + 1).padStart(2, '0')}`);
const firstMs = Date.UTC(2024, 9, 1);
const poisonId = 900_001n;
const credits = ['deposited', 'interest'];
const debits = ['withdrawn', 'fee'];

const eventSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'aggregate_id', required: true, type: 'string' },
    { id: 2, name: 'seq', required: true, type: 'long' },
    { id: 3, name: 'event_id', required: true, type: 'long' },
    { id: 4, name: 'event_type', required: true, type: 'string' },
    { id: 5, name: 'amount', required: true, type: 'decimal(14,2)' },
    { id: 6, name: 'occurred_at', required: true, type: 'timestamptz' },
    { id: 7, name: 'batch_no', required: true, type: 'int' },
    { id: 8, name: 'writer', required: true, type: 'string' },
  ],
};

function generateEvents() {
  const random = seededRandom(18_0001);
  let nextId = 1n;
  const events = [];
  for (const [index, account] of accounts.entries()) {
    const count = account === 'acct-09' ? 20 : random.integer(12, 24);
    let at = firstMs + index * 3_600_000;
    for (let seq = 1; seq <= count; seq += 1) {
      const type = seq === 1
        ? 'opened'
        : random.pick(['deposited', 'deposited', 'withdrawn', 'fee',
          'interest']);
      let cents = random.integer(1_000, 250_000);
      if (type === 'opened') {
        cents = 0;
      } else if (type === 'fee') {
        cents = random.integer(100, 2_500);
      } else if (type === 'interest') {
        cents = random.integer(1, 999);
      }
      at += random.integer(1, 720) * 60_000;
      const delayed = random.chance(0.15) ? 1 : 0;
      events.push({
        aggregate_id: account,
        seq: BigInt(seq),
        event_id: nextId,
        event_type: type,
        amount: money(cents),
        occurred_at: new Date(at),
        batch_no: Math.min(4,
          1 + Math.floor(((seq - 1) * 4) / count) + delayed),
        writer: 'core',
      });
      nextId += 1n;
    }
  }
  const find = (account, seq) => events.find((event) =>
    event.aggregate_id === account && event.seq === BigInt(seq));
  // A gap that a late batch fills, and a first event that arrives last.
  find('acct-04', 6).batch_no = 5;
  find('acct-11', 1).batch_no = 5;
  // Three events of acct-09 are lost for good.
  const lost = new Set([12n, 13n, 14n]);
  const kept = events.filter((event) =>
    event.aggregate_id !== 'acct-09' || !lost.has(event.seq));
  // At-least-once delivery: the same event id in two batches.
  const redelivered = [];
  for (const account of ['acct-03', 'acct-05', 'acct-06', 'acct-08',
    'acct-10']) {
    const original = find(account, random.integer(2, 10));
    redelivered.push({
      ...original,
      batch_no: Math.min(4, original.batch_no + 1),
    });
  }
  // A lagging replica writes a different event at an existing sequence
  // number in the same batch; the lower event id wins.
  const replaced = find('acct-02', 5);
  const conflict = {
    ...replaced,
    event_id: nextId,
    amount: money(units(replaced.amount) + 4_200n),
    writer: 'replica',
  };
  // The rogue withdrawal arrives a batch before the real event at seq 9.
  const legit = find('acct-07', 9);
  legit.batch_no = Math.max(3, legit.batch_no);
  const poison = {
    ...legit,
    event_id: poisonId,
    event_type: 'withdrawn',
    amount: '9999999.99',
    batch_no: 2,
    writer: 'rogue',
  };
  return [...kept, ...redelivered, conflict, poison];
}

const signedCents = (row) => {
  if (credits.includes(row.event_type)) {
    return units(row.amount);
  }
  return debits.includes(row.event_type) ? -units(row.amount) : 0n;
};

function chosenEvents(rows) {
  const firstCopy = new Map();
  for (const row of [...rows].sort((left, right) =>
    left.batch_no - right.batch_no)) {
    if (!firstCopy.has(row.event_id)) {
      firstCopy.set(row.event_id, row);
    }
  }
  const chosen = new Map();
  for (const row of firstCopy.values()) {
    const key = `${row.aggregate_id}|${row.seq}`;
    const current = chosen.get(key);
    if (!current || row.batch_no < current.batch_no ||
      (row.batch_no === current.batch_no &&
        row.event_id < current.event_id)) {
      chosen.set(key, row);
    }
  }
  return [...chosen.values()];
}

function byAccount(rows) {
  const grouped = new Map();
  for (const row of rows) {
    const list = grouped.get(row.aggregate_id) ?? [];
    list.push(row);
    grouped.set(row.aggregate_id, list);
  }
  return [...grouped.entries()]
    .sort(([left], [right]) => left.localeCompare(right));
}

/** First-writer-wins projection over the contiguous sequence prefix. */
function project(rows) {
  return byAccount(chosenEvents(rows)).map(([account, list]) => {
    list.sort((left, right) => Number(left.seq - right.seq));
    let prefix = 0;
    let balance = 0n;
    while (prefix < list.length && list[prefix].seq === BigInt(prefix + 1)) {
      balance += signedCents(list[prefix]);
      prefix += 1;
    }
    return [account, prefix ? money(balance) : null,
      prefix ? BigInt(prefix) : null, BigInt(list.length - prefix)];
  });
}

function flows(rows) {
  return byAccount(rows).map(([account, list]) => [
    account,
    money(list.filter((row) => credits.includes(row.event_type))
      .reduce((sum, row) => sum + units(row.amount), 0n)),
    money(list.filter((row) => debits.includes(row.event_type))
      .reduce((sum, row) => sum + units(row.amount), 0n)),
    BigInt(list.length),
  ]);
}

function sequenceIslands(rows) {
  const islands = [];
  for (const [account, list] of byAccount(rows)) {
    const seqs = [...new Set(list.map((row) => row.seq))]
      .sort((left, right) => Number(left - right));
    let start = seqs[0];
    for (let index = 1; index <= seqs.length; index += 1) {
      if (seqs[index] !== seqs[index - 1] + 1n) {
        islands.push([account, start, seqs[index - 1],
          seqs[index - 1] - start + 1n]);
        start = seqs[index];
      }
    }
  }
  return islands;
}

function sequenceGaps(rows) {
  const gaps = [];
  for (const [account, list] of byAccount(rows)) {
    const seqs = [...new Set(list.map((row) => row.seq))]
      .sort((left, right) => Number(left - right));
    if (seqs[0] > 1n) {
      gaps.push([account, 1n, seqs[0] - 1n]);
    }
    for (let index = 1; index < seqs.length; index += 1) {
      if (seqs[index] > seqs[index - 1] + 1n) {
        gaps.push([account, seqs[index - 1] + 1n, seqs[index] - 1n]);
      }
    }
  }
  return gaps;
}

function duplicates(rows) {
  const groups = new Map();
  for (const row of rows) {
    const key = `${row.aggregate_id}|${row.seq}`;
    const group = groups.get(key) ?? { row, copies: 0n, ids: new Set() };
    group.copies += 1n;
    group.ids.add(row.event_id);
    groups.set(key, group);
  }
  return [...groups.values()]
    .filter(({ copies }) => copies > 1n)
    .map(({ row, copies, ids }) => [row.aggregate_id, row.seq, copies,
      BigInt(ids.size), ids.size === 1 ? 'redelivery' : 'conflict'])
    .sort((left, right) => left[0].localeCompare(right[0]) ||
      Number(left[1] - right[1]));
}

function lateArrivals(rows) {
  const first = new Map();
  for (const row of rows) {
    const key = `${row.aggregate_id}|${row.seq}`;
    const batch = first.get(key)?.batch_no ?? Infinity;
    if (row.batch_no < batch) {
      first.set(key, row);
    }
  }
  const entries = [...first.values()];
  return entries
    .map((row) => {
      const seen = entries
        .filter((other) => other.aggregate_id === row.aggregate_id &&
          other.batch_no < row.batch_no)
        .reduce((max, other) => other.seq > max ? other.seq : max, -1n);
      return [row.aggregate_id, row.seq, row.batch_no, seen];
    })
    .filter(([, seq, , seen]) => seen > seq)
    .sort((left, right) => left[0].localeCompare(right[0]) ||
      Number(left[1] - right[1]));
}

const signedDelta = `
  CASE WHEN event_type IN ('deposited', 'interest') THEN amount
       WHEN event_type IN ('withdrawn', 'fee') THEN -amount
       ELSE CAST(0 AS DECIMAL(14,2)) END`;

const projectionQuery = (source) => `
  WITH delivered AS (
    SELECT aggregate_id, seq, event_id, event_type, amount, batch_no,
           ROW_NUMBER() OVER (
             PARTITION BY event_id ORDER BY batch_no) AS copy_no
    FROM ${source} AS e
  ), chosen AS (
    SELECT aggregate_id, seq, event_type, amount,
           ROW_NUMBER() OVER (
             PARTITION BY aggregate_id, seq
             ORDER BY batch_no, event_id) AS rank_at_seq
    FROM delivered WHERE copy_no = 1
  ), ordered AS (
    SELECT aggregate_id, seq, ${signedDelta} AS delta,
           ROW_NUMBER() OVER (
             PARTITION BY aggregate_id ORDER BY seq) AS position
    FROM chosen WHERE rank_at_seq = 1
  ), running AS (
    SELECT aggregate_id, seq, position,
           SUM(delta) OVER (
             PARTITION BY aggregate_id ORDER BY seq
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS balance
    FROM ordered
  )
  SELECT aggregate_id,
         MAX_BY(balance, seq) FILTER (WHERE seq = position) AS balance,
         MAX(seq) FILTER (WHERE seq = position) AS applied_through,
         COUNT_IF(seq <> position) AS held_back
  FROM running
  GROUP BY aggregate_id`;

const flowsQuery = (source) => `
  SELECT aggregate_id,
         CAST(SUM(CASE WHEN event_type IN ('deposited', 'interest')
                       THEN amount ELSE 0 END) AS DECIMAL(18,2)) AS inflow,
         CAST(SUM(CASE WHEN event_type IN ('withdrawn', 'fee')
                       THEN amount ELSE 0 END) AS DECIMAL(18,2)) AS outflow,
         COUNT(*) AS row_count
  FROM ${source} AS e
  GROUP BY aggregate_id`;

const changeSign = "CASE WHEN _change_type = 'DELETE' THEN -1 ELSE 1 END";

/** Spark's TABLE_CHANGES(events, from, to): a changelog temp view. */
const changelog = (from, to) =>
  "CALL system.create_changelog_view(table => 'bank.events', " +
  `options => map('start-snapshot-id', '${from}', ` +
  `'end-snapshot-id', '${to}'), changelog_view => 'event_changes')`;

const incrementalFlows = `
  MERGE INTO account_flows t
  USING (
    SELECT aggregate_id,
           SUM(${changeSign} * CASE WHEN event_type IN ('deposited',
             'interest') THEN amount ELSE 0 END) AS inflow,
           SUM(${changeSign} * CASE WHEN event_type IN ('withdrawn',
             'fee') THEN amount ELSE 0 END) AS outflow,
           SUM(${changeSign}) AS row_count
    FROM event_changes
    GROUP BY aggregate_id
  ) s
  ON t.aggregate_id = s.aggregate_id
  WHEN MATCHED THEN UPDATE SET
    inflow = CAST(t.inflow + s.inflow AS DECIMAL(18,2)),
    outflow = CAST(t.outflow + s.outflow AS DECIMAL(18,2)),
    row_count = t.row_count + s.row_count
  WHEN NOT MATCHED THEN INSERT (aggregate_id, inflow, outflow, row_count)
    VALUES (s.aggregate_id, CAST(s.inflow AS DECIMAL(18,2)),
            CAST(s.outflow AS DECIMAL(18,2)), s.row_count)`;

const appendNext = `
  MERGE INTO events t
  USING (
    SELECT $1 AS aggregate_id, $2 AS seq, $3 AS event_id,
           'deposited' AS event_type, CAST($4 AS DECIMAL(14,2)) AS amount,
           TIMESTAMP '2024-12-01T00:00:00Z' AS occurred_at,
           CAST(6 AS INT) AS batch_no, $5 AS writer
  ) s
  ON t.aggregate_id = s.aggregate_id AND t.seq = s.seq
  WHEN NOT MATCHED THEN INSERT
    (aggregate_id, seq, event_id, event_type, amount, occurred_at,
     batch_no, writer)
    VALUES (s.aggregate_id, s.seq, s.event_id, s.event_type, s.amount,
            s.occurred_at, s.batch_no, s.writer)`;

test('18 event sourcing replay: gaps, duplicates, poison events, incremental projections, racing writers', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const generated = generateEvents();
  const eventsId = { namespace: ['bank'], name: 'events' };
  const sql = { namespace: ['bank'] };
  const ddl = { ...sql, mode: 'execute' };
  const snapshots = [];
  const present = [];
  let crossChecks = 0;
  const differences = [];
  // Each report is replayed in iceberg-sql right away (`local` is the
  // TABLE_CHANGES / TABLE_APPENDS form of a changelog-view query).
  const report = async (query, parameters = [], { setup, local } = {}) => {
    const rows = await lake.rows(query, { ...sql, parameters, setup });
    try {
      const replayed = await lake.clientSql(catalog, ['bank'])
        .query(local ?? query, { parameters });
      assert.deepEqual(normalizeSqlRows(replayed.rows), rows);
    } catch (error) {
      differences.push(`${(local ?? query).trim().slice(0, 60)}: ${
        error.message.split('\n')[0]}`);
    }
    crossChecks += 1;
    return rows;
  };
  const head = async () => (await lake.rows(
    "SELECT snapshot_id FROM bank.events.refs WHERE name = 'main'",
    sql))[0][0];
  const snapshotCount = async (table) => (await lake.rows(
    `SELECT COUNT(*) FROM bank.${table}.snapshots`, sql))[0][0];
  // Snapshot counts around MERGE statements that change nothing.
  const noOpMerges = [];
  const sorted = (query) => `${query} ORDER BY 1`;
  const appendsTally = new Map();
  const tallyAppends = async (from, to) => {
    const appendsQuery = (source, where = '') => `
      SELECT aggregate_id,
             SUM(CASE WHEN event_type IN ('deposited', 'interest')
                      THEN amount ELSE 0 END),
             SUM(CASE WHEN event_type IN ('withdrawn', 'fee')
                      THEN amount ELSE 0 END),
             COUNT(*)
      FROM ${source}
      ${where}
      GROUP BY aggregate_id ORDER BY 1`;
    // TABLE_APPENDS: the INSERT rows of append snapshots in the changelog.
    const rows = await report(appendsQuery('event_changes c ' +
      'JOIN bank.events.snapshots s ON s.snapshot_id = c._commit_snapshot_id',
    "WHERE c._change_type = 'INSERT' AND s.operation = 'append'"),
    [from, to], {
      setup: [changelog(from, to)],
      local: appendsQuery('TABLE_APPENDS(events, $1, $2)'),
    });
    for (const [account, inflow, outflow, count] of rows) {
      const tally = appendsTally.get(account) ??
        { inflow: 0n, outflow: 0n, count: 0n };
      tally.inflow += units(inflow);
      tally.outflow += units(outflow);
      tally.count += count;
      appendsTally.set(account, tally);
    }
  };
  const appendsView = () => [...appendsTally.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([account, { inflow, outflow, count }]) =>
      [account, money(inflow), money(outflow), count]);

  await t.test('append four unordered batches with redeliveries, conflicts and gaps', async () => {
    await catalog.createNamespace(['bank'], { owner: 'core-banking' });
    await catalog.createTable(eventsId, eventSchema, { formatVersion: 2 });
    for (let batch = 1; batch <= 4; batch += 1) {
      const rows = generated.filter((row) => row.batch_no === batch);
      // Within a batch, the newest events come first.
      await catalog.append(eventsId, [...rows].reverse());
      present.push(...rows);
      snapshots.push({ label: `batch-${batch}`, id: await head(),
        rows: [...present] });
    }
    const [[count, distinctEvents]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT event_id) FROM events', sql);
    assert.equal(count, BigInt(present.length));
    assert.ok(distinctEvents < count);
  });

  await t.test('find sequence gaps and islands with gaps-and-islands logic', async () => {
    const islands = await report(`
      WITH seqs AS (SELECT DISTINCT aggregate_id, seq FROM events),
      islands AS (
        SELECT aggregate_id, seq,
               seq - ROW_NUMBER() OVER (
                 PARTITION BY aggregate_id ORDER BY seq) AS island
        FROM seqs
      )
      SELECT aggregate_id, MIN(seq), MAX(seq), COUNT(*)
      FROM islands GROUP BY aggregate_id, island
      ORDER BY aggregate_id, 2`);
    assert.deepEqual(islands, sequenceIslands(present));
    const gaps = await report(`
      WITH seqs AS (SELECT DISTINCT aggregate_id, seq FROM events),
      following AS (
        SELECT aggregate_id, seq,
               LEAD(seq) OVER (
                 PARTITION BY aggregate_id ORDER BY seq) AS next_seq
        FROM seqs
      )
      SELECT aggregate_id, seq + 1, next_seq - 1 FROM following
      WHERE next_seq > seq + 1
      UNION ALL
      SELECT aggregate_id, CAST(1 AS BIGINT), MIN(seq) - 1 FROM seqs
      GROUP BY aggregate_id HAVING MIN(seq) > 1
      ORDER BY 1, 2`);
    assert.deepEqual(gaps, sequenceGaps(present));
    assert.deepEqual(gaps, [
      ['acct-04', 6n, 6n],
      ['acct-09', 12n, 14n],
      ['acct-11', 1n, 1n],
    ]);
  });

  await t.test('separate redeliveries from conflicting sequence numbers', async () => {
    const rows = await report(`
      SELECT aggregate_id, seq, COUNT(*) AS copies,
             COUNT(DISTINCT event_id) AS distinct_events,
             CASE WHEN COUNT(DISTINCT event_id) = 1 THEN 'redelivery'
                  ELSE 'conflict' END AS kind
      FROM events
      GROUP BY aggregate_id, seq HAVING COUNT(*) > 1
      ORDER BY aggregate_id, seq`);
    assert.deepEqual(rows, duplicates(present));
    assert.deepEqual(rows.filter(([, , , , kind]) => kind === 'conflict')
      .map(([account, seq]) => [account, seq]),
    [['acct-02', 5n], ['acct-07', 9n]]);
    assert.equal(rows.filter(([, , , , kind]) =>
      kind === 'redelivery').length, 5);
  });

  await t.test('flag events that arrived after a higher sequence number', async () => {
    const rows = await report(`
      WITH firsts AS (
        SELECT aggregate_id, seq, MIN(batch_no) AS batch_no
        FROM events GROUP BY aggregate_id, seq
      ), flagged AS (
        SELECT aggregate_id, seq, batch_no,
               MAX(seq) OVER (
                 PARTITION BY aggregate_id ORDER BY batch_no
                 RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
                 AS seen_before
        FROM firsts
      )
      SELECT aggregate_id, seq, batch_no, seen_before FROM flagged
      WHERE seen_before > seq
      ORDER BY aggregate_id, seq`);
    assert.deepEqual(rows, lateArrivals(present));
    assert.ok(rows.length > 0);
  });

  await t.test('rebuild balances with running sums up to the first gap', async () => {
    const rows = await report(sorted(projectionQuery('events')));
    assert.deepEqual(rows, project(present));
    const byId = new Map(rows.map((row) => [row[0], row]));
    // The rogue withdrawal won the first-writer rule.
    assert.ok(units(byId.get('acct-07')[1]) < -900_000_000n);
    // Nothing of acct-11 applies before its "opened" event arrives.
    assert.deepEqual(byId.get('acct-11').slice(1, 3), [null, null]);
    assert.equal(byId.get('acct-04')[2], 5n);
    assert.equal(byId.get('acct-09')[2], 11n);
  });

  await t.test('snapshot the projection pinned to its source snapshot', async () => {
    const source = snapshots[3].id;
    await lake.execute('ALTER TABLE events CREATE TAG `projection-v1`', ddl);
    await lake.execute(`
      CREATE TABLE balances AS
      SELECT p.*, $1 AS source_snapshot
      FROM (${projectionQuery('events VERSION AS OF $1')}) p`,
    { ...ddl, parameters: [source] });
    // Spark reports no row count; the CTAS snapshot records it.
    const [[written]] = await lake.rows(
      "SELECT summary['added-records'] FROM bank.balances.snapshots", sql);
    assert.equal(BigInt(written), BigInt(accounts.length));
    await lake.execute(`CREATE TABLE account_flows AS
      ${flowsQuery('events VERSION AS OF $1')}`,
    { ...ddl, parameters: [source] });
    for (const [account, inflow, outflow, count] of flows(present)) {
      appendsTally.set(account, { inflow: units(inflow),
        outflow: units(outflow), count });
    }
    const stored = await report('SELECT aggregate_id, balance, ' +
      'applied_through, held_back, source_snapshot FROM balances ' +
      'ORDER BY aggregate_id');
    assert.deepEqual(stored,
      project(present).map((row) => [...row, source]));
  });

  await t.test('fold the late batch and the poison delete into incremental flows', async () => {
    const late = generated.filter((row) => row.batch_no === 5);
    await catalog.append(eventsId, late);
    present.push(...late);
    snapshots.push({ label: 'batch-5', id: await head(),
      rows: [...present] });
    await lake.execute(incrementalFlows,
      { ...sql, setup: [changelog(snapshots[3].id, snapshots[4].id)] });
    await tallyAppends(snapshots[3].id, snapshots[4].id);
    const full = () => report(sorted(flowsQuery('events')));
    const stored = () => report('SELECT * FROM account_flows ORDER BY 1');
    assert.deepEqual(await stored(), flows(present));
    assert.deepEqual(appendsView(), flows(present));

    await lake.execute('DELETE FROM events WHERE event_id = $1',
      { ...sql, parameters: [poisonId] });
    present.splice(present.findIndex((row) => row.event_id === poisonId), 1);
    snapshots.push({ label: 'poison-removed', id: await head(),
      rows: [...present] });
    const changes = await report(
      'SELECT aggregate_id, seq, event_id, _change_type FROM event_changes',
      [], {
        setup: [changelog(snapshots[4].id, snapshots[5].id)],
        local: 'SELECT aggregate_id, seq, event_id, _change_type ' +
          `FROM TABLE_CHANGES(events, ${snapshots[4].id}, ` +
          `${snapshots[5].id})`,
      });
    // Copy-on-write rewrote the survivors, but only the deleted row is a
    // change.
    assert.deepEqual(changes, [['acct-07', 9n, poisonId, 'DELETE']]);
    await lake.execute(incrementalFlows,
      { ...sql, setup: [changelog(snapshots[4].id, snapshots[5].id)] });
    await tallyAppends(snapshots[4].id, snapshots[5].id);
    assert.deepEqual(await stored(), flows(present));
    assert.deepEqual(await full(), flows(present));
    // An appends-only consumer never subtracts the deleted withdrawal.
    const drift = appendsView().map((row, index) =>
      units(row[2]) - units(flows(present)[index][2]));
    assert.deepEqual(drift.filter((value) => value !== 0n),
      [999_999_999n]);
  });

  await t.test('rebuild the projection with MERGE, touching only changed accounts', async () => {
    const source = snapshots[5].id;
    const before = project(snapshots[3].rows);
    const after = project(present);
    await lake.execute(`
      MERGE INTO balances t
      USING (
        SELECT p.*, $1 AS source_snapshot
        FROM (${projectionQuery('events VERSION AS OF $1')}) p
      ) s
      ON t.aggregate_id = s.aggregate_id
      WHEN MATCHED AND (t.balance IS DISTINCT FROM s.balance
        OR t.applied_through IS DISTINCT FROM s.applied_through
        OR t.held_back <> s.held_back) THEN UPDATE SET
          balance = s.balance, applied_through = s.applied_through,
          held_back = s.held_back, source_snapshot = s.source_snapshot
      WHEN NOT MATCHED THEN INSERT
        (aggregate_id, balance, applied_through, held_back,
         source_snapshot)
        VALUES (s.aggregate_id, s.balance, s.applied_through,
                s.held_back, s.source_snapshot)
      WHEN NOT MATCHED BY SOURCE THEN DELETE`,
    { ...sql, parameters: [source] });
    const stored = await report('SELECT aggregate_id, balance, ' +
      'applied_through, held_back FROM balances ORDER BY aggregate_id');
    assert.deepEqual(stored, after);
    const changed = after.filter((row, index) =>
      JSON.stringify(row, (_, value) => String(value)) !==
        JSON.stringify(before[index], (_, value) => String(value)))
      .map(([account]) => account);
    assert.deepEqual(changed, ['acct-04', 'acct-07', 'acct-11']);
    const refreshed = await lake.rows(
      'SELECT aggregate_id FROM balances WHERE source_snapshot = $1 ' +
        'ORDER BY 1',
      { ...sql, parameters: [source] },
    );
    assert.deepEqual(refreshed.map(([account]) => account), changed);
    // The real seq 9 event of acct-07 replaces the deleted poison.
    const acct07 = after.find(([account]) => account === 'acct-07');
    assert.ok(units(acct07[1]) > -100_000_000n);
  });

  await t.test('see no changes across compaction and replay every snapshot', async () => {
    const flowsSnapshots = await snapshotCount('account_flows');
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'bank.events', " +
        "options => map('rewrite-all', 'true'))",
      ddl,
    );
    snapshots.push({ label: 'compacted', id: await head(),
      rows: [...present] });
    const [from, to] = [snapshots[5].id, snapshots[6].id];
    assert.deepEqual(await report('SELECT COUNT(*) FROM event_changes', [], {
      setup: [changelog(from, to)],
      local: `SELECT COUNT(*) FROM TABLE_CHANGES(events, ${from}, ${to})`,
    }), [[0n]]);
    await lake.execute(incrementalFlows,
      { ...sql, setup: [changelog(from, to)] });
    // Checked in its own subtest below (a Spark bug commits a snapshot).
    noOpMerges.push({
      statement: 'incremental MERGE over an empty change set',
      before: flowsSnapshots,
      after: await snapshotCount('account_flows'),
    });
    for (const { label, id, rows } of snapshots) {
      assert.deepEqual(
        await report(sorted(projectionQuery('events VERSION AS OF $1')),
          [id]),
        project(rows),
        label,
      );
    }
    assert.deepEqual(
      await report(sorted(projectionQuery(
        "events VERSION AS OF 'projection-v1'"))),
      project(snapshots[3].rows),
    );
  });

  const ownerOf = async (account, seq) => (await lake.rows(
    'SELECT event_id FROM events WHERE aggregate_id = $1 AND seq = $2',
    { ...sql, parameters: [account, seq] },
  )).map(([eventId]) => eventId);
  const nextSeq = async (account) => (await lake.rows(
    'SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE aggregate_id = $1',
    { ...sql, parameters: [account] },
  ))[0][0];
  const tryAppend = (account, seq, eventId, writer) => lake.sqlRequest(
    appendNext,
    {
      ...sql,
      mode: 'execute',
      parameters: [account, seq, eventId, '25.00', writer],
    },
  );

  await t.test('detect a lost append race and retry with the next sequence number', async () => {
    const account = 'acct-01';
    const seq = await nextSeq(account);
    const before = await snapshotCount('events');
    // Both writers read the same head before either one commits.
    const first = await tryAppend(account, seq, 800_001n, 'writer-a');
    assert.equal(first.status, 200);
    await first.json();
    const beforeSecond = await snapshotCount('events');
    const second = await tryAppend(account, seq, 800_002n, 'writer-b');
    assert.equal(second.status, 200);
    await second.json();
    noOpMerges.push({
      statement: 'insert-only MERGE whose row already exists',
      before: beforeSecond,
      after: await snapshotCount('events'),
    });
    // The MERGE matched writer A's row and inserted nothing.
    assert.deepEqual(await ownerOf(account, seq), [800_001n]);
    const retrySeq = await nextSeq(account);
    assert.equal(retrySeq, seq + 1n);
    const retried = await tryAppend(account, retrySeq, 800_002n, 'writer-b');
    assert.equal(retried.status, 200);
    await retried.json();
    assert.deepEqual(await ownerOf(account, retrySeq), [800_002n]);
    // Two inserts, plus whatever the no-op MERGE added (checked below).
    const noOp = noOpMerges.at(-1);
    assert.equal(await snapshotCount('events'),
      before + 2n + (noOp.after - noOp.before));
  });

  await t.test('commit no snapshot for a MERGE that changes nothing', {
    todo: 'BUG Iceberg Spark: a MERGE that inserts, updates and deletes ' +
      'nothing still commits a snapshot: the insert-only MERGE (rewritten ' +
      'to AppendData) adds an empty append and the copy-on-write MERGE ' +
      'over an empty source adds an empty overwrite',
  }, () => {
    assert.deepEqual(noOpMerges.map(({ statement, before, after }) =>
      [statement, after - before]), noOpMerges.map(({ statement }) =>
      [statement, 0n]));
  });

  await t.test('keep sequence numbers unique while writers race with retries', {
    todo: 'BUG Spark: RewriteMergeIntoTable plans an insert-only MERGE as ' +
      'AppendData over a LeftAnti join, so Iceberg\'s serializable ' +
      'write.merge.isolation-level validation never runs and racing ' +
      'MERGEs all insert the same (aggregate_id, seq); adding a WHEN ' +
      'MATCHED clause makes the losers fail with ValidationException',
  }, async () => {
    const account = 'acct-01';
    const random = seededRandom(1_808);
    const startSeq = await nextSeq(account);
    const statuses = new Map();
    const attempts = [];
    const writers = Array.from({ length: 3 }, (_, writer) =>
      Array.from({ length: 2 }, (_, index) =>
        810_000n + BigInt(writer * 10 + index)));
    await mapLimit(writers, writers.length, async (eventIds, writer) => {
      for (const eventId of eventIds) {
        for (let attempt = 1; ; attempt += 1) {
          assert.ok(attempt <= 40, `writer ${writer} starved`);
          const seq = await nextSeq(account);
          const response = await tryAppend(account, seq, eventId,
            `racer-${writer}`);
          const body = await response.json();
          // The shim answers 400 for Iceberg's commit-time ValidationException
          // ("Found conflicting files"); that is the catalog's 409.
          const status = response.status === 400 &&
            (body.error?.icebergType ?? '').endsWith('ValidationException')
            ? 409
            : response.status;
          statuses.set(status, (statuses.get(status) ?? 0) + 1);
          if (status === 200 &&
            (await ownerOf(account, seq)).includes(eventId)) {
            attempts.push(attempt);
            break;
          }
          assert.ok([200, 409].includes(status),
            `unexpected status ${status}: ${JSON.stringify(body.error)}`);
          await delay(random.integer(1, 25));
        }
      }
    });
    assert.equal(attempts.length, 6);
    assert.deepEqual([...statuses.keys()].filter((status) =>
      status !== 200 && status !== 409), []);
    const [[rows, distinctSeqs, maxSeq, racers]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT seq), MAX(seq), ' +
        "COUNT_IF(writer LIKE 'racer-%') FROM events " +
        'WHERE aggregate_id = $1',
      { ...sql, parameters: [account] },
    );
    assert.equal(rows, distinctSeqs);
    assert.equal(rows, maxSeq);
    assert.equal(racers, 6n);
    assert.equal(maxSeq, startSeq + 5n);
    const landed = await lake.rows(
      'SELECT event_id, COUNT(*) FROM events WHERE event_id >= 810000 ' +
        'GROUP BY event_id HAVING COUNT(*) <> 1',
      sql,
    );
    assert.deepEqual(landed, []);
  });

  await t.test('show that a blind INSERT ... WHERE NOT EXISTS is not a guard', async () => {
    // INSERT ... SELECT is an unvalidated append (as in Spark), so racing
    // writers can all pass the NOT EXISTS check. The counts stay honest.
    const known = new Set((await lake.rows(
      'SELECT snapshot_id FROM bank.events.snapshots', sql))
      .map(([id]) => id));
    const responses = await Promise.all([1n, 2n, 3n].map(
      async (writer) => {
        const response = await lake.sqlRequest(`
          INSERT INTO events
          SELECT 'acct-race', CAST(1 AS BIGINT), $1, 'opened',
                 CAST(0 AS DECIMAL(14,2)),
                 TIMESTAMP '2024-12-01T00:00:00Z', CAST(6 AS INT),
                 'blind'
          WHERE NOT EXISTS (
            SELECT 1 FROM events
            WHERE aggregate_id = 'acct-race' AND seq = 1)`,
        { ...sql, mode: 'execute', parameters: [820_000n + writer] });
        return { status: response.status, body: await response.json() };
      },
    ));
    assert.deepEqual(responses.map(({ status }) => status),
      [200, 200, 200]);
    // Spark reports no row counts; each INSERT's snapshot records them.
    const reported = (await lake.rows(
      "SELECT snapshot_id, summary['added-records'] " +
        'FROM bank.events.snapshots', sql))
      .filter(([id]) => !known.has(id))
      .reduce((sum, [, added]) => sum + BigInt(added ?? 0), 0n);
    const [[inserted]] = await lake.rows(
      "SELECT COUNT(*) FROM events WHERE aggregate_id = 'acct-race'", sql);
    assert.equal(inserted, reported);
    assert.ok(inserted >= 1n);
    const flagged = await lake.rows(
      'SELECT seq, COUNT(*) FROM events ' +
        "WHERE aggregate_id = 'acct-race' GROUP BY seq HAVING COUNT(*) > 1",
      sql,
    );
    assert.deepEqual(flagged, inserted > 1n ? [[1n, inserted]] : []);
    await lake.execute("DELETE FROM events WHERE aggregate_id = 'acct-race'",
      sql);
  });

  await t.test('refuse a MERGE batch that carries one sequence number twice', {
    skip: 'UNSUPPORTED Spark: MERGE only raises a cardinality violation ' +
      'when several source rows match one target row (SQL standard); ' +
      'duplicate keys among NOT MATCHED source rows are all inserted ' +
      '(verified on Spark 4.1.4), so there is no refusal to check',
  }, async () => {
    const account = 'acct-05';
    const seq = await nextSeq(account);
    const before = await snapshotCount('events');
    const failure = await lake.sqlFailure(`
      MERGE INTO events t
      USING (
        SELECT * FROM VALUES
          ('${account}', CAST(${seq} AS BIGINT), CAST(830001 AS BIGINT),
           'deposited', 10.00, 'batch-a'),
          ('${account}', CAST(${seq} AS BIGINT), CAST(830002 AS BIGINT),
           'withdrawn', 20.00, 'batch-b')
          AS s(aggregate_id, seq, event_id, event_type, amount, writer)
      ) s
      ON t.aggregate_id = s.aggregate_id AND t.seq = s.seq
      WHEN NOT MATCHED THEN INSERT
        (aggregate_id, seq, event_id, event_type, amount, occurred_at,
         batch_no, writer)
        VALUES (s.aggregate_id, s.seq, s.event_id, s.event_type, s.amount,
                TIMESTAMP '2024-12-01T00:00:00Z', 6, s.writer)`,
    { ...sql, mode: 'execute' });
    assert.equal(failure.status, 400);
    assert.equal(failure.error.code, 'INVALID_ARGUMENT');
    assert.equal(await snapshotCount('events'), before);
    assert.deepEqual(await ownerOf(account, seq), []);
  });

  await t.test('match every report in an in-process SQL session', () => {
    assert.ok(crossChecks >= 15);
    assert.deepEqual(differences, []);
    lake.assertNoServerErrors();
  });
});
