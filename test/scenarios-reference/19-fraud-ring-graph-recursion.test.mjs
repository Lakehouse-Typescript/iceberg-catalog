// Reference port of test/scenarios/19-fraud-ring-graph-recursion.test.mjs
// on Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs from the TypeScript-trio scenario: SQL runs on Spark SQL
// (ANSI mode) through the reference shim. Spark 4.1 accepts the same
// `WITH RECURSIVE name(cols) MAX RECURSION LEVEL n AS (...)` syntax with
// the same default of 100 levels, so every recursive query is unchanged;
// limit errors carry Spark's RECURSION_LEVEL_LIMIT_EXCEEDED and
// RECURSION_ROW_LIMIT_EXCEEDED classes (a client error from the shim)
// instead of the catalog's 422 LIMIT_EXCEEDED, and the catalog's
// `maxRecursionRows` server limit becomes `spark.sql.cteRecursionRowLimit`.
// A copy-on-write MERGE commits a snapshot even when no label changes, so
// the fixpoint loop stops when the labels stop changing and a separate
// subtest records the extra snapshot. Metadata tables are qualified with
// the namespace. Each report is replayed in an in-process iceberg-sql
// session over Polaris; differences are checked in the last subtest.
//
// Scenario 19: hunting fraud rings in a payment transfer graph.
//
// Retail accounts send money along a background graph that has no cycles.
// Planted on top of it: laundering rings of three to seven hops (one with
// a chord), a ring whose account ids are prefixes of each other, parallel
// transfers, self-transfers, a ping-pong pair, a seven-account clique
// where every account pays every other, and fan-in "mule" accounts that
// collect from many senders inside 48 hours and forward the money on.
//
// Analysts find rings with recursive CTEs that carry a delimited path
// string (the dialect used to reject arrays) and a visited check,
// label connected components by iterating a MERGE until it stops
// changing, walk a 200-account chain into the recursion limit and past it
// with MAX RECURSION LEVEL, and watch the clique explode without a path
// guard. Every result is cross-checked against plain JavaScript graph
// algorithms.
import assert from 'node:assert/strict';
import test from 'node:test';
import { SqlSession, icebergRestCatalog } from 'iceberg-sql';
import {
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
  units,
} from './reference-lakehouse.mjs';

const hourMs = 3_600_000;
const baseMs = Date.UTC(2024, 4, 1);
const maxRingLength = 6;
const recursionRows = 60_000;
const clique = Array.from({ length: 7 }, (_, index) => 1001 + index);

const transferSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'transfer_id', required: true, type: 'long' },
    { id: 2, name: 'src', required: true, type: 'long' },
    { id: 3, name: 'dst', required: true, type: 'long' },
    { id: 4, name: 'amount', required: true, type: 'decimal(12,2)' },
    { id: 5, name: 'sent_at', required: true, type: 'timestamptz' },
  ],
};

const chainSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'src', required: true, type: 'long' },
    { id: 2, name: 'dst', required: true, type: 'long' },
  ],
};

function buildGraph() {
  const random = seededRandom(19_190);
  const transfers = [];
  let nextId = 1n;
  const send = (src, dst, cents, atMs) => {
    transfers.push({
      transfer_id: nextId,
      src: BigInt(src),
      dst: BigInt(dst),
      amount: money(cents),
      sent_at: new Date(atMs),
    });
    nextId += 1n;
  };
  const someTime = () => baseMs + random.integer(0, 30 * 24) * hourMs;
  // The background only sends from lower to higher ids: no cycles.
  for (let index = 0; index < 110; index += 1) {
    const src = random.integer(1, 59);
    send(src, random.integer(src + 1, 60), random.integer(500, 90_000),
      someTime());
  }
  const ring = (ids) => ids.forEach((id, index) =>
    send(id, ids[(index + 1) % ids.length], random.integer(90_000, 99_000),
      someTime()));
  ring([101, 102, 103]);
  send(101, 102, 45_000, someTime());
  ring([201, 202, 203, 204]);
  send(202, 204, 12_000, someTime());
  ring([301, 302, 303, 304, 305]);
  ring([601, 602, 603, 604, 605, 606, 607]);
  // Ids that are prefixes of each other: 8 -> 800 -> 80 -> 8.
  ring([8, 800, 80]);
  send(55, 101, 30_000, someTime());
  send(103, 201, 20_000, someTime());
  send(401, 401, 1_000, someTime());
  send(401, 401, 2_000, someTime());
  ring([501, 502]);
  for (const src of clique) {
    for (const dst of clique) {
      if (src !== dst) {
        send(src, dst, random.integer(1_000, 5_000), someTime());
      }
    }
  }
  // Fan-in mules: [account, senders, spread in hours, forwarded share].
  const mules = [[700, 12, 40, 0.9], [710, 12, 480, 1], [720, 9, 40, 1],
    [740, 11, 30, 0.5]];
  for (const [account, senders, spread, share] of mules) {
    const start = baseMs + 10 * 24 * hourMs;
    let inflow = 0;
    for (let index = 0; index < senders; index += 1) {
      const cents = random.integer(40_000, 60_000);
      inflow += cents;
      send(10 + index * 3, account, cents,
        start + Math.round((index * spread * hourMs) / (senders - 1)));
    }
    send(account, account + 1, Math.floor(inflow * share),
      start + (spread + 20) * hourMs);
  }
  // Ten senders, but the first one is exactly 48 hours before the last:
  // the half-open window (last - 48h, last] only holds nine of them.
  for (let index = 0; index < 10; index += 1) {
    send(20 + index, 730, 50_000, baseMs + 10 * 24 * hourMs +
      (index === 0 ? 0 : 48 * hourMs - (9 - index) * 60_000));
  }
  return transfers;
}

function adjacency(edges) {
  const map = new Map();
  for (const { src, dst } of edges) {
    if (src === dst) {
      continue;
    }
    const set = map.get(src) ?? new Set();
    set.add(dst);
    map.set(src, set);
  }
  return new Map([...map].map(([node, set]) =>
    [node, [...set].sort((left, right) => Number(left - right))]));
}

/**
 * Simple cycles up to `limit` hops, each reported once from its smallest
 * account. `seen(path, node)` is the visited check the query uses.
 */
function simpleCycles(edges, limit, seen) {
  const graph = adjacency(edges);
  const cycles = [];
  let walked = 0;
  const visit = (start, path) => {
    walked += 1;
    const text = `/${path.join('/')}/`;
    for (const next of graph.get(path.at(-1)) ?? []) {
      if (next === start) {
        cycles.push([start, text, path.length]);
      } else if (next > start && path.length < limit && !seen(text, next)) {
        visit(start, [...path, next]);
      }
    }
  };
  for (const start of [...graph.keys()].sort((a, b) => Number(a - b))) {
    for (const next of graph.get(start)) {
      if (next > start) {
        visit(start, [start, next]);
      }
    }
  }
  cycles.sort((left, right) => Number(left[0] - right[0]) ||
    (left[1] < right[1] ? -1 : 1));
  return { cycles, walked };
}

const delimited = (path, node) => path.includes(`/${node}/`);
const undelimited = (path, node) => path.includes(String(node));

function components(edges) {
  const parent = new Map();
  const find = (node) => {
    let root = node;
    while (parent.get(root) !== root) {
      root = parent.get(root);
    }
    parent.set(node, root);
    return root;
  };
  for (const { src, dst } of edges) {
    for (const node of [src, dst]) {
      if (!parent.has(node)) {
        parent.set(node, node);
      }
    }
    const [left, right] = [find(src), find(dst)];
    if (left !== right) {
      parent.set(left > right ? left : right, left > right ? right : left);
    }
  }
  return new Map([...parent.keys()].map((node) => [node, find(node)]));
}

/** Synchronous min-label propagation: how many rounds until stable. */
function propagationRounds(edges) {
  const neighbours = new Map();
  for (const { src, dst } of edges) {
    for (const [from, to] of [[src, dst], [dst, src]]) {
      const list = neighbours.get(from) ?? [];
      list.push(to);
      neighbours.set(from, list);
    }
  }
  let labels = new Map([...neighbours.keys()].map((node) => [node, node]));
  for (let round = 1; ; round += 1) {
    const next = new Map(labels);
    let changed = false;
    for (const [node, list] of neighbours) {
      const best = list.reduce((min, other) =>
        labels.get(other) < min ? labels.get(other) : min, labels.get(node));
      if (best < labels.get(node)) {
        next.set(node, best);
        changed = true;
      }
    }
    labels = next;
    if (!changed) {
      return { rounds: round, labels };
    }
  }
}

function upstream(edges, from, maxHops) {
  const reverse = new Map();
  for (const { src, dst } of edges) {
    const list = reverse.get(dst) ?? [];
    list.push(src);
    reverse.set(dst, list);
  }
  const distance = new Map([[from, 0]]);
  let frontier = [from];
  for (let hop = 1; hop <= maxHops; hop += 1) {
    const next = [];
    for (const node of frontier) {
      for (const other of reverse.get(node) ?? []) {
        if (!distance.has(other)) {
          distance.set(other, hop);
          next.push(other);
        }
      }
    }
    frontier = next;
  }
  return [...distance.entries()]
    .sort(([left], [right]) => Number(left - right))
    .map(([node, hops]) => [node, hops]);
}

function fanIn(transfers) {
  const windowMs = 48 * hourMs;
  const byDestination = new Map();
  for (const row of transfers) {
    const list = byDestination.get(row.dst) ?? [];
    list.push(row);
    byDestination.set(row.dst, list);
  }
  const flagged = [];
  for (const [account, list] of byDestination) {
    let best = null;
    for (const end of list) {
      const inside = list.filter((row) =>
        row.sent_at > end.sent_at - windowMs && row.sent_at <= end.sent_at);
      const senders = new Set(inside.map((row) => row.src)).size;
      if (!best || senders > best.senders ||
        (senders === best.senders && end.sent_at < best.end)) {
        best = {
          senders,
          end: end.sent_at,
          inflow: inside.reduce((sum, row) => sum + units(row.amount), 0n),
        };
      }
    }
    if (best.senders < 10) {
      continue;
    }
    const outflow = transfers
      .filter((row) => row.src === account && row.sent_at > best.end &&
        row.sent_at <= best.end.getTime() + 24 * hourMs)
      .reduce((sum, row) => sum + units(row.amount), 0n);
    flagged.push([account, BigInt(best.senders), money(best.inflow),
      money(outflow), outflow * 10n >= best.inflow * 8n]);
  }
  return flagged.sort((left, right) => Number(left[0] - right[0]));
}

const cycleQuery = (guard) => `
  WITH RECURSIVE edges AS (
    SELECT DISTINCT src, dst FROM transfers WHERE src <> dst
  ), walk(start_node, node, path, hops) MAX RECURSION LEVEL 10 AS (
    SELECT src, dst,
           CONCAT('/', CAST(src AS STRING), '/', CAST(dst AS STRING), '/'), 1
    FROM edges WHERE dst > src
    UNION ALL
    SELECT w.start_node, e.dst, CONCAT(w.path, CAST(e.dst AS STRING), '/'),
           w.hops + 1
    FROM walk w JOIN edges e ON e.src = w.node
    WHERE w.hops < ${maxRingLength - 1} AND e.dst > w.start_node
      AND NOT CONTAINS(w.path, ${guard})
  ), cycles AS (
    SELECT w.start_node, w.path, w.hops + 1 AS ring_length
    FROM walk w JOIN edges e ON e.src = w.node AND e.dst = w.start_node
  )`;

const delimitedGuard = "CONCAT('/', CAST(e.dst AS STRING), '/')";
const undelimitedGuard = 'CAST(e.dst AS STRING)';

const muleQuery = `
  WITH windows AS (
    SELECT t.dst AS account_id, t.sent_at AS window_end,
           COUNT(DISTINCT u.src) AS senders, SUM(u.amount) AS inflow
    FROM transfers t
    JOIN transfers u
      ON u.dst = t.dst
     AND u.sent_at > t.sent_at - INTERVAL 48 HOURS
     AND u.sent_at <= t.sent_at
    GROUP BY t.dst, t.transfer_id, t.sent_at
  ), peaks AS (
    SELECT account_id, window_end, senders, inflow,
           ROW_NUMBER() OVER (
             PARTITION BY account_id
             ORDER BY senders DESC, window_end) AS pick
    FROM windows
  ), forwarded AS (
    SELECT p.account_id, p.senders, p.inflow,
           COALESCE(SUM(o.amount), 0) AS outflow
    FROM peaks p
    LEFT JOIN transfers o
      ON o.src = p.account_id
     AND o.sent_at > p.window_end
     AND o.sent_at <= p.window_end + INTERVAL 24 HOURS
    WHERE p.pick = 1 AND p.senders >= 10
    GROUP BY p.account_id, p.senders, p.inflow
  )
  SELECT account_id, senders, inflow, outflow,
         outflow * 10 >= inflow * 8 AS forwards
  FROM forwarded
  ORDER BY account_id`;

const chainWalk = (level, from = 1) => `
  WITH RECURSIVE walk(node, depth) ${level} AS (
    SELECT CAST(${from} AS BIGINT), 1
    UNION ALL
    SELECT c.dst, w.depth + 1 FROM walk w JOIN chain c ON c.src = w.node
  )
  SELECT COUNT(*), MAX(depth), MAX(node) FROM walk`;

test('19 fraud ring graph recursion: cycles, components, mules, recursion limits', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const transfers = buildGraph();
  const transfersId = { namespace: ['fraud'], name: 'transfers' };
  const chainId = { namespace: ['fraud'], name: 'chain' };
  // The catalog's `maxRecursionRows` server limit, as a Spark setting.
  const sql = {
    namespace: ['fraud'],
    sparkConf: { 'spark.sql.cteRecursionRowLimit': String(recursionRows) },
  };
  const ddl = { ...sql, mode: 'execute' };
  let crossChecks = 0;
  const differences = [];
  const report = async (query, parameters = []) => {
    const rows = await lake.rows(query, { ...sql, parameters });
    try {
      const local = await lake.clientSql(catalog, ['fraud'])
        .query(query, { parameters });
      assert.deepEqual(normalizeSqlRows(local.rows), rows);
    } catch (error) {
      differences.push(`${query.trim().slice(0, 60)}: ${error.message
        .split('\n')[0]}`);
    }
    crossChecks += 1;
    return rows;
  };
  // Snapshots added by the MERGE round that changed no label.
  let noOpRound;

  await t.test('load the transfer graph and a 200-account chain', async () => {
    await catalog.createNamespace(['fraud'], { owner: 'financial-crime' });
    await catalog.createTable(transfersId, transferSchema, {
      formatVersion: 2,
    });
    await catalog.createTable(chainId, chainSchema, { formatVersion: 2 });
    const half = Math.floor(transfers.length / 2);
    await catalog.append(transfersId, transfers.slice(0, half));
    await catalog.append(transfersId, transfers.slice(half));
    await catalog.append(chainId, Array.from({ length: 199 }, (_, index) =>
      ({ src: BigInt(index + 1), dst: BigInt(index + 2) })));
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM transfers', sql);
    assert.equal(count, BigInt(transfers.length));
  });

  await t.test('report self-transfers and parallel transfers', async () => {
    const loops = await report(
      'SELECT src, COUNT(*), SUM(amount) FROM transfers WHERE src = dst ' +
        'GROUP BY src ORDER BY src');
    assert.deepEqual(loops, [[401n, 2n, '30.00']]);
    const parallel = await report(
      'SELECT src, dst, COUNT(*), SUM(amount) FROM transfers ' +
        'GROUP BY src, dst HAVING COUNT(*) > 1 ORDER BY src, dst');
    const groups = new Map();
    for (const row of transfers) {
      const key = `${row.src}|${row.dst}`;
      const group = groups.get(key) ?? [row.src, row.dst, 0n, 0n];
      group[2] += 1n;
      group[3] += units(row.amount);
      groups.set(key, group);
    }
    assert.deepEqual(parallel, [...groups.values()]
      .filter(([, , copies]) => copies > 1n)
      .sort((left, right) => Number(left[0] - right[0]) ||
        Number(left[1] - right[1]))
      .map(([src, dst, copies, cents]) => [src, dst, copies,
        money(cents)]));
    assert.ok(parallel.some(([src, dst]) => src === 101n && dst === 102n));
  });

  await t.test('find laundering rings once each with a delimited path guard', async () => {
    const { cycles, walked } = simpleCycles(transfers, maxRingLength,
      delimited);
    assert.ok(walked < recursionRows);
    const rings = await report(`${cycleQuery(delimitedGuard)}
      SELECT start_node, path, ring_length FROM cycles
      WHERE start_node < 1000 ORDER BY start_node, path`);
    assert.deepEqual(rings,
      cycles.filter(([start]) => start < 1000n));
    assert.deepEqual(rings.map(([, path]) => path), [
      '/8/800/80/', '/101/102/103/', '/201/202/203/204/', '/201/202/204/',
      '/301/302/303/304/305/', '/501/502/',
    ]);
    // The seven-hop ring is longer than the detector's horizon.
    const byLength = await report(`${cycleQuery(delimitedGuard)}
      SELECT ring_length, COUNT(*) FROM cycles
      WHERE start_node > 1000 GROUP BY ring_length ORDER BY ring_length`);
    const expected = new Map();
    for (const [start, , length] of cycles) {
      if (start > 1000n) {
        expected.set(length, (expected.get(length) ?? 0n) + 1n);
      }
    }
    assert.deepEqual(byLength, [...expected.entries()]
      .sort(([left], [right]) => left - right));
    // Directed cycles of length k in K7: C(7, k) * (k - 1)!.
    assert.deepEqual(byLength, [[2, 21n], [3, 70n], [4, 210n],
      [5, 504n], [6, 840n]]);
  });

  await t.test('miss the prefix ring with an undelimited visited check', async () => {
    const naive = await lake.rows(`${cycleQuery(undelimitedGuard)}
      SELECT start_node, path, ring_length FROM cycles
      WHERE start_node < 1000 ORDER BY start_node, path`, sql);
    const expected = simpleCycles(transfers, maxRingLength, undelimited)
      .cycles.filter(([start]) => start < 1000n);
    assert.deepEqual(naive, expected);
    // Checking for "80" inside "/8/800/" prunes the real 8 -> 800 -> 80.
    assert.ok(!naive.some(([start]) => start === 8n));
  });

  await t.test('build a path array the dialect used to reject with 501', async () => {
    // iceberg-sql used to refuse ARRAY(...) with a clean 501; it now builds
    // arrays like Spark, so the step checks the answer instead.
    const pairs = await report(
      'SELECT transfer_id, ARRAY(src, dst) FROM transfers ' +
        'ORDER BY transfer_id');
    assert.deepEqual(pairs, transfers.map((row) => [row.transfer_id,
      { kind: 'list', elements: [row.src, row.dst] }]));
  });

  await t.test('flag fan-in mules over a half-open 48-hour window', async () => {
    const rows = await report(muleQuery);
    assert.deepEqual(rows, fanIn(transfers));
    assert.deepEqual(rows.map(([account, senders, , , forwards]) =>
      [account, senders, forwards]),
    [[700n, 12n, true], [740n, 11n, false]]);
  });

  await t.test('trace who funds a ring within three hops upstream', async () => {
    const rows = await report(`
      WITH RECURSIVE edges AS (
        SELECT DISTINCT src, dst FROM transfers
      ), feeders(node, hops, path) MAX RECURSION LEVEL 4 AS (
        SELECT CAST(101 AS BIGINT), 0, '/101/'
        UNION ALL
        SELECT e.src, f.hops + 1, CONCAT(f.path, CAST(e.src AS STRING), '/')
        FROM feeders f JOIN edges e ON e.dst = f.node
        WHERE f.hops < 3
          AND NOT CONTAINS(f.path, CONCAT('/', CAST(e.src AS STRING), '/'))
      )
      SELECT node, MIN(hops) FROM feeders GROUP BY node ORDER BY node`);
    assert.deepEqual(rows, upstream(transfers, 101n, 3));
    assert.ok(rows.some(([node, hops]) => node === 55n && hops === 1));
  });

  await t.test('label connected components by iterating a MERGE to a fixpoint', async () => {
    await lake.execute(`
      CREATE TABLE component_labels AS
      SELECT node AS account_id, node AS label FROM (
        SELECT src AS node FROM transfers
        UNION SELECT dst FROM transfers) n`, ddl);
    const snapshotCount = async () => (await lake.rows(
      'SELECT COUNT(*) FROM fraud.component_labels.snapshots', sql))[0][0];
    // Labels only ever decrease, so an unchanged sum means no row changed.
    const labelSum = async () => (await lake.rows(
      'SELECT SUM(label) FROM component_labels', sql))[0][0];
    let rounds = 0;
    for (;;) {
      const before = await snapshotCount();
      const sumBefore = await labelSum();
      await lake.execute(`
        MERGE INTO component_labels t
        USING (
          SELECT e.node AS account_id, MIN(l.label) AS label
          FROM (SELECT src AS node, dst AS neighbour FROM transfers
                UNION ALL
                SELECT dst, src FROM transfers) e
          JOIN component_labels l ON l.account_id = e.neighbour
          GROUP BY e.node
        ) s
        ON t.account_id = s.account_id
        WHEN MATCHED AND s.label < t.label THEN UPDATE SET label = s.label`,
      sql);
      rounds += 1;
      assert.ok(rounds <= 30, 'label propagation did not converge');
      // The catalog commits nothing for this round; Spark's no-op snapshot
      // behavior is checked separately, so convergence compares labels.
      if (await labelSum() === sumBefore) {
        noOpRound = (await snapshotCount()) - before;
        break;
      }
    }
    const expected = propagationRounds(transfers);
    assert.equal(rounds, expected.rounds);
    const roots = components(transfers);
    const labels = await report(
      'SELECT account_id, label FROM component_labels ORDER BY account_id');
    assert.deepEqual(labels, [...roots.entries()]
      .sort(([left], [right]) => Number(left - right)));
    const sizes = await report(
      'SELECT label, COUNT(*) FROM component_labels GROUP BY label ' +
        'ORDER BY label');
    const counted = new Map();
    for (const root of roots.values()) {
      counted.set(root, (counted.get(root) ?? 0n) + 1n);
    }
    assert.deepEqual(sizes, [...counted.entries()]
      .sort(([left], [right]) => Number(left - right)));
    // The rings joined the background through 55 -> 101 -> ... -> 201.
    assert.equal(roots.get(201n), roots.get(55n));
    assert.notEqual(roots.get(301n), roots.get(55n));
  });

  await t.test('commit no snapshot for the MERGE round that changes no label', {
    todo: 'BUG Iceberg Spark: a copy-on-write MERGE whose WHEN MATCHED ' +
      'condition is false for every matched row still rewrites the ' +
      'matched files and commits an overwrite snapshot, so a fixpoint ' +
      'loop cannot stop on an unchanged snapshot count',
  }, () => {
    assert.equal(noOpRound, 0n);
  });

  await t.test('stop a 200-account chain at the default recursion limit', async () => {
    for (const level of ['', 'MAX RECURSION LEVEL 199']) {
      const failure = await lake.sqlFailure(chainWalk(level), sql);
      // Spark's error class; the shim answers 400 for it.
      assert.equal(failure.status, 400, level);
      assert.equal(failure.error.code, 'RECURSION_LEVEL_LIMIT_EXCEEDED');
    }
    assert.deepEqual(await lake.rows(chainWalk('MAX RECURSION LEVEL 200'),
      sql), [[200n, 200, 200n]]);
    assert.deepEqual(await lake.rows(chainWalk('MAX RECURSION LEVEL 5000'),
      sql), [[200n, 200, 200n]]);
  });

  await t.test('let a session depth cap win over MAX RECURSION LEVEL', {
    skip: 'UNSUPPORTED Spark: spark.sql.cteRecursionLevelLimit is only the ' +
      'default for queries without MAX RECURSION LEVEL, so a session cap ' +
      'of 40 does not stop MAX RECURSION LEVEL 200 (verified on Spark ' +
      '4.1.4: the walk returns all 200 rows); the step itself drives an ' +
      'in-process iceberg-sql session',
  }, async () => {
    const session = new SqlSession({ limits: { maxRecursionLevel: 40 } })
      .attachCatalog('lake', icebergRestCatalog(catalog), ['fraud']);
    await assert.rejects(
      session.query(chainWalk('MAX RECURSION LEVEL 200')),
      /recursion level limit of 40/u,
    );
    // The last 30 accounts fit under the session cap of 40 levels.
    const capped = await session.query(
      chainWalk('MAX RECURSION LEVEL 5000', 171));
    assert.deepEqual(normalizeSqlRows(capped.rows), [[30n, 30, 200n]]);
  });

  await t.test('bound the clique with a path guard and fail cleanly without one', async () => {
    const guarded = await report(`
      WITH RECURSIVE walk(node, path, hops) MAX RECURSION LEVEL 20 AS (
        SELECT CAST(1001 AS BIGINT), '/1001/', 0
        UNION ALL
        SELECT t.dst, CONCAT(w.path, CAST(t.dst AS STRING), '/'), w.hops + 1
        FROM walk w JOIN transfers t ON t.src = w.node
        WHERE t.src <> t.dst
          AND NOT CONTAINS(w.path, CONCAT('/', CAST(t.dst AS STRING), '/'))
      )
      SELECT COUNT(*), MAX(hops) FROM walk`);
    // Simple paths from one vertex of K7: sum of 6! / (6 - k)!.
    let paths = 0n;
    let falling = 1n;
    for (let hops = 0n; hops <= 6n; hops += 1n) {
      paths += falling;
      falling *= 6n - hops;
    }
    assert.deepEqual(guarded, [[paths, 6]]);
    assert.equal(paths, 1_957n);
    const exploded = await lake.sqlFailure(`
      WITH RECURSIVE walk(node, hops) MAX RECURSION LEVEL 20 AS (
        SELECT CAST(1001 AS BIGINT), 0
        UNION ALL
        SELECT t.dst, w.hops + 1
        FROM walk w JOIN transfers t ON t.src = w.node
        WHERE t.src <> t.dst
      )
      SELECT COUNT(*) FROM walk`, sql);
    assert.equal(exploded.status, 400);
    assert.equal(exploded.error.code, 'RECURSION_ROW_LIMIT_EXCEEDED');
  });

  await t.test('match every report in an in-process SQL session', () => {
    assert.ok(crossChecks >= 8);
    assert.deepEqual(differences, []);
    lake.assertNoServerErrors();
  });
});
