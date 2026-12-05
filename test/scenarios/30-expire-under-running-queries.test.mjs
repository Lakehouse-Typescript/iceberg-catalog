// Scenario 30: snapshot expiration and orphan cleanup under running exports.
//
// A partner feed is exported every night as one NDJSON stream: a large
// `orders` header part followed by the `clicks` clickstream at the
// snapshot the job pinned. The export pod is sized for exactly one SQL
// request at a time, and its consumer is slow: it stops reading for minutes
// while it uploads what it has. Meanwhile the maintenance pod (a second
// server on the same catalog database and warehouse) and an ingest client
// keep working: they rewrite, update, delete, and append clicks, run
// `expire_snapshots`, and remove orphan files.
//
// The SRE checklist for the drill:
// - a paused export sees exactly the snapshot it started on, even when the
//   clickstream part is planned after writers have committed;
// - when retention removes that snapshot and orphan cleanup deletes its
//   files mid-stream, the export either finishes with that snapshot's rows
//   or ends with a clean error frame: never mixed rows, never a hang;
// - a tag protects the export from the same maintenance;
// - clients holding a loaded table, and time travel to an expired snapshot,
//   fail with a clean 4xx instead of reading something else;
// - a stalled consumer times out, and the single SQL slot is always freed.
import assert from 'node:assert/strict';
import fs, { stat } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  decodeSqlValue,
  engineerToken,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const nightly = ['nightly'];
const sql = { namespace: nightly };
const clicks = { namespace: nightly, name: 'clicks' };
const orders = { namespace: nightly, name: 'orders' };
const tag = 'partner_2026_12_01';
// 1,000 header rows of 32 KiB each are far more than the socket buffers
// between server and consumer hold, so a paused consumer stops the server
// inside the header part, before it plans the clickstream part.
const padBytes = 32_768;
const orderCount = 1_000;
const batchSize = 1_500;
const batchCount = 6;
const pages = ['/home', '/search', '/cart', '/checkout', '/help'];
const exportColumns = ['kind', 'id', 'user_id', 'page', 'cents', 'pad'];

const orderSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'order_id', required: true, type: 'long' },
    { id: 2, name: 'customer_id', required: true, type: 'int' },
    { id: 3, name: 'status', required: true, type: 'string' },
    { id: 4, name: 'total_cents', required: true, type: 'long' },
  ],
};
const clickSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'click_id', required: true, type: 'long' },
    { id: 2, name: 'user_id', required: true, type: 'int' },
    { id: 3, name: 'page', required: true, type: 'string' },
    { id: 4, name: 'cents', required: true, type: 'long' },
  ],
};

// Counts manifest-list reads of the clicks table by the in-process server,
// to prove the clickstream part had not been planned when maintenance ran.
const clickListReads = { count: 0 };
for (const name of ['open', 'readFile']) {
  const original = fs[name];
  fs[name] = function trackedCall(...parameters) {
    if (/\/table-clicks\/metadata\/snap-[^/]*\.avro$/u
      .test(String(parameters[0]))) {
      clickListReads.count += 1;
    }
    return original.apply(this, parameters);
  };
}
syncBuiltinESMExports();

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const bigintParameter = (value) => ({ $type: 'bigint', value: String(value) });
const timestampParameter = (ms) => ({
  $type: 'timestamp',
  value: new Date(ms).toISOString(),
  withTimeZone: true,
});

function exportSql(clickSources) {
  return [
    "SELECT 'order' AS kind, order_id AS id, customer_id AS user_id, " +
      'status AS page, total_cents AS cents, REPEAT($1, $2) AS pad ' +
      'FROM orders',
    ...clickSources.map((source) =>
      `SELECT 'click', click_id, user_id, page, cents, '' FROM ${source}`),
  ].join(' UNION ALL ');
}

/** Reads an NDJSON export incrementally and can stop reading at will. */
class ExportReader {
  constructor(response) {
    assert.equal(response.status, 200);
    assert.match(response.headers.get('content-type'),
      /^application\/x-ndjson/u);
    this.reader = response.body.getReader();
    this.decoder = new TextDecoder();
    this.buffer = '';
    this.columns = undefined;
    this.rows = [];
    this.last = undefined;
    this.failure = undefined;
    this.done = false;
  }

  async readChunk() {
    try {
      const { value, done } = await this.reader.read();
      if (done) {
        this.done = true;
        assert.equal(this.buffer, '', 'the stream ended inside a frame');
        return;
      }
      this.buffer += this.decoder.decode(value, { stream: true });
    } catch (error) {
      this.failure = error;
      this.done = true;
      return;
    }
    let newline = this.buffer.indexOf('\n');
    while (newline !== -1) {
      this.accept(JSON.parse(this.buffer.slice(0, newline)));
      this.buffer = this.buffer.slice(newline + 1);
      newline = this.buffer.indexOf('\n');
    }
  }

  accept(frame) {
    assert.equal(this.last, undefined, 'a frame followed the final frame');
    if (frame.type === 'columns') {
      assert.equal(this.columns, undefined);
      this.columns = frame.columns.map(({ name }) => name);
    } else if (frame.type === 'row') {
      const values = decodeSqlValue(frame.values);
      // Keep only the pad length; the pad itself is 32 KiB of '#'.
      const pad = values.at(-1);
      assert.ok(typeof pad === 'string' && /^#*$/u.test(pad));
      this.rows.push([...values.slice(0, -1), pad.length]);
    } else {
      assert.ok(frame.type === 'complete' || frame.type === 'error',
        JSON.stringify(frame));
      this.last = frame;
    }
  }

  async readRows(count) {
    while (!this.done && this.rows.length < count) {
      await this.readChunk();
    }
    assert.ok(this.rows.length >= count, 'the export ended too early');
  }

  async drain() {
    while (!this.done) {
      await this.readChunk();
    }
    return this;
  }

  /** Hangs up, so a failed step cannot hold a SQL slot for later steps. */
  async cancel() {
    if (!this.done) {
      this.done = true;
      await this.reader.cancel().catch(() => {});
    }
  }
}

async function openExport(pod, query, parameters, signal) {
  const response = await fetch(`${pod.base}/v1/sql`, {
    method: 'POST',
    signal,
    headers: {
      authorization: `Bearer ${engineerToken}`,
      'content-type': 'application/json',
      accept: 'application/x-ndjson',
    },
    body: JSON.stringify({ query, namespace: nightly, parameters }),
  });
  return new ExportReader(response);
}

function clickKey(id) {
  return String(id);
}

/**
 * Checks a finished export of the header plus one clickstream snapshot:
 * every row is a row of that snapshot, at most once, and a complete frame
 * means every row arrived. Returns whether the stream completed.
 */
function checkExport(reader, ordersById, expected) {
  assert.deepEqual(reader.columns, exportColumns);
  const seen = new Set();
  let headerRows = 0;
  let clickRows = 0;
  for (const [kind, id, userId, page, cents, pad] of reader.rows) {
    const key = `${kind}:${id}`;
    assert.ok(!seen.has(key), `${key} was exported twice`);
    seen.add(key);
    if (kind === 'order') {
      assert.equal(clickRows, 0, 'header rows follow the clickstream');
      assert.deepEqual([userId, page, cents, pad],
        [...ordersById.get(clickKey(id)), padBytes], key);
      headerRows += 1;
    } else {
      assert.equal(kind, 'click');
      assert.deepEqual([userId, page, cents, pad],
        [...expected.get(clickKey(id)) ?? ['not in the snapshot'], 0], key);
      clickRows += 1;
    }
  }
  if (reader.last?.type === 'complete') {
    assert.equal(reader.failure, undefined);
    assert.equal(headerRows, orderCount);
    assert.equal(clickRows, expected.size);
    assert.equal(reader.last.rowCount, orderCount + expected.size);
    return true;
  }
  return false;
}

async function waitForIdle(pod) {
  for (let attempt = 0; attempt < 500; attempt += 1) {
    const metrics = pod.server.getMetrics();
    if (metrics.activeSqlRequests === 0 && metrics.activeRequests === 0) {
      return metrics;
    }
    await sleep(20);
  }
  assert.fail('SQL work kept running after its stream ended');
}

async function exists(uri) {
  try {
    await stat(fileURLToPath(uri));
    return true;
  } catch (error) {
    assert.equal(error.code, 'ENOENT');
    return false;
  }
}

function sum(values) {
  return values.reduce((total, value) => total + value, 0n);
}

async function scanState(table) {
  const state = new Map();
  for await (const row of table.scan()) {
    assert.ok(!state.has(clickKey(row.click_id)));
    state.set(clickKey(row.click_id), [row.user_id, row.page, row.cents]);
  }
  return state;
}

test('30 expire under running queries: paused exports, retention, orphan cleanup, and slot hygiene', async (t) => {
  // The export pod runs one SQL request at a time and queues none, so a
  // leaked slot shows up as a 429 on the very next query. Its timeout is
  // generous: only the stalled-consumer drill below should hit one.
  const lake = await startLakehouse(t, {
    limits: {
      sql: {
        timeoutMs: 120_000,
        maxConcurrentRequests: 1,
        maxQueuedRequests: 0,
        query: { maxResultRows: 20_000 },
      },
    },
  });
  const shared = {
    database: join(lake.directory, 'catalog.sqlite'),
    warehouse: lake.warehouse,
  };
  const maintenance = await startLakehouse(t, shared);
  const catalog = await lake.connect();
  const random = seededRandom(3030);
  const ordersById = new Map();
  const stateS = new Map();
  let stateR;
  let stateR2;
  let snapshotS;
  let snapshotR;
  let snapshotR2;
  let filesS;
  let filesR;
  let manifestListS;
  let timeS;
  let heldAtS;
  let raceB;

  const maintain = (query, parameters = []) =>
    maintenance.execute(query, { ...sql, parameters });
  const expireAllButCurrent = () => maintain(
    "CALL system.expire_snapshots(table => 'nightly.clicks', " +
      "older_than => $1, retain_last => 1, cleanup_level => 'none')",
    [timestampParameter(Date.now() + 60_000)],
  );
  const removeOrphans = async () => {
    const { metadata } = await catalog.loadTableMetadata(clicks);
    await sleep(5);
    return catalog.removeOrphanFiles(clicks, {
      olderThan: Date.now(),
      dryRun: false,
      trustedLocation: metadata.location,
    });
  };
  // Asked on the maintenance pod: the export pod's slot may be busy.
  const retainedSnapshots = async () => (await maintenance.rows(
    'SELECT snapshot_id FROM clicks.snapshots ORDER BY committed_at', sql,
  )).flat();
  const pauseExport = async (step, clickSources, parameters = []) => {
    clickListReads.count = 0;
    const reader = await openExport(lake, exportSql(clickSources),
      ['#', padBytes, ...parameters]);
    step.after(() => reader.cancel());
    await reader.readRows(5);
    // Let the server fill the socket buffers and block on the consumer.
    await sleep(200);
    assert.equal(clickListReads.count, 0,
      'the clickstream part must not be planned while the header streams');
    const busy = await lake.sqlRequest('SELECT 1 AS v', sql);
    assert.equal(busy.status, 429, 'the paused export holds the only slot');
    assert.equal(busy.headers.get('retry-after'), '1');
    await busy.body?.cancel();
    return reader;
  };

  await t.test('land the order header and six hourly click batches', async () => {
    await catalog.createNamespace(nightly, { owner: 'partner-feeds' });
    await catalog.createTable(orders, orderSchema, { formatVersion: 2 });
    await catalog.createTable(clicks, clickSchema, { formatVersion: 2 });
    const orderRows = Array.from({ length: orderCount }, (_, index) => ({
      order_id: BigInt(70_000 + index),
      customer_id: random.integer(1, 40),
      status: random.pick(['paid', 'refunded', 'open']),
      total_cents: BigInt(random.integer(100, 500_000)),
    }));
    for (const row of orderRows) {
      ordersById.set(clickKey(row.order_id),
        [row.customer_id, row.status, row.total_cents]);
    }
    await catalog.append(orders, orderRows);
    const committed = [];
    for (let batch = 0; batch < batchCount; batch += 1) {
      const rows = Array.from({ length: batchSize }, (_, index) => ({
        click_id: BigInt(batch * batchSize + index),
        user_id: random.integer(1, 40),
        page: random.pick(pages),
        cents: BigInt(random.integer(0, 99_999)),
      }));
      for (const row of rows) {
        stateS.set(clickKey(row.click_id),
          [row.user_id, row.page, row.cents]);
      }
      const result = await catalog.append(clicks, rows);
      committed.push(result.metadata['current-snapshot-id']);
    }
    snapshotS = committed.at(-1);
    assert.deepEqual(await retainedSnapshots(), committed);
    const { metadata } = await catalog.loadTableMetadata(clicks);
    manifestListS = metadata.snapshots.at(-1)['manifest-list'];
    timeS = metadata.snapshots.at(-1)['timestamp-ms'];
    filesS = (await lake.rows('SELECT file_path FROM clicks.files', sql))
      .flat();
    assert.equal(filesS.length, batchCount);
    const [[count, cents]] = await lake.rows(
      'SELECT COUNT(*), SUM(cents) FROM clicks', sql);
    assert.deepEqual([count, cents], [
      BigInt(batchSize * batchCount),
      sum([...stateS.values()].map(([, , value]) => value)),
    ]);
  });

  await t.test('stream exactly S while writers rewrite the table mid-export', async (step) => {
    heldAtS = await catalog.loadTable(clicks);
    // Two clickstream parts: both must read the snapshot the statement
    // resolved, although they are planned after the writers commit.
    const reader = await pauseExport(step, [
      'clicks WHERE user_id <= 20',
      'clicks WHERE user_id > 20',
    ]);
    await maintain("CALL system.rewrite_data_files(table => 'nightly.clicks'" +
      ', rewrite_all => TRUE)');
    await maintain("UPDATE clicks SET page = 'v2' || page");
    await maintain('DELETE FROM clicks WHERE user_id = 7');
    const late = Array.from({ length: 50 }, (_, index) => ({
      click_id: BigInt(9_000 + index),
      user_id: 41,
      page: '/landing',
      cents: BigInt(index),
    }));
    const appended = await catalog.append(clicks, late);
    snapshotR = appended.metadata['current-snapshot-id'];

    await reader.drain();
    assert.equal(checkExport(reader, ordersById, stateS), true,
      JSON.stringify(reader.last ?? String(reader.failure)));
    assert.ok(clickListReads.count > 0);

    stateR = new Map();
    for (const [key, [userId, page, cents]] of stateS) {
      if (userId !== 7) {
        stateR.set(key, [userId, `v2${page}`, cents]);
      }
    }
    for (const row of late) {
      stateR.set(clickKey(row.click_id), [row.user_id, row.page, row.cents]);
    }
    await waitForIdle(lake);
    const [[count, rewritten]] = await lake.rows(
      "SELECT COUNT(*), COUNT_IF(page LIKE 'v2/%') FROM clicks", sql);
    assert.deepEqual([count, rewritten],
      [BigInt(stateR.size), BigInt(stateR.size - late.length)]);
    filesR = (await lake.rows('SELECT file_path FROM clicks.files', sql))
      .flat();
  });

  await t.test('never mix rows when S expires and its files vanish mid-export', async (step) => {
    const reader = await pauseExport(step, ['clicks VERSION AS OF $3'],
      [bigintParameter(snapshotS)]);
    // A BI consumer on the maintenance pod reads S in a single scan.
    const plain = await openExport(maintenance,
      'SELECT click_id, user_id, page, cents, REPEAT($1, 4096) AS pad ' +
        'FROM clicks VERSION AS OF $2',
      ['#', bigintParameter(snapshotS)]);
    step.after(() => plain.cancel());
    await plain.readRows(5);

    await expireAllButCurrent();
    assert.deepEqual(await retainedSnapshots(), [snapshotR]);
    const removed = await removeOrphans();
    assert.deepEqual(removed.skipped, []);
    for (const uri of [...filesS, manifestListS]) {
      assert.ok(removed.deleted.includes(uri), uri);
      assert.equal(await exists(uri), false, uri);
    }
    for (const uri of filesR) {
      assert.equal(await exists(uri), true, uri);
    }

    await Promise.all([reader.drain(), plain.drain()]);
    // Either every row of S arrives, or the header part (already planned)
    // arrives in full and the clickstream part ends the stream with an
    // error frame instead of reading another snapshot. Today the manifest
    // list of S is gone when that part is planned, so it is the latter.
    assert.equal(reader.failure, undefined, String(reader.failure));
    if (!checkExport(reader, ordersById, stateS)) {
      assert.equal(reader.last?.type, 'error');
      assert.equal(reader.rows.filter(([kind]) => kind === 'order').length,
        orderCount);
      const text = JSON.stringify(reader.last);
      assert.ok(!text.includes('file:') && !text.includes(lake.warehouse),
        `the error frame leaked a storage path: ${text}`);
    }

    // A single scan of S has its files open before the deletion; it must
    // finish with exactly S, or end with an error frame of its own.
    assert.deepEqual(plain.columns,
      ['click_id', 'user_id', 'page', 'cents', 'pad']);
    const seen = new Set();
    for (const [id, userId, page, cents, pad] of plain.rows) {
      assert.ok(!seen.has(clickKey(id)));
      seen.add(clickKey(id));
      assert.deepEqual([userId, page, cents, pad],
        [...stateS.get(clickKey(id)), 4_096]);
    }
    assert.equal(plain.failure, undefined, String(plain.failure));
    if (plain.last.type === 'complete') {
      assert.equal(plain.rows.length, stateS.size);
    }

    raceB = {
      last: reader.last,
      logged: [...lake.takeServerErrors(), ...maintenance.takeServerErrors()]
        .map(({ path, status, message }) => ({ path, status, message })),
    };
    await waitForIdle(lake);
    await waitForIdle(maintenance);
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM clicks', sql);
    assert.equal(count, BigInt(stateR.size));
  });

  await t.test('report files deleted under a running export as a clean not-found error', async () => {
    if (raceB.last.type === 'error') {
      assert.notEqual(raceB.last.error.sqlCode, 'INTERNAL_ERROR',
        JSON.stringify(raceB.last));
      assert.match(raceB.last.error.type, /^NoSuch/u);
    }
    assert.deepEqual(raceB.logged, []);
  });

  await t.test('fail cleanly from a client still holding the expired snapshot', async () => {
    assert.equal(heldAtS.metadata['current-snapshot-id'], snapshotS);
    let yielded = 0;
    await assert.rejects(async () => {
      for await (const row of heldAtS.scan()) {
        yielded += row ? 1 : 0;
      }
    }, (error) => {
      assert.equal(error.status, 400, error.message);
      assert.equal(error.icebergCode, 'INVALID_ARGUMENT');
      assert.match(error.message, new RegExp(String(snapshotS), 'u'));
      return true;
    });
    assert.equal(yielded, 0, 'no rows from another snapshot');
    await assert.rejects(heldAtS.countRows(),
      (error) => error.status === 400);
    await assert.rejects(async () => {
      for await (const row of catalog.scan(clicks,
        { snapshotId: snapshotS })) {
        yielded += row ? 1 : 0;
      }
    }, (error) => error.icebergCode === 'INVALID_ARGUMENT');
    assert.equal(yielded, 0);

    // Refreshing the handle moves it to the retained snapshot.
    const refreshed = await heldAtS.refresh();
    assert.equal(refreshed.metadata['current-snapshot-id'], snapshotR);
    assert.deepEqual(await scanState(refreshed), stateR);
    lake.assertNoServerErrors();
  });

  await t.test('protect a tagged export from the same maintenance', async (step) => {
    await lake.execute(
      `ALTER TABLE clicks CREATE TAG ${tag} AS OF VERSION $1`,
      { ...sql, parameters: [bigintParameter(snapshotR)] },
    );
    const heldAtR = await catalog.loadTable(clicks);
    const reader = await pauseExport(step,
      [`clicks VERSION AS OF '${tag}'`]);

    const more = Array.from({ length: 50 }, (_, index) => ({
      click_id: BigInt(9_050 + index),
      user_id: 42,
      page: '/promo',
      cents: BigInt(1_000 + index),
    }));
    await catalog.append(clicks, more);
    await maintain("CALL system.rewrite_data_files(table => 'nightly.clicks'" +
      ', rewrite_all => TRUE)');
    await expireAllButCurrent();
    snapshotR2 = (await catalog.loadTableMetadata(clicks))
      .metadata['current-snapshot-id'];
    assert.deepEqual(await retainedSnapshots(), [snapshotR, snapshotR2]);
    const removed = await removeOrphans();
    assert.ok(removed.deleted.length > 0);
    for (const uri of filesR) {
      assert.equal(await exists(uri), true, `${uri} is still tagged`);
    }

    await reader.drain();
    assert.equal(checkExport(reader, ordersById, stateR), true,
      JSON.stringify(reader.last ?? String(reader.failure)));
    assert.equal(heldAtR.metadata['current-snapshot-id'], snapshotR);
    assert.deepEqual(await scanState(heldAtR), stateR);

    stateR2 = new Map([...stateR, ...more.map((row) => [
      clickKey(row.click_id), [row.user_id, row.page, row.cents],
    ])]);
    await waitForIdle(lake);
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM clicks', sql);
    assert.equal(count, BigInt(stateR2.size));
    // Once the partner confirms the feed, the tag goes and R expires.
    await catalog.removeRef(clicks, tag);
    await expireAllButCurrent();
    assert.deepEqual(await retainedSnapshots(), [snapshotR2]);
  });

  await t.test('refuse time travel to expired snapshots before streaming starts', async () => {
    for (const [query, parameters] of [
      ['SELECT click_id FROM clicks VERSION AS OF $1',
        [bigintParameter(snapshotS)]],
      ['SELECT click_id FROM clicks VERSION AS OF $1',
        [bigintParameter(snapshotR)]],
      [`SELECT click_id FROM clicks VERSION AS OF '${tag}'`, []],
      // A moment when S was the current snapshot.
      ['SELECT click_id FROM clicks TIMESTAMP AS OF $1',
        [timestampParameter(Number(timeS) + 1)]],
    ]) {
      const response = await fetch(`${lake.base}/v1/sql`, {
        method: 'POST',
        headers: {
          ...lake.headers(),
          accept: 'application/x-ndjson',
        },
        body: JSON.stringify({ query, namespace: nightly, parameters }),
      });
      assert.equal(response.status, 404, query);
      assert.match(response.headers.get('content-type'),
        /^application\/json/u);
      const { error } = await response.json();
      assert.equal(error.sqlCode, 'SNAPSHOT_NOT_FOUND', query);
      assert.equal(error.type, 'NoSuchSnapshotException');
    }
    const [[count]] = await lake.rows(
      'SELECT COUNT(*) FROM clicks VERSION AS OF $1',
      { ...sql, parameters: [bigintParameter(snapshotR2)] },
    );
    assert.equal(count, BigInt(stateR2.size));
    lake.assertNoServerErrors();
  });

  await t.test('time out a stalled consumer and free the only slot', async () => {
    const stalled = await startLakehouse(t, {
      ...shared,
      limits: {
        sql: {
          timeoutMs: 1_500,
          maxConcurrentRequests: 1,
          maxQueuedRequests: 0,
        },
      },
    });
    const reader = await openExport(stalled,
      exportSql(['clicks']), ['#', padBytes]);
    await reader.readRows(1);
    // The consumer stops reading; the server must not wait for it forever.
    await waitForIdle(stalled);
    await reader.drain();
    assert.notEqual(reader.last?.type, 'complete');
    if (reader.last) {
      assert.deepEqual(reader.last.error, {
        code: 'LIMIT_EXCEEDED',
        message: 'SQL request timed out',
        type: 'RequestTimeoutException',
      });
    } else {
      assert.ok(reader.failure, 'the stream ended without a final frame');
    }
    assert.ok(reader.rows.length < orderCount + stateR2.size);
    assert.deepEqual(
      stalled.takeServerErrors().map(({ status }) => status), [504]);
    // The slot is free again: no 429 for the next request.
    assert.deepEqual(await stalled.rows('SELECT COUNT(*) FROM orders', sql),
      [[BigInt(orderCount)]]);
    stalled.assertNoServerErrors();
  });

  await t.test('leave both pods idle and serving the final snapshot', async () => {
    for (const pod of [lake, maintenance]) {
      const metrics = await waitForIdle(pod);
      assert.equal(metrics.activeSqlRequests, 0);
      const health = await fetch(`${pod.base}/health`);
      assert.equal(health.status, 200);
      await health.body?.cancel();
      const [[count, cents, users]] = await pod.rows(
        'SELECT COUNT(*), SUM(cents), COUNT(DISTINCT user_id) FROM clicks',
        sql,
      );
      const values = [...stateR2.values()];
      assert.deepEqual([count, cents, users], [
        BigInt(values.length),
        sum(values.map(([, , value]) => value)),
        BigInt(new Set(values.map(([userId]) => userId)).size),
      ]);
      pod.assertNoServerErrors();
    }
    assert.deepEqual(await retainedSnapshots(), [snapshotR2]);
  });
});
