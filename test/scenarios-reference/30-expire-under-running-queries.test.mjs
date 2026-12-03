// Reference port of test/scenarios/30-expire-under-running-queries.test.mjs:
// snapshot expiration under running exports on Spark + Iceberg Java with
// Apache Polaris.
//
// Same partner feed, seeds, and oracle: an export pinned to a snapshot reads
// exactly that snapshot while writers rewrite, update, delete, and append;
// when retention removes the snapshot and its files mid-export, the export
// either finishes with that snapshot's rows or fails cleanly, never mixed;
// a tag protects an export; a client holding a loaded table and time travel
// to an expired snapshot fail cleanly instead of reading something else.
// What differs:
// - The Spark shim buffers each result, so there is no NDJSON stream for a
//   slow consumer to hold open, no SQL slot, and no per-request timeout:
//   the 429/slot checks are left out and the stalled-consumer drill is a
//   HARNESS skip. To keep a Spark job reading while maintenance runs, the
//   export sleeps 6 s on one row (`reflect('java.lang.Thread', 'sleep',
//   ..)`) after its scan has opened its files. The 32 KiB backpressure pad
//   shrinks to 64 bytes.
// - The paused export of the original reads `clicks` unpinned and relies on
//   the catalog planning it late; here the export pins the snapshot it
//   started on (`VERSION AS OF`), which is what Spark resolves for every
//   reference to the table in one statement.
// - Maintenance is Iceberg Java's: `rewrite_data_files`,
//   `expire_snapshots` (which already deletes the files only expired
//   snapshots reached, the job of the original's orphan sweep), and
//   `remove_orphan_files` is not needed. "Both pods" are Spark and the
//   iceberg-typescript client on the same Polaris catalog.
// - The shim maps an unknown snapshot (Iceberg ValidationException) to 400
//   and always answers 200 for NDJSON, so time travel refusals are checked
//   on JSON requests by status class and message.
import assert from 'node:assert/strict';
import { stat } from 'node:fs/promises';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  decodeSqlValue,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const nightly = ['nightly'];
const sql = { namespace: nightly };
const clicks = { namespace: nightly, name: 'clicks' };
const orders = { namespace: nightly, name: 'orders' };
const tag = 'partner_2026_12_01';
// The shim buffers results, so the original's 32 KiB backpressure pad
// would only make the shared Spark driver hold 32 MB per export.
const padBytes = 64;
const orderCount = 1_000;
const batchSize = 1_500;
const batchCount = 6;
const pages = ['/home', '/search', '/cart', '/checkout', '/help'];
const exportColumns = ['kind', 'id', 'user_id', 'page', 'cents', 'pad'];
// Keeps one scan task (and so the Spark job) running after its file is
// open, standing in for the original's paused consumer. `reflect` answers
// the string 'null' for a void method, so the predicate is always true.
const slowRow = 'CASE WHEN click_id = 0 THEN ' +
  "reflect('java.lang.Thread', 'sleep', CAST(6000 AS BIGINT)) " +
  "ELSE 'go' END IS NOT NULL";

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

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const bigintParameter = (value) => ({ $type: 'bigint', value: String(value) });
const timestampParameter = (ms) => ({
  $type: 'timestamp',
  value: new Date(ms).toISOString(),
  withTimeZone: true,
});
/** `file:/x` (Hadoop, Polaris) and `file:///x` (Node) are one file. */
const localPath = (uri) =>
  fileURLToPath(uri.replace(/^file:\/(?!\/)/u, 'file:///'));

function exportSql(clickSources) {
  return [
    "SELECT 'order' AS kind, order_id AS id, customer_id AS user_id, " +
      'status AS page, total_cents AS cents, REPEAT($1, $2) AS pad ' +
      'FROM orders',
    ...clickSources.map((source) =>
      `SELECT 'click', click_id, user_id, page, cents, '' FROM ${source}`),
  ].join(' UNION ALL ');
}

function clickKey(id) {
  return String(id);
}

/**
 * Checks a finished export of the header plus one clickstream snapshot:
 * every row is a row of that snapshot, at most once, and a complete answer
 * means every row arrived. Returns whether the export completed.
 */
function checkExport(result, ordersById, expected) {
  if (result.status !== 200) {
    assert.equal(result.body.rows, undefined, 'a failed export sent rows');
    return false;
  }
  const rows = decodeSqlValue(result.body.rows).map((values) =>
    [...values.slice(0, -1), values.at(-1).length]);
  assert.deepEqual(result.body.columns.map(({ name }) => name),
    exportColumns);
  const seen = new Set();
  let headerRows = 0;
  let clickRows = 0;
  for (const [kind, id, userId, page, cents, pad] of rows) {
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
  assert.equal(headerRows, orderCount);
  assert.equal(clickRows, expected.size);
  assert.equal(result.body.rowCount, orderCount + expected.size);
  return true;
}

async function exists(uri) {
  try {
    await stat(localPath(uri));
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

test('30 reference: expire under running queries: paused exports, retention, orphan cleanup, and slot hygiene', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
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
    lake.execute(query, { ...sql, parameters });
  const expireAllButCurrent = () => maintain(
    "CALL system.expire_snapshots(table => 'nightly.clicks', " +
      'older_than => $1, retain_last => 1)',
    [timestampParameter(Date.now() + 60_000)],
  );
  const rewriteAll = () => maintain(
    "CALL system.rewrite_data_files(table => 'nightly.clicks', " +
      "options => map('rewrite-all', 'true'))");
  const retainedSnapshots = async () => (await lake.rows(
    'SELECT snapshot_id FROM nightly.clicks.snapshots ORDER BY committed_at',
    sql,
  )).flat();
  /** Starts an export; resolves to its status and buffered body. */
  const startExport = (query, parameters = []) =>
    lake.sqlRequest(query, { ...sql, parameters })
      .then(async (response) => ({
        status: response.status,
        body: await response.json(),
      }));
  const exportOf = (clickSources, parameters = []) => startExport(
    exportSql(clickSources), ['#', padBytes, ...parameters]);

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
    filesS = (await lake.rows('SELECT file_path FROM nightly.clicks.files',
      sql)).flat();
    assert.equal(filesS.length, batchCount);
    const [[count, cents]] = await lake.rows(
      'SELECT COUNT(*), SUM(cents) FROM clicks', sql);
    assert.deepEqual([count, cents], [
      BigInt(batchSize * batchCount),
      sum([...stateS.values()].map(([, , value]) => value)),
    ]);
  });

  await t.test('stream exactly S while writers rewrite the table mid-export', async () => {
    heldAtS = await catalog.loadTable(clicks);
    // Two clickstream parts of the snapshot the job pinned, read while the
    // writers commit.
    const running = exportOf([
      `clicks VERSION AS OF ${snapshotS} WHERE user_id <= 20 AND ${slowRow}`,
      `clicks VERSION AS OF ${snapshotS} WHERE user_id > 20 AND ${slowRow}`,
    ]);
    await sleep(1_500);
    await rewriteAll();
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

    const result = await running;
    assert.equal(checkExport(result, ordersById, stateS), true,
      JSON.stringify(result.body.error));

    stateR = new Map();
    for (const [key, [userId, page, cents]] of stateS) {
      if (userId !== 7) {
        stateR.set(key, [userId, `v2${page}`, cents]);
      }
    }
    for (const row of late) {
      stateR.set(clickKey(row.click_id), [row.user_id, row.page, row.cents]);
    }
    const [[count, rewritten]] = await lake.rows(
      "SELECT COUNT(*), COUNT_IF(page LIKE 'v2/%') FROM clicks", sql);
    assert.deepEqual([count, rewritten],
      [BigInt(stateR.size), BigInt(stateR.size - late.length)]);
    filesR = (await lake.rows('SELECT file_path FROM nightly.clicks.files',
      sql)).flat();
  });

  await t.test('never mix rows when S expires and its files vanish mid-export', async (step) => {
    const reader = exportOf(['clicks VERSION AS OF $3'],
      [bigintParameter(snapshotS)]);
    // A BI consumer reads S in a single scan that is still running when
    // retention deletes the files.
    const plain = startExport(
      'SELECT click_id, user_id, page, cents, REPEAT($1, 4) AS pad ' +
        `FROM clicks VERSION AS OF $2 WHERE ${slowRow}`,
      ['#', bigintParameter(snapshotS)]);
    await sleep(1_500);

    await expireAllButCurrent();
    assert.deepEqual(await retainedSnapshots(), [snapshotR]);
    // expire_snapshots deletes what only expired snapshots reached.
    for (const uri of [...filesS, manifestListS]) {
      assert.equal(await exists(uri), false, uri);
    }
    for (const uri of filesR) {
      assert.equal(await exists(uri), true, uri);
    }

    const [exported, scanned] = await Promise.all([reader, plain]);
    step.diagnostic(`export ${exported.status}, single scan ` +
      `${scanned.status} ${JSON.stringify(scanned.body.error ?? null)}`
      .slice(0, 400));
    // Either every row of S arrives, or the export fails without rows
    // instead of reading another snapshot.
    if (!checkExport(exported, ordersById, stateS)) {
      const text = JSON.stringify(exported.body.error);
      assert.ok(!text.includes('file:') && !text.includes(lake.warehouse),
        `the error leaked a storage path: ${text}`);
    }

    // A single scan of S has its files open before the deletion; it must
    // finish with exactly S, or fail on its own.
    if (scanned.status === 200) {
      assert.deepEqual(scanned.body.columns.map(({ name }) => name),
        ['click_id', 'user_id', 'page', 'cents', 'pad']);
      const seen = new Set();
      for (const [id, userId, page, cents, pad] of
        decodeSqlValue(scanned.body.rows)) {
        assert.ok(!seen.has(clickKey(id)));
        seen.add(clickKey(id));
        assert.deepEqual([userId, page, cents, pad.length],
          [...stateS.get(clickKey(id)), 4]);
      }
      assert.equal(seen.size, stateS.size);
    } else {
      assert.equal(scanned.body.rows, undefined);
    }

    // The shim answers 500 for any failure it cannot classify; what counts
    // is that Spark failed with a not-found error, checked below.
    raceB = [exported, scanned]
      .filter(({ status }) => status !== 200)
      .map(({ status, body }) => ({ status, error: body.error }));
    lake.takeServerErrors();
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM clicks', sql);
    assert.equal(count, BigInt(stateR.size));
  });

  await t.test('report files deleted under a running export as a clean not-found error', async () => {
    for (const { status, error } of raceB) {
      assert.notEqual(error.code, 'INTERNAL_ERROR', JSON.stringify(error));
      assert.match(
        `${error.icebergType} ${error.rootType} ${error.message}`,
        /NoSuch|NotFound|FileNotFound|does not exist/u,
        `${status}: ${JSON.stringify(error).slice(0, 400)}`);
    }
  });

  await t.test('fail cleanly from a client still holding the expired snapshot', async (step) => {
    assert.equal(heldAtS.metadata['current-snapshot-id'], snapshotS);
    let yielded = 0;
    await assert.rejects(async () => {
      for await (const row of heldAtS.scan()) {
        yielded += row ? 1 : 0;
      }
    }, (error) => {
      step.diagnostic(`held scan: ${error.status} ${error.message}`
        .slice(0, 200));
      assert.ok(error.status === undefined ||
        (error.status >= 400 && error.status < 500), error.message);
      return true;
    });
    assert.equal(yielded, 0, 'no rows from another snapshot');
    await assert.rejects(heldAtS.countRows());
    await assert.rejects(async () => {
      for await (const row of catalog.scan(clicks,
        { snapshotId: snapshotS })) {
        yielded += row ? 1 : 0;
      }
    }, (error) => new RegExp(String(snapshotS), 'u').test(error.message));
    assert.equal(yielded, 0);

    // Refreshing the handle moves it to the retained snapshot.
    const refreshed = await heldAtS.refresh();
    assert.equal(refreshed.metadata['current-snapshot-id'], snapshotR);
    assert.deepEqual(await scanState(refreshed), stateR);
    lake.assertNoServerErrors();
  });

  await t.test('protect a tagged export from the same maintenance', async () => {
    await lake.execute(
      `ALTER TABLE clicks CREATE TAG ${tag} AS OF VERSION $1`,
      { ...sql, parameters: [bigintParameter(snapshotR)] },
    );
    const heldAtR = await catalog.loadTable(clicks);
    const running = exportOf([`clicks VERSION AS OF '${tag}' ` +
      `WHERE ${slowRow}`]);
    await sleep(1_500);

    const more = Array.from({ length: 50 }, (_, index) => ({
      click_id: BigInt(9_050 + index),
      user_id: 42,
      page: '/promo',
      cents: BigInt(1_000 + index),
    }));
    const appended = await catalog.append(clicks, more);
    const appendList = appended.metadata.snapshots.at(-1)['manifest-list'];
    await rewriteAll();
    await expireAllButCurrent();
    snapshotR2 = (await catalog.loadTableMetadata(clicks))
      .metadata['current-snapshot-id'];
    assert.deepEqual(await retainedSnapshots(), [snapshotR, snapshotR2]);
    // The untagged append expired and its files went with it.
    assert.equal(await exists(appendList), false, appendList);
    for (const uri of filesR) {
      assert.equal(await exists(uri), true, `${uri} is still tagged`);
    }

    const result = await running;
    assert.equal(checkExport(result, ordersById, stateR), true,
      JSON.stringify(result.body.error));
    assert.equal(heldAtR.metadata['current-snapshot-id'], snapshotR);
    assert.deepEqual(await scanState(heldAtR), stateR);

    stateR2 = new Map([...stateR, ...more.map((row) => [
      clickKey(row.click_id), [row.user_id, row.page, row.cents],
    ])]);
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM clicks', sql);
    assert.equal(count, BigInt(stateR2.size));
    // Once the partner confirms the feed, the tag goes and R expires.
    await catalog.removeRef(clicks, tag);
    await expireAllButCurrent();
    assert.deepEqual(await retainedSnapshots(), [snapshotR2]);
  });

  await t.test('refuse time travel to expired snapshots before streaming starts', async () => {
    for (const [query, parameters, message] of [
      ['SELECT click_id FROM clicks VERSION AS OF $1',
        [bigintParameter(snapshotS)], /Cannot find snapshot with ID/u],
      ['SELECT click_id FROM clicks VERSION AS OF $1',
        [bigintParameter(snapshotR)], /Cannot find snapshot with ID/u],
      [`SELECT click_id FROM clicks VERSION AS OF '${tag}'`, [],
        /Cannot find matching snapshot ID or reference name/u],
      // A moment when S was the current snapshot.
      ['SELECT click_id FROM clicks TIMESTAMP AS OF $1',
        [timestampParameter(Number(timeS) + 1)],
        /Cannot find a snapshot older than/u],
    ]) {
      const failure = await lake.sqlFailure(query,
        { ...sql, parameters });
      assert.ok(failure.status >= 400 && failure.status < 500,
        `${query}: ${JSON.stringify(failure)}`);
      assert.match(failure.error.message, message, query);
    }
    const [[count]] = await lake.rows(
      'SELECT COUNT(*) FROM clicks VERSION AS OF $1',
      { ...sql, parameters: [bigintParameter(snapshotR2)] },
    );
    assert.equal(count, BigInt(stateR2.size));
    lake.assertNoServerErrors();
  });

  await t.test('time out a stalled consumer and free the only slot', {
    skip: 'HARNESS: the Spark shim buffers each result, so a consumer ' +
      'that stops reading cannot hold a statement open, and it has no ' +
      'SQL slots or per-request timeout (Spark itself has no per-statement ' +
      'timeout)',
  }, () => {});

  await t.test('leave both pods idle and serving the final snapshot', async () => {
    const values = [...stateR2.values()];
    const [[count, cents, users]] = await lake.rows(
      'SELECT COUNT(*), SUM(cents), COUNT(DISTINCT user_id) FROM clicks',
      sql,
    );
    assert.deepEqual([count, cents, users], [
      BigInt(values.length),
      sum(values.map(([, , value]) => value)),
      BigInt(new Set(values.map(([userId]) => userId)).size),
    ]);
    assert.deepEqual(await scanState(await catalog.loadTable(clicks)),
      stateR2);
    const health = await fetch(`${lake.state.polarisManagement}/q/health`);
    assert.equal(health.status, 200);
    await health.body?.cancel();
    assert.deepEqual(await retainedSnapshots(), [snapshotR2]);
    lake.assertNoServerErrors();
  });
});
