// Scenario 05: a historical backfill in one mega commit.
//
// A clickstream team migrates thirteen months of daily click aggregates into
// a day-partitioned table. The export job writes hundreds of tiny Parquet
// files (one per day) straight into the table's data folder and registers
// all of them in ONE commit with appendFiles(), the way a historical
// backfill or a Hive migration does. The table sets a tiny
// `commit.manifest.target-size-bytes`, so the commit must split its new
// manifests, and every metadata table (.files, .partitions, .manifests)
// must agree with an oracle built in JS. The scenario then publishes an
// empty snapshot that reuses every manifest,
// streams the file listing as NDJSON, proves the server's scanned-row
// limit fails cleanly instead of half-answering, merges the manifests
// with rewrite_manifests, evolves the spec from days to months and
// compacts the tiny files, and finally expires history and removes
// orphans until storage holds exactly the files the table references.
import assert from 'node:assert/strict';
import { mkdir, readdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { stringifyIcebergJson } from 'iceberg-typescript';
import {
  encodeManifestList,
  readManifestList,
} from 'iceberg-typescript/manifests';
import { encodeParquet } from 'iceberg-typescript/parquet';
import {
  createDeltaTable,
  isoDate,
  money,
  namespacePath,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const archive = ['archive'];
const sql = { namespace: archive };
const clicks = { namespace: archive, name: 'clicks' };
const tablePath =
  `/v1/namespaces/${namespacePath(archive)}/tables/${clicks.name}`;
const firstDay = 18_262; // 2020-01-01
// Each tiny file costs a file open per scan on a shared CI machine, so the
// backfill uses 400 files: enough to split manifests many times over.
const dayCount = 400;
const rowsPerDay = 1;
const manifestTarget = 4_096;
const maxScannedRows = 700;

const clickSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'click_id', required: true, type: 'long' },
    { id: 2, name: 'day', required: true, type: 'date' },
    { id: 3, name: 'campaign', required: true, type: 'string' },
    { id: 4, name: 'spend', required: true, type: 'decimal(12,2)' },
  ],
};

const show = (value) =>
  value === undefined ? 'undefined' : stringifyIcebergJson(value);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Lists every file under a table location as file: URLs. */
async function filesUnder(location) {
  const entries = await readdir(new URL(location), {
    recursive: true,
    withFileTypes: true,
  });
  return entries.filter((entry) => entry.isFile())
    .map((entry) => pathToFileURL(`${entry.parentPath}/${entry.name}`).href)
    .sort();
}

test('05 mega commit backfill and manifest scale', async (t) => {
  const lake = await startLakehouse(t, {
    limits: { sql: { query: { maxScannedRows } } },
  });
  const catalog = await lake.connect();
  const random = seededRandom(5005);
  const rows = [];
  for (let day = 0; day < dayCount; day += 1) {
    for (let index = 0; index < rowsPerDay; index += 1) {
      rows.push({
        click_id: BigInt(rows.length + 1),
        day: isoDate(firstDay + day),
        campaign: random.pick(['spring', 'summer', 'autumn', 'winter']),
        cents: BigInt(random.integer(1, 99_999)),
      });
    }
  }
  const totalCents = rows.reduce((sum, row) => sum + row.cents, 0n);
  const months = new Map();
  for (const row of rows) {
    const month = row.day.slice(0, 7);
    const entry = months.get(month) ??
      { year: Number(month.slice(0, 4)), month: Number(month.slice(5)),
        count: 0n, cents: 0n };
    entry.count += 1n;
    entry.cents += row.cents;
    months.set(month, entry);
  }
  let location;
  let backfill;

  const load = async () => {
    const response = await lake.rest('GET', tablePath);
    assert.equal(response.status, 200, show(response.body));
    return response.body;
  };
  const one = async (query) => (await lake.rows(query, sql))[0];
  const assertTotals = async () => {
    assert.deepEqual(await one('SELECT COUNT(*), SUM(spend), ' +
      'COUNT(DISTINCT day), MIN(day), MAX(day) FROM clicks'), [
      BigInt(rows.length),
      money(totalCents),
      BigInt(dayCount),
      isoDate(firstDay),
      isoDate(firstDay + dayCount - 1),
    ]);
  };

  await t.test('create the backfill table with a tiny manifest target', async () => {
    await catalog.createNamespace(archive, { owner: 'growth-analytics' });
    const created = await lake.rest('POST',
      `/v1/namespaces/${namespacePath(archive)}/tables`, {
        name: clicks.name,
        schema: clickSchema,
        'partition-spec': {
          'spec-id': 0,
          fields: [{ 'source-id': 2, 'field-id': 1000, name: 'day',
            transform: 'identity' }],
        },
        properties: {
          'format-version': '2',
          'commit.manifest.target-size-bytes': String(manifestTarget),
        },
      });
    assert.equal(created.status, 200, show(created.body));
    location = created.body.metadata.location;
  });

  await t.test('register 400 tiny files in one commit', async () => {
    const descriptors = [];
    for (let day = 0; day < dayCount; day += 1) {
      const epochDay = firstDay + day;
      const dayRows = rows.slice(day * rowsPerDay, (day + 1) * rowsPerDay);
      const bytes = encodeParquet(clickSchema, dayRows.map(
        ({ cents, ...row }) =>
          ({ ...row, day: epochDay, spend: money(cents) })));
      const folder = `${location}/data/day=${isoDate(epochDay)}`;
      await mkdir(new URL(folder), { recursive: true });
      const path = `${folder}/part-00000-backfill.parquet`;
      await writeFile(new URL(path), bytes);
      descriptors.push({
        path,
        format: 'PARQUET',
        recordCount: BigInt(dayRows.length),
        fileSize: BigInt(bytes.length),
        partition: { day: epochDay },
      });
    }
    const response = await catalog.appendFiles(clicks, descriptors,
      { trustFileMetadata: true });
    const { metadata } = response;
    assert.equal(metadata.snapshots.length, 1);
    backfill = metadata.snapshots[0];
    const { summary } = backfill;
    assert.deepEqual([
      summary.operation,
      summary['added-data-files'],
      summary['added-records'],
      summary['changed-partition-count'],
      summary['total-data-files'],
    ], ['append', String(dayCount), String(rows.length), String(dayCount),
      String(dayCount)]);
    await assertTotals();
    assert.deepEqual(await one('SELECT COUNT(*), SUM(record_count), ' +
      'MIN(record_count), MAX(record_count) FROM clicks.files'),
    [BigInt(dayCount), BigInt(rows.length), BigInt(rowsPerDay),
      BigInt(rowsPerDay)]);
    assert.deepEqual(await one('SELECT COUNT(*), SUM(record_count), ' +
      'SUM(file_count), MAX(file_count) FROM clicks.partitions'),
    [BigInt(dayCount), BigInt(rows.length), BigInt(dayCount), 1]);
    // The new manifests were split at the configured target size.
    const manifests = await lake.rows('SELECT length, ' +
      'added_data_files_count, added_snapshot_id FROM clicks.manifests',
    sql);
    assert.ok(manifests.length > 4, `only ${manifests.length} manifests`);
    assert.equal(manifests.reduce((sum, [, added]) => sum + added, 0),
      dayCount);
    assert.ok(manifests.every(([length]) => length < 2n * BigInt(
      manifestTarget)), show(manifests.map(([length]) => length)));
    assert.ok(manifests.every(([, , snapshotId]) =>
      snapshotId === backfill['snapshot-id']));
    const byMonth = await lake.rows(
      'SELECT EXTRACT(YEAR FROM day) AS y, EXTRACT(MONTH FROM day) AS m, ' +
        'COUNT(*), SUM(spend) FROM clicks GROUP BY 1, 2 ORDER BY 1, 2', sql);
    assert.deepEqual(byMonth, [...months.values()].map((entry) =>
      [entry.year, entry.month, entry.count, money(entry.cents)]));
  });

  await t.test('publish empty snapshots without losing a file', async () => {
    const before = await load();
    // An empty TypeScript append is a no-op, not a new snapshot.
    await catalog.append(clicks, []);
    assert.equal((await load())['metadata-location'],
      before['metadata-location']);
    // A raw REST writer publishes an explicit empty snapshot that keeps
    // every manifest of its parent.
    const { metadata } = before;
    const parentId = metadata['current-snapshot-id'];
    const snapshotId = 5_005_000_000_000_000_001n;
    const sequence = BigInt(metadata['last-sequence-number']) + 1n;
    const manifests = readManifestList(
      await readFile(new URL(backfill['manifest-list'])));
    const listLocation =
      `${location}/metadata/snap-${snapshotId}-empty-backfill.avro`;
    await writeFile(new URL(listLocation), encodeManifestList(2, snapshotId,
      parentId, sequence, manifests));
    const empty = await lake.rest('POST', tablePath, {
      requirements: [{ type: 'assert-ref-snapshot-id', ref: 'main',
        'snapshot-id': parentId }],
      updates: [
        { action: 'add-snapshot', snapshot: {
          'snapshot-id': snapshotId,
          'parent-snapshot-id': parentId,
          'sequence-number': sequence,
          'timestamp-ms': Date.now(),
          'manifest-list': listLocation,
          summary: {
            ...backfill.summary,
            'added-data-files': '0',
            'added-records': '0',
            'added-files-size': '0',
            'changed-partition-count': '0',
            'manifests-created': '0',
            'manifests-kept': String(manifests.length),
          },
          'schema-id': 0,
        } },
        { action: 'set-snapshot-ref', 'ref-name': 'main', type: 'branch',
          'snapshot-id': snapshotId },
      ],
    });
    assert.equal(empty.status, 200, show(empty.body));
    assert.deepEqual(await one('SELECT COUNT(*) FROM clicks'),
      [BigInt(rows.length)]);
    assert.deepEqual(await one('SELECT COUNT(*), SUM(record_count) ' +
      'FROM clicks.files'), [BigInt(dayCount), BigInt(rows.length)]);
    assert.deepEqual(await one('SELECT COUNT(*) FROM clicks.manifests'),
      [BigInt(manifests.length)]);
    const changes = await lake.rows(
      'SELECT COUNT(*) FROM TABLE_APPENDS(archive.clicks, $1, $2)',
      { ...sql, parameters: [parentId, snapshotId] });
    assert.deepEqual(changes, [[0n]]);
  });

  await t.test('stream the file listing as NDJSON', async () => {
    const query = 'SELECT file_path, record_count FROM clicks.files ' +
      'ORDER BY file_path';
    const frames = await lake.stream(query, sql);
    assert.equal(frames[0].type, 'columns');
    assert.equal(frames.at(-1).type, 'complete');
    const streamed = frames.filter(({ type }) => type === 'row')
      .map(({ values }) => values);
    assert.equal(streamed.length, dayCount);
    assert.deepEqual(streamed, await lake.rows(query, sql));
    assert.equal(new Set(streamed.map(([path]) => path)).size, dayCount);
    assert.ok(streamed.every(([path]) => path.startsWith(`${location}/`)));
  });

  await t.test('fail cleanly at the scanned-row limit', async () => {
    // One pass over the table fits; a self-join reads every row twice.
    assert.deepEqual(await one('SELECT COUNT(*) FROM clicks'),
      [BigInt(rows.length)]);
    for (const query of [
      'SELECT COUNT(*) FROM clicks a JOIN clicks b ON a.click_id = b.click_id',
      // Metadata tables are table providers too.
      'SELECT COUNT(*) FROM clicks.files a JOIN clicks.files b ' +
        'ON a.file_path = b.file_path',
    ]) {
      const failure = await lake.sqlFailure(query, sql);
      assert.equal(failure.status, 422, `${query}: ${show(failure)}`);
      assert.equal(failure.error.sqlCode, 'LIMIT_EXCEEDED');
      assert.match(failure.error.message, /maxScannedRows/u);
    }
    const response = await lake.sqlRequest(
      'SELECT a.click_id FROM clicks a JOIN clicks b ' +
        'ON a.click_id = b.click_id',
      { ...sql, accept: 'application/x-ndjson' });
    const text = await response.text();
    if (response.status === 200) {
      const frames = text.split('\n').filter(Boolean).map((line) =>
        JSON.parse(line));
      assert.equal(frames.at(-1).type, 'error');
      assert.ok(!frames.some(({ type }) => type === 'complete'));
    } else {
      assert.equal(response.status, 422, text);
    }
    lake.assertNoServerErrors();
  });

  await t.test('merge the split manifests with rewrite_manifests', async () => {
    const [[before]] = await lake.rows(
      'SELECT COUNT(*) FROM clicks.manifests', sql);
    await catalog.updateProperties(clicks, {
      'commit.manifest.target-size-bytes': String(8 * 1024 * 1024),
    });
    await lake.execute(
      "CALL system.rewrite_manifests(table => 'archive.clicks')", sql);
    const manifests = await lake.rows('SELECT added_data_files_count, ' +
      'existing_data_files_count FROM clicks.manifests', sql);
    assert.ok(manifests.length < Number(before));
    assert.equal(manifests.length, 1);
    assert.equal(manifests.reduce((sum, [added, existing]) =>
      sum + added + existing, 0), dayCount);
    const [[operation]] = await lake.rows('SELECT operation FROM ' +
      'clicks.snapshots ORDER BY committed_at DESC LIMIT 1', sql);
    assert.equal(operation, 'replace');
    assert.deepEqual(await one('SELECT COUNT(*), SUM(record_count) ' +
      'FROM clicks.files'), [BigInt(dayCount), BigInt(rows.length)]);
  });

  await t.test('evolve days to months and compact the tiny files', async () => {
    await lake.execute(
      'ALTER TABLE clicks REPLACE PARTITION FIELD day WITH months(day) ' +
        'AS click_month', sql);
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'archive.clicks', " +
        'rewrite_all => TRUE)', sql);
    assert.deepEqual(await one('SELECT COUNT(*), SUM(record_count) ' +
      'FROM clicks.files'), [BigInt(months.size), BigInt(rows.length)]);
    const partitions = await lake.rows('SELECT spec_id, record_count, ' +
      'file_count FROM clicks.partitions', sql);
    assert.equal(partitions.length, months.size);
    assert.ok(partitions.every(([specId, , files]) =>
      specId === 1 && files === 1));
    assert.deepEqual(
      partitions.map(([, count]) => count).sort((left, right) =>
        Number(left - right)),
      [...months.values()].map(({ count }) => count).sort((left, right) =>
        Number(left - right)),
    );
    await assertTotals();
    // Time travel still reads the original one-file-per-day layout.
    const [[filesThen]] = await lake.rows(
      `SELECT COUNT(*) FROM clicks VERSION AS OF ${backfill['snapshot-id']}`,
      sql);
    assert.equal(filesThen, BigInt(rows.length));
  });

  await t.test('expire history until storage matches the live table', async () => {
    await sleep(5);
    await lake.execute(
      "CALL system.expire_snapshots(table => 'archive.clicks', " +
        'older_than => $1, retain_last => 1)',
      { ...sql, parameters: [{ $type: 'timestamp',
        value: new Date(Date.now() + 1_000).toISOString(),
        withTimeZone: true }] },
    );
    const [[snapshots]] = await lake.rows(
      'SELECT COUNT(*) FROM clicks.snapshots', sql);
    assert.equal(snapshots, 1n);
    await sleep(5);
    await catalog.removeOrphanFiles(clicks, {
      olderThan: Date.now(),
      dryRun: false,
      trustedLocation: location,
    });
    const onDisk = await filesUnder(location);
    const live = new Set([
      ...(await lake.rows('SELECT file_path FROM clicks.files', sql)),
      ...(await lake.rows('SELECT path FROM clicks.all_manifests', sql)),
      ...(await lake.rows('SELECT manifest_list FROM clicks.snapshots',
        sql)),
    ].map(([path]) => path));
    const dataAndManifests = onDisk.filter((path) =>
      !path.endsWith('.metadata.json'));
    assert.deepEqual(dataAndManifests, [...live].sort());
    assert.equal(onDisk.filter((path) => path.endsWith('.parquet')).length,
      months.size);
    await assertTotals();
    const gone = await lake.sqlFailure(
      `SELECT COUNT(*) FROM clicks VERSION AS OF ${backfill['snapshot-id']}`,
      sql);
    assert.equal(gone.status, 404);
    lake.assertNoServerErrors();
  });

  await t.test('Delta V2 checkpoints retain transaction progress across a commit tail', async () => {
    const deltaPath = join(lake.directory, 'bronze', 'clicks');
    const deltaSchema = {
      type: 'struct',
      fields: [
        { name: 'click_id', type: 'long', nullable: false, metadata: {} },
        { name: 'campaign', type: 'string', nullable: false, metadata: {} },
      ],
    };
    const appId = 'clickstream-historical-backfill';
    const batchCount = 16;
    let delta = await createDeltaTable(deltaPath, deltaSchema, {
      changeDataFeed: true,
      checkpointPolicy: 'v2',
      maxRowsPerFile: 1,
    });
    const expected = [];
    for (let batch = 1n; batch <= BigInt(batchCount); batch += 1n) {
      const row = {
        click_id: batch,
        campaign: `campaign-${Number(batch) % 4}`,
      };
      expected.push(row);
      delta = await delta.append([row], {
        transaction: { appId, version: batch },
      });
    }

    const committedVersion = delta.version;
    const checkpointPath = await delta.checkpoint({ sidecarMaxRows: 4 });
    assert.match(checkpointPath, /\.checkpoint\./u);
    assert.equal(delta.version, committedVersion,
      'checkpoint publication must not create a table commit');
    const sidecars = await readdir(join(deltaPath, '_delta_log', '_sidecars'));
    assert.ok(sidecars.length >= Math.ceil(batchCount / 4),
      `expected split checkpoint sidecars, found ${sidecars.length}`);

    const reopened = await delta.latest();
    assert.equal(reopened.transactionVersion(appId), BigInt(batchCount));
    const stored = await reopened.read();
    assert.deepEqual(stored.map(({ click_id: clickId }) => clickId)
      .sort((left, right) => left < right ? -1 : Number(left > right)),
    expected.map(({ click_id: clickId }) => clickId));
    const changes = await Array.fromAsync(
      reopened.changes(1n, reopened.version),
    );
    assert.equal(changes.length, batchCount);
    assert.ok(changes.every((change) => change._change_type === 'insert'));

    const replay = await reopened.append([expected[0]], {
      transaction: { appId, version: 1n },
    });
    assert.equal(replay.version, committedVersion);
    assert.deepEqual(
      (await replay.read()).map(({ click_id: clickId }) => clickId)
        .sort((left, right) => left < right ? -1 : Number(left > right)),
      expected.map(({ click_id: clickId }) => clickId),
    );
  });
});
