// Reference port of test/scenarios/29-server-side-scan-planning.test.mjs:
// scan planning for a federated query engine on Apache Polaris, with Spark +
// Iceberg Java planning on the client side.
//
// Apache Polaris 1.9.1 does not implement the Iceberg REST scan-planning
// API: `/v1/config` advertises none of the plan/tasks endpoints, and
// `POST .../tables/{table}/plan`, `POST .../tasks`, and
// `GET`/`DELETE .../plan/{plan-id}` all answer 404 "Unable to find matching
// target resource method". Every step about server-side plans, plan tasks,
// cancellation, tokens, residual filters, trimmed statistics in plan
// responses, and malformed plan bodies is therefore an UNSUPPORTED Polaris
// skip.
//
// The data, seeds, and row oracle are kept. Where the oracle is about which
// rows a planned scan yields, the port asks Iceberg Java's own (client-side)
// planning through Spark SQL for the same filter, snapshot, ref, or append
// range (`WITH ('start-snapshot-id' = ..)`, whose start is exclusive), and the
// iceberg-typescript client's client-side planning where the original also
// used it. Plan-level details with no Spark equivalent (which files a plan
// lists, residuals, a start-only range) are left out with a comment. Data
// files are located through the `files` metadata table's exact bounds.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  epochDay,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const ns = ['ads'];
const sql = { namespace: ns };
const impressions = { namespace: ns, name: 'impressions' };
const budgets = { namespace: ns, name: 'budgets' };
const perDay = 4;
const batchCount = 3 * perDay;
const rowsPerBatch = 25;
const idBase = 2n ** 53n - 100n;
const regions = ['us-east', 'us_west', 'eu%central', 'apac'];
const campaigns = ['spring', 'Spring', 'summer_sale', 'summer-sale', 'c%off'];
const teams = ['ads', 'growth', 'brand', null];
const mergeOnRead = {
  'write.delete.mode': 'merge-on-read',
  'write.update.mode': 'merge-on-read',
  'write.merge.mode': 'merge-on-read',
};
const impressionSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'region', required: true, type: 'string' },
    { id: 3, name: 'campaign', required: false, type: 'string' },
    { id: 4, name: 'clicks', required: false, type: 'int' },
    { id: 5, name: 'ts', required: true, type: 'timestamptz' },
  ],
};
const budgetSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'k', required: true, type: 'long' },
    { id: 2, name: 'team', required: false, type: 'string' },
    { id: 3, name: 'cents', required: true, type: 'long' },
  ],
};
const microsPerDay = 86_400_000_000n;
const planningSkip = 'UNSUPPORTED Polaris: no REST scan-planning endpoints ' +
  '(not advertised in /v1/config; POST .../plan and .../tasks and ' +
  'GET/DELETE .../plan/{plan-id} answer 404)';

const ids = (offset) => idBase + BigInt(offset);
const byFirst = (left, right) => {
  if (left[0] === right[0]) {
    return 0;
  }
  return left[0] < right[0] ? -1 : 1;
};
const sortedRows = (rows) => [...rows].sort(byFirst);

function makeBatch(random, batch, firstId, day) {
  const hourMs = Date.UTC(2026, 10, 1 + day, (batch % 8) * 3);
  return Array.from({ length: rowsPerBatch }, (_, index) => ({
    id: firstId + BigInt(index),
    region: random.pick(regions),
    campaign: random.chance(0.15) ? null : random.pick(campaigns),
    clicks: random.chance(0.1) ? null : random.integer(0, 9),
    ts: BigInt(hourMs) * 1000n + BigInt(index),
  }));
}

/** Oracle projection of an impression row, before or after the rename. */
function impressionShape(row) {
  return [
    row.id,
    row.region,
    Object.hasOwn(row, 'campaign_name') ? row.campaign_name : row.campaign,
    row.clicks ?? null,
    row.ts,
  ];
}

function budgetShape(row) {
  return [row.k, row.team ?? null, row.cents];
}

/** Spark's projection in the oracle's shape (timestamps as micros). */
const shape = (campaign = 'campaign') =>
  `id, region, ${campaign}, clicks, unix_micros(ts)`;

test('29 reference: server-side scan planning for a federated query engine', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(2929);

  // Oracle state.
  let mainRows = [];
  const appendedRows = [];
  const batchFiles = [];
  const snapshotAfter = [];
  let nextId = 0;
  let tagSnapshot;
  let branchRows;
  let branchHead;
  const budgetModel = [];
  const budgetFiles = [];

  const newFiles = async (table, known) => {
    const files = (await lake.rows(
      `SELECT file_path FROM ads.${table}.files WHERE content = 0`, sql))
      .flat();
    return files.filter((path) => !known.includes(path));
  };
  const currentSnapshot = async (id = impressions) =>
    (await catalog.loadTableMetadata(id)).metadata['current-snapshot-id'];
  const appendBatch = async (batch, day) => {
    const rows = makeBatch(random, batch, ids(nextId), day);
    nextId += rows.length;
    const { metadata } = await catalog.append(impressions, rows);
    snapshotAfter[batch] = metadata['current-snapshot-id'];
    mainRows.push(...rows);
    appendedRows.push(...rows);
  };
  // Maps each data file to its batch through its exact lower id bound.
  const locateFiles = async () => {
    const files = await lake.rows(
      'SELECT file_path, readable_metrics.id.lower_bound ' +
        'FROM ads.impressions.files WHERE content = 0', sql);
    for (const [path, low] of files) {
      batchFiles[Number((low - idBase) / BigInt(rowsPerBatch))] = path;
    }
    assert.equal(files.length, batchFiles.length, 'one data file per batch');
    assert.equal(new Set(batchFiles).size, batchFiles.length);
  };
  const oracle = (rows, predicate = () => true) =>
    sortedRows(rows.filter(predicate).map(impressionShape));
  /** Rows Spark (Iceberg Java planning) reads for a FROM clause. */
  const sparkRows = async (from, where = 'true', campaign = 'campaign') =>
    sortedRows(await lake.rows(
      `SELECT ${shape(campaign)} FROM ${from} WHERE ${where}`, sql));
  /** An incremental append range; Spark's start snapshot is exclusive. */
  const appendRange = (startExclusive, end) =>
    `impressions WITH ('start-snapshot-id' = '${startExclusive}', ` +
    `'end-snapshot-id' = '${end}')`;

  await t.test('land three days of three-hour batches', async () => {
    await catalog.createNamespace(ns, { owner: 'federation' });
    await catalog.createTable(impressions, impressionSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 5,
          'field-id': 1000,
          name: 'ts_day',
          transform: 'day',
        }],
      },
      properties: mergeOnRead,
    });

    for (let batch = 0; batch < batchCount; batch += 1) {
      await appendBatch(batch, Math.floor(batch / perDay));
    }
    await locateFiles();
    tagSnapshot = snapshotAfter[perDay - 1];
    await catalog.setRef(impressions, 'day1_close', tagSnapshot, 'tag');

    await catalog.createTable(budgets, budgetSchema, {
      formatVersion: 3,
      properties: mergeOnRead,
    });
    for (let file = 0; file < 3; file += 1) {
      const rows = Array.from({ length: 40 }, (_, index) => ({
        k: BigInt(file * 1000 + index),
        team: teams[(index + file) % teams.length],
        cents: BigInt(random.integer(0, 1_000_000)),
      }));
      await catalog.append(budgets, rows);
      const [path] = await newFiles('budgets', budgetFiles);
      budgetFiles.push(path);
      budgetModel.push(...rows.map((row, position) =>
        ({ ...row, path, position })));
    }
    const [[count, crossing]] = await lake.rows(
      'SELECT COUNT(*), COUNT_IF(id > 9007199254740992) FROM impressions',
      sql);
    assert.equal(count, BigInt(batchCount * rowsPerBatch));
    assert.equal(crossing, BigInt(batchCount * rowsPerBatch - 101));
  });

  await t.test('advertise the planning routes and plan an empty table inline', {
    skip: planningSkip,
  }, () => {});

  await t.test('page a deferred plan without gaps, duplicates, or drift', {
    skip: planningSkip,
  }, () => {});

  await t.test('stay on the planned snapshot while a writer commits', async () => {
    // The client-side half of the paging step: a scan pinned to the
    // snapshot it planned ignores a batch committed meanwhile.
    const planned = await currentSnapshot();
    const plannedRows = [...mainRows];
    await appendBatch(batchCount, 3);
    await locateFiles();
    assert.deepEqual(await sparkRows(`impressions VERSION AS OF ${planned}`),
      oracle(plannedRows));
    // A fresh scan sees the new batch.
    assert.deepEqual(await sparkRows('impressions'), oracle(mainRows));
    assert.equal(batchFiles.length, batchCount + 1);
  });

  await t.test('cancel plans and refuse foreign, stale, expired, and forged task tokens', {
    skip: planningSkip,
  }, () => {});

  await t.test('match the oracle for nested, set, prefix, transform, and 64-bit filters', async () => {
    const notInIds = Array.from({ length: 700 }, (_, index) => ids(index * 3));
    const notInSet = new Set(notInIds);
    const dayTwo = '2026-11-02';
    // The REST filters of the original, as Spark predicates that Iceberg
    // Java plans (and pushes down) itself. Which files a server plan lists
    // and its residual filters have no Spark equivalent.
    const cases = [
      {
        name: 'nested and/or/not',
        where: "(region IN ('us-east', 'apac') AND NOT (id < " +
          `${ids(300)})) OR campaign IS NULL`,
        clientWhere: {
          op: 'or',
          predicates: [
            {
              op: 'and',
              predicates: [
                { op: 'in', column: 'region', values: ['us-east', 'apac'] },
                {
                  op: 'not',
                  predicate: { op: 'lt', column: 'id', value: ids(300) },
                },
              ],
            },
            { op: 'is-null', column: 'campaign' },
          ],
        },
        keep: (row) => (['us-east', 'apac'].includes(row.region) &&
          row.id >= ids(300)) || row.campaign === null,
      },
      {
        name: '700-value NOT IN with a second NOT IN',
        where: `id NOT IN (${notInIds.join(', ')}) ` +
          "AND region NOT IN ('apac')",
        keep: (row) => !notInSet.has(row.id) && row.region !== 'apac',
      },
      {
        name: 'prefixes with LIKE metacharacters',
        where: "startswith(region, 'us_') OR " +
          "(startswith(campaign, 'summer_') AND " +
          "NOT startswith(region, 'eu%'))",
        keep: (row) => row.region.startsWith('us_') ||
          (row.campaign !== null && row.campaign.startsWith('summer_') &&
            !row.region.startsWith('eu%')),
      },
      {
        name: 'day transform in the legacy term form',
        where: `system.days(ts) = DATE '${dayTwo}'`,
        keep: (row) => Number(row.ts / microsPerDay) === epochDay(dayTwo),
      },
      {
        name: 'day transform in the function form',
        where: `CAST(ts AS DATE) = DATE '${dayTwo}'`,
        keep: (row) => Number(row.ts / microsPerDay) === epochDay(dayTwo),
      },
      {
        // A source-column range prunes to the day-two partition exactly.
        name: 'timestamp range on the partition source',
        where: `ts >= TIMESTAMP '${dayTwo}T00:00:00.000000+00:00' AND ` +
          "ts < TIMESTAMP '2026-11-03T00:00:00.000000+00:00'",
        keep: (row) => Number(row.ts / microsPerDay) === epochDay(dayTwo),
      },
      {
        name: 'truncate transform on a string',
        where: "system.truncate(3, region) = 'us_' AND clicks IS NOT NULL",
        keep: (row) => row.region === 'us_west' && row.clicks !== null,
      },
      {
        name: '64-bit ids around 2^53',
        where: `id = ${2n ** 53n + 1n} OR ` +
          `id IN (${2n ** 53n + 3n}, ${2n ** 53n - 1n})`,
        keep: (row) => [2n ** 53n + 1n, 2n ** 53n + 3n, 2n ** 53n - 1n]
          .includes(row.id),
        rows: 3,
      },
      {
        name: 'null checks',
        where: 'campaign IS NULL AND NOT (clicks IS NULL)',
        keep: (row) => row.campaign === null && row.clicks !== null,
      },
      { name: 'constant false', where: 'false', keep: () => false },
      { name: 'false literal', where: '1 = 0', keep: () => false },
    ];
    for (const item of cases) {
      const expected = oracle(mainRows, item.keep);
      if (item.rows !== undefined) {
        assert.equal(expected.length, item.rows, item.name);
      }
      assert.deepEqual(await sparkRows('impressions', item.where), expected,
        item.name);
      if (item.clientWhere) {
        const rows = await collect(catalog.scan(impressions, {
          where: item.clientWhere,
          planning: 'client',
        }));
        assert.deepEqual(sortedRows(rows.map(impressionShape)), expected,
          `${item.name} through client planning`);
      }
    }
  });

  await t.test('project columns, trim statistics, and match names case-insensitively', async () => {
    // Projection, `stats-fields`, and request validation belong to the
    // plan request (UNSUPPORTED Polaris). Kept: the per-file statistics
    // Iceberg Java plans with are exact little-endian longs past 2^53, and
    // names resolve case-insensitively.
    const bounds = await lake.rows(
      'SELECT file_path, readable_metrics.id.lower_bound, ' +
        'readable_metrics.id.upper_bound FROM ads.impressions.files ' +
        'WHERE content = 0', sql);
    assert.equal(bounds.length, batchFiles.length);
    for (const [path, lower, upper] of bounds) {
      const batch = batchFiles.indexOf(path);
      assert.equal(lower, ids(batch * rowsPerBatch));
      assert.equal(upper, ids(batch * rowsPerBatch + rowsPerBatch - 1));
    }
    assert.deepEqual(
      sortedRows(await lake.rows('SELECT Id, REGION, Campaign, CLICKS, ' +
        "unix_micros(Ts) FROM impressions WHERE Region = 'apac'", sql)),
      oracle(mainRows, (row) => row.region === 'apac'));
  });

  await t.test('time travel by snapshot, tag, and branch across a column rename', async () => {
    const dayOne = mainRows.slice(0, perDay * rowsPerBatch);
    await lake.execute(
      'ALTER TABLE impressions RENAME COLUMN campaign TO campaign_name', sql);
    await lake.execute('ALTER TABLE impressions ADD COLUMN device STRING',
      sql);

    // Late day-one data is backfilled on a branch cut from the close tag.
    await catalog.setRef(impressions, 'backfill', tagSnapshot, 'branch');
    branchRows = [...dayOne];
    for (const batch of [8, 9]) {
      const rows = makeBatch(random, batch, ids(nextId), 0).map((row) => {
        const { campaign, ...rest } = row;
        return { ...rest, campaign_name: campaign, device: 'kiosk' };
      });
      nextId += rows.length;
      await catalog.append(impressions, rows, { branch: 'backfill' });
      branchRows.push(...rows.map(({ campaign_name: campaign, ...rest }) =>
        ({ ...rest, campaign })));
    }
    branchHead = (await catalog.loadTableMetadata(impressions)).metadata
      .refs.backfill['snapshot-id'];

    // The close tag, read with its own schema and the old column name
    // (Spark time travel always uses the snapshot's schema).
    assert.deepEqual(
      await sparkRows("impressions VERSION AS OF 'day1_close'",
        "startswith(campaign, 'summer')"),
      oracle(dayOne, (row) => row.campaign?.startsWith('summer') === true));
    assert.deepEqual(
      await sparkRows(`impressions VERSION AS OF ${tagSnapshot}`),
      oracle(dayOne));

    assert.deepEqual(
      await sparkRows("impressions VERSION AS OF 'backfill'", 'true',
        'campaign_name'),
      oracle(branchRows));
    assert.deepEqual(
      await sparkRows(`impressions VERSION AS OF ${branchHead}`, 'true',
        'campaign_name'),
      oracle(branchRows));
    const rows = await collect(catalog.scan(impressions,
      { ref: 'backfill', planning: 'client' }));
    assert.deepEqual(sortedRows(rows.map(impressionShape)),
      oracle(branchRows));
    const tag = await collect(catalog.scan(impressions,
      { ref: 'day1_close', planning: 'client', columns: ['id', 'campaign'] }));
    assert.deepEqual(
      tag.map(({ id, campaign }) => [id, campaign]).sort(byFirst),
      dayOne.map(({ id, campaign }) => [id, campaign]).sort(byFirst),
    );

    // Snapshot ids are 64-bit: exact or rejected, never rounded.
    if (BigInt(Number(tagSnapshot)) !== tagSnapshot) {
      const rounded = await lake.sqlFailure('SELECT COUNT(*) FROM ' +
        `impressions VERSION AS OF ${BigInt(Number(tagSnapshot))}`, sql);
      assert.equal(rounded.status, 400);
      assert.match(rounded.error.message, /Cannot find snapshot with ID/u);
    }
  });

  await t.test('attach position deletes, equality deletes, and deletion vectors to the right tasks', async () => {
    // v2 merge-on-read: SQL DELETE and UPDATE write position delete files.
    const beforeDelete = await currentSnapshot();
    await lake.execute('DELETE FROM impressions WHERE clicks = 0', sql);
    const afterDelete = await currentSnapshot();
    const updated = mainRows.find((row, index) =>
      index >= 7 * rowsPerBatch && row.clicks !== 0);
    await lake.execute('UPDATE impressions SET clicks = 42 WHERE id = $1',
      { ...sql, parameters: [updated.id] });
    mainRows = mainRows.filter((row) => row.clicks !== 0)
      .map((row) => (row.id === updated.id ? { ...row, clicks: 42 } : row));
    const deletes = await lake.rows(
      'SELECT DISTINCT content FROM ads.impressions.delete_files', sql);
    assert.deepEqual(deletes, [[1]], 'position deletes only');
    const [[deletedFrom]] = await lake.rows(
      'SELECT COUNT(DISTINCT file_path) FROM ads.impressions.position_deletes',
      sql);
    assert.ok(deletedFrom >= BigInt(batchCount / 2), String(deletedFrom));
    assert.deepEqual(await sparkRows('impressions', 'true', 'campaign_name'),
      oracle(mainRows));
    const viaClient = await collect(catalog.scan(impressions,
      { planning: 'client' }));
    assert.deepEqual(sortedRows(viaClient.map(impressionShape)),
      oracle(mainRows));

    // v3: two deletion vectors share one Puffin file, an equality delete
    // removes a team (including its NULL key), and later rows survive it.
    await catalog.deletePositions(budgets, [
      { path: budgetFiles[0], position: 3n },
      { path: budgetFiles[0], position: 17n },
      { path: budgetFiles[1], position: 0n },
      { path: budgetFiles[1], position: 39n },
    ]);
    const dropped = (row) =>
      (row.path === budgetFiles[0] && [3, 17].includes(row.position)) ||
      (row.path === budgetFiles[1] && [0, 39].includes(row.position));
    await catalog.deleteEqual(budgets, ['team'],
      [{ team: 'growth' }, { team: null }]);
    const late = [
      { k: 9_000n, team: 'growth', cents: 1n },
      { k: 9_001n, team: null, cents: 2n },
    ];
    await catalog.append(budgets, late);
    // A second delete on the same file must replace its vector.
    const victim = budgetModel.find((row) => row.path === budgetFiles[0] &&
      row.position === 4);
    assert.equal(victim.team, 'ads');
    await lake.execute('DELETE FROM budgets WHERE k = $1',
      { ...sql, parameters: [victim.k] });
    const survivors = [
      ...budgetModel.filter((row) => !dropped(row) &&
        row.team !== 'growth' && row.team !== null && row.k !== victim.k),
      ...late,
    ];
    // The live delete files Iceberg Java plans with: one vector per data
    // file it touches, and one equality delete.
    const budgetDeletes = await lake.rows(
      'SELECT content, file_format, referenced_data_file ' +
        'FROM ads.budgets.delete_files', sql);
    const vectors = budgetDeletes.filter(([, format]) => format === 'PUFFIN');
    assert.deepEqual(vectors.map(([, , path]) => path).sort(),
      [budgetFiles[0], budgetFiles[1]].sort());
    assert.equal(budgetDeletes.filter(([content]) => content === 2).length,
      1);
    assert.deepEqual(
      sortedRows((await lake.rows('SELECT k, team, cents FROM budgets', sql))),
      sortedRows(survivors.map(budgetShape)),
    );

    // Time travel to before the delete plans no delete files at all.
    assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM ' +
      `ads.impressions.delete_files VERSION AS OF ${beforeDelete}`, sql),
    [[0n]]);
    snapshotAfter.deleted = afterDelete;
  });

  await t.test('plan incremental append ranges like a CDC consumer', async () => {
    // Iceberg Java's incremental append scan through Spark read options.
    // The REST range's start is inclusive, Spark's is exclusive, so each
    // range starts after the batch before.
    const inBatches = (first, last) => (row) =>
      row.id >= ids(first * rowsPerBatch) &&
      row.id < ids((last + 1) * rowsPerBatch);
    const window = appendRange(snapshotAfter[2], snapshotAfter[9]);
    // Appended rows are read with the current schema (after the rename).
    const read = (from, where = 'true') =>
      sparkRows(from, where, 'campaign_name');
    // Like Iceberg's incremental append scan, the rows are the rows as they
    // were appended: later deletes and updates are not applied.
    assert.deepEqual(await read(window),
      oracle(appendedRows, inBatches(3, 9)));
    assert.deepEqual(
      await read(appendRange(snapshotAfter[4], snapshotAfter[5])),
      oracle(appendedRows, inBatches(5, 5)));
    // A range across the DELETE snapshot only returns appended rows.
    assert.deepEqual(
      await read(appendRange(snapshotAfter[2 * perDay - 1],
        snapshotAfter.deleted)),
      oracle(appendedRows, inBatches(2 * perDay, batchCount)));
    assert.deepEqual(await read(window, "region = 'apac'"),
      oracle(appendedRows, (row) => row.region === 'apac' &&
        inBatches(3, 9)(row)));

    // Spark accepts a start without an end (up to the current snapshot),
    // so the original's start-only case has no equivalent here.
    for (const options of [
      `'start-snapshot-id' = '${snapshotAfter[9]}', ` +
        `'end-snapshot-id' = '${snapshotAfter[2]}'`,
      `'start-snapshot-id' = '${branchHead}', ` +
        `'end-snapshot-id' = '${snapshotAfter[9]}'`,
      `'end-snapshot-id' = '${snapshotAfter[3]}'`,
      `'start-snapshot-id' = '${snapshotAfter[2]}', ` +
        `'end-snapshot-id' = '${snapshotAfter[9]}', ` +
        `'snapshot-id' = '${snapshotAfter[5]}'`,
      `'start-snapshot-id' = '42', 'end-snapshot-id' = '${snapshotAfter[9]}'`,
    ]) {
      const failure = await lake.sqlFailure(
        `SELECT COUNT(*) FROM impressions WITH (${options})`, sql);
      assert.equal(failure.status, 400, options);
    }
  });

  await t.test('reject hostile plan requests with a 4xx and keep serving', {
    skip: planningSkip,
  }, () => {});

  await t.test('answer malformed and deeply nested filters with 400 instead of 500', {
    skip: planningSkip,
  }, () => {});

  await t.test('refuse non-JSON plan bodies with 415 like every other REST route', {
    skip: planningSkip,
  }, () => {});

  await t.test('agree with client planning and leave no plan behind', async () => {
    const expected = oracle(mainRows);
    assert.deepEqual(await sparkRows('impressions', 'true', 'campaign_name'),
      expected);
    const rows = await collect(catalog.scan(impressions,
      { planning: 'client' }));
    assert.deepEqual(sortedRows(rows.map(impressionShape)), expected);
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM impressions',
      sql);
    assert.equal(count, BigInt(expected.length));
    // A LIMIT query stops early (there is no server plan to cancel).
    assert.equal((await lake.rows('SELECT id FROM impressions LIMIT 10',
      sql)).length, 10);

    const health = await fetch(`${lake.state.polarisManagement}/q/health`);
    assert.equal(health.status, 200);
    await health.body?.cancel();
    lake.assertNoServerErrors();
  });
});
