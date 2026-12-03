// Workflow 05: idempotent daily aggregation, late data, and backfills.
//
// An ad server lands raw impressions in a date-partitioned table. A
// scheduled job aggregates one day at a time with INSERT OVERWRITE ...
// PARTITIONS, so a retry or a backfill replaces only that day. The workflow
// covers job reruns, late-arriving impressions, a vendor correction that
// replaces a raw partition through the TypeScript client, a parallel
// backfill like an orchestrator would launch, and a BI cache that polls the
// aggregate table with ETags.
import assert from 'node:assert/strict';
import {
  epochDay,
  isoDate,
  mapLimit,
  money,
  seededRandom,
  sqlDate,
} from '../workflows/lakehouse.mjs';

const campaigns = Array.from({ length: 12 }, (_, index) => 7_000 + index);
const firstDay = epochDay('2026-11-01');

const impressionSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'impression_id', required: true, type: 'long' },
    { id: 2, name: 'campaign_id', required: true, type: 'int' },
    { id: 3, name: 'event_date', required: true, type: 'date' },
    { id: 4, name: 'event_ts', required: true, type: 'timestamptz' },
    { id: 5, name: 'cost_micros', required: true, type: 'long' },
    { id: 6, name: 'clicked', required: true, type: 'boolean' },
    { id: 7, name: 'converted', required: true, type: 'boolean' },
    { id: 8, name: 'revenue', required: true, type: 'decimal(12,2)' },
  ],
};

const dailyJob = (reference) => `
  INSERT OVERWRITE campaign_daily${reference ? '' : ' PARTITIONS'}
  SELECT event_date AS stat_date,
         campaign_id,
         COUNT(*) AS impressions,
         COUNT_IF(clicked) AS clicks,
         COUNT_IF(converted) AS conversions,
         SUM(cost_micros) AS spend_micros,
         SUM(revenue) AS revenue
  FROM impressions
  WHERE event_date = $1
  GROUP BY event_date, campaign_id`;

function makeImpressions(random, day, count, state) {
  const rows = [];
  for (let index = 0; index < count; index += 1) {
    state.nextId += 1n;
    const clicked = random.chance(0.04);
    const converted = clicked && random.chance(0.2);
    rows.push({
      impressionId: state.nextId,
      campaignId: random.pick(campaigns),
      day,
      at: (firstDay + day) * 86_400_000 + random.integer(0, 86_399_999),
      costMicros: BigInt(random.integer(150, 9_000)),
      clicked,
      converted,
      revenueCents: converted ? BigInt(random.integer(500, 25_000)) : 0n,
    });
  }
  return rows;
}

function toRow(impression) {
  return {
    impression_id: impression.impressionId,
    campaign_id: impression.campaignId,
    event_date: isoDate(firstDay + impression.day),
    event_ts: new Date(impression.at),
    cost_micros: impression.costMicros,
    clicked: impression.clicked,
    converted: impression.converted,
    revenue: money(impression.revenueCents),
  };
}

function expectedDaily(raw, days) {
  const groups = new Map();
  for (const impression of raw.values()) {
    if (!days.includes(impression.day)) {
      continue;
    }
    const key = `${impression.day}|${impression.campaignId}`;
    const group = groups.get(key) ?? {
      day: impression.day,
      campaignId: impression.campaignId,
      impressions: 0n,
      clicks: 0n,
      conversions: 0n,
      spend: 0n,
      revenue: 0n,
    };
    group.impressions += 1n;
    group.clicks += impression.clicked ? 1n : 0n;
    group.conversions += impression.converted ? 1n : 0n;
    group.spend += impression.costMicros;
    group.revenue += impression.revenueCents;
    groups.set(key, group);
  }
  return [...groups.values()]
    .sort((left, right) => left.day - right.day ||
      left.campaignId - right.campaignId)
    .map((group) => [
      isoDate(firstDay + group.day),
      group.campaignId,
      group.impressions,
      group.clicks,
      group.conversions,
      group.spend,
      money(group.revenue),
    ]);
}

export async function runLateDataBackfill(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(5_150);
  const state = { nextId: 0n };
  const raw = new Map();
  const impressions = { namespace: ['ads'], name: 'impressions' };
  const sparkConf = {
    ...(reference && {
      'spark.sql.sources.partitionOverwriteMode': 'dynamic',
      'spark.sql.iceberg.vectorization.enabled': 'false',
    }),
  };
  const sql = {
    namespace: ['ads'],
    ...(reference ? { sparkConf } : {}),
  };
  const runDay = (day) => lake.execute(dailyJob(reference), {
    ...sql,
    parameters: [sqlDate(isoDate(firstDay + day))],
  });
  const readDaily = () => lake.rows(
    'SELECT stat_date, campaign_id, impressions, clicks, conversions, ' +
      'spend_micros, revenue FROM campaign_daily ' +
      'ORDER BY stat_date, campaign_id',
    sql,
  );
  const filesByDate = async () => new Map((await lake.rows(
    `SELECT partition, file_path FROM ${reference ? 'ads.' : ''}` +
      'campaign_daily.files',
    sql,
  )).map(([partition, path]) => [path, partition]));
  const land = async (rows) => {
    for (const row of rows) {
      raw.set(row.impressionId, row);
    }
    return catalog.append(impressions, rows.map(toRow));
  };

  await t.test('land a week of raw impressions in date partitions', async () => {
    await catalog.createNamespace(['ads'], { owner: 'ad-platform' });
    await catalog.createTable(impressions, impressionSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 3,
          'field-id': 1000,
          name: 'event_date',
          transform: 'identity',
        }],
      },
    });
    await lake.execute(
      'CREATE TABLE campaign_daily (stat_date DATE, campaign_id INT, ' +
        'impressions BIGINT, clicks BIGINT, conversions BIGINT, ' +
        'spend_micros BIGINT, revenue DECIMAL(18,2)) ' +
        'PARTITIONED BY (stat_date)',
      sql,
    );
    for (let day = 0; day < 7; day += 1) {
      await land(makeImpressions(random, day, 800, state));
    }
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM impressions', sql);
    assert.equal(count, 5_600n);
  });

  await t.test('run the scheduled daily job for each day', async () => {
    for (let day = 0; day < 7; day += 1) {
      await runDay(day);
    }
    assert.deepEqual(
      await readDaily(),
      expectedDaily(raw, [0, 1, 2, 3, 4, 5, 6]),
    );
  });

  await t.test('retry one day without touching other partitions', async () => {
    const filesBefore = await filesByDate();
    const [[snapshotsBefore]] = await lake.rows(
      `SELECT COUNT(*) FROM ${reference ? 'ads.' : ''}` +
        'campaign_daily.snapshots', sql);
    await runDay(3);
    await runDay(3);
    assert.deepEqual(
      await readDaily(),
      expectedDaily(raw, [0, 1, 2, 3, 4, 5, 6]),
    );
    const filesAfter = await filesByDate();
    const day3 = isoDate(firstDay + 3);
    const untouched = (files) => [...files.entries()]
      .filter(([, partition]) => !JSON.stringify(partition).includes(day3))
      .map(([path]) => path)
      .sort();
    assert.deepEqual(untouched(filesAfter), untouched(filesBefore));
    const [[snapshotsAfter]] = await lake.rows(
      `SELECT COUNT(*) FROM ${reference ? 'ads.' : ''}` +
        'campaign_daily.snapshots', sql);
    assert.equal(snapshotsAfter, snapshotsBefore + 2n);
  });

  await t.test('reprocess a day after late-arriving impressions', async () => {
    const late = makeImpressions(random, 1, 150, state);
    const today = makeImpressions(random, 7, 800, state);
    await land([...late, ...today]);
    // Before the backfill the aggregate is stale for day 1 only.
    const stale = await readDaily();
    assert.notDeepEqual(
      stale.filter(([date]) => date === isoDate(firstDay + 1)),
      expectedDaily(raw, [1]),
    );
    await runDay(1);
    await runDay(7);
    assert.deepEqual(
      await readDaily(),
      expectedDaily(raw, [0, 1, 2, 3, 4, 5, 6, 7]),
    );
  });

  await t.test('apply a vendor correction by replacing a raw partition', async () => {
    const correctedDay = 4;
    const corrected = [...raw.values()]
      .filter(({ day }) => day === correctedDay)
      .map((impression) => impression.campaignId === campaigns[0]
        ? { ...impression, costMicros: impression.costMicros / 2n }
        : impression);
    await catalog.replacePartitions(impressions, corrected.map(toRow));
    for (const row of corrected) {
      raw.set(row.impressionId, row);
    }
    const [[rows, spend]] = await lake.rows(
      'SELECT COUNT(*), SUM(cost_micros) FROM impressions ' +
        'WHERE event_date = $1',
      { ...sql, parameters: [sqlDate(isoDate(firstDay + correctedDay))] },
    );
    assert.equal(rows, BigInt(corrected.length));
    assert.equal(spend, corrected.reduce((sum, { costMicros }) =>
      sum + costMicros, 0n));
    const [operation] = (await lake.rows(
      `SELECT operation FROM ${reference ? 'ads.' : ''}` +
        'impressions.snapshots ORDER BY committed_at',
      sql,
    )).at(-1);
    assert.equal(operation, 'overwrite');
    await runDay(correctedDay);
    assert.deepEqual(
      await readDaily(),
      expectedDaily(raw, [0, 1, 2, 3, 4, 5, 6, 7]),
    );
  });

  await t.test('poll the aggregate with ETags like a BI cache', async () => {
    const path = '/v1/namespaces/ads/tables/campaign_daily';
    const first = await lake.rest('GET', path);
    const etag = first.headers.get('etag');
    const unchanged = await lake.rest('GET', path, undefined, {
      headers: { 'if-none-match': etag },
    });
    assert.equal(unchanged.status, 304);
    await runDay(2);
    const changed = await lake.rest('GET', path, undefined, {
      headers: { 'if-none-match': etag },
    });
    assert.equal(changed.status, 200);
    assert.notEqual(changed.headers.get('etag'), etag);
  });

  await t.test('run a parallel backfill of every day', async () => {
    // Orchestrators retry a task when its commit loses a race.
    let conflicts = 0;
    await mapLimit([0, 1, 2, 3, 4, 5, 6, 7], 8, async (day) => {
      for (let attempt = 0; attempt < 10; attempt += 1) {
        const response = await lake.sqlRequest(dailyJob(reference), {
          ...sql,
          mode: 'execute',
          parameters: [sqlDate(isoDate(firstDay + day))],
        });
        const body = await response.json();
        if (response.status === 200) {
          return;
        }
        assert.equal(response.status, 409, JSON.stringify(body));
        if (conflicts === 0) {
          t.diagnostic(`first conflict: ${body.error.icebergType}: ` +
            `${body.error.icebergMessage}`.slice(0, 200));
        }
        conflicts += 1;
      }
      assert.fail(`day ${day} did not commit after 10 attempts`);
    });
    t.diagnostic(`commit conflicts retried by the orchestrator: ${conflicts}`);
    assert.deepEqual(
      await readDaily(),
      expectedDaily(raw, [0, 1, 2, 3, 4, 5, 6, 7]),
    );
    const partitions = await lake.rows(
      `SELECT COUNT(*) FROM ${reference ? 'ads.' : ''}` +
        'campaign_daily.partitions', sql);
    assert.deepEqual(partitions, [[8n]]);
  });

  const weeklyReport = (suffix) => `
    SELECT campaign_id,
           SUM(impressions) AS impressions${suffix},
           SUM(clicks) AS clicks${suffix},
           SUM(spend_micros) AS spend_micros${suffix},
           SUM(revenue) AS revenue${suffix}
    FROM campaign_daily
    WHERE stat_date BETWEEN DATE '2026-11-01' AND DATE '2026-11-07'
    GROUP BY campaign_id
    HAVING SUM(impressions) > 0
    ORDER BY campaign_id`;

  await t.test('report weekly return on ad spend per campaign', async () => {
    const report = await lake.rows(weeklyReport('_total'), sql);
    const expected = new Map();
    for (const impression of raw.values()) {
      if (impression.day > 6) {
        continue;
      }
      const group = expected.get(impression.campaignId) ?? [0n, 0n, 0n, 0n];
      group[0] += 1n;
      group[1] += impression.clicked ? 1n : 0n;
      group[2] += impression.costMicros;
      group[3] += impression.revenueCents;
      expected.set(impression.campaignId, group);
    }
    assert.deepEqual(
      report,
      [...expected.entries()]
        .sort(([left], [right]) => left - right)
        .map(([campaignId, group]) => [
          campaignId, group[0], group[1], group[2], money(group[3]),
        ]),
    );
    lake.assertNoServerErrors();
  });

  await t.test(
    'filter with HAVING on an aggregate whose alias shadows its column',
    async () => {
      assert.deepEqual(
        await lake.rows(weeklyReport(''), sql),
        await lake.rows(weeklyReport('_total'), sql),
      );
    },
  );
}
