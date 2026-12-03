// Workflow 04: clickstream schema and partition evolution.
//
// A web analytics table starts with a first-generation tracker schema,
// partitioned by event hour. When the product team ships a new tracker, the
// table evolves in place: the TypeScript client widens and renames columns,
// SQL adds and drops columns, and the partition spec gains a user bucket.
// Old and new data files must read together under the latest schema, older
// snapshots must still read with their own schema, and funnel analytics must
// span both tracker generations.
import assert from 'node:assert/strict';
import {
  seededRandom,
} from '../workflows/lakehouse.mjs';

const hourMs = 3_600_000;
const startMs = Date.UTC(2026, 10, 20, 8);
const pages = ['/', '/search', '/product/1', '/product/2', '/product/3',
  '/cart', '/checkout'];
const devices = ['ios', 'android', 'desktop-web', 'mobile-web'];
const countries = ['US', 'DE', 'IN', 'BR', 'JP'];

const trackerV1Schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'event_id', required: true, type: 'long' },
    { id: 2, name: 'user_id', required: true, type: 'int' },
    { id: 3, name: 'session_id', required: true, type: 'string' },
    { id: 4, name: 'event_type', required: true, type: 'string' },
    { id: 5, name: 'url', required: true, type: 'string' },
    { id: 6, name: 'referrer', required: false, type: 'string' },
    { id: 7, name: 'ts', required: true, type: 'timestamptz' },
  ],
};

/**
 * Generates sessions that walk a purchase funnel. Generation 2 sessions come
 * from the new tracker, which reports devices, countries, and 64-bit user IDs
 * for accounts created after the ID space migration.
 */
function generateSessions(generation, hourOffset, count, random, state) {
  const events = [];
  for (let index = 0; index < count; index += 1) {
    state.sessions += 1;
    const sessionId = `s-${generation}-${state.sessions}`;
    const userId = generation === 2 && random.chance(0.3)
      ? 3_000_000_000n + BigInt(state.sessions)
      : BigInt(random.integer(1, 50_000));
    const device = random.pick(devices);
    const country = random.pick(countries);
    let at = startMs + hourOffset * hourMs + random.integer(0, 50) * 60_000;
    const steps = ['page_view'];
    if (random.chance(0.55)) {
      steps.push('add_to_cart');
      if (random.chance(0.45)) {
        steps.push('purchase');
      }
    }
    for (const step of steps) {
      state.eventId += 1n;
      events.push({
        eventId: state.eventId,
        userId,
        sessionId,
        eventType: step,
        page: step === 'purchase' ? '/checkout' : random.pick(pages),
        referrer: random.chance(0.4) ? 'https://search.example' : null,
        at,
        device,
        country,
        generation,
      });
      at += random.integer(5, 240) * 1_000;
    }
  }
  return events;
}

function funnel(events) {
  const stages = new Map();
  for (const event of events) {
    const sessions = stages.get(event.eventType) ?? new Set();
    sessions.add(event.sessionId);
    stages.set(event.eventType, sessions);
  }
  return ['add_to_cart', 'page_view', 'purchase'].map((stage) =>
    [stage, BigInt(stages.get(stage)?.size ?? 0)]);
}

export async function runClickstreamSchemaEvolution(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const events = { namespace: ['web'], name: 'page_events' };
  const sql = { namespace: ['web'] };
  const random = seededRandom(404);
  const state = { sessions: 0, eventId: 0n };
  const generationOne = [0, 1, 2].flatMap((hour) =>
    generateSessions(1, hour, 220, random, state));
  const generationTwo = [3, 4, 5].flatMap((hour) =>
    generateSessions(2, hour, 240, random, state));
  let trackerV1Snapshot;
  let etagBeforeEvolution;

  await t.test('ingest first-generation tracker events by event hour', async () => {
    await catalog.createNamespace(['web'], { owner: 'growth-analytics' });
    await catalog.createTable(events, trackerV1Schema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 7,
          'field-id': 1000,
          name: 'ts_hour',
          transform: 'hour',
        }],
      },
    });
    for (const hour of [0, 1, 2]) {
      const batch = generationOne.filter(({ at }) =>
        Math.floor((at - startMs) / hourMs) === hour);
      const committed = await catalog.append(events, batch.map((event) => ({
        event_id: event.eventId,
        user_id: Number(event.userId),
        session_id: event.sessionId,
        event_type: event.eventType,
        url: event.page,
        referrer: event.referrer,
        ts: new Date(event.at),
      })));
      trackerV1Snapshot = committed.metadata['current-snapshot-id'];
    }
    const loaded = await lake.rest(
      'GET', '/v1/namespaces/web/tables/page_events');
    etagBeforeEvolution = loaded.headers.get('etag');
    assert.ok(etagBeforeEvolution);
  });

  await t.test('reject an incompatible type change without side effects', async () => {
    const before = await catalog.loadTableMetadata(events);
    await assert.rejects(
      catalog.updateSchema(events, (update) =>
        update.updateColumn('event_type', 'int')),
    );
    const after = await catalog.loadTableMetadata(events);
    assert.equal(after.metadataLocation, before.metadataLocation);
  });

  await t.test('evolve the schema with the TypeScript client and SQL DDL', async () => {
    await catalog.updateSchema(events, (update) => update
      .updateColumn('user_id', 'long')
      .renameColumn('url', 'page_url')
      .addColumn('device', 'string', { doc: 'Reported by tracker v2' }));
    await lake.execute(
      'ALTER TABLE page_events ADD COLUMN geo_country STRING',
      sql,
    );
    await lake.execute('ALTER TABLE page_events DROP COLUMN referrer', sql);
    await lake.execute(
      'ALTER TABLE page_events ADD PARTITION FIELD bucket(8, user_id) ' +
        'AS user_bucket',
      sql,
    );
    const { metadata } = await catalog.loadTableMetadata(events);
    const current = metadata.schemas.find((schema) =>
      schema['schema-id'] === metadata['current-schema-id']);
    assert.deepEqual(
      current.fields.map(({ id, name, type }) => [id, name, type]),
      [
        [1, 'event_id', 'long'],
        [2, 'user_id', 'long'],
        [3, 'session_id', 'string'],
        [4, 'event_type', 'string'],
        [5, 'page_url', 'string'],
        [7, 'ts', 'timestamptz'],
        [8, 'device', 'string'],
        [9, 'geo_country', 'string'],
      ],
    );
    assert.equal(metadata['partition-specs'].length, 2);
    assert.deepEqual(
      metadata['partition-specs'].at(-1).fields.map(({ name, transform }) =>
        [name, transform]),
      [['ts_hour', 'hour'], ['user_bucket', 'bucket[8]']],
    );
  });

  await t.test('invalidate cached table metadata after evolution', async () => {
    const stale = await lake.rest(
      'GET', '/v1/namespaces/web/tables/page_events', undefined,
      { headers: { 'if-none-match': etagBeforeEvolution } });
    assert.equal(stale.status, 200);
    const etag = stale.headers.get('etag');
    assert.notEqual(etag, etagBeforeEvolution);
    const fresh = await lake.rest(
      'GET', '/v1/namespaces/web/tables/page_events', undefined,
      { headers: { 'if-none-match': etag } });
    assert.equal(fresh.status, 304);
    // A polling consumer built on the TypeScript client gets the same answer.
    const { etag: clientEtag } = await catalog.loadTableMetadata(events);
    assert.ok(clientEtag);
    const unchanged = await catalog.loadTableMetadataIfChanged(
      events, clientEtag);
    assert.equal(unchanged, undefined);
  });

  await t.test('ingest second-generation events under the evolved schema', async () => {
    for (const hour of [3, 4, 5]) {
      const batch = generationTwo.filter(({ at }) =>
        Math.floor((at - startMs) / hourMs) === hour);
      await catalog.append(events, batch.map((event) => ({
        event_id: event.eventId,
        user_id: event.userId,
        session_id: event.sessionId,
        event_type: event.eventType,
        page_url: event.page,
        ts: new Date(event.at),
        device: event.device,
        geo_country: event.country,
      })));
    }
    const specs = await lake.rows(
      `SELECT spec_id, COUNT(*), SUM(record_count) FROM ` +
        `${reference ? 'web.' : ''}page_events.files ` +
        'GROUP BY spec_id ORDER BY spec_id',
      sql,
    );
    assert.deepEqual(specs.map(([specId, , records]) => [specId, records]), [
      [0, BigInt(generationOne.length)],
      [1, BigInt(generationTwo.length)],
    ]);
  });

  await t.test('read old and new files together under the latest schema', async () => {
    const result = await lake.query(
      'SELECT * FROM page_events ORDER BY event_id LIMIT 1',
      sql,
    );
    assert.deepEqual(result.columns, [
      'event_id', 'user_id', 'session_id', 'event_type', 'page_url', 'ts',
      'device', 'geo_country',
    ]);
    const [[legacy, legacyWithUrl, migrated, wideUsers, maximumUser]] =
      await lake.rows(`
        SELECT COUNT_IF(device IS NULL),
               COUNT_IF(device IS NULL AND page_url IS NOT NULL),
               COUNT_IF(geo_country IS NOT NULL),
               COUNT_IF(user_id > 2147483647),
               MAX(user_id)
        FROM page_events`, sql);
    const wide = generationTwo.filter(({ userId }) => userId > 2_147_483_647n);
    assert.deepEqual(
      [legacy, legacyWithUrl, migrated, wideUsers, maximumUser],
      [
        BigInt(generationOne.length),
        BigInt(generationOne.length),
        BigInt(generationTwo.length),
        BigInt(wide.length),
        wide.reduce((maximum, { userId }) =>
          userId > maximum ? userId : maximum, 0n),
      ],
    );
    const byUrl = await lake.rows(
      "SELECT COUNT(*) FROM page_events WHERE page_url = '/checkout' " +
        'AND device IS NULL',
      sql,
    );
    assert.deepEqual(byUrl, [[BigInt(generationOne.filter(({ page }) =>
      page === '/checkout').length)]]);
  });

  await t.test('read a tracker v1 snapshot with its original schema', async () => {
    const result = await lake.query(
      'SELECT * FROM page_events VERSION AS OF $1 ORDER BY event_id',
      { ...sql, parameters: [trackerV1Snapshot] },
    );
    assert.deepEqual(result.columns, [
      'event_id', 'user_id', 'session_id', 'event_type', 'url', 'referrer',
      'ts',
    ]);
    assert.equal(result.rows.length, generationOne.length);
    const first = generationOne[0];
    assert.deepEqual(result.rows[0].slice(0, 6), [
      first.eventId, Number(first.userId), first.sessionId,
      first.eventType, first.page, first.referrer,
    ]);
  });

  await t.test('compute a session funnel spanning both tracker generations', async () => {
    const all = [...generationOne, ...generationTwo];
    const stages = await lake.rows(
      'SELECT event_type, COUNT(DISTINCT session_id) FROM page_events ' +
        'GROUP BY event_type ORDER BY event_type',
      sql,
    );
    assert.deepEqual(stages, funnel(all));
    const deviceFunnel = await lake.rows(`
      SELECT device, COUNT(DISTINCT session_id) AS purchasers
      FROM page_events
      WHERE event_type = 'purchase' AND device IS NOT NULL
      GROUP BY device ORDER BY device`, sql);
    const expected = new Map();
    for (const event of generationTwo) {
      if (event.eventType === 'purchase') {
        expected.set(event.device, (expected.get(event.device) ?? 0n) + 1n);
      }
    }
    assert.deepEqual(
      deviceFunnel,
      [...expected.entries()].sort(([left], [right]) =>
        left.localeCompare(right)),
    );
    const [[sessionsWithGaps]] = await lake.rows(`
      SELECT COUNT(*) FROM (
        SELECT session_id,
               ts,
               LAG(ts) OVER (PARTITION BY session_id ORDER BY ts) AS previous
        FROM page_events
      ) steps
      WHERE previous IS NOT NULL AND previous >= ts`, sql);
    assert.equal(sessionsWithGaps, 0n);
  });

  const hourStart = new Date(startMs + 4 * hourMs).toISOString();
  const hourEnd = new Date(startMs + 5 * hourMs).toISOString();
  const hourFilter = `ts >= TIMESTAMP '${hourStart}' AND ` +
    `ts < TIMESTAMP '${hourEnd}'`;
  const explainHour = async (select = 'event_id') => {
    if (reference) {
      const [[plan]] = await lake.rows(
        `EXPLAIN SELECT ${select} FROM page_events WHERE ${hourFilter}`,
        sql,
      );
      return plan;
    }
    const plan = await lake.query(
      `EXPLAIN ANALYZE SELECT COUNT(*) FROM page_events WHERE ${hourFilter}`,
      sql,
    );
    return plan.rows.map((row) => Object.fromEntries(
      plan.columns.map((name, index) => [name, row[index]])));
  };

  await t.test('push an event-hour filter down to the Iceberg scan', async () => {
    const [[count]] = await lake.rows(
      `SELECT COUNT(*) FROM page_events WHERE ${hourFilter}`,
      sql,
    );
    const expected = generationTwo.filter(({ at }) =>
      at >= startMs + 4 * hourMs && at < startMs + 5 * hourMs).length;
    assert.equal(count, BigInt(expected));
    if (reference) {
      const plan = await explainHour();
      assert.match(plan, /BatchScan \S*page_events/u);
      assert.match(plan, /filters=[^\]]*ts >= /u);
      assert.match(plan, /filters=[^\]]*ts < /u);
      const countPlan = await explainHour('COUNT(*)');
      assert.match(countPlan, /LocalTableScan/u);
      assert.doesNotMatch(countPlan, /BatchScan/u);
    } else {
      const scan = (await explainHour()).find(({ operator }) =>
        operator === 'Scan');
      assert.match(scan.detail, /^page_events .*WHERE \("ts" >= \d+ AND/u);
    }
    lake.assertNoServerErrors();
  });

  await t.test(
    'report files read and pruned in EXPLAIN ANALYZE',
    reference ? {
      skip: 'Spark exposes file counts through SQL UI metrics, which the ' +
        'reference shim does not return',
    } : {},
    async () => {
      if (!reference) {
        const scan = (await explainHour()).find(({ operator }) =>
          operator === 'Scan');
        assert.ok(scan.files_read > 0n, `files_read: ${scan.files_read}`);
        assert.ok(scan.files_pruned > 0n, `files_pruned: ${scan.files_pruned}`);
      }
    },
  );
}
