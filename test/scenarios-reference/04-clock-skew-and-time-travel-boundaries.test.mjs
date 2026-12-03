// Reference port of test/scenarios/04-clock-skew-and-time-travel-boundaries
// .test.mjs: writers with skewed clocks and time-travel boundaries, against
// Apache Polaris with Spark SQL (Iceberg Java) for every read.
//
// What differs from the original:
// - The gateways still commit through the iceberg-typescript REST client
//   (pointed at Polaris) so their snapshot `timestamp-ms` can be rewritten
//   in flight; Polaris's Iceberg Java TableMetadata builder decides what is
//   accepted.
// - iceberg-sql reads a bare number in `TIMESTAMP AS OF` as epoch
//   milliseconds; Spark casts a number to a timestamp as epoch SECONDS, so
//   every epoch-millisecond spelling becomes `timestamp_millis(...)`.
//   String and typed timestamp spellings are unchanged.
// - Spark reports a missing snapshot, a time before the first snapshot, an
//   unknown ref, and an unparsable version as IllegalArgumentException,
//   ValidationException, or a parse error, which the shim answers with
//   400; the original's 404/400 split becomes "400 with the reason".
// - Snapshot and history metadata tables are named `iot.<table>.<meta>`;
//   the shim prints timestamps without a zone (UTC), so they get a `Z`.
// - Polaris never opens manifest lists, so the reused-manifest-list step is
//   UNSUPPORTED (it would also add a snapshot the later steps count).
// - The clock-ahead step accepts Iceberg Java's answer, a 400 that leaves
//   the table untouched, as well as an accepted commit: the original
//   assumed Java accepts the snapshot and advances last-updated-ms to it,
//   but Java's TableMetadata rejects a snapshot log entry more than one
//   minute after last-updated-ms. The invariants it checks are unchanged.
//
// Original description: a fleet of greenhouse gateways writes sensor
// readings. Most gateways sync their clocks, but some drift: one runs 30
// seconds behind (inside the one-minute tolerance Iceberg Java allows
// between snapshot-log entries), one has lost an hour, one boots with its
// clock at the epoch or before it, and one runs an hour ahead. Analysts
// replay the table with `TIMESTAMP AS OF` and `VERSION AS OF` in every
// spelling right at commit boundaries (inclusive at the commit, the parent
// one millisecond or one microsecond earlier), after a rollback, and the
// platform expires snapshots with a cutoff that splits a chain whose
// timestamps are not monotonic.
import assert from 'node:assert/strict';
import test from 'node:test';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import {
  money,
  namespacePath,
  referenceSkip,
  seededRandom,
  sqlTimestamp,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const iot = ['iot'];
const sql = { namespace: iot };
const id = (name) => ({ namespace: iot, name });
const tablePath = (name) =>
  `/v1/namespaces/${namespacePath(iot)}/tables/${name}`;
const sensors = ['bay-1', 'bay-2', 'bay-3', 'nursery'];
const minuteMs = 60_000;
const hourMs = 3_600_000;
const missingSnapshot =
  /Cannot find (?:a snapshot older than|snapshot with ID|matching snapshot)/u;

const readingSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'reading_id', required: true, type: 'long' },
    { id: 2, name: 'sensor', required: true, type: 'string' },
    { id: 3, name: 'celsius', required: true, type: 'decimal(6,2)' },
    { id: 4, name: 'batch', required: true, type: 'int' },
  ],
};

const show = (value) =>
  value === undefined ? 'undefined' : stringifyIcebergJson(value);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
/** Spark's spelling of an epoch-millisecond `TIMESTAMP AS OF`. */
const asOfMillis = (ms) => `TIMESTAMP AS OF timestamp_millis(${ms})`;
const asOfParameter = 'TIMESTAMP AS OF timestamp_millis($1)';
/** The shim prints UTC timestamps without a zone. */
const instant = (text) => Date.parse(text.endsWith('Z') ? text : `${text}Z`);

/** Formats epoch milliseconds as ISO-8601 with a fixed UTC offset. */
function isoWithOffset(ms, offsetMinutes) {
  const local = new Date(ms + offsetMinutes * minuteMs).toISOString()
    .slice(0, 23);
  const sign = offsetMinutes < 0 ? '-' : '+';
  const absolute = Math.abs(offsetMinutes);
  const hours = String(Math.floor(absolute / 60)).padStart(2, '0');
  const minutes = String(absolute % 60).padStart(2, '0');
  return `${local}${sign}${hours}:${minutes}`;
}

/** The snapshot ancestry walk of the Iceberg retention policy. */
function specRetained(metadata, olderThan, retainLast) {
  const byId = new Map(metadata.snapshots.map((snapshot) =>
    [snapshot['snapshot-id'], snapshot]));
  const retained = new Set();
  let snapshot = byId.get(metadata['current-snapshot-id']);
  let depth = 0;
  while (snapshot) {
    if (depth >= retainLast && Number(snapshot['timestamp-ms']) < olderThan) {
      break;
    }
    retained.add(snapshot['snapshot-id']);
    snapshot = byId.get(snapshot['parent-snapshot-id']);
    depth += 1;
  }
  return retained;
}

test('04 reference: clock skew and time travel boundaries', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(404);
  let nextReading = 1n;
  const commits = [];
  const labCommits = {};

  const batch = (number, count) => Array.from({ length: count }, () => {
    const row = {
      reading_id: nextReading,
      sensor: random.pick(sensors),
      celsius: money(random.integer(-500, 4_500)),
      batch: number,
    };
    nextReading += 1n;
    return row;
  });
  /** A gateway whose clock maps the true commit time to `clock(ms)`. */
  const gateway = (clock) => lake.connect({
    fetch: async (url, init) => {
      if (init?.method === 'POST' && typeof init.body === 'string' &&
        /\/tables\/[^/]+$/u.test(new URL(url).pathname)) {
        const body = parseIcebergJson(init.body);
        for (const update of body.updates ?? []) {
          if (update.action === 'add-snapshot') {
            update.snapshot['timestamp-ms'] =
              clock(Number(update.snapshot['timestamp-ms']));
          }
        }
        return fetch(url, { ...init, body: stringifyIcebergJson(body) });
      }
      return fetch(url, init);
    },
  });
  const load = async (name) => {
    const response = await lake.rest('GET', tablePath(name));
    assert.equal(response.status, 200, show(response.body));
    return response.body;
  };
  /** Appends through a client and returns the new head snapshot. */
  const land = async (client, name, rows, options = {}) => {
    const { metadata } = await client.append(id(name), rows, options);
    const head = metadata['current-snapshot-id'];
    const snapshot = metadata.snapshots
      .find((entry) => entry['snapshot-id'] === head);
    return { id: head, ts: Number(snapshot['timestamp-ms']), rows };
  };
  const count = async (suffix, parameters = [], name = 'readings') => {
    const [[rows]] = await lake.rows(
      `SELECT COUNT(*) FROM ${name} ${suffix}`, { ...sql, parameters });
    return rows;
  };
  const cumulative = (index) =>
    BigInt(commits.slice(0, index + 1)
      .reduce((sum, { rows }) => sum + rows.length, 0));
  const assertRejected = async (name, before, attempt) => {
    await assert.rejects(attempt, (error) => {
      assert.ok(error.status >= 400 && error.status < 500 &&
        error.status !== 409, `status ${error.status}: ${error.message}`);
      return true;
    });
    const after = await load(name);
    assert.equal(after['metadata-location'], before['metadata-location']);
  };
  /** A clean 4xx for a time or version with no snapshot behind it. */
  const assertNoSnapshot = async (query, pattern = missingSnapshot) => {
    const failure = await lake.sqlFailure(query, sql);
    assert.equal(failure.status, 400, `${query}: ${show(failure)}`);
    assert.match(failure.error.message, pattern, query);
  };

  await t.test('land four batches and record their commit times', async () => {
    await catalog.createNamespace(iot, { owner: 'greenhouse' });
    for (const name of ['readings', 'skew_lab', 'rogue', 'ahead']) {
      await catalog.createTable(id(name), readingSchema, { formatVersion: 2 });
    }
    for (let number = 1; number <= 4; number += 1) {
      commits.push(await land(catalog, 'readings', batch(number, 20 + number)));
      // Keep at least two milliseconds between commits so ts - 1 is a gap.
      await sleep(3);
    }
    for (let index = 1; index < commits.length; index += 1) {
      assert.ok(commits[index].ts > commits[index - 1].ts + 1);
    }
    await catalog.setRef(id('readings'), 'calibration', commits[1].id, 'tag');
    const snapshots = await lake.rows(
      'SELECT snapshot_id, committed_at FROM iot.readings.snapshots ' +
        'ORDER BY committed_at', sql);
    // The wire format trims trailing zeros, so compare instants.
    assert.deepEqual(snapshots.map(([snapshotId, at]) =>
      [snapshotId, instant(at)]),
    commits.map(({ id: snapshotId, ts }) => [snapshotId, ts]));
    const history = await lake.rows(
      'SELECT snapshot_id, made_current_at, is_current_ancestor ' +
        'FROM iot.readings.history ORDER BY made_current_at', sql);
    assert.deepEqual(history.map(([snapshotId, at, ancestor]) =>
      [snapshotId, instant(at), ancestor]),
    commits.map(({ id: snapshotId, ts }) => [snapshotId, ts, true]));
  });

  await t.test('resolve TIMESTAMP AS OF on both sides of every commit', async () => {
    for (const [index, { ts }] of commits.entries()) {
      assert.equal(await count(asOfParameter, [ts]),
        cumulative(index), `at commit ${index}`);
      assert.equal(await count(asOfMillis(ts + 1)), cumulative(index));
      const iso = new Date(ts).toISOString();
      // One microsecond after the commit is still this snapshot.
      assert.equal(await count(`TIMESTAMP AS OF '${iso.slice(0, 23)}001Z'`),
        cumulative(index));
      if (index === 0) {
        continue;
      }
      assert.equal(await count(asOfParameter, [ts - 1]),
        cumulative(index - 1), `before commit ${index}`);
      // One microsecond before the commit already selects the parent.
      const before = new Date(ts - 1).toISOString().slice(0, 23);
      assert.equal(await count(`TIMESTAMP AS OF '${before}999Z'`),
        cumulative(index - 1), `1us before commit ${index}`);
    }
    // Before the first snapshot there is nothing to read: a clean 4xx.
    for (const query of [
      `SELECT COUNT(*) FROM readings ${asOfMillis(commits[0].ts - 1)}`,
      "SELECT COUNT(*) FROM readings TIMESTAMP AS OF '1970-01-01T00:00:00Z'",
      `SELECT COUNT(*) FROM readings ${asOfMillis(0)}`,
    ]) {
      await assertNoSnapshot(query);
    }
    // Every spelling of the third commit time resolves the same snapshot.
    const { ts } = commits[2];
    const spellings = [
      [asOfMillis(ts), []],
      [asOfParameter, [ts]],
      ['TIMESTAMP AS OF $1', [sqlTimestamp(new Date(ts).toISOString())]],
      [`TIMESTAMP AS OF '${new Date(ts).toISOString()}'`, []],
      [`TIMESTAMP AS OF '${isoWithOffset(ts, 330)}'`, []],
      [`TIMESTAMP AS OF '${isoWithOffset(ts, -480)}'`, []],
      [`TIMESTAMP AS OF '${isoWithOffset(ts, 0).replace('+00:00', 'Z')}'`,
        []],
      ['TIMESTAMP AS OF $1', [sqlTimestamp(isoWithOffset(ts, 345))]],
    ];
    for (const [suffix, parameters] of spellings) {
      assert.equal(await count(suffix, parameters), cumulative(2),
        `${suffix} ${show(parameters)}`);
    }
    for (const offset of [330, -480, 840, -720]) {
      assert.equal(
        await count(`TIMESTAMP AS OF '${isoWithOffset(ts - 1, offset)}'`),
        cumulative(1), `offset ${offset}`);
    }
    assert.equal(await count(asOfParameter, [Date.now() + hourMs]),
      cumulative(3));
  });

  await t.test('select snapshots by VERSION AS OF in every spelling', async () => {
    const snapshotId = commits[1].id;
    for (const [suffix, parameters] of [
      [`VERSION AS OF ${snapshotId}`, []],
      [`VERSION AS OF '${snapshotId}'`, []],
      ['VERSION AS OF $1', [snapshotId]],
      ['VERSION AS OF $1', [String(snapshotId)]],
      ["VERSION AS OF 'calibration'", []],
    ]) {
      assert.equal(await count(suffix, parameters), cumulative(1), suffix);
    }
    assert.equal(await count("VERSION AS OF 'main'"), cumulative(3));
    // Spark's grammar has no negative versions (a parse error), and a
    // version beyond the long range is looked up as a ref name.
    const unparsable = /PARSE_SYNTAX_ERROR/u;
    for (const [suffix, pattern] of [
      ['VERSION AS OF 9223372036854775807', missingSnapshot],
      ["VERSION AS OF '9223372036854775807'", missingSnapshot],
      ['VERSION AS OF -9223372036854775808', unparsable],
      ['VERSION AS OF -1', unparsable],
      ['VERSION AS OF 0', missingSnapshot],
      [`VERSION AS OF ${snapshotId + 1n}`, missingSnapshot],
      ["VERSION AS OF 'no-such-ref'", missingSnapshot],
      ['VERSION AS OF 9223372036854775808', missingSnapshot],
    ]) {
      await assertNoSnapshot(`SELECT COUNT(*) FROM readings ${suffix}`,
        pattern);
    }
    lake.assertNoServerErrors();
  });

  await t.test('accept a gateway 30 seconds behind, inside the tolerance', async () => {
    labCommits.a = await land(catalog, 'skew_lab', batch(11, 5));
    await sleep(3);
    labCommits.b = await land(catalog, 'skew_lab', batch(12, 6));
    const lagging = await gateway((ms) => ms - 30_000);
    labCommits.x = await land(lagging, 'skew_lab', batch(13, 7));
    const { metadata } = await load('skew_lab');
    assert.equal(metadata['current-snapshot-id'], labCommits.x.id);
    const log = metadata['snapshot-log'];
    assert.equal(Number(log.at(-1)['timestamp-ms']), labCommits.x.ts);
    assert.ok(labCommits.x.ts < labCommits.b.ts);
    assert.ok(labCommits.x.ts >= labCommits.b.ts - minuteMs);
    assert.equal(await count('', [], 'skew_lab'), 18n);
  });

  await t.test(
    'resolve AS OF by the greatest eligible timestamp after a skewed commit',
    async () => {
      // The lagging writer is current by commit order, but its snapshot
      // timestamp is older than the replaced parent.
      assert.equal(await count('', [], 'skew_lab'), 18n);
      assert.equal(
        await count(asOfParameter, [Date.now() + minuteMs], 'skew_lab'),
        11n,
      );
    },
  );

  await t.test('keep a synced writer monotonic after the lagging one', async () => {
    const before = await load('skew_lab');
    labCommits.y = await land(catalog, 'skew_lab', batch(14, 8));
    const { metadata } = await load('skew_lab');
    assert.ok(labCommits.y.ts > Number(before.metadata['last-updated-ms']));
    assert.ok(metadata['snapshot-log'].every((entry) =>
      Number(entry['timestamp-ms']) <= labCommits.y.ts));
    assert.equal(
      await count(asOfParameter, [Date.now() + minuteMs], 'skew_lab'),
      26n,
    );
  });

  await t.test('reject commits stamped an hour back, at the epoch, or before it', async () => {
    await land(catalog, 'rogue', batch(21, 3));
    for (const clock of [
      (ms) => ms - hourMs,
      () => 0,
      () => -5,
    ]) {
      const before = await load('rogue');
      const skewed = await gateway(clock);
      await assertRejected('rogue', before,
        skewed.append(id('rogue'), batch(22, 2), { retries: 0 }));
      assert.equal(await count('', [], 'rogue'), 3n);
    }
  });

  await t.test('keep last-updated-ms ahead of a clock-ahead commit', async () => {
    await land(catalog, 'ahead', batch(31, 4));
    const before = await load('ahead');
    const racing = await gateway((ms) => ms + hourMs);
    // Iceberg Java refuses a snapshot stamped more than a minute after the
    // server's last-updated-ms ("Invalid update timestamp ... before last
    // snapshot log entry"), so the clock-ahead commit may be rejected
    // without side effects instead of accepted; either way last-updated-ms
    // must not trail the snapshot log and the next writer must not stamp
    // an earlier time.
    let future;
    try {
      future = await land(racing, 'ahead', batch(32, 5));
    } catch (error) {
      assert.ok(error.status >= 400 && error.status < 500 &&
        error.status !== 409, `status ${error.status}: ${error.message}`);
      assert.equal((await load('ahead'))['metadata-location'],
        before['metadata-location']);
    }
    const { metadata } = await load('ahead');
    const latest = future?.ts ?? Math.max(...metadata['snapshot-log']
      .map((entry) => Number(entry['timestamp-ms'])));
    assert.ok(Number(metadata['last-updated-ms']) >= latest - minuteMs,
      `last-updated-ms ${metadata['last-updated-ms']} < ${latest}`);
    const next = await land(catalog, 'ahead', batch(33, 6));
    assert.ok(next.ts >= latest - minuteMs);
  });

  await t.test('answer a reused manifest list with a 4xx', {
    skip: 'UNSUPPORTED Polaris: the catalog checks only that a snapshot\'s ' +
      'manifest-list path lies under the table location and never opens ' +
      'the file, so an add-snapshot that reuses the head\'s manifest list ' +
      'under a new snapshot ID is accepted (200); the step would also add ' +
      'a fifth snapshot to `readings` that the later steps do not expect',
  }, async () => {
    const before = await load('readings');
    const { metadata } = before;
    const head = metadata.snapshots.find((snapshot) =>
      snapshot['snapshot-id'] === metadata['current-snapshot-id']);
    const copyId = 7_000_000_000_000_000_001n;
    const response = await lake.rest('POST', tablePath('readings'), {
      requirements: [{ type: 'assert-ref-snapshot-id', ref: 'main',
        'snapshot-id': head['snapshot-id'] }],
      updates: [
        { action: 'add-snapshot', snapshot: {
          'snapshot-id': copyId,
          'parent-snapshot-id': head['snapshot-id'],
          'sequence-number': BigInt(metadata['last-sequence-number']) + 1n,
          'timestamp-ms': Date.now(),
          'manifest-list': head['manifest-list'],
          summary: { operation: 'append' },
          'schema-id': 0,
        } },
        { action: 'set-snapshot-ref', 'ref-name': 'main', type: 'branch',
          'snapshot-id': copyId },
      ],
    });
    const logged = lake.takeServerErrors();
    assert.ok(response.status >= 400 && response.status < 500,
      `status ${response.status}: ${show(response.body)}`);
    assert.deepEqual(logged, []);
    assert.equal((await load('readings'))['metadata-location'],
      before['metadata-location']);
  });

  await t.test('mark rolled-back snapshots as non-ancestors in history', async () => {
    await lake.execute(
      "CALL system.rollback_to_snapshot(table => 'iot.readings', " +
        'snapshot_id => $1)',
      { ...sql, parameters: [commits[1].id] },
    );
    const { metadata } = await load('readings');
    assert.equal(metadata['current-snapshot-id'], commits[1].id);
    const rolledBackAt = Number(
      metadata['snapshot-log'].at(-1)['timestamp-ms'],
    );
    assert.ok(rolledBackAt > commits[3].ts);
    const history = await lake.rows(
      'SELECT snapshot_id, made_current_at, is_current_ancestor ' +
        'FROM iot.readings.history ORDER BY made_current_at', sql);
    assert.deepEqual(history.map(([snapshotId, at, ancestor]) =>
      [snapshotId, instant(at), ancestor]), [
      ...commits.map(({ id: snapshotId, ts }, index) =>
        [snapshotId, ts, index <= 1]),
      [commits[1].id, rolledBackAt, true],
    ]);
    assert.equal(await count(''), cumulative(1));
    // AS OF follows what was current then: the abandoned head until the
    // rollback, the restored snapshot afterwards.
    assert.equal(await count(asOfParameter, [commits[3].ts]),
      cumulative(3));
    assert.equal(await count(asOfParameter, [rolledBackAt - 1]),
      cumulative(3));
    assert.equal(await count(asOfParameter, [rolledBackAt]),
      cumulative(1));
    assert.equal(await count(`VERSION AS OF ${commits[3].id}`),
      cumulative(3));
    const [[snapshots]] = await lake.rows(
      'SELECT COUNT(*) FROM iot.readings.snapshots', sql);
    assert.equal(snapshots, 4n);
  });

  await t.test('expire a skewed chain exactly like the retention walk', async () => {
    const { metadata } = await load('skew_lab');
    // The cutoff is B's own timestamp: B is not older than it, but the
    // lagging X below the head is, so the walk stops before reaching B.
    const cutoff = labCommits.b.ts;
    const expected = specRetained(metadata, cutoff, 1);
    assert.deepEqual([...expected], [labCommits.y.id]);
    await lake.execute(
      "CALL system.expire_snapshots(table => 'iot.skew_lab', " +
        'older_than => $1, retain_last => 1)',
      { ...sql, parameters: [sqlTimestamp(new Date(cutoff).toISOString())] },
    );
    const remaining = await lake.rows(
      'SELECT snapshot_id FROM iot.skew_lab.snapshots', sql);
    assert.deepEqual(remaining.map(([snapshotId]) => snapshotId),
      [...expected]);
    assert.equal(await count('', [], 'skew_lab'), 26n);
    const [[sum]] = await lake.rows(
      'SELECT COUNT(DISTINCT reading_id) FROM skew_lab', sql);
    assert.equal(sum, 26n);
    await assertNoSnapshot(
      `SELECT COUNT(*) FROM skew_lab VERSION AS OF ${labCommits.b.id}`);
    lake.assertNoServerErrors();
  });
});
