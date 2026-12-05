// Workflow 11: many writers, one table, optimistic concurrency.
//
// A telemetry platform runs a fleet of ingest pods that all append to the
// same Iceberg table, while compaction, schema changes, account upserts,
// and retention deletes run at the same time. Iceberg commits are
// optimistic: a writer that loses a race must either rebase and retry or
// fail loudly. The workflow checks that no batch is lost or duplicated,
// that snapshot lineage stays linear, that racing row-level writes end in a
// state some serial order would produce (no lost updates), that the SQL
// endpoint sheds load with 429 instead of failing writes, and that
// concurrent DDL has exactly one winner.
import assert from 'node:assert/strict';
import test from 'node:test';
import { mapLimit, seededRandom, startLakehouse } from './lakehouse.mjs';

const telemetry = { namespace: ['telemetry'] };
const events = { namespace: ['telemetry'], name: 'events' };
const accountsTable = { namespace: ['telemetry'], name: 'device_accounts' };
const podCount = 16;
const rowsPerPod = 50;

const eventFields = [
  { id: 1, name: 'pod', required: true, type: 'int' },
  { id: 2, name: 'seq', required: true, type: 'long' },
  { id: 3, name: 'device', required: true, type: 'string' },
  { id: 4, name: 'reading', required: true, type: 'double' },
];
const retryProperties = {
  'commit.retry.num-retries': '60',
  'commit.retry.min-wait-ms': '5',
  'commit.retry.max-wait-ms': '50',
};

function podBatch(pod, firstSeq, count) {
  const random = seededRandom(9_000 + pod * 131 + firstSeq);
  return Array.from({ length: count }, (_, index) => ({
    pod,
    seq: BigInt(firstSeq + index),
    device: `dev-${random.integer(1, 300)}`,
    reading: random.integer(-4_000, 4_000) / 100,
  }));
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Builds an inline VALUES source for a MERGE statement. */
function valuesSource(entries) {
  const values = entries
    .map(([key, amount]) => `(${key}L, ${amount}L)`)
    .join(', ');
  return `(SELECT * FROM VALUES ${values} AS s(k, amount))`;
}

function applyMerge(state, entries) {
  const next = new Map(state);
  for (const [key, amount] of entries) {
    next.set(key, (next.get(key) ?? 0n) + amount);
  }
  return next;
}

function applyDelete(state, maximumKey) {
  return new Map([...state].filter(([key]) => key > maximumKey));
}

const sortedState = (state) =>
  [...state.entries()].sort(([left], [right]) => Number(left - right));

test('11 concurrent writers: parallel appends, racing row-level writes, and shedding load', async (t) => {
  const lake = await startLakehouse(t, {
    limits: { sql: { maxConcurrentRequests: 2, maxQueuedRequests: 3 } },
  });
  const catalog = await lake.connect();
  const pods = await Promise.all(Array.from({ length: podCount }, () =>
    lake.connect()));
  const landed = [];

  const readAccounts = async () => new Map(await lake.rows(
    'SELECT k, balance FROM device_accounts ORDER BY k',
    telemetry,
  ));

  /** Runs a mutation, retrying commit conflicts like an orchestrator. */
  const executeWithRetry = async (query) => {
    for (let attempt = 1; ; attempt += 1) {
      const response = await lake.sqlRequest(query, {
        ...telemetry,
        mode: 'execute',
      });
      const body = await response.json();
      if (response.status === 200) {
        return attempt;
      }
      assert.ok([409, 429].includes(response.status), JSON.stringify(body));
      assert.ok(attempt < 20, 'too many retries');
      await sleep(10 * attempt);
    }
  };

  await t.test('create the shared telemetry table', async () => {
    await catalog.createNamespace(['telemetry'], { owner: 'iot-platform' });
    await catalog.createTable(events, {
      type: 'struct',
      'schema-id': 0,
      fields: eventFields,
    }, { formatVersion: 2, properties: retryProperties });
  });

  await t.test('append from 16 ingest pods at once without losing a batch', async () => {
    const batches = pods.map((_, pod) => podBatch(pod, 0, rowsPerPod));
    const results = await Promise.allSettled(pods.map((pod, index) =>
      pod.append(events, batches[index])));
    assert.deepEqual(
      results.filter(({ status }) => status === 'rejected')
        .map(({ reason }) => reason.message),
      [],
    );
    landed.push(...batches.flat());

    const [[rows, distinctKeys, podsSeen]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT pod, seq), COUNT(DISTINCT pod) ' +
        'FROM events',
      telemetry,
    );
    assert.deepEqual(
      [rows, distinctKeys, podsSeen],
      [BigInt(landed.length), BigInt(landed.length), BigInt(podCount)],
    );

    // One append snapshot per pod, chained into a single linear history.
    const { metadata } = await catalog.loadTableMetadata(events);
    assert.equal(metadata.snapshots.length, podCount);
    const byId = new Map(metadata.snapshots.map((snapshot) =>
      [snapshot['snapshot-id'], snapshot]));
    const chain = [];
    for (
      let current = byId.get(metadata['current-snapshot-id']);
      current !== undefined;
      current = byId.get(current['parent-snapshot-id'])
    ) {
      chain.push(current);
    }
    assert.equal(chain.length, podCount);
    for (let index = 1; index < chain.length; index += 1) {
      assert.ok(
        chain[index - 1]['sequence-number'] >
          chain[index]['sequence-number'],
      );
    }
    assert.ok(chain.every(({ summary }) =>
      summary.operation === 'append' &&
      summary['added-records'] === String(rowsPerPod)));
  });

  await t.test('keep appending while compaction rewrites the table', async () => {
    const filesBefore = (await lake.rows(
      'SELECT COUNT(*) FROM events.files',
      telemetry,
    ))[0][0];
    const wave = pods.slice(0, 8).map((_, pod) =>
      podBatch(pod, rowsPerPod, 20));
    const results = await Promise.allSettled([
      catalog.compact(events),
      ...pods.slice(0, 8).map((pod, index) =>
        pod.append(events, wave[index])),
    ]);
    // Appends must never fail; compaction may lose its race, but data is
    // intact either way.
    assert.deepEqual(
      results.slice(1).filter(({ status }) => status === 'rejected')
        .map(({ reason }) => reason.message),
      [],
    );
    landed.push(...wave.flat());
    const [[rows, distinctKeys]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT pod, seq) FROM events',
      telemetry,
    );
    assert.deepEqual(
      [rows, distinctKeys],
      [BigInt(landed.length), BigInt(landed.length)],
    );
    const [[filesAfter]] = await lake.rows(
      'SELECT COUNT(*) FROM events.files',
      telemetry,
    );
    if (results[0].status === 'fulfilled') {
      assert.ok(filesAfter < filesBefore + 8n);
    }
    const [[total]] = await lake.rows(
      'SELECT SUM(reading) FROM events',
      telemetry,
    );
    const expected = landed.reduce((sum, row) => sum + row.reading, 0);
    assert.ok(Math.abs(total - expected) < 1e-6, `${total} vs ${expected}`);
  });

  await t.test('race a schema change against stale ingest clients', async () => {
    const stale = pods.slice(0, 3);
    await Promise.all(stale.map((pod) => pod.loadTable(events)));
    const results = await Promise.allSettled([
      catalog.updateSchema(events, {
        type: 'struct',
        'schema-id': 1,
        fields: [
          ...eventFields,
          { id: 5, name: 'firmware', required: false, type: 'string' },
        ],
      }),
      stale[1].append(events, podBatch(1, 500, 10)),
      stale[2].append(events, podBatch(2, 500, 10)),
    ]);
    assert.deepEqual(results.map(({ status }) => status),
      ['fulfilled', 'fulfilled', 'fulfilled']);
    landed.push(...podBatch(1, 500, 10), ...podBatch(2, 500, 10));
    await stale[0].append(events, podBatch(0, 500, 5).map((row) => ({
      ...row,
      firmware: 'v2.4.1',
    })));
    landed.push(...podBatch(0, 500, 5));
    const [[rows, withFirmware]] = await lake.rows(
      'SELECT COUNT(*), COUNT(firmware) FROM events',
      telemetry,
    );
    assert.deepEqual([rows, withFirmware], [BigInt(landed.length), 5n]);

    // Dropping the column again must not let a stale writer silently
    // discard the values it still sends.
    await catalog.updateSchema(events, {
      type: 'struct',
      'schema-id': 2,
      fields: eventFields,
    });
    await assert.rejects(
      stale[0].append(events, podBatch(0, 600, 2).map((row) => ({
        ...row,
        firmware: 'v2.4.2',
      }))),
      /Unknown field firmware/u,
    );
    const [[after]] = await lake.rows('SELECT COUNT(*) FROM events',
      telemetry);
    assert.equal(after, BigInt(landed.length));
  });

  const initialAccounts = new Map(Array.from({ length: 30 }, (_, index) =>
    [BigInt(index + 1), 100n]));

  await t.test('race MERGE against DELETE and end in a serial state', async () => {
    await lake.execute(
      'CREATE TABLE device_accounts (k BIGINT NOT NULL, ' +
        'balance BIGINT NOT NULL)',
      telemetry,
    );
    await lake.execute(
      'ALTER TABLE device_accounts SET IDENTIFIER FIELDS k',
      telemetry,
    );
    await catalog.append(accountsTable, sortedState(initialAccounts)
      .map(([k, balance]) => ({ k, balance })));

    const credits = [
      ...Array.from({ length: 20 }, (_, index) => [BigInt(index + 1), 5n]),
      ...Array.from({ length: 5 }, (_, index) => [BigInt(101 + index), 5n]),
    ];
    const mergeQuery =
      `MERGE INTO device_accounts t USING ${valuesSource(credits)} s ` +
      'ON t.k = s.k ' +
      'WHEN MATCHED THEN UPDATE SET balance = t.balance + s.amount ' +
      'WHEN NOT MATCHED THEN INSERT (k, balance) VALUES (s.k, s.amount)';
    const deleteQuery = 'DELETE FROM device_accounts WHERE k <= 10';
    const [merge, retention] = await Promise.all([mergeQuery, deleteQuery]
      .map((query) => lake.sqlRequest(query, {
        ...telemetry,
        mode: 'execute',
      })));
    const statuses = [merge.status, retention.status];
    await Promise.all([merge.text(), retention.text()]);
    assert.ok(statuses.every((status) => status === 200 || status === 409),
      String(statuses));
    assert.ok(statuses.includes(200));

    const mergeOnly = applyMerge(initialAccounts, credits);
    const deleteOnly = applyDelete(initialAccounts, 10n);
    const mergeThenDelete = applyDelete(mergeOnly, 10n);
    const deleteThenMerge = applyMerge(deleteOnly, credits);
    const state = sortedState(await readAccounts());
    if (statuses[0] === 409) {
      assert.deepEqual(state, sortedState(deleteOnly));
      await executeWithRetry(mergeQuery);
      assert.deepEqual(sortedState(await readAccounts()),
        sortedState(deleteThenMerge));
    } else if (statuses[1] === 409) {
      assert.deepEqual(state, sortedState(mergeOnly));
      await executeWithRetry(deleteQuery);
      assert.deepEqual(sortedState(await readAccounts()),
        sortedState(mergeThenDelete));
    } else {
      assert.ok(
        [mergeThenDelete, deleteThenMerge].some((candidate) =>
          JSON.stringify(sortedState(candidate), (_, value) =>
            String(value)) ===
          JSON.stringify(state, (_, value) => String(value))),
        'state matches no serial order',
      );
    }
  });

  await t.test('never lose an increment when MERGE jobs credit the same keys', async () => {
    const before = await readAccounts();
    const keys = [21n, 22n, 23n, 24n, 25n];
    const jobs = [7n, 11n, 13n].map((amount) =>
      `MERGE INTO device_accounts t USING ` +
      `${valuesSource(keys.map((key) => [key, amount]))} s ` +
      'ON t.k = s.k ' +
      'WHEN MATCHED THEN UPDATE SET balance = t.balance + s.amount');
    const attempts = await Promise.all(jobs.map(executeWithRetry));
    assert.ok(attempts.every((attempt) => attempt >= 1));
    const after = await readAccounts();
    for (const key of keys) {
      assert.equal(after.get(key), before.get(key) + 31n, `key ${key}`);
    }
    for (const [key, balance] of before) {
      if (!keys.includes(key)) {
        assert.equal(after.get(key), balance);
      }
    }
  });

  await t.test('shed SQL load with 429 and land every row after retries', async () => {
    await lake.execute(
      'CREATE TABLE heartbeats (pod INT NOT NULL, beat BIGINT NOT NULL)',
      telemetry,
    );
    const statements = Array.from({ length: 20 }, (_, pod) =>
      `INSERT INTO heartbeats VALUES (${pod}, 1)`);
    const first = await Promise.all(statements.map(async (query) => {
      const response = await lake.sqlRequest(query, {
        ...telemetry,
        mode: 'execute',
      });
      return {
        query,
        status: response.status,
        retryAfter: response.headers.get('retry-after'),
        body: await response.json(),
      };
    }));
    const accepted = first.filter(({ status }) => status === 200);
    const shed = first.filter(({ status }) => status === 429);
    // Two running plus three queued requests fit; the rest are shed.
    assert.equal(accepted.length, 5);
    assert.equal(shed.length, 15);
    assert.ok(shed.every(({ retryAfter, body }) =>
      retryAfter === '1' && body.error.sqlCode === 'LIMIT_EXCEEDED'));

    await mapLimit(shed, 4, ({ query }) => executeWithRetry(query));
    const [[rows, distinctPods]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT pod) FROM heartbeats',
      telemetry,
    );
    assert.deepEqual([rows, distinctPods], [20n, 20n]);
    const metrics = lake.server.getMetrics();
    assert.equal(metrics.activeSqlRequests, 0);
  });

  await t.test('let exactly one concurrent CREATE TABLE win', async () => {
    const results = await Promise.allSettled(pods.slice(0, 8).map((pod) =>
      pod.createTable({ namespace: ['telemetry'], name: 'firmware' }, {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'version', required: true, type: 'string' }],
      })));
    const winners = results.filter(({ status }) => status === 'fulfilled');
    assert.equal(winners.length, 1);
    assert.ok(results
      .filter(({ status }) => status === 'rejected')
      .every(({ reason }) => reason.status === 409));

    const ddl = await Promise.all(Array.from({ length: 4 }, (_, index) =>
      lake.sqlRequest(
        `CREATE TABLE IF NOT EXISTS rollups AS SELECT ${index} AS shard`,
        { ...telemetry, mode: 'execute' },
      ).then((response) => response.json())));
    assert.deepEqual(
      ddl.map(({ status }) => status).sort(),
      ['applied', 'skipped', 'skipped', 'skipped'],
    );
    const [[shards]] = await lake.rows('SELECT COUNT(*) FROM rollups',
      telemetry);
    assert.equal(shards, 1n);
  });

  await t.test('merge concurrent property updates without losing keys', async () => {
    await Promise.all(pods.slice(0, 6).map((pod, index) =>
      pod.updateNamespaceProperties(['telemetry'], {
        updates: { [`pod-${index}.heartbeat`]: 'ok' },
      })));
    const namespace = await catalog.loadNamespace(['telemetry']);
    assert.equal(
      Object.keys(namespace).filter((key) => key.startsWith('pod-')).length,
      6,
    );
    await Promise.all(pods.slice(0, 6).map((pod, index) =>
      pod.updateProperties(events, { [`pod-${index}.offset`]: `${index}` })));
    const { metadata } = await catalog.loadTableMetadata(events);
    assert.deepEqual(
      Object.keys(metadata.properties)
        .filter((key) => key.startsWith('pod-')).sort(),
      Array.from({ length: 6 }, (_, index) => `pod-${index}.offset`).sort(),
    );
    lake.assertNoServerErrors();
  });
});
