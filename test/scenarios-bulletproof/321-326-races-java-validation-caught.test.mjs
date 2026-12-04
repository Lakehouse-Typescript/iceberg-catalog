import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import {
  Topic,
  assertExactlyOnce,
  exists,
  icebergSink,
  isSql,
  isTableCommit,
  liveFiles,
  metadataOf,
  pointer,
  sinkErrors,
  snapshotSummaries,
  sqlStatus,
  startLakehouse,
  startProxy,
  withEnvelope,
} from './bulletproof.mjs';

// Races that Iceberg Java's commit validation used to catch.
//
// On the JVM, an `OverwriteFiles`, `RowDelta`, or `ReplacePartitions` commit
// re-validates against every snapshot that landed since the job read the
// table (`validateFromSnapshot`, `validateNoConflictingData`,
// `write.*.isolation-level=serializable`), a fenced Kafka Connect task can
// no longer commit, and a lost commit response becomes a
// `CommitStateUnknownException` that never deletes files. These cases park
// one writer's commit in a proxy, let another writer land, and then release
// the first, so each interleaving replays the same way on every run.

/** Settles a promise into `{ value }` or `{ error }`, never throwing. */
function settle(promise) {
  return promise.then((value) => ({ value }), (error) => ({ error }));
}

/** True for the error classes a lost optimistic race may surface as. */
function isConflict(error) {
  return error?.code === 'COMMIT_CONFLICT' ||
    error?.name === 'CommitConflictError' || error?.status === 409;
}

/**
 * Runs `start` until its commit reaches the proxy, runs `during` while the
 * commit is parked, then releases it with `action`. Resolves with the
 * settled result and the status the catalog gave the parked commit.
 */
async function whileHeld(proxy, table, start, during, action) {
  const gate = proxy.hold((info) => isTableCommit(info, table));
  const running = settle(start());
  const parked = await Promise.race([
    gate.arrived.then(() => true),
    running.then(() => false),
  ]);
  if (!parked) {
    proxy.clear();
    assert.fail(`the statement never committed: ${
      (await running).error?.message}`);
  }
  await during();
  const upstream = await gate.release(action);
  return { ...await running, upstream: upstream?.status };
}

const eventsDdl = (name) =>
  `CREATE TABLE ${name} (topic_identity STRING NOT NULL, ` +
  'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
  'user_id BIGINT, event_ts TIMESTAMP_LTZ, kind STRING, amount BIGINT) ' +
  'PARTITIONED BY (days(event_ts))';

const usersDdl = (name) =>
  `CREATE TABLE ${name} (topic_identity STRING NOT NULL, ` +
  'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
  'user_id BIGINT, event_ts TIMESTAMP_LTZ, kind STRING, amount BIGINT)';

const eventsMapper = withEnvelope((record) => ({
  user_id: BigInt(record.value.user),
  event_ts: record.value.at,
  kind: record.value.kind,
  amount: BigInt(record.value.amount),
}));

function event(user, day, index, kind = 'click') {
  return {
    user,
    at: `2026-12-0${day}T${String(index % 24).padStart(2, '0')}:00:00Z`,
    kind,
    amount: index + 1,
  };
}

/** `[day, kind, rows, sum(amount)]` of a table, ordered. */
function byDayAndKind(lake, table, sql) {
  return lake.rows('SELECT CAST(event_ts AS DATE), kind, COUNT(*), ' +
    `SUM(amount) FROM ${table} GROUP BY 1, 2 ORDER BY 1, 2`, sql);
}

test('321 nightly INSERT OVERWRITE against late Kafka events',
  async (t) => {
    const lake = await startLakehouse(t);
    const proxy = await startProxy(t, lake.base);
    const catalog = await lake.connect();
    const namespace = ['nightly'];
    const sql = { namespace };
    await catalog.createNamespace(namespace);
    // The batch job runs in-process, like a Spark driver, and commits
    // through the ingress.
    const job = lake.clientSql(await proxy.connect(), namespace);
    const stream = async (name) => {
      await lake.execute(eventsDdl(name), sql);
      const id = { namespace, name };
      const topic = new Topic(name, `${name}-v1`, 2);
      let produced = 0;
      return {
        get produced() {
          return produced;
        },
        async land(day, count, kind = 'click') {
          await icebergSink(catalog, id, topic.source(), eventsMapper).sink
            .processBatch(topic.burst(count, (index) =>
              event(index % 5, day, produced + index, kind)));
          produced += count;
        },
      };
    };

    // Dynamic overwrite: the job restates yesterday (amounts were euros,
    // they are cents) while the sink lands late events for yesterday and
    // fresh ones for today.
    const events = await stream('events');
    await events.land(2, 10);
    await events.land(3, 20);
    const restate = 'INSERT OVERWRITE events PARTITIONS ' +
      'SELECT topic_identity, kafka_partition, kafka_offset, user_id, ' +
      'event_ts, kind, amount * 100 FROM events ' +
      "WHERE event_ts >= TIMESTAMP '2026-12-03 00:00:00 UTC' " +
      "AND event_ts < TIMESTAMP '2026-12-04 00:00:00 UTC'";
    const raced = await whileHeld(proxy, 'events',
      () => job.execute(restate), async () => {
        await events.land(3, 6, 'late');
        await events.land(4, 8, 'today');
      });
    // ReplacePartitions validation: a partition the job read changed.
    assert.ok(isConflict(raced.error), raced.error?.message ?? 'committed');
    assert.deepEqual(await byDayAndKind(lake, 'events', sql), [
      ['2026-12-02', 'click', 10n, 55n],
      ['2026-12-03', 'click', 20n, 410n],
      ['2026-12-03', 'late', 6n, 201n],
      ['2026-12-04', 'today', 8n, 324n],
    ]);
    // The rerun races only today's partition, which it does not replace:
    // it commits and leaves today alone.
    const rerun = await whileHeld(proxy, 'events',
      () => job.execute(restate), () => events.land(4, 4, 'today'));
    assert.equal(rerun.error, undefined, rerun.error?.message);
    assert.equal(rerun.upstream, 409, 'the race did not happen');
    assert.equal(rerun.value.rowsWritten, 26n);
    assert.deepEqual(await byDayAndKind(lake, 'events', sql), [
      ['2026-12-02', 'click', 10n, 55n],
      ['2026-12-03', 'click', 20n, 41_000n],
      ['2026-12-03', 'late', 6n, 20_100n],
      ['2026-12-04', 'today', 12n, 510n],
    ]);
    await assertExactlyOnce(lake, 'events', events.produced, sql);

    // A static PARTITION (...) overwrite of an identity partition replaces
    // only that partition, even when another partition changes meanwhile.
    await lake.execute('CREATE TABLE daily (d DATE, n BIGINT) ' +
      'PARTITIONED BY (d)', sql);
    await lake.execute("INSERT INTO daily VALUES (DATE '2026-12-02', 1), " +
      "(DATE '2026-12-03', 2), (DATE '2026-12-03', 3)", sql);
    const partition = await whileHeld(proxy, 'daily',
      () => job.execute('INSERT OVERWRITE daily PARTITION ' +
        "(d = DATE '2026-12-03') SELECT 30"),
      () => lake.execute("INSERT INTO daily VALUES (DATE '2026-12-04', 4)",
        sql));
    assert.equal(partition.error, undefined, partition.error?.message);
    assert.deepEqual(await lake.rows('SELECT d, n FROM daily ORDER BY d, n',
      sql), [['2026-12-02', 1n], ['2026-12-03', 30n], ['2026-12-04', 4n]]);

    // A static whole-table overwrite (Spark's default INSERT OVERWRITE) by a
    // cleanup job that drops late rows, racing three fresh sink rows.
    const cleanup = await stream('cleanup');
    await cleanup.land(3, 10);
    await cleanup.land(3, 4, 'late');
    const purge = await whileHeld(proxy, 'cleanup',
      () => job.execute('INSERT OVERWRITE cleanup SELECT * FROM cleanup ' +
        "WHERE kind <> 'late'"),
      () => cleanup.land(4, 3, 'fresh'));
    await t.test('321b a static INSERT OVERWRITE never deletes rows it ' +
      'never read', async () => {
      if (purge.error) {
        assert.ok(isConflict(purge.error), purge.error.message);
      }
      assert.deepEqual(await lake.rows("SELECT COUNT(*) FROM cleanup WHERE " +
        "kind = 'fresh'", sql), [[3n]],
      'the overwrite deleted rows that landed after it read the table');
    });
    lake.assertNoServerErrors();
  });

test('322 a GDPR DELETE against a running sink', async (t) => {
  const lake = await startLakehouse(t);
  const proxy = await startProxy(t, lake.base);
  const catalog = await lake.connect();
  const namespace = ['privacy'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const job = lake.clientSql(await proxy.connect(), namespace);
  const falseConflicts = [];
  for (const mode of ['copy-on-write', 'merge-on-read']) {
    for (const isolation of ['serializable', 'snapshot']) {
      for (const statement of ['DELETE', 'UPDATE']) {
        const name = `events_${mode.replaceAll('-', '_')}_${isolation}_${
          statement.toLowerCase()}`;
        await lake.execute(usersDdl(name), sql);
        const kind = statement.toLowerCase();
        await lake.execute(`ALTER TABLE ${name} SET TBLPROPERTIES (` +
          `'write.${kind}.mode' = '${mode}', ` +
          `'write.${kind}.isolation-level' = '${isolation}')`, sql);
        const id = { namespace, name };
        const topic = new Topic(name, `${name}-v1`, 2);
        let produced = 0;
        let user42 = 0;
        const land = async (users) => {
          await icebergSink(catalog, id, topic.source(), eventsMapper).sink
            .processBatch(topic.burst(users.length, (index) =>
              event(users[index], 3, produced + index)));
          produced += users.length;
          user42 += users.filter((user) => user === 42).length;
        };
        const erase = statement === 'DELETE'
          ? `DELETE FROM ${name} WHERE user_id = 42`
          : `UPDATE ${name} SET kind = 'erased', amount = 0 ` +
            'WHERE user_id = 42';
        // Rows of user 42 that the erasure has not reached.
        const exposed = async () => (await lake.rows(
          `SELECT COUNT(*) FROM ${name} WHERE user_id = 42 AND ` +
            "kind <> 'erased'", sql))[0][0];
        // The data team retries an erasure that lost a race, like Spark.
        const eraseUntilDone = async (first) => {
          let outcome = first;
          for (let attempt = 0; outcome.error && attempt < 3; attempt += 1) {
            assert.ok(isConflict(outcome.error), `${name}: ${
              outcome.error.message}`);
            outcome = await settle(job.execute(erase));
          }
          assert.equal(outcome.error, undefined, outcome.error?.message);
        };
        await land([40, 41, 42, 43, 44, 42, 41, 40]);

        // Only other users land while the erasure commits.
        const quiet = await whileHeld(proxy, name, () => job.execute(erase),
          () => land([43, 44, 43]));
        assert.equal(quiet.upstream, 409, 'the race did not happen');
        if (quiet.error) {
          falseConflicts.push(name);
        }
        await eraseUntilDone(quiet);
        assert.equal(await exposed(), 0n, name);

        // User 42 signs up again, and comes back during the next erasure.
        await land([42, 41]);
        const busy = await whileHeld(proxy, name, () => job.execute(erase),
          () => land([42, 40, 42]));
        if (!busy.error && isolation === 'serializable') {
          // A serializable erasure that committed must have seen them.
          assert.equal(await exposed(), 0n,
            `${name} committed over rows it never read`);
        }
        await eraseUntilDone(busy);
        assert.equal(await exposed(), 0n, name);
        // Nobody else lost or doubled a row.
        const others = await lake.rows('SELECT COUNT(*), COUNT(DISTINCT ' +
          `kafka_partition, kafka_offset) FROM ${name} WHERE user_id <> 42`,
        sql);
        assert.deepEqual(others,
          [[BigInt(produced - user42), BigInt(produced - user42)]], name);
        const kept = statement === 'DELETE' ? 0 : user42;
        assert.deepEqual(await lake.rows(
          `SELECT COUNT(*) FROM ${name} WHERE user_id = 42`, sql),
        [[BigInt(kept)]], name);
      }
    }
  }
  // DELETE rebases onto snapshots that do not touch user 42.
  assert.deepEqual(falseConflicts.filter((name) => name.endsWith('delete')),
    []);
  await t.test('322b an UPDATE survives an unrelated append with default ' +
    'table properties', () => {
    assert.deepEqual(falseConflicts, []);
  });
  // With Java's default `commit.retry.num-retries`, the UPDATE re-plans.
  await lake.execute(usersDdl('patched'), sql);
  await lake.execute("ALTER TABLE patched SET TBLPROPERTIES " +
    "('commit.retry.num-retries' = '4')", sql);
  const patched = { namespace, name: 'patched' };
  const topic = new Topic('patched', 'patched-v1', 2);
  let produced = 0;
  const land = async (users) => {
    await icebergSink(catalog, patched, topic.source(), eventsMapper).sink
      .processBatch(topic.burst(users.length,
        (index) => event(users[index], 3, produced + index)));
    produced += users.length;
  };
  await land([41, 42, 43]);
  const update = await whileHeld(proxy, 'patched', () => job.execute(
    "UPDATE patched SET kind = 'erased' WHERE user_id = 42"),
  () => land([44, 42]));
  assert.equal(update.error, undefined, update.error?.message);
  // With retries the UPDATE re-plans against the new snapshot, so the
  // late row of user 42 is erased too.
  assert.deepEqual(await lake.rows('SELECT user_id, kind FROM patched ' +
    'ORDER BY user_id, kafka_partition, kafka_offset', sql), [
    [41n, 'click'], [42n, 'erased'], [42n, 'erased'], [43n, 'click'],
    [44n, 'click'],
  ]);
  lake.assertNoServerErrors();
});

test('323 Airflow retries a MERGE that is still committing', async (t) => {
  const lake = await startLakehouse(t);
  const proxy = await startProxy(t, lake.base);
  const catalog = await lake.connect();
  const namespace = ['warehouse'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const dim = { namespace, name: 'dim_customer' };
  await lake.execute('CREATE TABLE dim_customer (customer_id BIGINT, ' +
    'name STRING, tier STRING)', sql);
  await lake.execute('CREATE TABLE staging (customer_id BIGINT, ' +
    'name STRING, tier STRING)', sql);
  await lake.execute("INSERT INTO dim_customer VALUES (1, 'Ada', 'gold'), " +
    "(2, 'Grace', 'silver')", sql);
  await lake.execute("INSERT INTO staging VALUES (1, 'Ada', 'platinum'), " +
    "(3, 'Edsger', 'bronze'), (4, 'Barbara', 'gold'), " +
    "(5, 'Ken', 'silver')", sql);
  const duplicates = () => lake.rows('SELECT customer_id, COUNT(*) FROM ' +
    'dim_customer GROUP BY customer_id HAVING COUNT(*) > 1', sql);
  const insertNew = 'MERGE INTO dim_customer d USING staging s ' +
    'ON d.customer_id = s.customer_id ' +
    'WHEN NOT MATCHED THEN INSERT (customer_id, name, tier) ' +
    'VALUES (s.customer_id, s.name, s.tier)';
  // The first attempt runs in an Airflow worker and stalls in the ingress;
  // the retry runs on the SQL endpoint and finishes first.
  const attempt = lake.clientSql(await proxy.connect(), namespace);
  const first = await whileHeld(proxy, 'dim_customer',
    () => attempt.execute(insertNew),
    () => lake.execute(insertNew, sql));
  assert.equal(first.upstream, 409);
  assert.ok(isConflict(first.error), first.error?.message ?? 'committed');
  assert.deepEqual(await duplicates(), []);
  assert.deepEqual(await lake.rows('SELECT customer_id, tier FROM ' +
    'dim_customer ORDER BY customer_id', sql), [
    [1n, 'gold'], [2n, 'silver'], [3n, 'bronze'], [4n, 'gold'],
    [5n, 'silver'],
  ]);
  // A third trigger finds nothing to insert and commits nothing.
  const before = await pointer(catalog, dim);
  await lake.execute(insertNew, sql);
  assert.equal((await settle(attempt.execute(insertNew))).error, undefined);
  assert.equal(await pointer(catalog, dim), before);

  // The upsert flavour: both attempts update Ada and insert Frances.
  await lake.execute("INSERT INTO staging VALUES (6, 'Frances', 'gold')",
    sql);
  const upsert = 'MERGE INTO dim_customer d USING staging s ' +
    'ON d.customer_id = s.customer_id ' +
    'WHEN MATCHED THEN UPDATE SET tier = s.tier ' +
    'WHEN NOT MATCHED THEN INSERT (customer_id, name, tier) ' +
    'VALUES (s.customer_id, s.name, s.tier)';
  const stalled = await whileHeld(proxy, 'dim_customer',
    () => attempt.execute(upsert), () => lake.execute(upsert, sql));
  assert.ok(isConflict(stalled.error), stalled.error?.message ?? 'landed');
  assert.deepEqual(await duplicates(), []);
  assert.deepEqual(await lake.rows('SELECT customer_id, tier FROM ' +
    'dim_customer ORDER BY customer_id', sql), [
    [1n, 'platinum'], [2n, 'silver'], [3n, 'bronze'], [4n, 'gold'],
    [5n, 'silver'], [6n, 'gold'],
  ]);
  lake.assertNoServerErrors();
});

test('324 a zombie pod commits after the rebalance', async (t) => {
  const lake = await startLakehouse(t);
  const proxy = await startProxy(t, lake.base);
  const catalog = await lake.connect();
  const zombieCatalog = await proxy.connect();
  const namespace = ['pods'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const variants = {
    // B takes over at the same epoch and covers everything A wrote.
    'same-epoch': { epochB: 1n, takeover: 10 },
    // B starts with a bumped epoch, as a Connect task generation would.
    'higher-epoch': { epochB: 2n, takeover: 10 },
    // B got the partitions mid-batch and wrote only the first records.
    'b-behind': { epochB: 1n, takeover: 4 },
    // A's commit landed, but its pod died before the response arrived.
    'lost-response': { epochB: 1n, takeover: 10, lost: true },
  };
  for (const [variant, { epochB, takeover, lost }] of
    Object.entries(variants)) {
    const name = `orders_${variant.replaceAll('-', '_')}`;
    await lake.execute(usersDdl(name), sql);
    const id = { namespace, name };
    const topic = new Topic(name, `${name}-v1`, 2);
    const records = topic.burst(10, (index) => event(index % 3, 3, index));
    const more = topic.burst(4, (index) => event(index % 3, 3, 10 + index));
    const podA = icebergSink(zombieCatalog, id, topic.source(), eventsMapper,
      { writerEpoch: 1n }).sink;
    const podB = icebergSink(catalog, id, topic.source(), eventsMapper,
      { writerEpoch: epochB }).sink;
    const handover = takeover === 10
      ? [...records, ...more]
      : records.slice(0, takeover);
    const zombie = await whileHeld(proxy, name,
      () => podA.processBatch(records),
      async () => {
        if (!lost) {
          await podB.processBatch(handover);
        }
      }, lost ? 'lose-response' : 'forward');
    if (lost) {
      await podB.processBatch(handover);
    }
    if (epochB > 1n) {
      assert.deepEqual(sinkErrors(zombie.error), ['WRITER_FENCED'],
        zombie.error?.message);
    } else {
      assert.equal(zombie.error, undefined, `${variant}: ${
        zombie.error?.message}`);
    }
    await assertExactlyOnce(lake, name, takeover === 10 ? 14 : 10, sql);
    const [last] = (await snapshotSummaries(catalog, id)).slice(-1);
    assert.equal(last.summary['kafka.lakehouse-ts.writer-epoch'],
      String(epochB));
    // The zombie restarts on its old epoch and replays the whole topic,
    // which by now holds two records nobody has written.
    topic.burst(2, (index) => event(index, 3, 14 + index));
    const restarted = await settle(podA.processBatch(topic.log));
    if (epochB > 1n) {
      // A fenced pod writes nothing, not even the new records; the pod
      // that owns the epoch does.
      assert.deepEqual(sinkErrors(restarted.error), ['WRITER_FENCED']);
      await assertExactlyOnce(lake, name, 14, sql);
      await podB.processBatch(topic.log);
    } else {
      assert.equal(restarted.error, undefined, restarted.error?.message);
    }
    await assertExactlyOnce(lake, name, 16, sql);
  }
  lake.assertNoServerErrors();
});

/**
 * An in-memory idempotency store, as an app would back with Redis: one
 * execution per key and fingerprint, replay for retries, and server errors
 * left retryable.
 */
function memoryIdempotencyStore() {
  const entries = new Map();
  const replay = ({ status, headers, body }) =>
    new Response(body, { status, headers });
  return {
    entries,
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
        if (existing.fingerprint !== request.fingerprint) {
          return new Response(JSON.stringify({ error: {
            message: 'Idempotency-Key reused with another request',
            type: 'UnprocessableEntityException', code: 422,
          } }), {
            status: 422, headers: { 'content-type': 'application/json' },
          });
        }
        return replay(await existing.saved);
      }
      const saved = execute().then(async (response) => ({
        status: response.status,
        headers: [...response.headers],
        body: await response.text(),
      }));
      entries.set(key, { fingerprint: request.fingerprint, saved });
      try {
        const result = await saved;
        if (result.status >= 500) {
          entries.delete(key);
        }
        return replay(result);
      } catch (error) {
        entries.delete(key);
        throw error;
      }
    },
  };
}

/** A UUIDv7, as the Iceberg REST spec asks Idempotency-Key values to be. */
function randomUUIDv7() {
  const bytes = randomBytes(16);
  bytes.writeUIntBE(Date.now(), 0, 6);
  bytes[6] = (bytes[6] & 0x0f) | 0x70;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = bytes.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${
    hex.slice(16, 20)}-${hex.slice(20)}`;
}

/** Asserts that every file a table references exists on disk. */
async function assertFilesExist(lake, table, sql) {
  const paths = await liveFiles(lake, table, sql);
  for (const path of paths) {
    assert.ok(await exists(path), `${table} lost ${path}`);
  }
  return paths.length;
}

test('325 the commit response is lost', async (t) => {
  const lake = await startLakehouse(t);
  const proxy = await startProxy(t, lake.base);
  const catalog = await lake.connect();
  const namespace = ['flaky'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const remote = await proxy.connect();

  await t.test('325 the sink rides out lost responses, 504s, and 503s',
    async () => {
      await lake.execute(usersDdl('ledger'), sql);
      const id = { namespace, name: 'ledger' };
      const topic = new Topic('ledger', 'ledger-v1', 3);
      const sink = () => icebergSink(remote, id, topic.source(),
        eventsMapper).sink;
      let produced = 0;
      const faults = [
        // The ingress forwards the commit, then the connection drops.
        ['lose-response', true],
        // The ingress times out after the catalog committed.
        [{ status: 504 }, true],
        // The ingress sheds load before the catalog sees the commit.
        [{ status: 503, forward: false }, false],
        // The VPN resets the connection before forwarding.
        ['refuse', false],
      ];
      for (const [fault, reachesCatalog] of faults) {
        proxy.fault((info) => isTableCommit(info, 'ledger'), fault);
        const batch = topic.burst(9, (index) =>
          event(index % 4, 3, produced + index));
        produced += batch.length;
        const outcome = await settle(sink().processBatch(batch));
        // A commit that reached the catalog is confirmed from the table's
        // checkpoint; one that did not is reported, never assumed.
        assert.equal(outcome.error === undefined, reachesCatalog,
          `${JSON.stringify(fault)}: ${outcome.error?.message}`);
        if (outcome.error) {
          // Kafka redelivers the batch to a restarted sink.
          await sink().processBatch(batch);
        }
        await assertExactlyOnce(lake, 'ledger', produced, sql);
      }
      // A restart from the beginning of the topic writes nothing twice.
      await sink().processBatch(topic.log);
      await assertExactlyOnce(lake, 'ledger', produced, sql);
      await assertFilesExist(lake, 'ledger', sql);
    });

  await t.test('325 in-process SQL keeps the files of an unknown commit',
    async () => {
      await lake.execute('CREATE TABLE facts (n INT, note STRING)', sql);
      await lake.execute("ALTER TABLE facts SET TBLPROPERTIES (" +
        "'write.delete.mode' = 'merge-on-read', " +
        "'write.update.mode' = 'merge-on-read')", sql);
      const job = lake.clientSql(remote, namespace);
      for (const [fault, statement] of [
        ['lose-response', "INSERT INTO facts VALUES (1, 'a'), (2, 'b')"],
        [{ status: 504 }, "INSERT INTO facts VALUES (3, 'c')"],
        [{ status: 502 }, "INSERT INTO facts VALUES (4, 'd')"],
        ['lose-response', 'DELETE FROM facts WHERE n = 2'],
        [{ status: 504 }, "UPDATE facts SET note = 'z' WHERE n = 1"],
      ]) {
        proxy.fault((info) => isTableCommit(info, 'facts'), fault);
        const outcome = await settle(job.execute(statement));
        // Either the client confirmed the commit from the table, or it
        // reports an unknown state; it never calls it a failure.
        if (outcome.error) {
          assert.equal(outcome.error.name, 'RestCommitUnknownError',
            `${statement}: ${outcome.error.message}`);
        }
        await assertFilesExist(lake, 'facts', sql);
      }
      assert.deepEqual(await lake.rows('SELECT n, note FROM facts ' +
        'ORDER BY n', sql), [[1, 'z'], [3, 'c'], [4, 'd']]);
    });
  lake.assertNoServerErrors();
});

test('325 Idempotency-Key retries replay the first answer', async (t) => {
  const store = memoryIdempotencyStore();
  const lake = await startLakehouse(t, { idempotency: { store } });
  const proxy = await startProxy(t, lake.base);
  const catalog = await lake.connect();
  const namespace = ['keyed'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  await lake.execute('CREATE TABLE facts (n INT)', sql);

  // A BI tool's INSERT gets a 504 from the ingress after the catalog
  // committed, and the tool retries with the same key.
  const key = randomUUIDv7();
  const send = (query) => fetch(`${proxy.base}/v1/sql`, {
    method: 'POST',
    headers: lake.headers(undefined, { 'idempotency-key': key }),
    body: JSON.stringify({ query, mode: 'execute', namespace }),
  });
  proxy.fault((info) => isSql(info, /^INSERT/u), { status: 504 });
  const first = await send('INSERT INTO facts VALUES (42)');
  assert.equal(first.status, 504);
  const retried = await send('INSERT INTO facts VALUES (42)');
  assert.equal(retried.status, 200);
  assert.equal((await retried.json()).rowsAffected.value, '1');
  assert.deepEqual(await lake.rows('SELECT n FROM facts', sql), [[42]]);
  const reused = await send('INSERT INTO facts VALUES (43)');
  assert.ok(reused.status >= 400 && reused.status < 500, `${reused.status}`);
  assert.deepEqual(await lake.rows('SELECT n FROM facts', sql), [[42]]);

  // The REST client keys its own mutations once the server advertises
  // idempotency, and retries a lost response with the same key.
  const remote = await proxy.connect();
  const keys = [];
  const keyed = (match) => (info) => {
    if (!match(info)) {
      return false;
    }
    keys.push(info.headers['idempotency-key']);
    return true;
  };
  proxy.fault(keyed((info) => info.method === 'POST' &&
    info.pathname.endsWith('/namespaces/keyed/tables')), 'lose-response');
  const created = await settle(remote.createTable(
    { namespace, name: 'audit' }, {
      type: 'struct', 'schema-id': 0,
      fields: [{ id: 1, name: 'n', required: false, type: 'int' }],
    }));
  assert.equal(created.error, undefined, created.error?.message);
  proxy.fault(keyed((info) => isTableCommit(info, 'audit')),
    'lose-response');
  const appended = await settle(remote.append({ namespace, name: 'audit' },
    [{ n: 1 }, { n: 2 }]));
  assert.equal(appended.error, undefined, appended.error?.message);
  assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM audit', sql),
    [[2n]]);
  assert.equal((await metadataOf(catalog, { namespace, name: 'audit' }))
    .snapshots.length, 1);
  const posts = proxy.log.filter(({ method, path }) => method === 'POST' &&
    /\/namespaces\/keyed\/tables(?:\/audit)?$/u.test(path));
  assert.deepEqual(posts.map(({ status }) => status),
    ['lost', 200, 'lost', 200]);
  assert.equal(keys.length, 2);
  assert.ok(keys.every((value) => /^[0-9a-f-]{36}$/u.test(value)), keys);
  lake.assertNoServerErrors();
});

const ddlTable = (name) =>
  `CREATE TABLE ${name} (topic_identity STRING NOT NULL, ` +
  'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
  'user_id BIGINT, event_ts TIMESTAMP_LTZ, kind STRING, qty INT, ' +
  'note STRING) PARTITIONED BY (days(event_ts))';

/** The sink's mapper; `adapt` reshapes a row once the producers ship. */
const ddlMapper = (adapt = (row) => row) => withEnvelope((record) => adapt({
  user_id: BigInt(record.value.user),
  event_ts: record.value.at,
  kind: record.value.kind,
  qty: record.value.qty,
  note: `note-${record.offset}`,
}));

test('326 DDL lands between a sink write and its commit', async (t) => {
  const lake = await startLakehouse(t);
  const proxy = await startProxy(t, lake.base);
  const catalog = await lake.connect();
  const remote = await proxy.connect();
  const namespace = ['evolve'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const withoutNote = ({ note: _note, ...row }) => row;
  // [variant, DDL, the mapper change the producers ship, whether the held
  // batch must fail because the old mapper writes a column that is gone]
  const variants = [
    ['drop_column', ['ALTER TABLE $ DROP COLUMN note'], withoutNote, true],
    ['add_column', ['ALTER TABLE $ ADD COLUMN channel STRING'],
      (row) => ({ ...row, channel: 'web' })],
    ['rename_column', ['ALTER TABLE $ RENAME COLUMN kind TO event_kind'],
      ({ kind, ...row }) => ({ ...row, event_kind: kind }), true],
    ['widen_int', ['ALTER TABLE $ ALTER COLUMN qty TYPE BIGINT'],
      (row) => ({ ...row, qty: BigInt(row.qty) + 1_000_000_000n })],
    ['add_partition', ['ALTER TABLE $ ADD PARTITION FIELD ' +
      'bucket(4, user_id)']],
    ['drop_partition', ['ALTER TABLE $ DROP PARTITION FIELD ' +
      'days(event_ts)']],
    ['readd_column', ['ALTER TABLE $ DROP COLUMN note',
      'ALTER TABLE $ ADD COLUMN note STRING']],
    ['identifier', ['ALTER TABLE $ SET IDENTIFIER FIELDS ' +
      'kafka_partition, kafka_offset']],
  ];
  const value = (index) => ({
    user: index % 5,
    at: `2026-12-0${1 + (index % 3)}T0${index % 10}:00:00Z`,
    kind: `k${index % 2}`,
    qty: 2_000_000_000 + index,
  });
  for (const [variant, statements, adapt, loud] of variants) {
    const name = `events_${variant}`;
    await lake.execute(ddlTable(name), sql);
    const id = { namespace, name };
    const topic = new Topic(name, `${name}-v1`, 2);
    const sink = (via, mapper) => icebergSink(via, id, topic.source(),
      mapper).sink;
    await sink(catalog, ddlMapper()).processBatch(topic.burst(6, value));
    const held = topic.burst(6, (index) => value(6 + index));
    const outcome = await whileHeld(proxy, name,
      () => sink(remote, ddlMapper()).processBatch(held), async () => {
        for (const statement of statements) {
          await lake.execute(statement.replaceAll('$', name), sql);
        }
      });
    // The held commit was built on the old metadata, so the catalog
    // rejects it; the sink then rewrites the batch under the new schema.
    assert.equal(outcome.upstream, 409, variant);
    if (loud) {
      // The old mapper names a column that no longer exists: the sink
      // refuses instead of silently dropping the value.
      assert.match(outcome.error?.statuses?.get('iceberg')?.error?.message ??
        '', /Unknown field/u, variant);
      await sink(remote, ddlMapper(adapt)).processBatch(held);
    } else {
      assert.equal(outcome.error, undefined, `${variant}: ${
        outcome.error?.message}`);
    }
    await sink(catalog, ddlMapper(adapt)).processBatch(
      topic.burst(3, (index) => value(12 + index)));
    await assertExactlyOnce(lake, name, 15, sql);
    const days = await lake.rows('SELECT CAST(event_ts AS DATE), COUNT(*) ' +
      `FROM ${name} GROUP BY 1 ORDER BY 1`, sql);
    assert.deepEqual(days, [['2026-12-01', 5n], ['2026-12-02', 5n],
      ['2026-12-03', 5n]], variant);
    // Pruned reads agree with the unpruned totals across every spec.
    for (const [day] of days) {
      assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${name} ` +
        `WHERE event_ts >= TIMESTAMP '${day} 00:00:00 UTC' AND ` +
        `event_ts < TIMESTAMP '${day} 23:59:59 UTC'`, sql), [[5n]], variant);
    }
    assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${name} ` +
      'WHERE user_id = 3', sql), [[3n]], variant);
    if (variant === 'rename_column') {
      assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${name} ` +
        'WHERE event_kind IS NULL', sql), [[0n]]);
    }
    if (variant === 'widen_int') {
      assert.deepEqual(await lake.rows(`SELECT MIN(qty), MAX(qty) FROM ${
        name}`, sql), [[2_000_000_000n, 3_000_000_014n]]);
    }
    if (variant === 'add_partition' || variant === 'drop_partition') {
      const specs = await lake.rows(`SELECT DISTINCT spec_id FROM ${name}` +
        '.files ORDER BY 1', sql);
      assert.deepEqual(specs, [[0], [1]], variant);
    }
    if (variant === 'readd_column') {
      // Rows written before the drop never resurface under the new column.
      assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${name} ` +
        'WHERE note IS NOT NULL AND kafka_offset < 3', sql), [[0n]]);
      assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${name} ` +
        'WHERE note IS NOT NULL', sql), [[9n]]);
    }
    if (variant === 'identifier') {
      const metadata = await metadataOf(catalog, id);
      const schema = metadata.schemas.find((candidate) =>
        candidate['schema-id'] === metadata['current-schema-id']);
      assert.deepEqual(schema['identifier-field-ids'], [2, 3]);
    }
  }

  // Java's `WRITE ORDERED BY` is not supported: a clean 4xx, no change.
  await lake.execute(ddlTable('events_sorted'), sql);
  const sorted = { namespace, name: 'events_sorted' };
  const before = await pointer(catalog, sorted);
  const ordered = await sqlStatus(lake,
    'ALTER TABLE events_sorted WRITE ORDERED BY user_id', sql);
  assert.ok(ordered.status >= 400 && ordered.status < 500,
    `${ordered.status}`);
  assert.equal(await pointer(catalog, sorted), before);
  lake.assertNoServerErrors();
});
