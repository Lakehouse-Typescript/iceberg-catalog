// Scenario 01: an exactly-once Kafka -> Iceberg sink.
//
// A Kafka Connect style sink consumes the `orders` topic (four
// partitions) into `stream.orders_events`. Like the Apache Iceberg sink,
// it stores the next offset to read per partition in the snapshot summary
// (`kafka.connect.offsets.<topic>.<group>`) of the very commit that adds
// the records, so data and offsets move atomically. The TypeScript client
// cannot set custom summary properties (only engine name/version and a
// WAP ID), so the sink stamps them into the `add-snapshot` update of the
// REST commit in flight, together with a fencing requirement: an
// `assert-ref-snapshot-id` pinned to the head the task read its offsets
// from. The scenario kills a task after it wrote files but before the
// commit (orphans), kills one after the commit but before the Kafka ack
// (restart must trust the table, not the consumer group), resumes behind
// a compaction snapshot that carries no offsets, fences a zombie task,
// detects offsets going backwards and a recreated topic, checkpoints to a
// branch that is later fast-forwarded, and audits every offset with SQL.
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { readdir } from 'node:fs/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test from 'node:test';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import {
  money,
  createDeltaTable,
  namespacePath,
  normalizeSqlRows,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const stream = ['stream'];
const sql = { namespace: stream };
const table = { namespace: stream, name: 'orders_events' };
const tablePath =
  `/v1/namespaces/${namespacePath(stream)}/tables/${table.name}`;
const group = 'iceberg-sink';
const offsetsKey = `kafka.connect.offsets.orders.${group}`;
const commitIdKey = 'kafka.connect.commit-id';
const epochKey = 'kafka.connect.task-epoch';
const topicIdKey = 'kafka.connect.topic-id.orders';
const partitions = 4;

const eventSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'topic_id', required: true, type: 'string' },
    { id: 2, name: 'kafka_partition', required: true, type: 'int' },
    { id: 3, name: 'kafka_offset', required: true, type: 'long' },
    { id: 4, name: 'order_id', required: true, type: 'long' },
    { id: 5, name: 'amount', required: true, type: 'decimal(12,2)' },
  ],
};

const deltaEventSchema = {
  type: 'struct',
  fields: [
    { name: 'topic_id', type: 'string', nullable: false, metadata: {} },
    { name: 'kafka_partition', type: 'integer', nullable: false,
      metadata: {} },
    { name: 'kafka_offset', type: 'long', nullable: false, metadata: {} },
    { name: 'order_id', type: 'long', nullable: false, metadata: {} },
    { name: 'cents', type: 'long', nullable: false, metadata: {} },
  ],
};

const show = (value) =>
  value === undefined ? 'undefined' : stringifyIcebergJson(value);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const offsetsJson = (next) => JSON.stringify(Object.fromEntries(
  next.map((offset, partition) => [partition, offset])));

/** An in-memory Kafka topic with per-partition logs and group offsets. */
class FakeTopic {
  constructor(seed, deltaTable) {
    this.random = seededRandom(seed);
    this.deltaTable = deltaTable;
    this.incarnation = 0;
    this.nextOrder = 1n;
    this.recreate();
  }

  recreate() {
    this.incarnation += 1;
    this.topicId = `orders-${this.incarnation}`;
    this.logs = Array.from({ length: partitions }, () => []);
    this.groupOffsets = Array(partitions).fill(0);
    this.reportedEnd = undefined;
    // Restored streams can start beyond JavaScript's exact integer range.
    this.deltaTransactionVersion = 9_007_199_254_740_992n;
    this.lastDeltaBatch = undefined;
  }

  async produce(count) {
    const produced = [];
    for (let index = 0; index < count; index += 1) {
      const partition = this.random.integer(0, partitions - 1);
      const log = this.logs[partition];
      const record = {
        topic_id: this.topicId,
        kafka_partition: partition,
        kafka_offset: BigInt(log.length),
        order_id: this.nextOrder,
        cents: BigInt(this.random.integer(100, 250_000)),
      };
      log.push(record);
      produced.push(record);
      this.nextOrder += 1n;
    }
    if (produced.length) {
      const transaction = {
        appId: `kafka-orders/${this.topicId}`,
        version: this.deltaTransactionVersion + 1n,
      };
      this.deltaTable = await this.deltaTable.append(produced, { transaction });
      this.deltaTransactionVersion = transaction.version;
      this.lastDeltaBatch = { records: produced, transaction };
    }
  }

  async retryLastDeltaBatch() {
    assert.ok(this.lastDeltaBatch, 'no Delta bronze batch to retry');
    const { records, transaction } = this.lastDeltaBatch;
    const latest = await this.deltaTable.latest();
    const versionBeforeRetry = latest.version;
    this.deltaTable = await latest.append(records, { transaction });
    assert.equal(this.deltaTable.version, versionBeforeRetry,
      'a retry with the same Delta transaction ID must not add a version');
    assert.equal(this.deltaTable.transactionVersion(transaction.appId),
      transaction.version);
  }

  endOffsets() {
    return this.reportedEnd ?? this.logs.map((log) => log.length);
  }

  async changes() {
    if (this.deltaTable.version === 0n) {
      return [];
    }
    return await Array.fromAsync(
      this.deltaTable.changes(1n, this.deltaTable.version),
    );
  }

  async fetch(partition, from, max) {
    const records = (await this.changes())
      .filter((change) => change._change_type === 'insert' &&
        change.topic_id === this.topicId &&
        change.kafka_partition === partition)
      .sort((left, right) => {
        if (left.kafka_offset < right.kafka_offset) {return -1;}
        if (left.kafka_offset > right.kafka_offset) {return 1;}
        return 0;
      })
      .map(({
        _change_type: _changeType,
        _commit_version: _commitVersion,
        _commit_timestamp: _commitTimestamp,
        ...record
      }) => record);
    return records.slice(from, from + max);
  }
}

class OffsetsMovedBackwards extends Error {}
class TopicRecreated extends Error {}

let taskInstances = 0;

/** One sink task. Commits are fenced on the head it read offsets from. */
class SinkTask {
  constructor(lake, topic, { epoch, branch = 'main' }) {
    taskInstances += 1;
    this.instance = taskInstances;
    this.lake = lake;
    this.topic = topic;
    this.epoch = epoch;
    this.branch = branch;
    this.pending = undefined;
    this.statuses = [];
    this.commitSequence = 0;
  }

  async start() {
    this.client = await this.lake.connect({
      fetch: (url, init) => this.intercept(url, init),
    });
    return this;
  }

  async intercept(url, init) {
    const pending = this.pending;
    if (!pending || init?.method !== 'POST' ||
      new URL(url).pathname !== tablePath) {
      return fetch(url, init);
    }
    if (pending.crashBeforeCommit) {
      // SIGKILL after files and manifests are written: nothing reaches
      // the catalog.
      throw new TypeError('fetch failed: sink task killed');
    }
    const body = parseIcebergJson(init.body);
    for (const update of body.updates) {
      if (update.action === 'add-snapshot') {
        Object.assign(update.snapshot.summary, pending.summary);
      }
    }
    body.requirements.push({
      type: 'assert-ref-snapshot-id',
      ref: this.branch,
      'snapshot-id': pending.fence,
    });
    const response = await fetch(url, {
      ...init,
      body: stringifyIcebergJson(body),
    });
    this.statuses.push(response.status);
    return response;
  }

  /** Reads the committed offsets by walking the branch ancestry. */
  async committed() {
    const { metadata } = await this.client.loadTableMetadata(table);
    const head = this.branch === 'main'
      ? metadata['current-snapshot-id']
      : metadata.refs?.[this.branch]?.['snapshot-id'];
    const fence = head === undefined || head === null || head === -1n
      ? null
      : head;
    const byId = new Map((metadata.snapshots ?? []).map((snapshot) =>
      [snapshot['snapshot-id'], snapshot]));
    let snapshot = byId.get(fence);
    let skipped = 0;
    while (snapshot) {
      const offsets = snapshot.summary?.[offsetsKey];
      if (offsets !== undefined) {
        return {
          fence,
          skipped,
          source: snapshot['snapshot-id'],
          offsets: JSON.parse(offsets),
          topicId: snapshot.summary[topicIdKey],
        };
      }
      skipped += 1;
      snapshot = byId.get(snapshot['parent-snapshot-id']);
    }
    return { fence, skipped, offsets: undefined };
  }

  /** Reads offsets and polls Kafka: everything a commit needs. */
  async prepare({ maxPerPartition = 1_000, acceptReset = false } = {}) {
    const state = await this.committed();
    const end = this.topic.endOffsets();
    let start = Array(partitions).fill(0);
    if (state.offsets !== undefined) {
      if (state.topicId !== this.topic.topicId) {
        if (!acceptReset) {
          throw new TopicRecreated(
            `topic ${state.topicId} became ${this.topic.topicId}`);
        }
      } else {
        start = start.map((_, partition) => state.offsets[partition]);
        const behind = start.findIndex((offset, partition) =>
          offset > end[partition]);
        if (behind !== -1) {
          throw new OffsetsMovedBackwards(
            `partition ${behind}: committed ${start[behind]} > end ` +
              `${end[behind]}`);
        }
      }
    }
    const records = [];
    const next = [...start];
    for (let partition = 0; partition < partitions; partition += 1) {
      const batch = await this.topic.fetch(partition, start[partition],
        maxPerPartition);
      records.push(...batch);
      next[partition] += batch.length;
    }
    this.commitSequence += 1;
    return {
      state,
      start,
      records,
      next,
      commitId: `task-${this.instance}-epoch-${this.epoch}-commit-` +
        String(this.commitSequence),
    };
  }

  async commit(plan, { crashBeforeCommit = false, retries = 0 } = {}) {
    this.pending = {
      fence: plan.state.fence,
      crashBeforeCommit,
      summary: {
        [offsetsKey]: offsetsJson(plan.next),
        [commitIdKey]: plan.commitId,
        [epochKey]: String(this.epoch),
        [topicIdKey]: this.topic.topicId,
      },
    };
    try {
      const response = await this.client.append(table, plan.records.map(
        ({ cents, ...record }) => ({ ...record, amount: money(cents) })), {
        retries,
        ...(this.branch !== 'main' && { branch: this.branch }),
      });
      return this.branch === 'main'
        ? response.metadata['current-snapshot-id']
        : response.metadata.refs[this.branch]['snapshot-id'];
    } finally {
      this.pending = undefined;
    }
  }

  /** Acknowledges the committed offsets to the Kafka consumer group. */
  ack(plan) {
    this.topic.groupOffsets = [...plan.next];
  }
}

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

test('01 Kafka to Delta bronze to exactly-once Iceberg sink', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const deltaBronze = await createDeltaTable(
    join(lake.directory, 'bronze', 'orders'),
    deltaEventSchema,
    { changeDataFeed: true },
  );
  const topic = new FakeTopic(1001, deltaBronze);
  // Oracle: every record the sink has committed, and each sink commit.
  const committed = [];
  const sinkCommits = [];
  let location;

  const head = async () =>
    (await catalog.loadTableMetadata(table)).metadata['current-snapshot-id'];
  const metadataLocation = async () =>
    (await catalog.loadTableMetadata(table)).metadataLocation;
  const record = (task, plan, snapshotId) => {
    committed.push(...plan.records);
    sinkCommits.push({ snapshotId, next: plan.next, branch: task.branch });
  };
  const checkpoint = async (task, options = {}) => {
    const plan = await task.prepare(options);
    const snapshotId = await task.commit(plan);
    record(task, plan, snapshotId);
    return { plan, snapshotId };
  };
  /** Exactly-once proof: unique keys, gap-free offsets, exact sums. */
  const assertExactlyOnce = async (version = '') => {
    const [[rows, distinct, total]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT topic_id, kafka_partition, ' +
        `kafka_offset), SUM(amount) FROM orders_events${version}`, sql);
    assert.equal(rows, distinct, 'duplicate Kafka records in the table');
    assert.equal(rows, BigInt(committed.length));
    assert.equal(total, money(committed.reduce((sum, entry) =>
      sum + entry.cents, 0n)));
    const ranges = new Map();
    for (const entry of committed) {
      const key = `${entry.topic_id}/${entry.kafka_partition}`;
      const range = ranges.get(key) ?? [entry.topic_id,
        entry.kafka_partition, entry.kafka_offset, entry.kafka_offset, 0n];
      if (entry.kafka_offset < range[2]) {
        range[2] = entry.kafka_offset;
      }
      if (entry.kafka_offset > range[3]) {
        range[3] = entry.kafka_offset;
      }
      range[4] += 1n;
      ranges.set(key, range);
    }
    const expected = [...ranges.values()].sort((left, right) =>
      left[0].localeCompare(right[0]) || left[1] - right[1]);
    for (const range of expected) {
      // Offsets per partition are gap-free from zero.
      assert.equal(range[2], 0n);
      assert.equal(range[3] + 1n, range[4]);
    }
    assert.deepEqual(await lake.rows(
      'SELECT topic_id, kafka_partition, MIN(kafka_offset), ' +
        `MAX(kafka_offset), COUNT(*) FROM orders_events${version} ` +
        'GROUP BY topic_id, kafka_partition ORDER BY topic_id, ' +
        'kafka_partition', sql), expected);
  };

  await t.test('create the sink table and commit the first offsets', async () => {
    await catalog.createNamespace(stream, { owner: 'streaming-platform' });
    const created = await lake.rest('POST',
      `/v1/namespaces/${namespacePath(stream)}/tables`, {
        name: table.name,
        schema: eventSchema,
        'partition-spec': {
          'spec-id': 0,
          fields: [{ 'source-id': 2, 'field-id': 1000,
            name: 'kafka_partition', transform: 'identity' }],
        },
        properties: { 'format-version': '2' },
      });
    assert.equal(created.status, 200, show(created.body));
    location = created.body.metadata.location;
    await topic.produce(120);
    const bronzeVersion = topic.deltaTable.version;
    await topic.retryLastDeltaBatch();
    assert.equal(topic.deltaTable.version, bronzeVersion);
    const landed = await topic.changes();
    assert.equal(landed.length, 120);
    assert.ok(landed.every((change) => change._change_type === 'insert'));
    assert.equal(new Set(landed.map(({ topic_id: topicId,
      kafka_partition: kafkaPartition, kafka_offset: kafkaOffset }) =>
      `${topicId}/${kafkaPartition}/${kafkaOffset}`))
      .size, 120);
    const task = await new SinkTask(lake, topic, { epoch: 1 }).start();
    const empty = await task.committed();
    assert.deepEqual([empty.fence, empty.offsets], [null, undefined]);
    for (let round = 0; round < 2; round += 1) {
      const { plan } = await checkpoint(task, { maxPerPartition: 12 });
      task.ack(plan);
    }
    assert.deepEqual(task.statuses, [200, 200]);
    const state = await task.committed();
    assert.equal(state.source, sinkCommits.at(-1).snapshotId);
    assert.deepEqual(Object.values(state.offsets), sinkCommits.at(-1).next);
    const audit = await lake.rows(
      `SELECT snapshot_id, summary['${offsetsKey}'], ` +
        `summary['${epochKey}'], summary['${commitIdKey}'] ` +
        'FROM orders_events.snapshots ORDER BY committed_at', sql);
    assert.deepEqual(audit, sinkCommits.map(({ snapshotId, next }, index) => [
      snapshotId,
      offsetsJson(next),
      '1',
      `task-1-epoch-1-commit-${index + 1}`,
    ]));
    await assertExactlyOnce();
  });

  await t.test('leave only orphan files when a task dies before its commit', async () => {
    await topic.produce(40);
    const before = await filesUnder(location);
    const beforePointer = await metadataLocation();
    const task = await new SinkTask(lake, topic, { epoch: 1 }).start();
    const plan = await task.prepare({ maxPerPartition: 20 });
    await assert.rejects(task.commit(plan, { crashBeforeCommit: true }),
      (error) => error.icebergCode === 'COMMIT_STATE_UNKNOWN');
    assert.equal(await metadataLocation(), beforePointer);
    const written = (await filesUnder(location))
      .filter((path) => !before.includes(path));
    assert.ok(written.some((path) => path.endsWith('.parquet')));
    assert.ok(written.some((path) => /\/snap-[^/]+\.avro$/u.test(path)));
    // The restarted task resolves the unknown outcome from the table.
    const restarted = await new SinkTask(lake, topic, { epoch: 1 }).start();
    const state = await restarted.committed();
    assert.equal(state.fence, sinkCommits.at(-1).snapshotId);
    const [[seen]] = await lake.rows(
      'SELECT COUNT(*) FROM orders_events.snapshots ' +
        `WHERE summary['${commitIdKey}'] = $1`,
      { ...sql, parameters: [plan.commitId] });
    assert.equal(seen, 0n);
    await sleep(5);
    const preview = await catalog.removeOrphanFiles(table, {
      olderThan: Date.now(),
    });
    assert.deepEqual([...preview.candidates].sort(), written);
    assert.deepEqual(preview.deleted, []);
    const referenced = new Set([
      ...(await lake.rows('SELECT file_path FROM orders_events.files', sql)),
      ...(await lake.rows('SELECT path FROM orders_events.all_manifests',
        sql)),
      ...(await lake.rows(
        'SELECT manifest_list FROM orders_events.snapshots', sql)),
    ].map(([path]) => path));
    assert.ok(preview.candidates.every((path) => !referenced.has(path)));
    // The retry writes new files and commits the same records once.
    const { plan: retried } = await checkpoint(restarted,
      { maxPerPartition: 20 });
    restarted.ack(retried);
    assert.deepEqual(retried.start, plan.start);
    assert.deepEqual(retried.next, plan.next);
    await sleep(5);
    const removed = await catalog.removeOrphanFiles(table, {
      olderThan: Date.now(),
      dryRun: false,
      trustedLocation: location,
    });
    assert.deepEqual([...removed.deleted].sort(), written);
    assert.deepEqual(removed.skipped, []);
    await assertExactlyOnce();
  });

  await t.test('trust the table over Kafka after a crash before the ack', async () => {
    await topic.produce(30);
    const task = await new SinkTask(lake, topic, { epoch: 1 }).start();
    const acked = [...topic.groupOffsets];
    await checkpoint(task, { maxPerPartition: 50 });
    // Killed before task.ack(): the consumer group still has old offsets.
    assert.deepEqual(topic.groupOffsets, acked);
    await topic.produce(16);
    const successor = await new SinkTask(lake, topic, { epoch: 2 }).start();
    const plan = await successor.prepare({ maxPerPartition: 50 });
    assert.deepEqual(plan.start, sinkCommits.at(-1).next);
    assert.ok(plan.start.some((offset, partition) =>
      offset > acked[partition]), 'the group offsets lag the table');
    assert.equal(plan.records.length, 16);
    record(successor, plan, await successor.commit(plan));
    successor.ack(plan);
    await assertExactlyOnce();
  });

  await t.test('find committed offsets behind a compaction snapshot', async () => {
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'stream.orders_events', " +
        'rewrite_all => TRUE)', sql);
    const compacted = await head();
    assert.notEqual(compacted, sinkCommits.at(-1).snapshotId);
    const [[operation, offsets]] = await lake.rows(
      `SELECT operation, summary['${offsetsKey}'] ` +
        'FROM orders_events.snapshots WHERE snapshot_id = $1',
      { ...sql, parameters: [compacted] });
    assert.deepEqual([operation, offsets], ['replace', null]);
    await topic.produce(20);
    const task = await new SinkTask(lake, topic, { epoch: 2 }).start();
    const state = await task.committed();
    assert.equal(state.fence, compacted);
    assert.equal(state.skipped, 1);
    assert.equal(state.source, sinkCommits.at(-1).snapshotId);
    const { plan } = await checkpoint(task);
    task.ack(plan);
    assert.equal(plan.records.length, 20);
    await assertExactlyOnce();
  });

  await t.test('fence a zombie task that commits after its successor', async () => {
    await topic.produce(25);
    const zombie = await new SinkTask(lake, topic, { epoch: 2 }).start();
    const zombiePlan = await zombie.prepare();
    // A rebalance hands the partitions to epoch 3, which commits first.
    const successor = await new SinkTask(lake, topic, { epoch: 3 }).start();
    const { plan } = await checkpoint(successor);
    successor.ack(plan);
    assert.deepEqual(zombiePlan.next, plan.next);
    const pointer = await metadataLocation();
    const filesBefore = await filesUnder(location);
    // Even the client's own rebase retry must hit the pinned fence.
    await assert.rejects(zombie.commit(zombiePlan, { retries: 1 }),
      (error) => error.status === 409);
    assert.ok(zombie.statuses.length >= 1);
    assert.ok(zombie.statuses.every((status) => status === 409),
      show(zombie.statuses));
    assert.equal(await metadataLocation(), pointer);
    const [[epoch]] = await lake.rows(
      `SELECT summary['${epochKey}'] FROM orders_events.snapshots ` +
        'WHERE snapshot_id = $1', { ...sql, parameters: [await head()] });
    assert.equal(epoch, '3');
    await assertExactlyOnce();
    // The rejected zombie cleaned up after itself: nothing new on disk.
    assert.deepEqual(await filesUnder(location), filesBefore);
  });

  await t.test('refuse to commit when offsets move backwards or the topic is recreated', async () => {
    const task = await new SinkTask(lake, topic, { epoch: 3 }).start();
    const pointer = await metadataLocation();
    // A broker restored from an old backup reports shorter logs.
    topic.reportedEnd = topic.endOffsets().map((end) => Math.max(0, end - 3));
    await assert.rejects(task.prepare(), OffsetsMovedBackwards);
    topic.reportedEnd = undefined;
    // The topic is deleted and recreated: offsets restart at zero.
    topic.recreate();
    await topic.produce(18);
    await assert.rejects(task.prepare(), TopicRecreated);
    assert.equal(await metadataLocation(), pointer);
    // An operator approves the reset; the new incarnation starts at 0.
    const { plan } = await checkpoint(task, { acceptReset: true });
    task.ack(plan);
    assert.deepEqual(plan.start, [0, 0, 0, 0]);
    assert.equal(plan.records.length, 18);
    const byTopic = await lake.rows(
      'SELECT topic_id, COUNT(*) FROM orders_events GROUP BY topic_id ' +
        'ORDER BY topic_id', sql);
    assert.deepEqual(byTopic, [
      ['orders-1', BigInt(committed.length - 18)],
      ['orders-2', 18n],
    ]);
    await assertExactlyOnce();
  });

  await t.test('checkpoint to a branch and fast-forward main', async () => {
    const mainHead = await head();
    await catalog.setRef(table, 'ingest', mainHead, 'branch');
    const task = await new SinkTask(lake, topic,
      { epoch: 4, branch: 'ingest' }).start();
    const publishedCount = committed.length;
    for (let round = 0; round < 2; round += 1) {
      await topic.produce(10);
      const { plan } = await checkpoint(task);
      task.ack(plan);
    }
    // main still serves the published data; the branch holds the rest.
    assert.equal(await head(), mainHead);
    const [[mainRows]] = await lake.rows(
      'SELECT COUNT(*) FROM orders_events', sql);
    assert.equal(mainRows, BigInt(publishedCount));
    await assertExactlyOnce(" VERSION AS OF 'ingest'");
    // A task reading main would resume from stale offsets; the branch task
    // reads its own ancestry.
    const mainTask = await new SinkTask(lake, topic, { epoch: 4 }).start();
    assert.notDeepEqual(Object.values((await mainTask.committed()).offsets),
      sinkCommits.at(-1).next);
    assert.deepEqual(Object.values((await task.committed()).offsets),
      sinkCommits.at(-1).next);
    await lake.execute(
      "CALL system.fast_forward(table => 'stream.orders_events', " +
        "branch => 'main', to => 'ingest')", sql);
    assert.equal(await head(), sinkCommits.at(-1).snapshotId);
    assert.deepEqual(Object.values((await mainTask.committed()).offsets),
      sinkCommits.at(-1).next);
    await assertExactlyOnce();
  });

  await t.test('audit every committed offset through SQL', async () => {
    const query =
      `SELECT h.snapshot_id, s.summary['${offsetsKey}'], ` +
        `s.summary['${topicIdKey}'] FROM orders_events.history h ` +
        'JOIN orders_events.snapshots s ON h.snapshot_id = s.snapshot_id ' +
        `WHERE h.is_current_ancestor AND s.summary['${offsetsKey}'] ` +
        'IS NOT NULL ORDER BY h.made_current_at';
    const audit = await lake.rows(query, sql);
    // Fast-forwarded branch commits join main's ancestry without their own
    // history entries, so compare against main-made-current commits.
    const history = new Set((await lake.rows(
      'SELECT snapshot_id FROM orders_events.history', sql)).flat());
    assert.deepEqual(audit.map(([snapshotId]) => snapshotId),
      sinkCommits.map(({ snapshotId }) => snapshotId)
        .filter((snapshotId) => history.has(snapshotId)));
    assert.deepEqual(audit.at(-1)[1], offsetsJson(sinkCommits.at(-1).next));
    // Offsets never move backwards within one topic incarnation.
    for (let index = 1; index < audit.length; index += 1) {
      const [, previous, previousTopic] = audit[index - 1];
      const [, current, currentTopic] = audit[index];
      if (previousTopic === currentTopic) {
        const before = JSON.parse(previous);
        const after = JSON.parse(current);
        for (let partition = 0; partition < partitions; partition += 1) {
          assert.ok(after[partition] >= before[partition]);
        }
      }
    }
    const session = lake.clientSql(catalog, stream);
    const report =
      'SELECT topic_id, kafka_partition, COUNT(*) FROM orders_events ' +
      'GROUP BY topic_id, kafka_partition ORDER BY topic_id, kafka_partition';
    assert.deepEqual(normalizeSqlRows((await session.query(report)).rows),
      await lake.rows(report, sql));
    lake.assertNoServerErrors();
  });
});

// The protocol-model fixture above stays deterministic in the catalog-only
// CI job. In the full local stack, also run the acceptance scenario from the
// real lakehouse-kafka-ts package against this catalog and Delta table.
const kafkaPackageScenario = new URL(
  '../../../lakehouse-kafka-ts/test/scenarios/kafka-to-lakehouse.test.mjs',
  import.meta.url,
);
const kafkaPackageBuild = new URL(
  '../../../lakehouse-kafka-ts/dist/index.js',
  import.meta.url,
);

if (existsSync(fileURLToPath(kafkaPackageScenario)) &&
  existsSync(fileURLToPath(kafkaPackageBuild))) {
  await import(kafkaPackageScenario.href);
} else {
  test('01b Kafka TypeScript package dual-sink acceptance scenario', {
    skip: 'Build the sibling lakehouse-kafka-ts package to include its ' +
      'acceptance fixture',
  }, () => {});
}
