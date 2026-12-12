import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before } from 'node:test';
import {
  brokerOffsetBounds,
  createTopic,
  realKafkaJsConsumer,
  kafkaPlatform,
  text,
} from '../scenarios-streaming-ts/streaming.mjs';
import {
  head,
  icebergSink,
  mapper,
  pointer,
  runKafkaJsSink,
  setup,
  test,
} from '../scenarios-stack-game-day/harness.mjs';

let child;
let directory;
let brokers;
let admin;
const clients = [];

async function connect(options) {
  const client = new kafkaPlatform.KafkaClient({ brokers, ...options });
  clients.push(client);
  await client.connect();
  return client;
}

before(async () => {
  directory = await mkdtemp(join(tmpdir(), 'adversarial-broker-'));
  child = fork(new URL('./broker-child.mjs', import.meta.url), [], {
    env: { ...process.env, TMPDIR: directory },
    execArgv: [],
  });
  const { bootstrap } = await Promise.race([
    once(child, 'message').then(([message]) => message),
    once(child, 'exit').then(([code, signal]) => {
      throw new Error(
        `Kafka broker exited before listening: ${code ?? signal}`,
      );
    }),
  ]);
  brokers = bootstrap;
  admin = await connect({ idempotent: true });
}, { timeout: 120_000 });

after(async () => {
  try {
    for (const client of clients) {
      client.disconnect();
    }
  } finally {
    if (child?.exitCode === null && child.signalCode === null) {
      const exited = once(child, 'exit');
      child.kill('SIGKILL');
      await exited;
    }
    if (directory) {
      await rm(directory, { recursive: true, force: true });
    }
  }
});

const messages = (...amounts) =>
  amounts.map((amount) => ({
    partition: 0,
    value: JSON.stringify({ amount, region: 'eu' }),
  }));

function reader(s, topic) {
  const source = {
    topic,
    topicIdentity: topic + '-v1',
    groupId: topic + '-sink',
  };
  const sink = icebergSink(s.catalog, s.id, source, (record, resolved) =>
    mapper({ ...record, value: JSON.parse(text(record.value)) }, resolved),
  );
  return {
    adapter: sink.adapter,
    run(groupOffsets = new Map(), options = {}) {
      return runKafkaJsSink(
        realKafkaJsConsumer(admin, topic, { groupOffsets }),
        sink.sink,
        {
          maxBatchWaitMs: 0,
          fetchOffsetBounds: brokerOffsetBounds(admin),
          ...options,
        },
      );
    },
  };
}

test('409 a second producer behind an open transaction cannot leak past the last stable offset', async (t) => {
  const s = await setup(t);
  const topic = 'adversarial-open-transaction';
  await createTopic(admin, topic, 1);
  await admin.send({ topic, messages: messages(10) });
  await reader(s, topic).run();
  const before = await pointer(s.catalog, s.id);
  const transaction = await connect({
    transactionalId: 'adversarial-writer',
  });
  transaction.beginTransaction();
  try {
    await transaction.send({ topic, messages: messages(666) });
    await admin.send({ topic, messages: messages(20) });
    await reader(s, topic).run();
    assert.equal(await pointer(s.catalog, s.id), before);
    assert.deepEqual(await s.rows(), [[10n]]);
  } finally {
    await transaction.abortTransaction();
  }
  await reader(s, topic).run();
  assert.deepEqual(await s.rows('kafka_offset, amount'), [
    [0n, 10n],
    [2n, 20n],
  ]);
});

test('410 rolling Iceberg back after a real Kafka DeleteRecords exposes an unrecoverable gap', async (t) => {
  const s = await setup(t);
  const topic = 'adversarial-rollback-after-retention';
  await createTopic(admin, topic, 1);
  await admin.send({ topic, messages: messages(10) });
  await reader(s, topic).run();
  const old = await head(s.catalog, s.id);
  await admin.send({ topic, messages: messages(20, 30, 40) });
  const group = new Map([[0, 1n]]);
  await reader(s, topic).run(group);
  assert.equal(group.get(0), 4n);
  const [deleted] = await admin.deleteRecords({
    partitions: [{ topic, partition: 0, offset: 3n }],
    timeoutMs: 10_000,
  });
  assert.equal(deleted.lowWatermark, 3n);
  await s.catalog.setCurrentSnapshot(s.id, old);
  const before = await pointer(s.catalog, s.id);
  const resume = reader(s, topic);
  assert.deepEqual((await resume.adapter.checkpoint()).nextOffsets,
    new Map([[0, 1n]]));
  assert.deepEqual(await brokerOffsetBounds(admin)(topic), [
    { partition: 0, low: 3n, high: 4n },
  ]);
  const reported = [];
  const outcome = await resume.run(group, {
    onError(error) { reported.push(error.code); },
  }).then(() => 'resolved', (error) => error.code);
  assert.deepEqual({ outcome, reported, groupOffset: group.get(0) }, {
    outcome: 'OFFSET_RETENTION_GAP',
    reported: ['OFFSET_RETENTION_GAP'],
    groupOffset: 4n,
  });
  assert.equal(await pointer(s.catalog, s.id), before);
  assert.deepEqual(await s.rows('kafka_offset, amount'), [[0n, 10n]]);
});
