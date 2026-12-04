import assert from 'node:assert/strict';
import { mkdtemp } from 'node:fs/promises';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import {
  bronzeSchema,
  createTopic,
  eventually,
  failOnce,
  flink,
  flinkIceberg,
  flinkKafkaSource,
  icebergSink,
  produceAll,
  realKafkaJsConsumer,
  runKafkaJsSink,
  scalar,
  seededRandom,
  startKafka,
  startLakehouse,
  text,
  withEnvelope,
} from './streaming.mjs';

// Flink jobs written with flink-typescript instead of the Java DataStream
// API: Kafka in through a checkpointed source, Iceberg out through the
// checkpointed REST sink, against this catalog. Each case compares Iceberg
// with an oracle computed in plain JavaScript.

const {
  FileCheckpointStorage,
  OutputTag,
  StreamExecutionEnvironment,
  WatermarkStrategy,
} = flink;
const { restIcebergCheckpointedAppendSink, restIcebergContinuousAppendSource } =
  flinkIceberg;

let kafka;
let admin;
before(async () => {
  kafka = await startKafka();
  admin = await kafka.client({ idempotent: true });
});
after(() => kafka?.close());

const orderSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'order_id', required: true, type: 'long' },
    { id: 2, name: 'cents', required: true, type: 'long' },
  ],
};

async function produceOrders(topic, count, first = 0) {
  const orders = Array.from({ length: count }, (_, index) => {
    const id = first + index;
    return {
      id,
      cents: (id * 7_919) % 10_000,
      status: id % 10 === 0 ? 'test' : 'live',
    };
  });
  await produceAll(admin, topic, orders.map((order) => ({
    key: `customer-${order.id % 53}`, value: JSON.stringify(order),
  })));
  return orders;
}

const parseOrder = (record) => JSON.parse(text(record.value));
const toRow = (order) => ({
  order_id: BigInt(order.id), cents: BigInt(order.cents),
});

/** Snapshot summaries the Java Flink sink would also write. */
async function flinkSummaries(catalog, id) {
  const { metadata } = await catalog.loadTableMetadata(id);
  return [...metadata.snapshots]
    .sort((left, right) => Number(left['sequence-number'] -
      right['sequence-number']))
    .map(({ summary }) => summary ?? {})
    .filter((summary) => summary['flink.job-id'] !== undefined);
}

test('315 a Flink ETL job crashes and restarts from its checkpoint',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['etl'];
    const sql = { namespace };
    const id = { namespace, name: 'orders_silver' };
    await catalog.createNamespace(namespace);
    await catalog.createTable(id, orderSchema);
    await createTopic(admin, 'etl-orders', 3);
    const orders = await produceOrders('etl-orders', 3_000);
    const live = orders.filter(({ status }) => status === 'live');

    const failure = failOnce();
    let processed = 0;
    const source = flinkKafkaSource({
      bootstrap: kafka.bootstrap, topics: ['etl-orders'], bounded: true,
      deserialize: parseOrder,
    });
    const environment = new StreamExecutionEnvironment()
      .enableCheckpointing(30)
      .setRestartStrategy({ maxAttempts: 3, delayMs: 20 });
    environment.fromSource(source, 'Orders').uid('orders-source')
      .map(async (order) => {
        processed += 1;
        if (processed % 50 === 0) {
          await new Promise((resolve) => setTimeout(resolve, 2));
        }
        if (!failure.fired && processed >= 1_800) {
          failure.maybeFail((await flinkSummaries(catalog, id)).length >= 1,
            `injected crash after ${processed} records`);
        }
        return order;
      }, 'Crash Injector')
      .filter((order) => order.status === 'live')
      .map(toRow)
      .sinkTo(restIcebergCheckpointedAppendSink(catalog, id, {
        jobId: 'orders-etl', sinkId: 'orders-silver',
      }));
    await environment.execute('orders-etl');
    assert.ok(failure.fired, 'the crash was not injected');
    assert.ok(source.metrics.restores >= 1, 'the source did not restore');
    assert.ok(processed > orders.length && processed < 2 * orders.length,
      `processed ${processed}: only the uncheckpointed tail replays`);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT order_id), SUM(cents) FROM ' +
        'orders_silver', sql,
    ), [[BigInt(live.length), BigInt(live.length),
      BigInt(live.reduce((total, { cents }) => total + cents, 0))]]);
    // The summaries carry Java Flink's commit markers, in order.
    const summaries = await flinkSummaries(catalog, id);
    const checkpoints = summaries.map((summary) =>
      Number(summary['flink.max-committed-checkpoint-id']));
    assert.deepEqual(checkpoints, [...checkpoints].sort((a, b) => a - b));
    assert.equal(new Set(checkpoints).size, checkpoints.length);
    assert.equal(summaries.at(-1)['flink.typescript.records-committed'],
      String(live.length));
    lake.assertNoServerErrors();
  });

test('316 the TaskManager pod is killed and the job resumes from files',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['resume'];
    const sql = { namespace };
    const id = { namespace, name: 'orders_silver' };
    await catalog.createNamespace(namespace);
    await catalog.createTable(id, orderSchema);
    await createTopic(admin, 'resume-orders', 2);
    const orders = await produceOrders('resume-orders', 2_000);
    const live = orders.filter(({ status }) => status === 'live');
    const checkpoints = await mkdtemp(join(lake.directory, 'checkpoints-'));
    const job = (onRecord) => {
      const environment = new StreamExecutionEnvironment()
        .enableCheckpointing({
          intervalMs: 30, storage: new FileCheckpointStorage(checkpoints),
        });
      environment.fromSource(flinkKafkaSource({
        bootstrap: kafka.bootstrap, topics: ['resume-orders'], bounded: true,
        deserialize: parseOrder,
      }), 'Orders').uid('orders-source')
        .map(async (order) => {
          await onRecord();
          return order;
        }, 'Work').uid('work')
        .filter((order) => order.status === 'live')
        .map(toRow)
        .sinkTo(restIcebergCheckpointedAppendSink(catalog, id, {
          jobId: 'resume-etl', sinkId: 'orders-silver',
        }));
      return environment;
    };
    // No restart strategy: the process dies halfway.
    let seen = 0;
    await assert.rejects(job(async () => {
      seen += 1;
      if (seen % 50 === 0) {
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
      if (seen === 1_200) {
        throw new Error('OOMKilled');
      }
    }).execute('resume-etl'), /OOMKilled/u);
    const landed = await scalar(lake, 'SELECT COUNT(*) FROM orders_silver',
      sql);
    assert.ok(landed < live.length, `${landed}`);

    // The replacement pod restores the latest file checkpoint.
    let replayed = 0;
    await job(async () => {
      replayed += 1;
    }).execute('resume-etl');
    assert.ok(replayed < orders.length, `replayed ${replayed} of ${
      orders.length}`);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT order_id) FROM orders_silver', sql,
    ), [[BigInt(live.length), BigInt(live.length)]]);

    // A teammate reruns the job by hand with an empty checkpoint folder and
    // the same sink identity. It must not double the table.
    const fresh = new StreamExecutionEnvironment().enableCheckpointing(30);
    fresh.fromSource(flinkKafkaSource({
      bootstrap: kafka.bootstrap, topics: ['resume-orders'], bounded: true,
      deserialize: parseOrder,
    }), 'Orders').uid('orders-source')
      .filter((order) => order.status === 'live')
      .map(toRow)
      .sinkTo(restIcebergCheckpointedAppendSink(catalog, id, {
        jobId: 'resume-etl', sinkId: 'orders-silver',
      }));
    // flink-typescript refuses: Iceberg holds commits for this sink that no
    // Flink checkpoint explains.
    await assert.rejects(fresh.execute('resume-etl'),
      /no matching source and operator checkpoint/u);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT order_id) FROM orders_silver', sql,
    ), [[BigInt(live.length), BigInt(live.length)]]);
    lake.assertNoServerErrors();
  });

test('317 event-time windows land in Iceberg with a late-data DLQ',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['windows'];
    const sql = { namespace };
    await lake.execute('CREATE NAMESPACE windows');
    await lake.execute('CREATE TABLE windows.page_minutes (page STRING ' +
      'NOT NULL, window_start TIMESTAMPTZ NOT NULL, clicks BIGINT NOT NULL) ' +
      'PARTITIONED BY (hours(window_start))', sql);
    await lake.execute('CREATE TABLE windows.late_clicks (page STRING ' +
      'NOT NULL, ts TIMESTAMPTZ NOT NULL, click_id BIGINT NOT NULL)', sql);
    await createTopic(admin, 'clicks', 1);
    const random = seededRandom(317);
    const pages = ['/', '/cart', '/checkout', '/search'];
    const base = Date.UTC(2026, 11, 4, 9, 0, 0);
    const clicks = [];
    for (let index = 0; index < 2_400; index += 1) {
      // Mostly in order, with up to 20 s of disorder.
      const ts = base + index * 750 - Math.floor(random.next() * 20_000);
      clicks.push({ id: index, page: pages[index % pages.length], ts });
      if (index % 300 === 299) {
        // A phone that was offline replays a click from 10 minutes ago.
        clicks.push({ id: 10_000 + index, page: '/cart', ts: ts - 600_000 });
      }
    }
    // A far-future sentinel closes every real window while the job still
    // checkpoints (see 317b for why the job needs it).
    const sentinel = { id: -1, page: '__sentinel__', ts: base + 86_400_000 };
    await produceAll(admin, 'clicks', [...clicks, sentinel].map((click) => ({
      key: click.page, value: JSON.stringify(click),
    })));

    // Oracle: a per-event watermark of max(ts) - 30 s; a click is late when
    // its one-minute window already closed (Flink's end - 1 <= watermark).
    const delay = 30_000;
    let watermark = Number.NEGATIVE_INFINITY;
    const expectedWindows = new Map();
    const expectedLate = [];
    for (const click of clicks) {
      const start = click.ts - (click.ts % 60_000);
      if (start + 60_000 - 1 <= watermark) {
        expectedLate.push(click.id);
      } else {
        const key = `${click.page}|${start}`;
        expectedWindows.set(key, (expectedWindows.get(key) ?? 0) + 1);
      }
      watermark = Math.max(watermark, click.ts - delay - 1);
    }
    assert.ok(expectedLate.length >= 5, 'the data set has late clicks');

    const perEvent = WatermarkStrategy.forGenerator(() => {
      let maximum = Number.NEGATIVE_INFINITY;
      return {
        onEvent(_event, timestamp, output) {
          maximum = Math.max(maximum, timestamp);
          output.emitWatermark(maximum - delay - 1);
        },
        onPeriodicEmit() {},
      };
    });
    const lateTag = new OutputTag('late-clicks');
    const environment = new StreamExecutionEnvironment()
      .enableCheckpointing(50);
    const windows = environment.fromSource(flinkKafkaSource({
      bootstrap: kafka.bootstrap, topics: ['clicks'], bounded: true,
      deserialize: (record) => JSON.parse(text(record.value)),
    }), 'Clicks').uid('clicks-source')
      .assignTimestampsAndWatermarks((click) => click.ts, perEvent)
      .filter((click) => click.id !== sentinel.id)
      .map((click) => ({ ...click, clicks: 1 }))
      .keyBy((click) => click.page)
      .windowTumbling(60_000)
      .sideOutputLateData(lateTag)
      .reduce((left, right) =>
        ({ ...left, clicks: left.clicks + right.clicks }))
      .uid('page-minutes');
    windows
      .map((result) => ({
        page: result.key,
        window_start: new Date(result.window.start),
        clicks: BigInt(result.value.clicks),
      }))
      .sinkTo(restIcebergCheckpointedAppendSink(catalog,
        { namespace, name: 'page_minutes' },
        { jobId: 'page-minutes', sinkId: 'page-minutes' }));
    windows.getSideOutput(lateTag)
      .map((click) => ({
        page: click.page, ts: new Date(click.ts), click_id: BigInt(click.id),
      }))
      .sinkTo(restIcebergCheckpointedAppendSink(catalog,
        { namespace, name: 'late_clicks' },
        { jobId: 'page-minutes', sinkId: 'late-clicks' }));
    await environment.execute('page-minutes');

    const landed = new Map((await lake.rows(
      "SELECT page, date_format(window_start, 'yyyy-MM-dd HH:mm:ss'), " +
        'clicks FROM page_minutes', sql,
    )).map(([page, start, count]) =>
      [`${page}|${Date.parse(`${start.replace(' ', 'T')}Z`)}`, Number(count)]));
    assert.deepEqual(new Map([...landed].sort()),
      new Map([...expectedWindows].sort()));
    assert.deepEqual((await lake.rows(
      'SELECT click_id FROM late_clicks ORDER BY click_id', sql,
    )).map(([value]) => Number(value)),
    [...expectedLate].sort((a, b) => a - b));
    // Every click is accounted for once: on time or in the DLQ.
    assert.equal(await scalar(lake, 'SELECT SUM(clicks) FROM page_minutes',
      sql) + await scalar(lake, 'SELECT COUNT(*) FROM late_clicks', sql),
    clicks.length);

    await t.test('317b a bounded windowed job commits its last windows',
      { todo: 'flink-typescript takes the final checkpoint before the ' +
        'end-of-input watermark fires the last windows' },
      async () => {
        const id = { namespace, name: 'page_minutes_bounded' };
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'page', required: true, type: 'string' },
            { id: 2, name: 'clicks', required: true, type: 'long' },
          ],
        });
        const environment = new StreamExecutionEnvironment()
          .enableCheckpointing(20);
        environment.fromCollection(clicks)
          .assignTimestampsAndWatermarks((click) => click.ts,
            WatermarkStrategy.forBoundedOutOfOrderness(delay))
          .map((click) => ({ page: click.page, clicks: 1 }))
          .keyBy((click) => click.page)
          .windowTumbling(60_000)
          .reduce((left, right) =>
            ({ ...left, clicks: left.clicks + right.clicks }))
          .map((result) => ({
            page: result.key, clicks: BigInt(result.value.clicks),
          }))
          .sinkTo(restIcebergCheckpointedAppendSink(catalog, id,
            { jobId: 'bounded-windows', sinkId: 'page-minutes' }));
        await environment.execute('bounded-windows');
        assert.equal(await scalar(lake,
          'SELECT SUM(clicks) FROM page_minutes_bounded', sql),
        clicks.length);
      });
    lake.assertNoServerErrors();
  });

test('318 Flink tails an Iceberg table while SQL compacts it', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['tail'];
  const sql = { namespace };
  await lake.execute('CREATE NAMESPACE tail');
  await lake.execute('CREATE TABLE tail.bronze (order_id BIGINT NOT NULL, ' +
    'cents BIGINT NOT NULL)', sql);
  const silver = { namespace, name: 'silver' };
  await catalog.createTable(silver, orderSchema);
  const environment = new StreamExecutionEnvironment().enableCheckpointing(40);
  environment
    .fromSource(restIcebergContinuousAppendSource(catalog,
      { namespace, name: 'bronze' }, { pollIntervalMs: 40 }), 'Bronze')
    .uid('bronze-tail')
    .map((row) => ({ order_id: row.order_id, cents: row.cents * 2n }))
    .sinkTo(restIcebergCheckpointedAppendSink(catalog, silver, {
      jobId: 'bronze-to-silver', sinkId: 'silver',
    }));
  const job = environment.submit('bronze-to-silver');
  const failure = job.completion.then(() => undefined, (error) => error);

  const insert = (first) => lake.execute('INSERT INTO bronze SELECT a, a ' +
    `FROM (SELECT explode(sequence(${first}, ${first + 99})) AS a)`, sql);
  for (let batch = 0; batch < 3; batch += 1) {
    await insert(batch * 100);
  }
  // Nightly maintenance on bronze while the job runs.
  await lake.execute("CALL system.rewrite_data_files(table => 'tail.bronze', " +
    'rewrite_all => TRUE)', sql);
  await lake.execute("CALL system.rewrite_manifests('tail.bronze')", sql);
  for (let batch = 3; batch < 6; batch += 1) {
    await insert(batch * 100);
  }
  // A GDPR delete on bronze is not an append; silver keeps its copy.
  await lake.execute('DELETE FROM bronze WHERE order_id < 10', sql);
  await eventually(async () =>
    await scalar(lake, 'SELECT COUNT(*) FROM silver', sql) >= 600,
  { timeoutMs: 60_000 });
  // Give the job a few more polls to show it does not re-read compaction.
  await new Promise((resolve) => setTimeout(resolve, 500));
  job.cancel();
  const ended = await failure;
  assert.ok(ended === undefined || /abort|cancel/iu.test(String(ended)),
    String(ended));
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT order_id), SUM(cents) FROM silver', sql,
  ), [[600n, 600n, BigInt(2 * (599 * 600) / 2)]]);
  lake.assertNoServerErrors();
});

test('319 lakehouse-kafka and Flink write the same table', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['shared'];
  const sql = { namespace };
  const id = { namespace, name: 'events' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'channel', required: true, type: 'string' },
    { name: 'event_id', required: true, type: 'long' },
  ]));
  await createTopic(admin, 'web-events', 2);
  await createTopic(admin, 'mobile-events', 2);
  const produce = (topic, first, count) => produceAll(admin, topic,
    Array.from({ length: count }, (_, index) => ({
      key: `user-${index % 17}`, value: String(first + index),
    })));
  const runWeb = (groupOffsets) => runKafkaJsSink(
    realKafkaJsConsumer(admin, 'web-events', { groupOffsets }),
    icebergSink(catalog, id, {
      topic: 'web-events', groupId: 'web-sink', topicIdentity: 'web-v1',
    }, withEnvelope((record) => ({
      channel: 'web', event_id: BigInt(text(record.value)),
    })), { conflictRetries: 50 }).sink,
    { maxBatchWaitMs: 0 },
  );
  // The Flink deployment keeps its checkpoints on a volume, as in
  // production, so each run restores the last one.
  const mobileCheckpoints = await mkdtemp(join(lake.directory, 'mobile-'));
  const runMobile = () => {
    const environment = new StreamExecutionEnvironment()
      .enableCheckpointing({
        intervalMs: 20,
        storage: new FileCheckpointStorage(mobileCheckpoints),
      });
    environment.fromSource(flinkKafkaSource({
      bootstrap: kafka.bootstrap, topics: ['mobile-events'], bounded: true,
      deserialize: (record) => record,
    }), 'Mobile').uid('mobile-source')
      .map((record) => ({
        topic_identity: 'mobile-v1',
        kafka_partition: record.partition,
        kafka_offset: record.offset,
        channel: 'mobile',
        event_id: BigInt(text(record.value)),
      }))
      .sinkTo(restIcebergCheckpointedAppendSink(catalog, id, {
        jobId: 'mobile-ingest', sinkId: 'events',
      }));
    return environment.execute('mobile-ingest');
  };
  const counts = () => lake.rows(
    'SELECT channel, COUNT(*), COUNT(DISTINCT topic_identity, ' +
      'kafka_partition, kafka_offset) FROM events GROUP BY channel ' +
      'ORDER BY channel',
    sql,
  );
  await produce('web-events', 0, 800);
  await produce('mobile-events', 0, 800);
  const webOffsets = new Map();
  await Promise.all([runWeb(webOffsets), runMobile()]);
  assert.deepEqual(await counts(), [['mobile', 800n, 800n], ['web', 800n,
    800n]]);

  // Both restart against a head the other one wrote. Neither re-writes.
  await Promise.all([runWeb(new Map()), runMobile()]);
  assert.deepEqual(await counts(), [['mobile', 800n, 800n], ['web', 800n,
    800n]]);

  await produce('web-events', 800, 300);
  await produce('mobile-events', 800, 300);
  await Promise.all([runWeb(webOffsets), runMobile()]);
  assert.deepEqual(await counts(), [['mobile', 1_100n, 1_100n],
    ['web', 1_100n, 1_100n]]);
  lake.assertNoServerErrors();
});

test('320 upgrade a running-total job through a savepoint', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['upgrade'];
  const sql = { namespace };
  const id = { namespace, name: 'balances' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'account', required: true, type: 'string' },
      { id: 2, name: 'deposit_id', required: true, type: 'long' },
      { id: 3, name: 'balance', required: true, type: 'long' },
      { id: 4, name: 'version', required: true, type: 'string' },
    ],
  });
  await createTopic(admin, 'deposits', 2);
  const deposit = (index) => ({
    id: index, account: `acct-${index % 23}`, amount: 1 + (index % 97),
  });
  const produce = (first, count) => produceAll(admin, 'deposits',
    Array.from({ length: count }, (_, index) => {
      const value = deposit(first + index);
      return { key: value.account, value: JSON.stringify(value) };
    }));
  await produce(0, 1_000);
  const directory = await mkdtemp(join(lake.directory, 'flink-'));
  const savepoint = join(directory, 'savepoints', 'v1');
  const graph = (environment, version) => {
    let stream = environment.fromSource(flinkKafkaSource({
      bootstrap: kafka.bootstrap, topics: ['deposits'], bounded: true,
      deserialize: (record) => JSON.parse(text(record.value)),
    }), 'Deposits').uid('deposits-source');
    if (version === 'v2') {
      // The upgrade adds a fraud filter before the stateful operator.
      stream = stream.filter((value) => value.amount !== 13).uid('fraud');
    }
    stream
      .keyBy((value) => value.account)
      .reduce((left, right) =>
        ({ ...right, amount: left.amount + right.amount }))
      .uid('balances')
      .map((value) => ({
        account: value.account,
        deposit_id: BigInt(value.id),
        balance: BigInt(value.amount),
        version,
      }))
      .sinkTo(restIcebergCheckpointedAppendSink(catalog, id, {
        jobId: 'balances', sinkId: 'balances',
      }));
    return environment;
  };
  const v1 = graph(new StreamExecutionEnvironment().enableCheckpointing({
    intervalMs: 30,
    storage: new FileCheckpointStorage(join(directory, 'checkpoints-v1')),
  }), 'v1');
  await v1.execute('balances');
  await v1.createSavepoint(savepoint, 'balances');

  await produce(1_000, 600);
  const v2 = graph(new StreamExecutionEnvironment().enableCheckpointing({
    intervalMs: 30,
    storage: new FileCheckpointStorage(join(directory, 'checkpoints-v2')),
  }).restoreFromSavepoint(savepoint), 'v2');
  await v2.execute('balances');

  // Oracle: v1 sums everything it saw; v2 continues those balances and
  // drops 13-cent deposits from then on.
  const expected = new Map();
  for (let index = 0; index < 1_600; index += 1) {
    const value = deposit(index);
    if (index >= 1_000 && value.amount === 13) {
      continue;
    }
    expected.set(value.account, (expected.get(value.account) ?? 0) +
      value.amount);
  }
  assert.deepEqual(await lake.rows(
    'SELECT version, COUNT(*), COUNT(DISTINCT deposit_id) FROM balances ' +
      'GROUP BY version ORDER BY version',
    sql,
  ), [['v1', 1_000n, 1_000n], ['v2', BigInt(600 - Array.from({ length: 600 },
    (_, index) => deposit(1_000 + index)).filter(({ amount }) => amount === 13)
    .length), BigInt(600 - Array.from({ length: 600 }, (_, index) =>
    deposit(1_000 + index)).filter(({ amount }) => amount === 13).length)]]);
  const finals = new Map((await lake.rows(
    'SELECT account, MAX_BY(balance, deposit_id) FROM balances ' +
      'GROUP BY account',
    sql,
  )).map(([account, balance]) => [account, Number(balance)]));
  assert.deepEqual(new Map([...finals].sort()), new Map([...expected].sort()));
  lake.assertNoServerErrors();
});
