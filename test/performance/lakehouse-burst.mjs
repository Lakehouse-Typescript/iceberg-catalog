// Local performance gauntlet; this file is outside every test glob.
// Build the checked-out packages first, then run:
//   node test/performance/lakehouse-burst.mjs
// Tune the workload with PERF_HFT_WRITERS, PERF_HFT_ROWS_PER_WRITER,
// PERF_MODEL_WRITERS, PERF_MODEL_ROWS_PER_WRITER, PERF_DELTA_ROWS,
// PERF_KAFKA_PARTITIONS, and PERF_KAFKA_RECORDS_PER_PARTITION.
import assert from 'node:assert/strict';
import { monitorEventLoopDelay, performance } from 'node:perf_hooks';
import {
  availableParallelism, cpus, platform, release, totalmem,
} from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import {
  createDeltaTable,
  openDeltaTable,
  startLakehouse,
} from '../scenarios/lakehouse.mjs';
import {
  DeltaSinkAdapter,
  IcebergSinkAdapter,
  KafkaLakehouseSink,
} from '../../../lakehouse-kafka-ts/dist/index.js';

function positiveInteger(name, fallback, maximum = 1_000_000) {
  const raw = process.env[name];
  if (raw === undefined) {
    return fallback;
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1 || value > maximum) {
    throw new Error(`${name} must be an integer from 1 to ${maximum}`);
  }
  return value;
}

const config = {
  hftWriters: positiveInteger('PERF_HFT_WRITERS', 24, 128),
  hftRowsPerWriter: positiveInteger('PERF_HFT_ROWS_PER_WRITER', 1_024),
  modelWriters: positiveInteger('PERF_MODEL_WRITERS', 8, 128),
  modelRowsPerWriter: positiveInteger('PERF_MODEL_ROWS_PER_WRITER', 512),
  deltaRows: positiveInteger('PERF_DELTA_ROWS', 32_768),
  kafkaPartitions: positiveInteger('PERF_KAFKA_PARTITIONS', 16, 128),
  kafkaRecordsPerPartition: positiveInteger(
    'PERF_KAFKA_RECORDS_PER_PARTITION',
    1_024,
  ),
};

const namespace = ['performance'];
const retryProperties = {
  'commit.retry.num-retries': '30',
  'commit.retry.min-wait-ms': '2',
  'commit.retry.max-wait-ms': '50',
};
const venues = ['XNAS', 'XEUR', 'XCME', 'XHKG'];
const symbols = ['ALPHA', 'BETA', 'GAMMA', 'OMEGA'];
const sleepBriefly = () => sleep(15);

function percentile(samples, fraction) {
  if (samples.length === 0) {
    return null;
  }
  const sorted = [...samples].sort((left, right) => left - right);
  const index = Math.min(
    sorted.length - 1, Math.ceil(sorted.length * fraction) - 1,
  );
  return Number(sorted[index].toFixed(2));
}

function latencySummary(samples) {
  return {
    samples: samples.length,
    p50_ms: percentile(samples, 0.50),
    p95_ms: percentile(samples, 0.95),
    p99_ms: percentile(samples, 0.99),
    max_ms: samples.length === 0
      ? null
      : Number(Math.max(...samples).toFixed(2)),
  };
}

function throughput(rows, elapsedMs) {
  return Math.round(rows * 1_000 / elapsedMs);
}

function hftSchema() {
  return {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'event_id', required: true, type: 'long' },
      { id: 2, name: 'venue', required: true, type: 'string' },
      { id: 3, name: 'symbol', required: true, type: 'string' },
      { id: 4, name: 'event_time', required: true, type: 'timestamptz_ns' },
      { id: 5, name: 'price', required: true, type: 'decimal(18,6)' },
      { id: 6, name: 'size', required: true, type: 'long' },
    ],
  };
}

function deltaHftSchema() {
  return {
    type: 'struct',
    fields: [
      { name: 'event_id', type: 'long', nullable: false, metadata: {} },
      { name: 'venue', type: 'string', nullable: false, metadata: {} },
      { name: 'symbol', type: 'string', nullable: false, metadata: {} },
      { name: 'event_time_ns', type: 'long', nullable: false, metadata: {} },
      { name: 'price', type: 'decimal(18,6)', nullable: false, metadata: {} },
      { name: 'size', type: 'long', nullable: false, metadata: {} },
    ],
  };
}

function hftBatch(writer, count, base = 0) {
  return Array.from({ length: count }, (_, index) => {
    const sequence = base + index;
    const eventId = BigInt(writer * count + sequence);
    return {
      event_id: eventId,
      venue: venues[writer % venues.length],
      symbol: symbols[(writer + sequence) % symbols.length],
      event_time: 1_760_000_000_000_000_000n + eventId * 1_000n,
      price: `${100 + writer}.${String(sequence % 1_000_000).padStart(6, '0')}`,
      size: BigInt(((writer + 1) * 1_000 + sequence % 1_000) % 100_000 + 1),
    };
  });
}

function modelBatch(writer, count) {
  return Array.from({ length: count }, (_, index) => {
    const exampleId = BigInt(writer * count + index);
    const body = `evidence span ${index % 97}: retrieval, ` +
      'instruction hierarchy, ' +
      'tool trace, source lineage, and reviewer feedback. '.repeat(23);
    return {
      example_id: exampleId,
      dataset: 'frontier-mixture-v13',
      split: index % 10 === 0 ? 'validation' : 'train',
      tokenizer_version: 'tok-2026-11',
      token_count: BigInt(128 + (index % 1_536)),
      prompt_text: `example=${exampleId}\n${body}`,
      completion_hash: `sha256:${exampleId.toString(16).padStart(12, '0')}`,
    };
  });
}

function modelSchema() {
  return {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'example_id', required: true, type: 'long' },
      { id: 2, name: 'dataset', required: true, type: 'string' },
      { id: 3, name: 'split', required: true, type: 'string' },
      { id: 4, name: 'tokenizer_version', required: true, type: 'string' },
      { id: 5, name: 'token_count', required: true, type: 'long' },
      { id: 6, name: 'prompt_text', required: true, type: 'string' },
      { id: 7, name: 'completion_hash', required: true, type: 'string' },
    ],
  };
}

async function repeatedQuerySamples(count, query) {
  for (let index = 0; index < 3; index += 1) {
    await query();
  }
  const samples = [];
  for (let index = 0; index < count; index += 1) {
    const started = performance.now();
    await query();
    samples.push(performance.now() - started);
  }
  return samples;
}

function metric(name, rows, elapsedMs, latencies) {
  return {
    name,
    rows,
    elapsed_ms: Number(elapsedMs.toFixed(2)),
    rows_per_second: throughput(rows, elapsedMs),
    ...(latencies !== undefined && { latency: latencySummary(latencies) }),
  };
}

async function run() {
  const cleanups = [];
  const testContext = { after: (cleanup) => cleanups.push(cleanup) };
  const loopDelay = monitorEventLoopDelay({ resolution: 10 });
  const cpuAtStart = process.cpuUsage();
  const rssAtStart = process.memoryUsage().rss;
  const started = performance.now();
  const metrics = [];
  loopDelay.enable();

  try {
    const lake = await startLakehouse(testContext);
    const catalog = await lake.connect();
    await catalog.createNamespace(namespace, { owner: 'performance-lab' });
    const hftTable = { namespace, name: 'hft_ticks' };
    const corpusTable = { namespace, name: 'training_corpus' };
    await catalog.createTable(hftTable, hftSchema(), {
      formatVersion: 3,
      properties: retryProperties,
    });
    await catalog.createTable(corpusTable, modelSchema(), {
      formatVersion: 2,
      properties: retryProperties,
    });

    const hftClients = await Promise.all(Array.from(
      { length: config.hftWriters },
      () => lake.connect(),
    ));
    const modelClients = await Promise.all(Array.from(
      { length: config.modelWriters },
      () => lake.connect(),
    ));
    const hftBatches = Array.from(
      { length: config.hftWriters },
      (_, writer) => hftBatch(writer, config.hftRowsPerWriter),
    );
    const modelBatches = Array.from(
      { length: config.modelWriters },
      (_, writer) => modelBatch(writer, config.modelRowsPerWriter),
    );
    const hftCommitMs = [];
    const modelCommitMs = [];
    const probeMs = [];
    let probing = true;
    const probeLoop = (async () => {
      while (probing) {
        const before = performance.now();
        await lake.rows('SELECT COUNT(*) FROM hft_ticks', { namespace });
        probeMs.push(performance.now() - before);
        await sleepBriefly();
      }
    })();
    const mixedStarted = performance.now();
    try {
      await Promise.all([
        Promise.all(hftClients.map(async (client, writer) => {
          const before = performance.now();
          await client.append(hftTable, hftBatches[writer]);
          hftCommitMs.push(performance.now() - before);
        })),
        Promise.all(modelClients.map(async (client, writer) => {
          const before = performance.now();
          await client.append(corpusTable, modelBatches[writer]);
          modelCommitMs.push(performance.now() - before);
        })),
      ]);
    } finally {
      probing = false;
      await probeLoop;
    }
    const mixedElapsed = performance.now() - mixedStarted;
    const hftRows = config.hftWriters * config.hftRowsPerWriter;
    const modelRows = config.modelWriters * config.modelRowsPerWriter;
    metrics.push(metric(
      'mixed HFT and model Iceberg ingest',
      hftRows + modelRows,
      mixedElapsed,
    ));
    metrics.push(metric(
      'HFT concurrent REST commits',
      hftRows,
      mixedElapsed,
      hftCommitMs,
    ));
    metrics.push(metric(
      'model corpus concurrent REST commits',
      modelRows,
      mixedElapsed,
      modelCommitMs,
    ));
    metrics.push({
      name: 'SQL count probes during concurrent ingest',
      ...latencySummary(probeMs),
    });

    const expectedSize = hftBatches.flat().reduce(
      (sum, row) => sum + row.size, 0n,
    );
    const [[hftCount, hftDistinct, hftSize]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT event_id), SUM(size) FROM hft_ticks',
      { namespace },
    );
    assert.deepEqual([hftCount, hftDistinct, hftSize], [
      BigInt(hftRows), BigInt(hftRows), expectedSize,
    ]);

    let scannedExamples = 0;
    let scannedTokens = 0n;
    const scanStarted = performance.now();
    for await (const row of catalog.scan(corpusTable, {
      columns: ['example_id', 'split', 'token_count'],
    })) {
      scannedExamples += 1;
      scannedTokens += row.token_count;
    }
    const scanElapsed = performance.now() - scanStarted;
    assert.equal(scannedExamples, modelRows);
    const expectedTokens = modelBatches.flat().reduce((sum, row) =>
      sum + row.token_count, 0n);
    assert.equal(scannedTokens, expectedTokens);
    metrics.push(metric(
      'projected Iceberg training-corpus scan', modelRows, scanElapsed,
    ));

    const hftQuery = async () => lake.rows(
      'SELECT venue, COUNT(*), SUM(size) FROM hft_ticks ' +
        'GROUP BY venue ORDER BY venue',
      { namespace },
    );
    const hftQuerySamples = await repeatedQuerySamples(12, hftQuery);
    const modelQuery = async () => lake.rows(
      'SELECT split, tokenizer_version, COUNT(*), SUM(token_count) ' +
        'FROM training_corpus GROUP BY split, tokenizer_version ' +
        'ORDER BY split, tokenizer_version',
      { namespace },
    );
    const modelQuerySamples = await repeatedQuerySamples(12, modelQuery);
    metrics.push({
      name: 'HFT venue aggregate SQL latency',
      ...latencySummary(hftQuerySamples),
    });
    metrics.push({
      name: 'model split/tokenizer aggregate SQL latency',
      ...latencySummary(modelQuerySamples),
    });

    const deltaPath = join(lake.directory, 'delta', 'hft-bulk');
    const deltaSchema = deltaHftSchema();
    const deltaRows = Array.from({ length: config.deltaRows }, (_, index) => ({
      event_id: BigInt(index),
      venue: venues[index % venues.length],
      symbol: symbols[index % symbols.length],
      event_time_ns: 1_760_000_000_000_000_000n + BigInt(index) * 1_000n,
      price: `200.${String(index % 1_000_000).padStart(6, '0')}`,
      size: BigInt(index % 10_000 + 1),
    }));
    let deltaTable = await createDeltaTable(deltaPath, deltaSchema);
    const deltaStarted = performance.now();
    deltaTable = await deltaTable.append(deltaRows, {
      transaction: { appId: 'lakehouse-perf-bulk', version: 1n },
    });
    const deltaElapsed = performance.now() - deltaStarted;
    assert.equal((await deltaTable.read()).length, config.deltaRows);
    metrics.push(metric(
      'Delta transactional bulk append', config.deltaRows, deltaElapsed,
    ));

    const replayStarted = performance.now();
    const replayedDelta = await (await openDeltaTable(deltaPath)).append(
      deltaRows,
      { transaction: { appId: 'lakehouse-perf-bulk', version: 1n } },
    );
    const deltaReplayElapsed = performance.now() - replayStarted;
    assert.equal(replayedDelta.version, deltaTable.version);
    assert.equal((await replayedDelta.read()).length, config.deltaRows);
    metrics.push({
      name: 'Delta idempotent replay verification',
      replay_records: config.deltaRows,
      elapsed_ms: Number(deltaReplayElapsed.toFixed(2)),
      records_checked_per_second: throughput(
        config.deltaRows, deltaReplayElapsed,
      ),
      duplicate_rows: 0,
    });

    const kafkaSource = {
      topic: 'hft-market-events',
      groupId: 'lakehouse-performance',
      topicIdentity: 'hft-market-events-generation-1',
    };
    const kafkaIceberg = { namespace, name: 'kafka_hft_ticks' };
    const kafkaIcebergSchema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'topic_id', required: true, type: 'string' },
        { id: 2, name: 'kafka_partition', required: true, type: 'int' },
        { id: 3, name: 'kafka_offset', required: true, type: 'long' },
        { id: 4, name: 'event_id', required: true, type: 'long' },
        { id: 5, name: 'venue', required: true, type: 'string' },
        { id: 6, name: 'symbol', required: true, type: 'string' },
        { id: 7, name: 'event_time_ns', required: true, type: 'long' },
        { id: 8, name: 'price', required: true, type: 'decimal(18,6)' },
        { id: 9, name: 'size', required: true, type: 'long' },
      ],
    };
    const kafkaDeltaSchema = {
      type: 'struct',
      fields: [
        { name: 'topic_id', type: 'string', nullable: false, metadata: {} },
        {
          name: 'kafka_partition', type: 'integer', nullable: false,
          metadata: {},
        },
        { name: 'kafka_offset', type: 'long', nullable: false, metadata: {} },
        { name: 'event_id', type: 'long', nullable: false, metadata: {} },
        { name: 'venue', type: 'string', nullable: false, metadata: {} },
        { name: 'symbol', type: 'string', nullable: false, metadata: {} },
        { name: 'event_time_ns', type: 'long', nullable: false, metadata: {} },
        { name: 'price', type: 'decimal(18,6)', nullable: false, metadata: {} },
        { name: 'size', type: 'long', nullable: false, metadata: {} },
      ],
    };
    await catalog.createTable(
      kafkaIceberg, kafkaIcebergSchema, { formatVersion: 2 },
    );
    const kafkaDeltaPath = join(lake.directory, 'delta', 'kafka-hft-ticks');
    const kafkaDeltaTable = await createDeltaTable(
      kafkaDeltaPath, kafkaDeltaSchema,
    );
    const kafkaBatch = [];
    const offsetBase = 2n ** 53n + 100_000n;
    for (let index = 0; index < config.kafkaRecordsPerPartition; index += 1) {
      for (
        let partition = 0;
        partition < config.kafkaPartitions;
        partition += 1
      ) {
        const eventId = BigInt(
          partition * config.kafkaRecordsPerPartition + index,
        );
        const offset = offsetBase + BigInt(partition) * 10_000_000n +
          BigInt(index * 2);
        const value = hftBatch(partition, 1, index)[0];
        kafkaBatch.push({
          topic: kafkaSource.topic,
          partition,
          offset,
          key: `${partition}:${offset}`,
          value: {
            eventId,
            venue: value.venue,
            symbol: value.symbol,
            eventTimeNs: value.event_time,
            price: value.price,
            size: value.size,
          },
        });
        if (index % 1_000 === 0) {
          kafkaBatch.push({ ...kafkaBatch.at(-1) });
        }
      }
    }
    const mapEvent = (record, resolved) => ({
      topic_id: resolved.topicIdentity,
      kafka_partition: record.partition,
      kafka_offset: BigInt(record.offset),
      event_id: BigInt(record.value.eventId),
      venue: record.value.venue,
      symbol: record.value.symbol,
      event_time_ns: record.value.eventTimeNs,
      price: record.value.price,
      size: BigInt(record.value.size),
    });
    const fanout = new KafkaLakehouseSink(kafkaSource, [
      {
        adapter: new IcebergSinkAdapter(
          await lake.connect(), kafkaIceberg, kafkaSource,
        ),
        mapRecord: mapEvent,
      },
      {
        adapter: new DeltaSinkAdapter(kafkaDeltaTable, kafkaSource),
        mapRecord: mapEvent,
      },
    ], 4n);
    const kafkaRows = config.kafkaPartitions * config.kafkaRecordsPerPartition;
    const fanoutStarted = performance.now();
    const fanoutResult = await fanout.processBatch(kafkaBatch);
    const fanoutElapsed = performance.now() - fanoutStarted;
    assert.equal(fanoutResult.statuses.get('iceberg').insertedRows, kafkaRows);
    assert.equal(fanoutResult.statuses.get('delta').insertedRows, kafkaRows);
    assertFanoutOffsets(
      fanoutResult.safeOffsets,
      config.kafkaPartitions,
      config.kafkaRecordsPerPartition,
      offsetBase,
    );
    metrics.push(metric(
      'Kafka to Iceberg + Delta initial fanout', kafkaRows, fanoutElapsed,
    ));

    const restarted = new KafkaLakehouseSink(kafkaSource, [
      {
        adapter: new IcebergSinkAdapter(
          await lake.connect(), kafkaIceberg, kafkaSource,
        ),
        mapRecord: mapEvent,
      },
      {
        adapter: new DeltaSinkAdapter(
          await openDeltaTable(kafkaDeltaPath), kafkaSource,
        ),
        mapRecord: mapEvent,
      },
    ], 4n);
    const kafkaReplayStarted = performance.now();
    const kafkaReplay = await restarted.processBatch(kafkaBatch);
    const kafkaReplayElapsed = performance.now() - kafkaReplayStarted;
    assert.equal(kafkaReplay.statuses.get('iceberg').insertedRows, 0);
    assert.equal(kafkaReplay.statuses.get('delta').insertedRows, 0);
    assert.equal(
      (await Array.fromAsync((await openDeltaTable(kafkaDeltaPath)).scan()))
        .length,
      kafkaRows,
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), COUNT(DISTINCT kafka_offset) ' +
          'FROM kafka_hft_ticks',
        { namespace },
      ),
      [[BigInt(kafkaRows), BigInt(kafkaRows)]],
    );
    metrics.push({
      name: 'Kafka dual-sink replay verification after adapter reconstruction',
      replay_records: kafkaRows,
      elapsed_ms: Number(kafkaReplayElapsed.toFixed(2)),
      records_checked_per_second: throughput(kafkaRows, kafkaReplayElapsed),
      duplicate_rows: 0,
    });

    loopDelay.disable();
    const cpu = process.cpuUsage(cpuAtStart);
    const elapsed = performance.now() - started;
    const delayPercentile = (fraction) => Number(
      (loopDelay.percentile(fraction * 100) / 1_000_000).toFixed(2),
    );
    const report = {
      result: 'PASS: all row counts, exact totals, and replay checks matched',
      environment: {
        node: process.version,
        platform: `${platform()} ${release()}`,
        architecture: process.arch,
        logical_cpus: availableParallelism?.() ?? cpus().length,
        total_memory_gib: Number((totalmem() / 1024 ** 3).toFixed(1)),
      },
      config,
      workload_totals: {
        hft_rows: hftRows,
        model_examples: modelRows,
        model_text_bytes: modelBatches.flat().reduce(
          (total, row) => total + Buffer.byteLength(row.prompt_text) +
            Buffer.byteLength(row.completion_hash),
          0,
        ),
        delta_rows: config.deltaRows,
        kafka_unique_records: kafkaRows,
        kafka_duplicate_deliveries: kafkaBatch.length - kafkaRows,
      },
      metrics,
      process: {
        elapsed_seconds: Number((elapsed / 1_000).toFixed(2)),
        cpu_user_seconds: Number((cpu.user / 1_000_000).toFixed(2)),
        cpu_system_seconds: Number((cpu.system / 1_000_000).toFixed(2)),
        rss_start_mib: Number((rssAtStart / 1024 ** 2).toFixed(1)),
        rss_end_mib: Number((process.memoryUsage().rss / 1024 ** 2).toFixed(1)),
        event_loop_delay_p95_ms: delayPercentile(0.95),
        event_loop_delay_p99_ms: delayPercentile(0.99),
      },
      note: 'Measurements are descriptive; no machine-specific latency ' +
        'threshold is assumed.',
    };
    process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  } finally {
    loopDelay.disable();
    for (const cleanup of cleanups.reverse()) {
      await cleanup();
    }
  }
}

function assertFanoutOffsets(
  offsets, partitionCount, recordsPerPartition, offsetBase,
) {
  assert.equal(offsets.size, partitionCount);
  for (let partition = 0; partition < partitionCount; partition += 1) {
    const expected = offsetBase + BigInt(partition) * 10_000_000n +
      BigInt((recordsPerPartition - 1) * 2 + 1);
    assert.equal(offsets.get(partition), expected);
  }
}

run().catch((error) => {
  process.stderr.write(`${error.stack ?? error}\n`);
  process.exitCode = 1;
});
