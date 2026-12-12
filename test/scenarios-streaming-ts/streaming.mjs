// Shared helpers for the opt-in all-TypeScript streaming cases (309-320).
//
// These cases replace the Java streaming platform end to end: a real
// `kafka-platform` KRaft broker instead of Confluent Kafka,
// `flink-typescript` jobs instead of Flink, `lakehouse-kafka` instead of
// Kafka Connect, and this catalog instead of Polaris. They reuse the JVM
// edge-case harness for the catalog side.
//
// KAFKA_PLATFORM_DIST and FLINK_TS_DIST select other sibling builds, like
// ICEBERG_CATALOG_DIST, LAKEHOUSE_KAFKA_TS_DIST, and DELTA_LAKE_TS_DIST.
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

export * from '../scenarios-jvm-edge/edge.mjs';

function siblingDist(variable, name) {
  return process.env[variable]
    ? pathToFileURL(`${resolve(process.env[variable])}/`)
    : new URL(`../../../${name}/dist/`, import.meta.url);
}

export const kafkaPlatform = await import(
  new URL('index.js', siblingDist('KAFKA_PLATFORM_DIST', 'kafka-platform')).href
);
export const flink = await import(
  new URL('index.js', siblingDist('FLINK_TS_DIST', 'flink-typescript')).href
);
export const flinkIceberg = await import(
  new URL('iceberg/index.js',
    siblingDist('FLINK_TS_DIST', 'flink-typescript')).href
);

const {
  KafkaBrokerServer,
  KafkaClient,
  decodeFetchResponseV4,
  decodeListOffsetsResponseV1,
  decodeRecordSetWithPosition,
  encodeFetchRequestV4,
  encodeListOffsetsRequestV1,
  formatKafkaStorage,
  generateKafkaUuid,
} = kafkaPlatform;

const fetchApiKey = 1;
const listOffsetsApiKey = 2;
const textDecoder = new TextDecoder();

export const sleep = (milliseconds) =>
  new Promise((resolveSleep) => setTimeout(resolveSleep, milliseconds));

export function tpKey(topic, partition) {
  return `${topic}:${partition}`;
}

function parseTpKey(key) {
  const index = key.lastIndexOf(':');
  return {
    topic: key.slice(0, index),
    partition: Number(key.slice(index + 1)),
  };
}

async function freePort() {
  return new Promise((resolvePort, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolvePort(port));
    });
  });
}

/**
 * Formats and starts a single-node KRaft broker in this process. The broker
 * keeps its log directory across `restart()`, like a pod that keeps its
 * volume.
 */
export async function startKafka(options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-ts-'));
  const logDirectory = join(root, 'node-1');
  const host = '127.0.0.1';
  const port = await freePort();
  const controllerPort = await freePort();
  await formatKafkaStorage({
    logDirectory,
    clusterId: generateKafkaUuid(),
    nodeId: 1,
    controllerVoters: [{
      nodeId: 1,
      directoryId: generateKafkaUuid(),
      endpoints: [{ name: 'CONTROLLER', host, port: controllerPort }],
      minSupportedKRaftVersion: 0,
      maxSupportedKRaftVersion: 1,
    }],
  });
  let server;
  const clients = new Set();
  const broker = {
    bootstrap: [`${host}:${port}`],
    logDirectory,
    get running() {
      return server !== undefined;
    },
    async start() {
      if (server) {
        return;
      }
      const candidate = new KafkaBrokerServer({
        ...options,
        logDirectory,
        host,
        port,
        nodeId: 1,
      });
      await candidate.start();
      server = candidate;
    },
    async stop() {
      const current = server;
      server = undefined;
      await current?.close();
    },
    async restart() {
      await broker.stop();
      await broker.start();
    },
    async client(extra = {}) {
      const client = new KafkaClient({
        brokers: broker.bootstrap,
        clientId: 'streaming-ts-scenarios',
        ...extra,
      });
      await client.connect();
      clients.add(client);
      return client;
    },
    async close() {
      for (const client of clients) {
        try {
          client.disconnect();
        } catch {
          // Already closed.
        }
      }
      await broker.stop();
      await rm(root, { recursive: true, force: true });
    },
  };
  await broker.start();
  return broker;
}

export async function createTopic(client, name, partitions, configs = {}) {
  const result = await client.createTopics({
    topics: [{
      name,
      numPartitions: partitions,
      replicationFactor: 1,
      configs: Object.entries(configs).map(([key, value]) =>
        ({ name: key, value })),
    }],
  });
  const [topic] = result.topics;
  assert.equal(topic.errorCode, 0, `create ${name}: ${topic.errorMessage}`);
  // Wait until metadata serves every partition.
  const reader = new KafkaPartitionReader(client);
  await reader.partitionsFor([name]);
}

/** Produces in batches and returns the acknowledged record count. */
export async function produceAll(client, topic, messages, batchSize = 200) {
  let acknowledged = 0;
  for (let start = 0; start < messages.length; start += batchSize) {
    await client.send({
      topic, messages: messages.slice(start, start + batchSize),
    });
    acknowledged += Math.min(batchSize, messages.length - start);
  }
  return acknowledged;
}

export class OffsetOutOfRangeError extends Error {
  constructor(key, offset, logStartOffset) {
    super(`Offset ${offset} is out of range for ${key} ` +
      `(log start ${logStartOffset})`);
    this.key = key;
    this.offset = offset;
    this.logStartOffset = logStartOffset;
  }
}

/**
 * Partition-addressed reader on Metadata, ListOffsets v1, and Fetch v4, as
 * Flink's KafkaSource reads: any start offset, no group membership.
 */
export class KafkaPartitionReader {
  constructor(client, options = {}) {
    this.client = client;
    this.isolationLevel = options.isolationLevel ?? 'read_uncommitted';
    this.maxWaitMs = options.maxWaitMs ?? 100;
    this.partitionMaxBytes = options.partitionMaxBytes ?? 1024 * 1024;
    this.rotation = 0;
    this.metadata = undefined;
  }

  async partitionsFor(topics) {
    for (let attempt = 0; ; attempt += 1) {
      this.metadata = await this.client.fetchMetadata(topics);
      const result = [];
      let retry = false;
      for (const name of topics) {
        const topic = this.metadata.topics.find((entry) => entry.name === name);
        if (!topic || topic.errorCode !== 0 || topic.partitions.length === 0) {
          retry = true;
          continue;
        }
        for (const partition of topic.partitions) {
          result.push({ topic: name, partition: partition.partitionIndex });
        }
      }
      if (!retry) {
        return result.sort((a, b) => {
          if (a.topic !== b.topic) {
            return a.topic < b.topic ? -1 : 1;
          }
          return a.partition - b.partition;
        });
      }
      if (attempt >= 100) {
        throw new Error(`Topic metadata unavailable for ${topics}`);
      }
      await sleep(100);
    }
  }

  async leaderFor({ topic, partition }) {
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const metadata = this.metadata && attempt === 0
        ? this.metadata
        : (this.metadata = await this.client.fetchMetadata([topic]));
      const entry = metadata.topics.find(({ name }) => name === topic)
        ?.partitions.find(({ partitionIndex }) => partitionIndex === partition);
      const broker = entry &&
        metadata.brokers.find(({ nodeId }) => nodeId === entry.leaderId);
      if (broker) {
        return broker;
      }
    }
    throw new Error(`No leader for ${tpKey(topic, partition)}`);
  }

  /** -2n = earliest, -1n = latest (high watermark). */
  async listOffsets(partitions, timestamp) {
    const result = new Map();
    for (const tp of partitions) {
      for (let attempt = 0; ; attempt += 1) {
        const broker = await this.leaderFor(tp);
        const { response } = await this.client.requestBrokerWithVersion(
          broker, listOffsetsApiKey, { minimum: 1, maximum: 1 },
          () => encodeListOffsetsRequestV1({
            topic: tp.topic,
            partitions: [{ partitionIndex: tp.partition, timestamp }],
          }),
        );
        const decoded = decodeListOffsetsResponseV1(response.body)[0]
          ?.partitions[0];
        if (decoded?.errorCode === 0) {
          result.set(tpKey(tp.topic, tp.partition), decoded.offset);
          break;
        }
        if (attempt >= 30) {
          throw new Error(`ListOffsets failed for ${tpKey(tp.topic,
            tp.partition)}: ${decoded?.errorCode}`);
        }
        this.metadata = undefined;
        await sleep(100);
      }
    }
    return result;
  }

  /**
   * Fetches once from every partition in `positions` and advances them past
   * returned records, control batches, and aborted data.
   */
  async fetch(positions) {
    const byLeader = new Map();
    const keys = [...positions.keys()];
    const shift = keys.length === 0 ? 0 : this.rotation++ % keys.length;
    for (const key of [...keys.slice(shift), ...keys.slice(0, shift)]) {
      const tp = parseTpKey(key);
      const broker = await this.leaderFor(tp);
      const entry = byLeader.get(broker.nodeId) ?? { broker, tps: [] };
      entry.tps.push(tp);
      byLeader.set(broker.nodeId, entry);
    }
    const records = [];
    const highWatermarks = new Map();
    const responses = await Promise.all([...byLeader.values()]
      .map(async ({ broker, tps }) => {
        const topics = new Map();
        for (const tp of tps) {
          const list = topics.get(tp.topic) ?? [];
          list.push({
            partitionIndex: tp.partition,
            fetchOffset: positions.get(tpKey(tp.topic, tp.partition)),
            maxBytes: this.partitionMaxBytes,
          });
          topics.set(tp.topic, list);
        }
        const { response } = await this.client.requestBrokerWithVersion(
          broker, fetchApiKey, { minimum: 4, maximum: 4 },
          () => encodeFetchRequestV4({
            maxWaitMs: this.maxWaitMs,
            minBytes: 1,
            maxBytes: 50 * 1024 * 1024,
            isolationLevel: this.isolationLevel === 'read_committed' ? 1 : 0,
            topics: [...topics.entries()]
              .map(([name, partitions]) => ({ name, partitions })),
          }),
        );
        return decodeFetchResponseV4(response.body);
      }));
    for (const response of responses) {
      for (const topic of response.topics) {
        for (const partition of topic.partitions) {
          const key = tpKey(topic.name, partition.partitionIndex);
          if (partition.errorCode !== 0) {
            if (partition.errorCode === 1) {
              throw new OffsetOutOfRangeError(key, positions.get(key),
                partition.logStartOffset);
            }
            this.metadata = undefined;
            continue;
          }
          highWatermarks.set(key, partition.highWatermark);
          if (!partition.records || partition.records.byteLength === 0) {
            continue;
          }
          const fetchOffset = positions.get(key);
          const decoded = decodeRecordSetWithPosition(partition.records);
          const aborted = [...(partition.abortedTransactions ?? [])]
            .sort((a, b) => (a.firstOffset < b.firstOffset ? -1 : 1));
          const activeAborts = new Map();
          let nextAborted = 0;
          let recordIndex = 0;
          let position = fetchOffset;
          for (const batch of decoded.batches) {
            const batchEnd = batch.baseOffset +
              BigInt(batch.lastOffsetDelta) + 1n;
            while (nextAborted < aborted.length &&
              aborted[nextAborted].firstOffset <= batch.baseOffset) {
              activeAborts.set(aborted[nextAborted].producerId,
                aborted[nextAborted].firstOffset);
              nextAborted += 1;
            }
            const isAborted = this.isolationLevel === 'read_committed' &&
              batch.isTransactional && activeAborts.has(batch.producerId);
            if (batch.isControlBatch && batch.controlRecordType === 0) {
              activeAborts.delete(batch.producerId);
            }
            while (recordIndex < decoded.records.length &&
              decoded.records[recordIndex].offset < batchEnd) {
              const record = decoded.records[recordIndex];
              recordIndex += 1;
              if (batch.isControlBatch || record.isControlBatch || isAborted ||
                record.offset < fetchOffset) {
                continue;
              }
              records.push({
                topic: topic.name,
                partition: partition.partitionIndex,
                offset: record.offset,
                timestamp: record.timestamp,
                key: record.key,
                value: record.value,
                headers: record.headers,
              });
            }
            if (batchEnd > position) {
              position = batchEnd;
            }
          }
          positions.set(key, position);
        }
      }
    }
    return { records, highWatermarks };
  }
}

export function text(bytes) {
  return bytes === null || bytes === undefined
    ? null
    : textDecoder.decode(bytes);
}

/** Reads every record currently in `topic` up to its end offsets. */
export async function readAll(client, topic, options = {}) {
  const reader = new KafkaPartitionReader(client, options);
  const partitions = await reader.partitionsFor([topic]);
  const starts = await reader.listOffsets(partitions, -2n);
  const ends = await reader.listOffsets(partitions, -1n);
  const positions = new Map(starts);
  const records = [];
  for (let idle = 0; idle < 50;) {
    const active = new Map([...positions]
      .filter(([key, offset]) => offset < ends.get(key)));
    if (active.size === 0) {
      break;
    }
    const batch = await reader.fetch(active);
    for (const [key, offset] of active) {
      positions.set(key, offset);
    }
    records.push(...batch.records);
    idle = batch.records.length === 0 ? idle + 1 : 0;
  }
  return records;
}

/** Broker low and high watermarks, as `kafkaJsOffsetBounds` reports them. */
export function brokerOffsetBounds(client) {
  return async (topic) => {
    const reader = new KafkaPartitionReader(client);
    const partitions = await reader.partitionsFor([topic]);
    const low = await reader.listOffsets(partitions, -2n);
    const high = await reader.listOffsets(partitions, -1n);
    return partitions.map(({ partition }) => ({
      partition,
      low: low.get(tpKey(topic, partition)),
      high: high.get(tpKey(topic, partition)),
    }));
  };
}

/**
 * A KafkaJS-shaped consumer over a real broker, so `runKafkaJsSink` runs
 * unmodified. Group offsets live in `groupOffsets` (a Map the caller keeps
 * across restarts), since the sink's recovery position is its Iceberg
 * checkpoint. The consumer stops once it reaches the end offsets it saw
 * when `run()` started, or when `stopAfterRecords` records were handed out.
 */
export function realKafkaJsConsumer(client, topic, options = {}) {
  const groupOffsets = options.groupOffsets ?? new Map();
  const listeners = new Map();
  const pendingSeeks = new Map();
  const consumer = {
    events: { GROUP_JOIN: 'group_join', CRASH: 'crash' },
    commitCalls: [],
    seekCalls: [],
    delivered: 0,
    groupOffsets,
    async connect() {},
    async subscribe() {},
    on(event, listener) {
      const list = listeners.get(event) ?? [];
      list.push(listener);
      listeners.set(event, list);
      return () => listeners.set(event,
        (listeners.get(event) ?? []).filter((entry) => entry !== listener));
    },
    async run({ eachBatch }) {
      const reader = new KafkaPartitionReader(client, {
        isolationLevel: options.isolationLevel ?? 'read_committed',
        ...(options.partitionMaxBytes !== undefined && {
          partitionMaxBytes: options.partitionMaxBytes,
        }),
      });
      const partitions = await reader.partitionsFor([topic]);
      for (const listener of listeners.get('group_join') ?? []) {
        await listener({ payload: { memberAssignment: {
          [topic]: partitions.map(({ partition }) => partition),
        } } });
      }
      const low = await reader.listOffsets(partitions, -2n);
      const ends = await reader.listOffsets(partitions, -1n);
      const positions = new Map(partitions.map(({ partition }) => {
        const key = tpKey(topic, partition);
        const committed = groupOffsets.get(partition);
        return [key, committed === undefined || committed < low.get(key)
          ? low.get(key)
          : committed];
      }));
      for (let idle = 0; idle < 30;) {
        for (const [partition, seek] of pendingSeeks) {
          positions.set(tpKey(topic, partition), BigInt(seek));
        }
        pendingSeeks.clear();
        const active = new Map([...positions]
          .filter(([key, offset]) => offset < ends.get(key)));
        if (active.size === 0 || (options.stopAfterRecords !== undefined &&
          consumer.delivered >= options.stopAfterRecords)) {
          return;
        }
        const before = new Map(active);
        const { records } = await reader.fetch(active);
        idle = records.length === 0 ? idle + 1 : 0;
        for (const [key, offset] of active) {
          positions.set(key, offset);
        }
        for (const [key] of before) {
          const { partition } = parseTpKey(key);
          const messages = records
            .filter((record) => record.partition === partition)
            .map((record) => ({
              offset: record.offset.toString(),
              key: record.key,
              value: record.value,
              timestamp: record.timestamp.toString(),
              headers: Object.fromEntries(record.headers
                .map(({ key: name, value }) => [name, value ?? undefined])),
            }));
          if (messages.length === 0) {
            continue;
          }
          consumer.delivered += messages.length;
          await eachBatch({
            batch: {
              topic,
              partition,
              fetchedOffset: before.get(key).toString(),
              messages,
            },
            isRunning: () => true,
            isStale: () => false,
            resolveOffset: () => {},
            heartbeat: async () => {},
          });
          if (options.stopAfterRecords !== undefined &&
            consumer.delivered >= options.stopAfterRecords) {
            return;
          }
        }
      }
    },
    commitOffsets(offsets) {
      consumer.commitCalls.push(offsets);
      for (const { partition, offset } of offsets) {
        groupOffsets.set(partition, BigInt(offset));
      }
      return Promise.resolve();
    },
    seek(seek) {
      consumer.seekCalls.push(seek);
      pendingSeeks.set(seek.partition, seek.offset);
    },
    async disconnect() {},
  };
  return consumer;
}

/**
 * A checkpointed, optionally bounded Kafka source for flink-typescript. Its
 * positions live in operator state, so a restored job replays from the last
 * checkpoint instead of from group offsets, as Flink's KafkaSource does.
 */
export function flinkKafkaSource(options) {
  const metrics = { fetches: 0, records: 0, opens: 0, restores: 0 };
  let restored;
  let positions;
  let stops;
  const deserialize = options.deserialize ?? ((record) => record);
  return {
    metrics,
    supportsRestore: true,
    restoreState(state) {
      restored = state;
      if (state) {
        metrics.restores += 1;
      }
    },
    snapshotState() {
      return {
        positions: Object.fromEntries(positions ?? Object.entries(
          restored?.positions ?? {})),
        ...(stops && { stops: Object.fromEntries(stops) }),
      };
    },
    async open(context) {
      metrics.opens += 1;
      const client = new KafkaClient({
        brokers: options.bootstrap, clientId: 'streaming-ts-flink-source',
      });
      const reader = new KafkaPartitionReader(client, {
        isolationLevel: options.isolationLevel ?? 'read_uncommitted',
        maxWaitMs: options.maxWaitMs ?? 50,
      });
      const partitions = await reader.partitionsFor(options.topics);
      const start = context.checkpointingEnabled ? restored : undefined;
      positions = new Map(Object.entries(start?.positions ?? {}));
      const missing = partitions.filter((tp) =>
        !positions.has(tpKey(tp.topic, tp.partition)));
      for (const [key, offset] of await reader.listOffsets(missing, -2n)) {
        positions.set(key, offset);
      }
      // A bounded run reads to the end offsets it sees when it opens, also
      // after a restore, so an upgraded job picks up what arrived meanwhile.
      stops = options.bounded
        ? await reader.listOffsets(partitions, -1n)
        : undefined;
      return (async function* read() {
        try {
          for (;;) {
            context.signal.throwIfAborted();
            const active = new Map([...positions].filter(([key, offset]) =>
              !stops || offset < stops.get(key)));
            if (active.size === 0) {
              return;
            }
            const { records } = await reader.fetch(new Map(active));
            metrics.fetches += 1;
            for (const record of records) {
              const key = tpKey(record.topic, record.partition);
              if (stops && record.offset >= stops.get(key)) {
                continue;
              }
              positions.set(key, record.offset + 1n);
              metrics.records += 1;
              const value = deserialize(record);
              if (value !== undefined) {
                yield value;
              }
            }
            if (records.length === 0 && options.idleSleepMs) {
              await sleep(options.idleSleepMs);
            }
          }
        } finally {
          client.disconnect();
        }
      })();
    },
  };
}

/** Throws once when `condition` first holds, like a crashing operator. */
export function failOnce() {
  const failure = {
    fired: false,
    maybeFail(condition, message) {
      if (!failure.fired && condition) {
        failure.fired = true;
        throw new Error(message);
      }
    },
  };
  return failure;
}
