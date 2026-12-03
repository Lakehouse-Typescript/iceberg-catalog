// Shared helpers for the opt-in pipeline workflows (cases 61-90).
//
// These workflows reuse the scenario harness in `../scenarios/lakehouse.mjs`
// (a real SQLite-backed catalog server on a loopback port) and add the pieces
// a streaming data platform needs: deterministic Kafka topics, the real
// `lakehouse-kafka-ts` Iceberg sink bound to the catalog over REST, and a
// catalog server that can be restarted in place on the same database.
//
// Override the Kafka sink build with LAKEHOUSE_KAFKA_TS_DIST, exactly like the
// harness honours ICEBERG_CATALOG_DIST and DELTA_LAKE_TS_DIST.
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  createSQLiteCatalogServer,
  startLakehouse,
} from '../scenarios/lakehouse.mjs';

export * from '../scenarios/lakehouse.mjs';

const kafkaDistRoot = process.env.LAKEHOUSE_KAFKA_TS_DIST
  ? pathToFileURL(`${resolve(process.env.LAKEHOUSE_KAFKA_TS_DIST)}/`)
  : new URL('../../../lakehouse-kafka-ts/dist/', import.meta.url);

export const kafka = await import(new URL('index.js', kafkaDistRoot).href);
export const kafkaCheckpoint = await import(
  new URL('checkpoint.js', kafkaDistRoot).href
);
export const {
  IcebergSinkAdapter,
  KafkaLakehouseError,
  KafkaLakehouseSink,
  SinkFanoutError,
  runKafkaJsSink,
} = kafka;

/** A Kafka topic with per-partition offsets and an incarnation identity. */
export class Topic {
  constructor(name, identity, partitions = 3) {
    this.name = name;
    this.identity = identity;
    this.partitions = partitions;
    this.next = Array.from({ length: partitions }, () => 0n);
    this.log = [];
  }

  /** Appends one record; `offset` may jump forward to model compaction. */
  produce(partition, value, options = {}) {
    const offset = options.offset ?? this.next[partition];
    assert.ok(offset >= this.next[partition], 'offsets never move backwards');
    this.next[partition] = offset + 1n;
    const record = {
      topic: this.name,
      partition,
      offset,
      key: options.key === undefined ? `k-${partition}-${offset}` : options.key,
      value,
      timestamp: String(options.timestamp ?? 1_764_633_600_000n + offset),
      ...(options.headers && { headers: options.headers }),
    };
    this.log.push(record);
    return record;
  }

  /** Produces `count` records round-robin across partitions. */
  burst(count, valueOf) {
    return Array.from({ length: count }, (_, index) => {
      const partition = index % this.partitions;
      return this.produce(partition, valueOf(index, partition));
    });
  }

  /** Deletes and recreates the topic: new identity, offsets restart at 0. */
  recreate(identity) {
    this.identity = identity;
    this.next = this.next.map(() => 0n);
    this.log = [];
  }

  source(groupId = `${this.name}-sink`, extra = {}) {
    return {
      topic: this.name, groupId, topicIdentity: this.identity, ...extra,
    };
  }
}

/** Kafka envelope columns every bronze table in these workflows carries. */
export const envelopeFields = [
  { id: 1, name: 'topic_identity', required: true, type: 'string' },
  { id: 2, name: 'kafka_partition', required: true, type: 'int' },
  { id: 3, name: 'kafka_offset', required: true, type: 'long' },
];

export function bronzeSchema(fields) {
  return {
    type: 'struct',
    'schema-id': 0,
    fields: [
      ...envelopeFields,
      ...fields.map((field, index) => ({ id: 4 + index, ...field })),
    ],
  };
}

/** Wraps a value mapper with the Kafka envelope columns. */
export function withEnvelope(mapValue) {
  return (record, resolved) => ({
    topic_identity: resolved.topicIdentity,
    kafka_partition: record.partition,
    kafka_offset: BigInt(record.offset),
    ...mapValue(record, resolved),
  });
}

/** Builds a coordinator over one real Iceberg sink bound to `identifier`. */
export function icebergSink(
  catalog, identifier, source, mapRecord, options = {},
) {
  const { writerEpoch = 0n, ...adapterOptions } = options;
  const adapter = new IcebergSinkAdapter(
    catalog, identifier, source, adapterOptions,
  );
  return {
    adapter,
    sink: new KafkaLakehouseSink(source, [{ adapter, mapRecord }], writerEpoch),
  };
}

/** Asserts that `promise` rejects with a lakehouse-kafka error code. */
export async function rejectsWithCode(promise, code) {
  await assert.rejects(promise, (error) => {
    const codes = [error?.code];
    for (const status of error?.statuses?.values?.() ?? []) {
      codes.push(status.error?.code);
    }
    assert.ok(
      codes.includes(code),
      `expected ${code}, got ${codes.join(', ')}: ${error?.message}`,
    );
    return true;
  });
}

/** Offsets map as plain `[partition, next]` pairs sorted by partition. */
export function offsetPairs(offsets) {
  return [...offsets].sort(([left], [right]) => left - right);
}

/** Snapshot summaries of the current table, oldest first. */
export async function snapshotSummaries(catalog, identifier) {
  const { metadata } = await catalog.loadTableMetadata(identifier);
  return [...metadata.snapshots]
    .sort((left, right) => Number(
      left['sequence-number'] - right['sequence-number'],
    ))
    .map((snapshot) => ({
      id: snapshot['snapshot-id'],
      parent: snapshot['parent-snapshot-id'],
      operation: snapshot.summary?.operation,
      summary: snapshot.summary ?? {},
    }));
}

/**
 * Retries a plain-fetch call once when a pooled keep-alive socket died with
 * the previous server process, as an HTTP client would after a deploy.
 */
export async function retryDroppedConnection(work) {
  try {
    return await work();
  } catch (error) {
    if (!(error instanceof TypeError) || error.message !== 'fetch failed') {
      throw error;
    }
    return work();
  }
}

/**
 * Starts a lakehouse whose catalog server can be stopped and started again on
 * the same SQLite database, warehouse, and port, as a deploy or crash would.
 */
export async function startRestartableLakehouse(t) {
  let current;
  let port;
  let savedOptions;
  const wrapper = {
    async listen(requestedPort, host) {
      const address = await current.listen(port ?? requestedPort, host);
      port = address.port;
      return address;
    },
    async close() {
      if (current) {
        const closing = current;
        current = undefined;
        await closing.close();
      }
    },
    async restart({ beforeStart } = {}) {
      await wrapper.close();
      await beforeStart?.();
      current = await createSQLiteCatalogServer(savedOptions);
      await current.listen(port, '127.0.0.1');
    },
  };
  const lake = await startLakehouse(t, {
    createServer: async (options) => {
      savedOptions = options;
      current = await createSQLiteCatalogServer(options);
      return wrapper;
    },
  });
  return { lake, restart: wrapper.restart, stop: wrapper.close };
}
