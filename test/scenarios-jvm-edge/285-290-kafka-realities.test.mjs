import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import {
  FakeKafkaJsConsumer,
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  Topic,
  bronzeSchema,
  collect,
  envelopeFields,
  head,
  icebergSink,
  metadataOf,
  pointer,
  rejectsWithCode,
  runKafkaJsSink,
  scalar,
  snapshotSummaries,
  startLakehouse,
  withEnvelope,
} from './edge.mjs';

// Kafka habits from Connect and Flink shops that the JVM tooling quietly
// handled: Schema Registry framing, binary keys and repeated headers,
// tombstones, broken producer clocks, filtering transforms, several pods
// sharing one table, table write properties, and transactional producers.

// A tiny Avro datum codec, the way the engineer wrote it.

function zigzag(value) {
  const bits = BigInt.asUintN(64, (value << 1n) ^ (value >> 63n));
  const bytes = [];
  let rest = bits;
  do {
    let byte = Number(rest & 0x7fn);
    rest >>= 7n;
    if (rest) {byte |= 0x80;}
    bytes.push(byte);
  } while (rest);
  return bytes;
}

function unscaledBytes(unscaled) {
  // Minimal big-endian two's complement, as Java's BigInteger.toByteArray.
  const hex = BigInt.asUintN(128, unscaled).toString(16).padStart(32, '0');
  let bytes = Buffer.from(hex, 'hex');
  const sign = unscaled < 0n ? 0xff : 0x00;
  while (bytes.length > 1 && bytes[0] === sign &&
    ((bytes[1] & 0x80) === (sign & 0x80))) {
    bytes = bytes.subarray(1);
  }
  return [...bytes];
}

function encodeAvro(schema, value) {
  const out = [];
  const write = (type, item) => {
    if (Array.isArray(type)) {
      const branch = item === null ? 0 : 1;
      out.push(...zigzag(BigInt(branch)));
      if (branch) {write(type[1], item);}
      return;
    }
    switch (type) {
      case 'long': out.push(...zigzag(BigInt(item))); return;
      case 'string': {
        const bytes = Buffer.from(item, 'utf8');
        out.push(...zigzag(BigInt(bytes.length)), ...bytes);
        return;
      }
      case 'decimal': {
        const bytes = unscaledBytes(item);
        out.push(...zigzag(BigInt(bytes.length)), ...bytes);
        return;
      }
      default: throw new Error(`unsupported ${type}`);
    }
  };
  for (const field of schema.fields) {write(field.type, value[field.name]);}
  return Uint8Array.from(out);
}

function decodeAvro(schema, bytes, offset = 0) {
  let position = offset;
  const readLong = () => {
    let shift = 0n;
    let result = 0n;
    for (;;) {
      const byte = bytes[position++];
      if (byte === undefined) {throw new Error('truncated Avro datum');}
      result |= BigInt(byte & 0x7f) << shift;
      if (!(byte & 0x80)) {break;}
      shift += 7n;
    }
    return (result >> 1n) ^ -(result & 1n);
  };
  const read = (type) => {
    if (Array.isArray(type)) {
      return readLong() === 0n ? null : read(type[1]);
    }
    switch (type) {
      case 'long': return readLong();
      case 'string': {
        const length = Number(readLong());
        const text = Buffer.from(bytes.subarray(position, position + length))
          .toString('utf8');
        position += length;
        return text;
      }
      case 'decimal': {
        const length = Number(readLong());
        const slice = bytes.subarray(position, position + length);
        position += length;
        let unscaled = BigInt(`0x${Buffer.from(slice).toString('hex') || '0'}`);
        if (slice.length && slice[0] & 0x80) {
          unscaled -= 1n << BigInt(slice.length * 8);
        }
        return unscaled;
      }
      default: throw new Error(`unsupported ${type}`);
    }
  };
  const value = {};
  for (const field of schema.fields) {value[field.name] = read(field.type);}
  return value;
}

/** Confluent wire format: magic byte 0, a big-endian schema ID, the datum. */
function frame(schemaId, datum) {
  const header = Buffer.alloc(5);
  header.writeUInt8(0, 0);
  header.writeUInt32BE(schemaId, 1);
  return Uint8Array.from([...header, ...datum]);
}

function decimalText(unscaled, scale) {
  const negative = unscaled < 0n;
  const digits = (negative ? -unscaled : unscaled).toString()
    .padStart(scale + 1, '0');
  return `${negative ? '-' : ''}${digits.slice(0, -scale)}.${
    digits.slice(-scale)}`;
}

const orderV1 = {
  fields: [
    { name: 'order_id', type: 'long' },
    { name: 'amount', type: 'decimal' },
    { name: 'placed_at', type: 'long' },
    { name: 'note', type: ['null', 'string'] },
  ],
};
const orderV2 = {
  fields: [...orderV1.fields, { name: 'channel', type: ['null', 'string'] }],
};
const registry = new Map([[1, orderV1], [2, orderV2]]);

test('285 Schema Registry framing, binary keys, headers, and tombstones',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['registry'];
    const sql = { namespace };
    const orders = { namespace, name: 'orders' };
    const dlq = { namespace, name: 'orders_dlq' };
    await catalog.createNamespace(namespace);
    await catalog.createTable(orders, bronzeSchema([
      { name: 'key_bytes', required: false, type: 'binary' },
      { name: 'schema_id', required: false, type: 'int' },
      { name: 'order_id', required: false, type: 'long' },
      { name: 'amount', required: false, type: 'decimal(18,4)' },
      { name: 'placed_at', required: false, type: 'timestamptz' },
      { name: 'note', required: false, type: 'string' },
      { name: 'channel', required: false, type: 'string' },
      { name: 'deleted', required: true, type: 'boolean' },
      { name: 'trace', required: false, type: 'string' },
      { name: 'attempts', required: false, type: 'int' },
    ]));
    await catalog.createTable(dlq, bronzeSchema([
      { name: 'raw', required: false, type: 'binary' },
      { name: 'reason', required: false, type: 'string' },
    ]));
    const topic = new Topic('orders.avro', 'orders-avro-v1', 2);
    const keyOf = (order) => Uint8Array.from([0xff, 0x00, order % 256, 0x80]);
    const produced = [];
    const produce = (partition, order, value, schemaId, headers) => {
      const record = topic.produce(partition, value === null
        ? null
        : frame(schemaId, encodeAvro(registry.get(schemaId) ?? orderV1, value)),
      { key: keyOf(order), headers });
      produced.push(record);
      return record;
    };
    const base = 1_764_633_600_123_456n;
    const amounts = [-1n, 999_999_999_999_999_999n, 0n, 12_345n,
      -999_999_999_999_999_999n, 1n];
    amounts.forEach((unscaled, index) => produce(index % 2, index, {
      order_id: BigInt(index),
      amount: unscaled,
      placed_at: base + BigInt(index),
      note: index % 3 ? `note-${index}` : null,
    }, 1, { traceparent: `00-${index}`, retry: ['1', '2'] }));
    // The producer team upgrades to schema v2 mid-stream.
    produce(0, 6, {
      order_id: 6n, amount: 600n, placed_at: base + 6n, note: null,
      channel: 'web',
    }, 2, { traceparent: '00-6', 'binary-header': Uint8Array.of(0, 1) });
    // A compacted topic deletes order 2 with a tombstone.
    produce(0, 2, null, 0);
    // A stray producer with an unregistered schema ID.
    const poison = topic.produce(1, frame(99, Uint8Array.of(1, 2, 3)),
      { key: keyOf(9) });
    produced.push(poison);
    produce(1, 7, {
      order_id: 7n, amount: 700n, placed_at: base + 7n, note: 'late',
      channel: 'app',
    }, 2);

    const headerText = (value) => (Array.isArray(value) ? value : [value])
      .map((item) => typeof item === 'string'
        ? item
        : Buffer.from(item).toString('utf8'));
    const map = withEnvelope((record) => {
      const key = record.key;
      if (record.value === null) {
        return {
          key_bytes: key, schema_id: null, order_id: null, amount: null,
          placed_at: null, note: null, channel: null, deleted: true,
          trace: null, attempts: null,
        };
      }
      const bytes = record.value;
      assert.equal(bytes[0], 0, 'Confluent magic byte');
      const schemaId = Buffer.from(bytes.subarray(1, 5)).readUInt32BE(0);
      const writer = registry.get(schemaId);
      if (!writer) {
        throw new Error(`unknown schema ID ${schemaId}`);
      }
      const value = decodeAvro(writer, bytes, 5);
      return {
        key_bytes: key,
        schema_id: schemaId,
        order_id: value.order_id,
        amount: decimalText(value.amount, 4),
        placed_at: value.placed_at,
        note: value.note,
        channel: value.channel ?? null,
        deleted: false,
        trace: record.headers?.traceparent === undefined
          ? null
          : headerText(record.headers.traceparent).join(','),
        attempts: record.headers?.retry === undefined
          ? null
          : headerText(record.headers.retry).length,
      };
    });
    const quarantine = async ({ records, failures }) => {
      const reasons = new Map(failures.map(({ record, error }) =>
        [`${record?.partition}/${record?.offset}`, error.message]));
      await catalog.append(dlq, records.map((record) => ({
        topic_identity: topic.identity,
        kafka_partition: record.partition,
        kafka_offset: BigInt(record.offset),
        raw: record.value,
        reason: reasons.get(`${record.partition}/${record.offset}`) ?? null,
      })));
      return 'skip';
    };
    const sink = new KafkaLakehouseSink(topic.source(), [{
      adapter: new IcebergSinkAdapter(catalog, orders, topic.source()),
      mapRecord: map,
    }], { writerEpoch: 0n, onPoisonBatch: quarantine });
    // Each partition arrives in small fetches, like KafkaJS eachBatch.
    for (const partition of [0, 1]) {
      const fetched = topic.log.filter((record) =>
        record.partition === partition);
      for (let start = 0; start < fetched.length; start += 2) {
        await sink.processBatch(fetched.slice(start, start + 2));
      }
    }

    // Every offset landed exactly once, in the table or in the DLQ.
    const landed = await lake.rows(
      'SELECT kafka_partition, kafka_offset FROM orders UNION ALL ' +
        'SELECT kafka_partition, kafka_offset FROM orders_dlq ' +
        'ORDER BY 1, 2',
      sql,
    );
    assert.deepEqual(landed, produced
      .map(({ partition, offset }) => [partition, offset])
      .sort(([a, b], [c, d]) => a - c || Number(b - d)));
    // A skipped fetch quarantines its good neighbour too (order 5).
    assert.deepEqual(await lake.rows(
      'SELECT kafka_offset, reason FROM orders_dlq ORDER BY kafka_offset', sql,
    ), [[2n, null], [3n, 'unknown schema ID 99']]);

    // Decimals at the edge of decimal(18,4) keep every digit.
    const partition0 = await lake.rows(
      'SELECT order_id, amount, channel, attempts FROM orders ' +
        'WHERE NOT deleted AND kafka_partition = 0 ORDER BY order_id',
      sql,
    );
    assert.deepEqual(partition0, [
      [0n, '-0.0001', null, 2],
      [2n, '0.0000', null, 2],
      [4n, '-99999999999999.9999', null, 2],
      [6n, '0.0600', 'web', null],
    ]);
    // Microsecond timestamps survive.
    const [[placed]] = await lake.rows(
      'SELECT placed_at FROM orders WHERE order_id = 1', sql,
    );
    assert.match(String(placed), /\.123457/u);

    // Binary keys work as parameters and as window partitions, and the
    // compacted-topic view hides the tombstoned order.
    assert.deepEqual(await lake.rows(
      'SELECT order_id FROM orders WHERE key_bytes = $1 AND NOT deleted',
      { ...sql, parameters: [{
        $type: 'binary', base64: Buffer.from(keyOf(3)).toString('base64'),
      }] },
    ), [[3n]]);
    const current = await lake.rows(
      'SELECT order_id FROM (SELECT order_id, deleted, ROW_NUMBER() OVER (' +
        'PARTITION BY key_bytes ORDER BY kafka_partition, kafka_offset DESC' +
        ') AS rn FROM orders) latest WHERE rn = 1 AND NOT deleted ' +
        'ORDER BY order_id',
      sql,
    );
    assert.deepEqual(current.map(([order]) => order),
      [0n, 1n, 3n, 4n, 6n, 7n]);
    const scanned = (await collect(catalog.scan(orders)))
      .filter((row) => row.order_id === 3n);
    assert.deepEqual([...scanned[0].key_bytes], [...keyOf(3)]);
    lake.assertNoServerErrors();
  });

test('286 producer clocks from hell under hours() partitioning', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['clocks'];
  const sql = { namespace };
  const id = { namespace, name: 'events' };
  await lake.execute('CREATE NAMESPACE clocks');
  await lake.execute(
    'CREATE TABLE clocks.events (topic_identity STRING NOT NULL, ' +
      'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
      'kafka_ts TIMESTAMPTZ, label STRING) PARTITIONED BY (hours(kafka_ts))',
    sql,
  );
  const topic = new Topic('sensors', 'sensors-v1', 1);
  const stamps = [
    ['legacy-v0-message', '-1'],
    ['epoch', '0'],
    ['day-before-epoch', '-86400001'],
    ['normal-a', '1764633600000'],
    ['normal-b', '1764637200000'],
    ['clock-reset-2286', '9999999999999'],
    ['micros-as-millis', '1764633600000000'],
    ['normal-c', '1764640800000'],
  ];
  for (const [label, timestamp] of stamps) {
    topic.produce(0, label, { timestamp });
  }
  const map = withEnvelope((record) => ({
    kafka_ts: new Date(Number(record.timestamp)),
    label: record.value,
  }));
  await icebergSink(catalog, id, topic.source(), map).sink
    .processBatch(topic.log);

  // Ordering across 1969, 2026, 2286, and year 57,888.
  assert.deepEqual((await lake.rows(
    'SELECT label FROM events ORDER BY kafka_ts', sql,
  )).map(([label]) => label), [
    'day-before-epoch', 'legacy-v0-message', 'epoch', 'normal-a', 'normal-b',
    'normal-c', 'clock-reset-2286', 'micros-as-millis',
  ]);
  assert.deepEqual(await lake.rows(
    "SELECT EXTRACT(YEAR FROM kafka_ts) FROM events WHERE label IN " +
      "('legacy-v0-message', 'clock-reset-2286', 'micros-as-millis') " +
      'ORDER BY kafka_ts',
    sql,
  ), [[1969], [2286], [new Date(1_764_633_600_000_000).getUTCFullYear()]]);

  // hours() floors below zero, exactly as Java's transform does.
  // The partitions table returns Java's field names as a JSON string.
  const hours = (await lake.rows('SELECT partition FROM events.partitions',
    sql)).map(([partition]) => JSON.parse(partition).kafka_ts_hour)
    .sort((a, b) => a - b);
  const expectedHours = stamps.map(([, stamp]) =>
    Math.floor(Number(stamp) / 3_600_000));
  assert.deepEqual(hours, [...new Set(expectedHours)].sort((a, b) => a - b));

  // A freshness probe that trusts max(kafka_ts) is fooled; a bounded one
  // is not.
  assert.deepEqual(await lake.rows(
    'SELECT label FROM events WHERE kafka_ts = (SELECT MAX(kafka_ts) ' +
      "FROM events WHERE kafka_ts < TIMESTAMP '2100-01-01T00:00:00Z')",
    sql,
  ), [['normal-c']]);

  // Quarantine the future: whole partitions drop without delete files.
  await lake.execute(
    "DELETE FROM events WHERE kafka_ts >= TIMESTAMP '2100-01-01T00:00:00Z'",
    sql,
  );
  const [summary] = (await snapshotSummaries(catalog, id)).slice(-1);
  assert.equal(summary.operation, 'delete');
  assert.equal(summary.summary['deleted-data-files'], '2');
  assert.equal(summary.summary['added-delete-files'], undefined);
  // Retention on pre-1970 garbage prunes on the hour partitions too.
  await lake.execute(
    "DELETE FROM events WHERE kafka_ts < TIMESTAMP '1970-01-01T00:00:00Z'",
    sql,
  );
  assert.deepEqual((await lake.rows(
    'SELECT label FROM events ORDER BY kafka_ts', sql,
  )).map(([label]) => label), ['epoch', 'normal-a', 'normal-b', 'normal-c']);
  // The in-process session agrees with the server.
  const session = lake.clientSql(await lake.connect(), namespace);
  const local = await session.query(
    'SELECT COUNT(*) FROM events WHERE kafka_ts >= ' +
      "TIMESTAMP '2025-12-02T00:00:00Z'",
  );
  assert.deepEqual(local.rows.map((row) => Object.values(row)
    .map(Number)), [[3]]);
  lake.assertNoServerErrors();
});

test('287 filtering records the way a Connect SMT would', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['smt'];
  const sql = { namespace };
  const id = { namespace, name: 'device_events' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, bronzeSchema([
    { name: 'device', required: true, type: 'string' },
    { name: 'reading', required: true, type: 'double' },
  ]));
  const topic = new Topic('devices', 'devices-v1', 1);
  for (let index = 0; index < 30; index += 1) {
    const heartbeat = index % 3 !== 0 || index >= 25;
    topic.produce(0, JSON.stringify(heartbeat
      ? { type: 'heartbeat' }
      : { type: 'reading', device: `d${index}`, value: index / 10 }));
  }
  const real = (record) => JSON.parse(record.value).type === 'reading';
  const map = withEnvelope((record) => {
    const body = JSON.parse(record.value);
    return { device: body.device, reading: body.value };
  });

  // The coordinator API lets the engineer drop heartbeats before the sink.
  const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
  const result = await sink().processBatch(topic.log.filter(real));
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM device_events', sql),
    9);
  // The sink never saw offsets 25-29, so it cannot vouch for them.
  assert.equal(result.safeOffsets.get(0), 25n);
  // A restart that re-reads the heartbeat tail writes no empty snapshot.
  const before = await pointer(catalog, id);
  await sink().processBatch(topic.log.filter(real));
  assert.equal(await pointer(catalog, id), before);

  // Under the KafkaJS runner the mapper is the only hook. Returning nothing
  // for a heartbeat fails loudly and writes nothing.
  const strict = withEnvelope((record) => {
    const body = JSON.parse(record.value);
    return body.type === 'reading'
      ? { device: body.device, reading: body.value }
      : null;
  });
  const fresh = { namespace, name: 'device_events_runner' };
  await catalog.createTable(fresh, bronzeSchema([
    { name: 'device', required: true, type: 'string' },
    { name: 'reading', required: true, type: 'double' },
  ]));
  const kafkaTopic = { name: topic.name, partitionCount: 1 };
  const consumer = new FakeKafkaJsConsumer(kafkaTopic, topic.log);
  await assert.rejects(runKafkaJsSink(consumer,
    icebergSink(catalog, fresh, topic.source(), (record, resolved) => {
      const row = strict(record, resolved);
      return row.device === undefined ? null : row;
    }).sink,
    { maxBatchWaitMs: 0 }));
  assert.ok([undefined, null, -1n].includes(await head(catalog, fresh)),
    'the runner wrote a snapshot');
  assert.deepEqual(consumer.commitCalls, []);

  await t.test('287b a mapper can drop a record and still advance', async () => {
    const skipping = { namespace, name: 'device_events_skip' };
    await catalog.createTable(skipping, bronzeSchema([
      { name: 'device', required: true, type: 'string' },
      { name: 'reading', required: true, type: 'double' },
    ]));
    const runner = new FakeKafkaJsConsumer(kafkaTopic, topic.log);
    await runKafkaJsSink(runner, icebergSink(catalog, skipping,
      topic.source(), (record, resolved) => (real(record)
        ? map(record, resolved)
        : undefined)).sink, { maxBatchWaitMs: 0 });
    assert.equal(await scalar(lake,
      'SELECT COUNT(*) FROM device_events_skip', sql), 9);
    assert.equal(runner.groupOffsets[0], 30n);
  });
  lake.assertNoServerErrors();
});

test('288 two pods own disjoint partitions of one table', async (t) => {
  const lake = await startLakehouse(t);
  const namespace = ['pods'];
  const sql = { namespace };
  const id = { namespace, name: 'clicks' };
  const admin = await lake.connect();
  await admin.createNamespace(namespace);
  await admin.createTable(id, bronzeSchema([
    { name: 'user_id', required: true, type: 'long' },
  ]));
  const topic = new Topic('clicks', 'clicks-v1', 4);
  const map = withEnvelope((record) => ({ user_id: BigInt(record.value) }));
  const pod = async () => {
    const client = await lake.connect();
    return new KafkaLakehouseSink(topic.source(), [{
      adapter: new IcebergSinkAdapter(client, id, topic.source(),
        { conflictRetries: 60, name: 'clicks' }),
      mapRecord: map,
    }], 0n);
  };
  const podA = await pod();
  const podB = await pod();
  for (let round = 0; round < 6; round += 1) {
    const records = Array.from({ length: 16 }, (_, index) =>
      topic.produce(index % 4, String(round * 100 + index)));
    await Promise.all([
      podA.processBatch(records.filter(({ partition }) => partition < 2)),
      podB.processBatch(records.filter(({ partition }) => partition >= 2)),
    ]);
  }
  assert.deepEqual(await lake.rows(
    'SELECT kafka_partition, COUNT(*), COUNT(DISTINCT kafka_offset), ' +
      'MAX(kafka_offset) FROM clicks GROUP BY kafka_partition ' +
      'ORDER BY kafka_partition',
    sql,
  ), [0, 1, 2, 3].map((partition) => [partition, 24n, 24n, 23n]));

  // Pod B is evicted; pod A gets every partition and redelivery from the
  // committed group offsets must not duplicate pod B's work.
  const survivor = await pod();
  await survivor.processBatch(topic.log);
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM clicks', sql), 96);
  const late = Array.from({ length: 8 }, (_, index) =>
    topic.produce(index % 4, String(9_000 + index)));
  await survivor.processBatch(late);
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
      'FROM clicks',
    sql,
  ), [[104n, 104n]]);
  lake.assertNoServerErrors();
});

test('289 the sink honors table write properties', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['props'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const topic = new Topic('logs', 'logs-v1', 1);
  // Unique prefixes defeat dictionary and prefix encodings, so only the
  // compression codec can shrink the repetitive tail.
  for (let index = 0; index < 400; index += 1) {
    const prefix = createHash('sha256').update(String(index)).digest('hex');
    topic.produce(0, `${prefix} ${'INFO request served '.repeat(20)}`);
  }
  const map = withEnvelope((record) => ({ line: record.value }));
  const variants = [
    ['parquet_zstd', { 'write.parquet.compression-codec': 'zstd' }, 'PARQUET'],
    ['parquet_gzip', { 'write.parquet.compression-codec': 'gzip' }, 'PARQUET'],
    ['parquet_plain',
      { 'write.parquet.compression-codec': 'uncompressed' }, 'PARQUET'],
    ['avro_table', { 'write.format.default': 'avro' }, 'AVRO'],
    ['orc_table', { 'write.format.default': 'orc' }, 'ORC'],
  ];
  const sizes = new Map();
  for (const [name, properties, format] of variants) {
    const id = { namespace, name };
    await catalog.createTable(id, bronzeSchema([
      { name: 'line', required: true, type: 'string' },
    ]), { properties });
    const { sink } = icebergSink(catalog, id, topic.source(), map);
    await sink.processBatch(topic.log.slice(0, 200));
    await sink.processBatch(topic.log.slice(200));
    const files = await lake.rows(
      `SELECT file_format, file_size_in_bytes FROM ${name}.files`, sql,
    );
    assert.deepEqual([...new Set(files.map(([kind]) => kind))], [format],
      name);
    sizes.set(name, files.reduce((total, [, size]) => total + Number(size), 0));
    assert.deepEqual(await lake.rows(
      `SELECT COUNT(*), COUNT(DISTINCT line) FROM ${name}`, sql,
    ), [[400n, 400n]], name);
    // Compaction keeps the table's format.
    await lake.execute(`CALL system.rewrite_data_files(table => 'props.${
      name}', rewrite_all => TRUE)`, sql);
    assert.deepEqual(await lake.rows(
      `SELECT DISTINCT file_format FROM ${name}.files`, sql,
    ), [[format]], `${name} after compaction`);
  }
  // The codec property is not decorative: repetitive logs shrink.
  assert.ok(sizes.get('parquet_zstd') * 3 < sizes.get('parquet_plain'),
    `zstd ${sizes.get('parquet_zstd')} vs plain ${sizes.get('parquet_plain')}`);
  assert.ok(sizes.get('parquet_gzip') * 3 < sizes.get('parquet_plain'));

  // Java writes gzip metadata when asked; whatever the writer, the
  // pointer must stay loadable by SQL and the client.
  const gz = { namespace, name: 'gz_metadata' };
  await catalog.createTable(gz, bronzeSchema([
    { name: 'line', required: true, type: 'string' },
  ]), { properties: { 'write.metadata.compression-codec': 'gzip' } });
  await icebergSink(catalog, gz, topic.source(), map).sink
    .processBatch(topic.log.slice(0, 10));
  assert.match(await pointer(catalog, gz), /\.gz\.metadata\.json$/u);
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM gz_metadata', sql), 10);
  lake.assertNoServerErrors();
});

test('290 transactional producers leave offset gaps', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['txn'];
  const sql = { namespace };
  const id = { namespace, name: 'payments' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      ...envelopeFields,
      { id: 4, name: 'payment', required: true, type: 'string' },
    ],
  });
  // read_committed delivery: offsets 5 and 15 are commit markers, 6-9 an
  // aborted transaction, 10 its abort marker. Brokers report high = 16.
  const visible = [0, 1, 2, 3, 4, 11, 12, 13, 14];
  const topic = { name: 'payments', partitionCount: 1 };
  const records = (offsets) => offsets.map((offset) => ({
    topic: 'payments', partition: 0, offset: BigInt(offset),
    key: `p-${offset}`, value: `payment-${offset}`,
    timestamp: String(1_764_633_600_000 + offset),
  }));
  const source = {
    topic: 'payments', groupId: 'payments-sink', topicIdentity: 'payments-v1',
  };
  const map = withEnvelope((record) => ({ payment: String(record.value) }));
  const bounds = (high) => async () => [{ partition: 0, low: 0n, high }];
  const first = new FakeKafkaJsConsumer(topic, records(visible));
  await runKafkaJsSink(first, icebergSink(catalog, id, source, map).sink,
    { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(16n) });
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM payments', sql), 9);
  const committed = first.commitCalls.flat()
    .map(({ offset }) => BigInt(offset));
  assert.equal(committed.at(-1), 15n);

  // Restart: the group sits at 15 while the broker says 16. That is a
  // marker, not data loss, so no BROKER_OFFSET_AHEAD alarm and no rewrite.
  const before = await pointer(catalog, id);
  const second = new FakeKafkaJsConsumer(topic, records(visible), [15n]);
  await runKafkaJsSink(second, icebergSink(catalog, id, source, map).sink,
    { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(16n) });
  assert.equal(await pointer(catalog, id), before);

  // The next transaction commits offsets 16-18 with a marker at 19.
  const third = new FakeKafkaJsConsumer(topic,
    records([...visible, 16, 17, 18]), [15n]);
  await runKafkaJsSink(third, icebergSink(catalog, id, source, map).sink,
    { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(20n) });
  assert.deepEqual(await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT kafka_offset), MAX(kafka_offset) ' +
      'FROM payments',
    sql,
  ), [[12n, 12n, 18n]]);

  // A broker whose high watermark moved backwards (a truncated or
  // recreated topic) still fails closed.
  await rejectsWithCode(runKafkaJsSink(
    new FakeKafkaJsConsumer(topic, records([0, 1]), [0n]),
    icebergSink(catalog, id, source, map).sink,
    { maxBatchWaitMs: 0, fetchOffsetBounds: bounds(2n) },
  ), 'OFFSET_REGRESSION');
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM payments', sql), 12);
  assert.ok((await metadataOf(catalog, id)).snapshots.length >= 2);
  lake.assertNoServerErrors();
});
