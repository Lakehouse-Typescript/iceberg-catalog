// Workflow 09: IoT telemetry, the small-files problem, and table statistics.
//
// A fleet gateway flushes sensor readings every five minutes, so the
// readings table (partitioned by reading hour and a device bucket) collects
// a few tiny Parquet files per commit. Some devices have broken clocks: one
// reboots into 1970, one reports a reading a millisecond before the epoch,
// and one drifts five years into the future. The platform team then runs
// the nightly maintenance: plan and compact one hour with the TypeScript
// client, compact the rest with the SQL procedure, rewrite manifests, and
// publish Puffin NDV and partition statistics for the query planner. Every
// partition value is checked against an independent implementation of the
// Iceberg hour and bucket transforms, and query results must be identical
// before and after every rewrite.
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import {
  collect,
  seededRandom,
} from '../workflows/lakehouse.mjs';

const hourMs = 3_600_000;
const minuteMs = 60_000;
const startMs = Date.UTC(2026, 10, 20, 8);
const flushCount = 40;
const flushMinutes = 5;
const bucketCount = 4;
const devices = Array.from({ length: 8 }, (_, index) => BigInt(1_001 + index));
const firmwareRollout = new Map([[1_003n, 14], [1_006n, 22], [1_008n, 30]]);

const readingSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'device_id', required: true, type: 'long' },
    { id: 2, name: 'reading_ts', required: true, type: 'timestamptz' },
    { id: 3, name: 'temp_c', required: false, type: 'double' },
    { id: 4, name: 'humidity_pct', required: false, type: 'int' },
    { id: 5, name: 'firmware', required: false, type: 'string' },
    { id: 6, name: 'battery_mv', required: true, type: 'int' },
  ],
};

const partitionSpec = {
  'spec-id': 0,
  fields: [
    {
      'source-id': 2,
      'field-id': 1000,
      name: 'reading_hour',
      transform: 'hour',
    },
    {
      'source-id': 1,
      'field-id': 1001,
      name: 'device_bucket',
      transform: `bucket[${bucketCount}]`,
    },
  ],
};

/** Iceberg's 32-bit Murmur3 (x86, seed 0) of a long's 8 LE bytes. */
function murmur3Long(value) {
  const view = new DataView(new ArrayBuffer(8));
  view.setBigInt64(0, value, true);
  let hash = 0;
  for (let offset = 0; offset < 8; offset += 4) {
    let block = view.getUint32(offset, true);
    block = Math.imul(block, 0xcc9e2d51);
    block = (block << 15) | (block >>> 17);
    block = Math.imul(block, 0x1b873593);
    hash ^= block;
    hash = (hash << 13) | (hash >>> 19);
    hash = (Math.imul(hash, 5) + 0xe6546b64) | 0;
  }
  hash ^= 8;
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  return hash | 0;
}

function bucketOf(deviceId) {
  return (murmur3Long(deviceId) & 0x7fffffff) % bucketCount;
}

function hourOf(milliseconds) {
  return Math.floor(milliseconds / hourMs);
}

/**
 * Generates forty five-minute gateway flushes with one reading per device
 * per minute, plus three readings from devices with broken clocks.
 */
function generateFlushes() {
  const random = seededRandom(20261120);
  const flushes = [];
  for (let flush = 0; flush < flushCount; flush += 1) {
    const rows = [];
    for (let minute = 0; minute < flushMinutes; minute += 1) {
      const at = startMs + (flush * flushMinutes + minute) * minuteMs;
      for (const device of devices) {
        const upgraded = (firmwareRollout.get(device) ?? flushCount) <= flush;
        rows.push({
          device_id: device,
          reading_ts: new Date(at + random.integer(0, 59) * 1_000),
          temp_c: random.integer(1_800, 2_600) / 100,
          humidity_pct: random.chance(0.02)
            ? null
            : random.integer(30, 70),
          firmware: upgraded ? 'fw-1.5.0' : 'fw-1.4.2',
          battery_mv: random.integer(3_300, 4_200),
        });
      }
    }
    flushes.push(rows);
  }
  const rogue = (device, milliseconds) => ({
    device_id: device,
    reading_ts: new Date(milliseconds),
    temp_c: -40,
    humidity_pct: null,
    firmware: null,
    battery_mv: 2_900,
  });
  // A real-time clock reset to the epoch, a reading one millisecond before
  // the epoch (hour -1), and a clock five years ahead.
  flushes[12].push(rogue(2_001n, 0));
  flushes[19].push(rogue(2_002n, -1));
  flushes[27].push(rogue(2_003n, Date.UTC(2031, 0, 1, 0, 30)));
  return flushes;
}

function partitionKey(row) {
  return `${hourOf(row.reading_ts.getTime())}|${bucketOf(row.device_id)}`;
}

function expectedPartitions(flushes) {
  const partitions = new Map();
  for (const [flush, rows] of flushes.entries()) {
    for (const row of rows) {
      const key = partitionKey(row);
      const entry = partitions.get(key) ?? {
        records: 0n,
        commits: new Set(),
      };
      entry.records += 1n;
      entry.commits.add(flush);
      partitions.set(key, entry);
    }
  }
  return partitions;
}

/**
 * Files left per partition after the first hour is compacted with a
 * two-file threshold and the rest with the default five-file threshold.
 */
function filesAfterCompaction(key, { commits }) {
  const firstHour = key.startsWith(`${hourOf(startMs)}|`);
  const threshold = firstHour ? 2 : 5;
  return commits.size >= threshold ? 1 : commits.size;
}

function stableJson(value) {
  return JSON.stringify(value, (_key, item) =>
    typeof item === 'bigint' ? `${item}n` : item);
}

/** Counts filesystem calls made by the in-process server. */
function countFileSystemCalls() {
  const counter = { calls: 0 };
  for (const name of ['lstat', 'stat', 'realpath', 'open', 'readFile']) {
    const original = fs[name];
    fs[name] = function countedCall(...parameters) {
      counter.calls += 1;
      return original.apply(this, parameters);
    };
  }
  syncBuiltinESMExports();
  return counter;
}

const goldenQuery =
  'SELECT device_id, reading_ts, temp_c, humidity_pct, firmware, ' +
  'battery_mv FROM readings ORDER BY device_id, reading_ts';

export async function runIotSmallFiles(t, {
  startLakehouse,
  reference = false,
}) {
  const fileSystem = reference ? undefined : countFileSystemCalls();
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const flushes = generateFlushes();
  const allRows = flushes.flat();
  const partitions = expectedPartitions(flushes);
  const readings = { namespace: ['iot'], name: 'readings' };
  const sql = { namespace: ['iot'] };
  const ingestSnapshots = [];
  const loadCost = new Map();
  let golden;

  await t.test('check the bucket transform against the spec vector', () => {
    // Iceberg spec appendix B: hash(34L) = 2017239379.
    assert.equal(murmur3Long(34n), 2_017_239_379);
  });

  await t.test('ingest forty five-minute gateway flushes', async () => {
    await catalog.createNamespace(['iot'], { owner: 'fleet-telemetry' });
    await catalog.createTable(readings, readingSchema, {
      formatVersion: 2,
      partitionSpec,
      properties: { 'write.format.default': 'parquet' },
    });
    for (const [flush, rows] of flushes.entries()) {
      const committed = await catalog.append(readings, rows);
      ingestSnapshots.push(committed.metadata['current-snapshot-id']);
      if (flush === 7 || flush === flushCount - 1) {
        const path = '/v1/namespaces/iot/tables/readings';
        assert.equal((await lake.rest('GET', path)).status, 200);
        if (reference) {
          loadCost.set(flush + 1, await medianLoadMs(lake, path));
        } else {
          fileSystem.calls = 0;
          assert.equal((await lake.rest('GET', path)).status, 200);
          loadCost.set(flush + 1, fileSystem.calls);
        }
      }
    }
    const [[rowCount, devicesSeen]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT device_id) FROM readings',
      sql,
    );
    assert.equal(rowCount, BigInt(allRows.length));
    assert.equal(devicesSeen, BigInt(devices.length + 3));
    golden = stableJson(await lake.rows(goldenQuery, sql));
  });

  await t.test('land broken-clock readings in the correct hour partitions', async () => {
    const ingestHours = [hourOf(startMs), hourOf(startMs) + 3];
    const rogue = await lake.rows(
      'SELECT partition.reading_hour, partition.device_bucket, ' +
        `record_count FROM ${reference ? 'iot.' : ''}readings.files ` +
        'WHERE partition.reading_hour < $1 OR partition.reading_hour > $2 ' +
        'ORDER BY 1',
      { ...sql, parameters: ingestHours },
    );
    assert.deepEqual(rogue, [
      [-1, bucketOf(2_002n), 1n],
      [0, bucketOf(2_001n), 1n],
      [hourOf(Date.UTC(2031, 0, 1)), bucketOf(2_003n), 1n],
    ]);
    const [[preEpoch]] = await lake.rows(
      'SELECT COUNT(*) FROM readings ' +
        "WHERE reading_ts < TIMESTAMP '1970-01-01T00:00:00Z'",
      sql,
    );
    assert.equal(preEpoch, 1n);
  });

  await t.test('measure the small-files problem from metadata tables', async () => {
    const expectedFiles = [...partitions.values()].reduce(
      (sum, { commits }) => sum + commits.size,
      0,
    );
    const [[files, records, manifests]] = await lake.rows(
      'SELECT COUNT(*), SUM(record_count), ' +
        `(SELECT COUNT(*) FROM ${reference ? 'iot.' : ''}` +
        'readings.manifests) ' +
        `FROM ${reference ? 'iot.' : ''}readings.files`,
      sql,
    );
    assert.equal(files, BigInt(expectedFiles));
    assert.equal(records, BigInt(allRows.length));
    assert.equal(manifests, BigInt(flushCount));
    assert.ok(files > 100n, `only ${files} files`);

    const actual = await lake.rows(
      `SELECT partition, record_count, file_count FROM ` +
        `${reference ? 'iot.' : ''}readings.partitions`,
      sql,
    );
    assert.equal(actual.length, partitions.size);
    for (const [partition, recordCount, fileCount] of actual) {
      let values;
      if (reference) {
        values = partition?.kind === 'struct' ? partition.fields : partition;
      } else {
        values = JSON.parse(partition);
      }
      const { reading_hour: hour, device_bucket: bucket } = values;
      const expected = partitions.get(`${hour}|${bucket}`);
      assert.ok(expected, `unexpected partition ${partition}`);
      assert.equal(recordCount, expected.records, partition);
      assert.equal(BigInt(fileCount), BigInt(expected.commits.size));
    }
  });

  await t.test('plan and compact the first hour with the TypeScript client', async () => {
    const firstHour = {
      op: 'and',
      predicates: [
        { column: 'reading_ts', op: 'gte', value: new Date(startMs) },
        {
          column: 'reading_ts',
          op: 'lt',
          value: new Date(startMs + hourMs),
        },
      ],
    };
    const selection = { where: firstHour, minInputFiles: 2 };
    const hour = hourOf(startMs);
    const hourPartitions = [...partitions.entries()]
      .filter(([key]) => key.startsWith(`${hour}|`));
    const hourFiles = hourPartitions.reduce(
      (sum, [, { commits }]) => sum + commits.size,
      0,
    );
    const plan = await catalog.planCompaction(readings, { selection });
    assert.equal(plan.snapshotId, ingestSnapshots.at(-1));
    assert.equal(plan.inputFiles, hourFiles);
    assert.equal(plan.groups.length, hourPartitions.length);
    assert.equal(
      plan.groups.reduce((sum, group) => sum + group.paths.length, 0),
      hourFiles,
    );

    await catalog.compact(readings, { selection });
    const [[operation, summary]] = await lake.rows(
      `SELECT operation, summary FROM ${reference ? 'iot.' : ''}` +
        'readings.snapshots ' +
        'ORDER BY committed_at DESC LIMIT 1',
      sql,
    );
    assert.equal(operation, 'replace');
    const values = Object.fromEntries(summary.entries);
    assert.equal(values['deleted-data-files'], String(hourFiles));
    assert.equal(values['added-data-files'], String(hourPartitions.length));
    assert.equal(values['deleted-records'], values['added-records']);
    assert.equal(values['total-records'], String(allRows.length));
    assert.equal(stableJson(await lake.rows(goldenQuery, sql)), golden);
  });

  await t.test('compact the remaining partitions with the SQL procedure', async () => {
    const result = await lake.execute(
      "CALL system.rewrite_data_files(table => 'iot.readings')",
      sql,
    );
    if (reference) {
      assert.equal(result.rows.length, 1);
      assert.equal(result.rows[0][3], 0);
    } else {
      assert.equal(result.kind, 'maintenance');
    }
    const [[files, records]] = await lake.rows(
      `SELECT COUNT(*), SUM(record_count) FROM ` +
        `${reference ? 'iot.' : ''}readings.files`,
      sql,
    );
    // Partitions under the default five-file threshold stay as they are.
    const expected = [...partitions].reduce(
      (sum, [key, entry]) => sum + filesAfterCompaction(key, entry),
      0,
    );
    assert.ok(expected < partitions.size * 2);
    assert.equal(files, BigInt(expected));
    assert.equal(records, BigInt(allRows.length));
    assert.equal(stableJson(await lake.rows(goldenQuery, sql)), golden);
  });

  await t.test('rewrite manifests into one manifest', async () => {
    const [[before]] = await lake.rows(
      `SELECT COUNT(*) FROM ${reference ? 'iot.' : ''}readings.manifests`,
      sql,
    );
    assert.ok(before > 1n);
    await catalog.rewriteManifests(readings);
    const [[after]] = await lake.rows(
      `SELECT COUNT(*) FROM ${reference ? 'iot.' : ''}readings.manifests`,
      sql,
    );
    assert.equal(after, 1n);
    const operations = await lake.rows(
      `SELECT operation FROM ${reference ? 'iot.' : ''}` +
        'readings.snapshots ORDER BY committed_at',
      sql,
    );
    assert.deepEqual(
      operations.map(([operation]) => operation),
      [
        ...Array.from({ length: flushCount }, () => 'append'),
        'replace', 'replace', 'replace',
      ],
    );
    assert.equal(stableJson(await lake.rows(goldenQuery, sql)), golden);
  });

  await t.test('time travel to before compaction reads the same rows', async () => {
    const rows = await lake.rows(
      'SELECT device_id, reading_ts, temp_c, humidity_pct, firmware, ' +
        'battery_mv FROM readings VERSION AS OF $1 ' +
        'ORDER BY device_id, reading_ts',
      { ...sql, parameters: [ingestSnapshots.at(-1)] },
    );
    assert.equal(stableJson(rows), golden);
    const [[halfway]] = await lake.rows(
      'SELECT COUNT(*) FROM readings VERSION AS OF $1',
      { ...sql, parameters: [ingestSnapshots[19]] },
    );
    assert.equal(halfway, BigInt(flushes.slice(0, 20).flat().length));
  });

  await t.test('reconcile hourly fleet health against the generator', async () => {
    const hourly = await lake.rows(
      "SELECT DATE_TRUNC('HOUR', reading_ts) AS hour, COUNT(*), " +
        'SUM(humidity_pct), MIN(battery_mv), MAX(battery_mv), ' +
        'COUNT_IF(firmware = $1) FROM readings ' +
        "WHERE reading_ts >= TIMESTAMP '2026-01-01T00:00:00Z' " +
        "AND reading_ts < TIMESTAMP '2030-01-01T00:00:00Z' " +
        'GROUP BY 1 ORDER BY 1',
      { ...sql, parameters: ['fw-1.5.0'] },
    );
    const expected = new Map();
    for (const row of allRows) {
      const at = row.reading_ts.getTime();
      if (at < Date.UTC(2026, 0, 1) || at >= Date.UTC(2030, 0, 1)) {
        continue;
      }
      const key = hourOf(at);
      const entry = expected.get(key) ?? {
        count: 0n, humidity: 0n, low: Infinity, high: -Infinity, fw: 0n,
      };
      entry.count += 1n;
      entry.humidity += BigInt(row.humidity_pct ?? 0);
      entry.low = Math.min(entry.low, row.battery_mv);
      entry.high = Math.max(entry.high, row.battery_mv);
      entry.fw += row.firmware === 'fw-1.5.0' ? 1n : 0n;
      expected.set(key, entry);
    }
    assert.deepEqual(
      hourly.map(([hour, count, humidity, low, high, fw]) =>
        [hour, count, BigInt(humidity), low, high, fw]),
      [...expected.entries()]
        .sort(([left], [right]) => left - right)
        .map(([hour, entry]) => [
          new Date(hour * hourMs).toISOString().slice(0, 19),
          entry.count,
          entry.humidity,
          entry.low,
          entry.high,
          entry.fw,
        ]),
    );
  });

  await t.test('publish Puffin NDV statistics for the query planner', async () => {
    const response = await catalog.writeDistinctValueStatistics(
      readings,
      [1, 5],
    );
    const snapshotId = response.metadata['current-snapshot-id'];
    const statistics = response.metadata.statistics.find((entry) =>
      entry['snapshot-id'] === snapshotId);
    assert.ok(statistics, 'no statistics file for the current snapshot');
    assert.match(statistics['statistics-path'], /\.puffin$/u);
    const ndv = Object.fromEntries(statistics['blob-metadata'].map(
      (blob) => {
        assert.equal(blob.type, 'apache-datasketches-theta-v1');
        return [blob.fields[0], Number(blob.properties.ndv)];
      },
    ));
    const firmware = new Set(allRows.map((row) => row.firmware)
      .filter((value) => value !== null));
    assert.deepEqual(ndv, { 1: devices.length + 3, 5: firmware.size });
  });

  if (reference) {
    await t.test('compute NDV statistics with the Spark procedure', async () => {
      const [[path]] = await lake.rows(
        "CALL system.compute_table_stats(table => 'iot.readings', " +
          "columns => array('device_id', 'firmware'))",
        sql,
      );
      assert.match(path, /\.stats$|\.puffin$/u);
      const { metadata } = await catalog.loadTableMetadata(readings);
      const statistics = metadata.statistics.find((entry) =>
        entry['statistics-path'] === path);
      assert.ok(statistics, 'Spark statistics file is not registered');
      const firmware = new Set(allRows.map((row) => row.firmware)
        .filter((value) => value !== null));
      const ndv = Object.fromEntries(statistics['blob-metadata'].map(
        (blob) => [blob.fields[0], Number(blob.properties.ndv)],
      ));
      assert.deepEqual(ndv, { 1: devices.length + 3, 5: firmware.size });
    });
  }

  await t.test('estimate distinct devices with APPROX_COUNT_DISTINCT', async () => {
    const [[estimate, exact]] = await lake.rows(
      'SELECT APPROX_COUNT_DISTINCT(device_id), COUNT(DISTINCT device_id) ' +
        'FROM readings',
      sql,
    );
    const error = Number(estimate - exact) / Number(exact);
    assert.ok(Math.abs(error) <= 0.05, `estimate ${estimate} vs ${exact}`);
  });

  await t.test('write and scan partition statistics', async () => {
    const response = await catalog.writePartitionStatistics(readings);
    const snapshotId = response.metadata['current-snapshot-id'];
    assert.ok(response.metadata['partition-statistics'].some((entry) =>
      entry['snapshot-id'] === snapshotId));
    const rows = await collect(catalog.scanPartitionStatistics(readings));
    assert.equal(rows.length, partitions.size);
    for (const row of rows) {
      const key = `${row.partition.reading_hour}|` +
        `${row.partition.device_bucket}`;
      const expected = partitions.get(key);
      assert.ok(expected, `unexpected partition ${key}`);
      assert.equal(row.data_record_count, expected.records, key);
      assert.equal(
        row.data_file_count,
        filesAfterCompaction(key, expected),
        key,
      );
    }
    assert.equal(
      rows.reduce((sum, row) => sum + row.data_record_count, 0n),
      BigInt(allRows.length),
    );
    lake.assertNoServerErrors();
  });

  if (reference) {
    await t.test('compute partition statistics with the Spark procedure', async () => {
      const [[path]] = await lake.rows(
        "CALL system.compute_partition_stats(table => 'iot.readings')",
        sql,
      );
      const { metadata } = await catalog.loadTableMetadata(readings);
      assert.ok(metadata['partition-statistics'].some((entry) =>
        entry['statistics-path'] === path));
      const rows = await collect(catalog.scanPartitionStatistics(readings));
      assert.equal(rows.length, partitions.size);
      assert.equal(
        rows.reduce((sum, row) => sum + row.data_record_count, 0n),
        BigInt(allRows.length),
      );
    });
  }

  await t.test('keep warm table loads independent of history length', (sub) => {
    const early = loadCost.get(8);
    const late = loadCost.get(flushCount);
    if (reference) {
      sub.diagnostic(`median Polaris load: ${early.toFixed(1)} ms at 8 ` +
        `snapshots, ${late.toFixed(1)} ms at ${flushCount}`);
    }
    assert.ok(early > 0 && late > 0);
    if (reference) {
      assert.ok(late <= early * 3 + 25, `${early.toFixed(1)} ms at 8 ` +
        `snapshots, ${late.toFixed(1)} ms at ${flushCount}`);
    } else {
      assert.ok(late <= early * 2, `${early} fs calls at 8 snapshots, ` +
        `${late} at ${flushCount}`);
    }
  });
}

/** Median wall time of several sequential REST table loads. */
async function medianLoadMs(lake, path) {
  const samples = [];
  for (let index = 0; index < 7; index += 1) {
    const started = performance.now();
    assert.equal((await lake.rest('GET', path)).status, 200);
    samples.push(performance.now() - started);
  }
  return samples.sort((left, right) => left - right)[3];
}
