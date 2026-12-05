import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  decodeSqlValue,
  exists,
  farFuture,
  head,
  icebergSink,
  mainLineage,
  normalizeSqlRows,
  snapshotSummaries,
  sqlStatus,
  startLakehouse,
  withEnvelope,
} from './bulletproof.mjs';

// SQL answers Spark would give. Spark and Iceberg Java answered COUNT(*),
// MIN, and MAX correctly even when manifests carried stale metrics, resolved
// `VERSION AS OF` against tags, and wrote files that every Java reader could
// apply deletes to. The engineer now checks that the TypeScript stack keeps
// those answers: metadata fast paths after deletes, tags named like numbers,
// an fsck of what Java's DeleteFileIndex relies on, user columns named like
// metadata columns, dashboards during a commit storm, and top-N answers
// after deletes.

/** Unsigned UTF-8 byte order, the order Spark and Iceberg compare strings. */
function utf8Compare(left, right) {
  return Buffer.compare(Buffer.from(left, 'utf8'), Buffer.from(right, 'utf8'));
}

/** Spark's double order: NaN is larger than every other value. */
function doubleCompare(left, right) {
  if (Number.isNaN(left) || Number.isNaN(right)) {
    return Number(Number.isNaN(left)) - Number(Number.isNaN(right));
  }
  return plainCompare(left, right);
}

function plainCompare(left, right) {
  if (left === right) {
    return 0;
  }
  return left < right ? -1 : 1;
}

function compareFor(value) {
  if (typeof value === 'number') {
    return doubleCompare;
  }
  return typeof value === 'string' ? utf8Compare : plainCompare;
}

function extremum(values, direction) {
  const present = values.filter((value) => value !== null);
  if (!present.length) {
    return null;
  }
  const compare = compareFor(present[0]);
  return present.reduce((best, value) =>
    compare(value, best) * direction > 0 ? value : best);
}

/** Runs a query through the in-process session in the HTTP representation. */
async function localRows(session, query) {
  const result = await session.query(query);
  return normalizeSqlRows(result.rows.map((row) => Object.values(row)));
}

function sqlString(value) {
  return value === null ? 'NULL' : `'${value.replaceAll("'", "''")}'`;
}

function sqlDouble(value) {
  return value === null ? 'NULL' : `CAST('${String(value)}' AS DOUBLE)`;
}

function sqlInstant(value) {
  return value === null ? 'NULL' : `TIMESTAMP '${value}+00:00'`;
}

function sqlDay(value) {
  return value === null ? 'NULL' : `DATE '${value}'`;
}

/** The decoded `at` text of an instant written as `YYYY-MM-DD HH:MM:SS`. */
function decodedInstant(value) {
  return value === null ? null : value.replace(' ', 'T');
}

// Case 339 -----------------------------------------------------------------

const readingDays = ['2026-12-01', '2026-12-02', '2026-12-03'];

function readingRows() {
  const rows = new Map();
  for (let id = 1; id <= 36; id += 1) {
    const hour = String(id % 24).padStart(2, '0');
    rows.set(id, {
      id,
      device: `sensor-${String(id).padStart(3, '0')}`,
      reading: id * 1.25,
      at: `2026-12-0${1 + (id % 3)} ${hour}:15:00`,
      day: readingDays[id % 3],
    });
  }
  const special = {
    4: { device: 'zzzz-high' },
    5: { device: 'zzzz-a' },
    6: { device: '\u{1F600}-ghost' },
    8: { device: 'ｚ-fullwidth' },
    9: { device: null },
    10: { device: 'aaaa-low' },
    11: { device: 'aaaa-lower' },
    12: { reading: Number.NaN },
    13: { reading: 1e308 },
    14: { reading: -1e308 },
    15: { reading: null },
    17: { reading: Number.POSITIVE_INFINITY },
    18: { at: null },
    19: { at: '2286-11-20 17:46:39' },
    20: { at: '1969-12-31 23:59:59' },
    21: { day: null },
  };
  for (const [id, change] of Object.entries(special)) {
    Object.assign(rows.get(Number(id)), change);
  }
  return rows;
}

function readingValues(rows) {
  return rows.map(({ id, device, reading, at, day }) =>
    `(${id}, ${sqlString(device)}, ${sqlDouble(reading)}, ` +
      `${sqlInstant(at)}, ${sqlDay(day)})`).join(', ');
}

const readingAggregates = [
  'COUNT(*)', 'COUNT(device)', 'COUNT(reading)', 'COUNT(at)', 'COUNT(day)',
  'MIN(id)', 'MAX(id)', 'SUM(id)', 'MIN(device)', 'MAX(device)',
  'MIN(reading)', 'MAX(reading)', 'MIN(at)', 'MAX(at)', 'MIN(day)',
  'MAX(day)',
];

function readingOracle(expression, rows) {
  const match = /^(COUNT|MIN|MAX|SUM)\((.+)\)$/u.exec(expression);
  const [, name, column] = match;
  if (name === 'COUNT') {
    return BigInt(column === '*'
      ? rows.length
      : rows.filter((row) => row[column] !== null).length);
  }
  const values = rows.map((row) => row[column]);
  if (name === 'SUM') {
    return values.reduce((sum, value) => sum + value, 0n);
  }
  return extremum(values, name === 'MAX' ? 1 : -1);
}

const readingFilters = [
  ["day = DATE '2026-12-03'", (row) => row.day === '2026-12-03'],
  ["day >= DATE '2026-12-02'", (row) => row.day !== null &&
    row.day >= '2026-12-02'],
  ['day IS NULL', (row) => row.day === null],
  ['id >= 20', (row) => row.id >= 20n],
  ["device LIKE 'zzzz%'", (row) => row.device?.startsWith('zzzz') ?? false],
];

async function readingScan(lake, table, sql, version = '') {
  return (await lake.rows(
    `SELECT id, device, reading, at, day FROM ${table} ${version}`, sql,
  )).map(([id, device, reading, at, day]) =>
    ({ id, device, reading, at, day }));
}

/**
 * Compares every aggregate, answered by the server and by the in-process
 * session, with the same aggregate computed in JavaScript over a full scan,
 * and compares the scan itself with the engineer's own model of the rows.
 */
async function aggregatesAgree(context, label, model, version = '') {
  const { lake, session, catalog, table, sql, id } = context;
  const scan = await readingScan(lake, table, sql, version);
  assert.deepEqual(scan.map((row) => Number(row.id)).sort((a, b) => a - b),
    [...model.keys()].sort((a, b) => a - b), `${label}: full scan`);
  for (const [key, row] of model) {
    const scanned = scan.find((candidate) => candidate.id === BigInt(key));
    assert.deepEqual(scanned, {
      id: BigInt(key),
      device: row.device,
      reading: row.reading,
      at: decodedInstant(row.at),
      day: row.day,
    }, `${label}: row ${key}`);
  }
  const expected = readingAggregates.map((expression) =>
    readingOracle(expression, scan));
  for (const [index, expression] of readingAggregates.entries()) {
    const query = `SELECT ${expression} FROM ${table} ${version}`;
    assert.deepEqual(await lake.rows(query, sql), [[expected[index]]],
      `${label}: server ${expression}`);
    assert.deepEqual(await localRows(session, query), [[expected[index]]],
      `${label}: in-process ${expression}`);
  }
  const all = `SELECT ${readingAggregates.join(', ')} FROM ${table} ${
    version}`;
  assert.deepEqual(await lake.rows(all, sql), [expected],
    `${label}: one query`);
  for (const [where, keep] of readingFilters) {
    const query = `SELECT COUNT(*) FROM ${table} ${version} WHERE ${where}`;
    const count = BigInt(scan.filter(keep).length);
    assert.deepEqual(await lake.rows(query, sql), [[count]],
      `${label}: server ${where}`);
    assert.deepEqual(await localRows(session, query), [[count]],
      `${label}: in-process ${where}`);
  }
  if (!version) {
    assert.equal(await catalog.countRows(id), BigInt(scan.length),
      `${label}: countRows`);
    assert.equal(
      await catalog.countRows(id, {
        where: { column: 'id', op: 'gte', value: 20n },
      }),
      BigInt(scan.filter((row) => row.id >= 20n).length),
      `${label}: countRows where`,
    );
  }
  return scan;
}

test('339 aggregates answered from metadata after deletes', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['metrics'];
  const sql = { namespace };
  await lake.execute('CREATE NAMESPACE metrics');
  const session = lake.clientSql(catalog, namespace);
  const create = (table, version) => lake.execute(
    `CREATE TABLE ${table} (id BIGINT NOT NULL, device STRING, ` +
      'reading DOUBLE, at TIMESTAMPTZ, day DATE) PARTITIONED BY (day) ' +
      `TBLPROPERTIES ('format-version'='${version}', ` +
      "'write.delete.mode'='merge-on-read', " +
      "'write.update.mode'='merge-on-read', " +
      "'write.metadata.metrics.default'='truncate(4)')",
    sql,
  );
  await create('readings', 2);
  const model = readingRows();
  const rows = [...model.values()];
  await lake.execute(`INSERT INTO readings VALUES ${
    readingValues(rows.slice(0, 18))}`, sql);
  await lake.execute(`INSERT INTO readings VALUES ${
    readingValues(rows.slice(18))}`, sql);
  const id = { namespace, name: 'readings' };
  const context = { lake, session, catalog, table: 'readings', sql, id };
  const loaded = await head(catalog, id);
  const before = new Map([...model].map(([key, row]) => [key, { ...row }]));
  await aggregatesAgree(context, 'loaded', model);

  // Position deletes remove every extreme the manifests still advertise:
  // the truncated upper bound "zzz{", the emoji that is the UTF-8 maximum,
  // the lowest string, 1e308, +Infinity, the year 2286, and a whole day.
  const removed = [4, 6, 10, 13, 17, 19, 3, 33];
  await lake.execute("DELETE FROM readings WHERE device IN ('zzzz-high', " +
    "'\u{1F600}-ghost', 'aaaa-low')", sql);
  await lake.execute('DELETE FROM readings WHERE id IN (13, 17, 19)', sql);
  // A predicate the scan cannot push down takes the runtime path.
  await lake.execute("DELETE FROM readings WHERE CAST(day AS STRING) = " +
    "'2026-12-01' AND id % 10 = 3", sql);
  for (const key of removed) {
    model.delete(key);
  }
  await aggregatesAgree(context, 'position deletes', model);

  // Equality deletes, the way a Flink upsert job writes them: scoped to
  // the partition of each key.
  await catalog.deleteEqual(id, ['id'], [
    { id: 1n, day: '2026-12-02' }, { id: 22n, day: '2026-12-02' },
  ], { partitionSpec: 'current', payloadColumns: ['day'] });
  model.delete(1);
  model.delete(22);
  await aggregatesAgree(context, 'equality deletes', model);

  // A merge-on-read UPDATE moves the minimum, and the NaN row goes away.
  await lake.execute('UPDATE readings SET reading = 0.5 WHERE id = 14', sql);
  model.get(14).reading = 0.5;
  await lake.execute('DELETE FROM readings WHERE id = 12', sql);
  model.delete(12);
  await aggregatesAgree(context, 'update', model);
  // Time travel answers for the snapshot, not for the current files.
  await aggregatesAgree(context, 'time travel', before,
    `VERSION AS OF ${loaded}`);

  // Format v3 writes deletion vectors; two deletes in one file must merge.
  await create('readings_v3', 3);
  await lake.execute('INSERT INTO readings_v3 SELECT * FROM readings ' +
    `VERSION AS OF ${loaded}`, sql);
  const v3 = {
    ...context,
    table: 'readings_v3',
    id: { namespace, name: 'readings_v3' },
  };
  const v3Model = new Map([...before].map(([key, row]) => [key, { ...row }]));
  await lake.execute('DELETE FROM readings_v3 WHERE id IN (4, 6, 13, 19)',
    sql);
  await lake.execute('DELETE FROM readings_v3 WHERE id IN (10, 17, 12)', sql);
  await lake.execute("DELETE FROM readings_v3 WHERE CAST(day AS STRING) = " +
    "'2026-12-02'", sql);
  for (const [key, row] of before) {
    if ([4, 6, 13, 19, 10, 17, 12].includes(key) || row.day === '2026-12-02') {
      v3Model.delete(key);
    }
  }
  const formats = await lake.rows(
    'SELECT DISTINCT file_format FROM readings_v3.delete_files', sql);
  assert.deepEqual(formats, [['PUFFIN']]);
  await aggregatesAgree(v3, 'deletion vectors', v3Model);
  lake.assertNoServerErrors();
});

// Case 340 -----------------------------------------------------------------

/** Status and single count of a time-travel query, never asserting. */
async function countAt(lake, clause, sql) {
  const { status, body } = await sqlStatus(lake,
    `SELECT COUNT(*) FROM gl ${clause}`, sql);
  return status === 200
    ? { status, count: Number(BigInt(body.rows[0][0].value)) }
    : { status, code: body.error?.code };
}

function isoMillis(milliseconds) {
  return new Date(milliseconds).toISOString().replace('T', ' ')
    .replace('Z', '');
}

test('340 year-end tags named like numbers', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['finance'];
  const sql = { namespace };
  const id = { namespace, name: 'gl' };
  await lake.execute('CREATE NAMESPACE finance');
  await lake.execute('CREATE TABLE gl (entry_id BIGINT, account STRING, ' +
    'amount DECIMAL(12, 2))', sql);
  // Four quarterly closes; each one appends that quarter's entries.
  const counts = [];
  for (let quarter = 1; quarter <= 4; quarter += 1) {
    const values = Array.from({ length: quarter * 2 }, (_, index) =>
      `(${quarter * 100 + index}, 'acct-${index}', ${quarter}.${index}0)`);
    await lake.execute(`INSERT INTO gl VALUES ${values.join(', ')}`, sql);
    counts.push((counts.at(-1) ?? 0) + values.length);
  }
  const history = await snapshotSummaries(catalog, id);
  const snapshots = history.map(({ id: snapshot }) => String(snapshot));
  assert.equal(snapshots.length, 4);
  assert.ok(!snapshots.includes('20241231'));

  // Finance names its year-end tags after dates, fiscal years, and
  // releases; someone even tagged Q3 with the ID of the Q1 snapshot.
  const tags = [
    ['20241231', 1], ['2024-12-31', 1], ['FY2024', 1], ['release 1.0', 1],
    ['v1.2', 1], [snapshots[0], 2],
  ];
  for (const [name, index] of tags) {
    await lake.execute(`ALTER TABLE gl CREATE TAG \`${name}\` AS OF ` +
      `VERSION ${snapshots[index]}`, sql);
  }
  await lake.execute('ALTER TABLE gl CREATE BRANCH `HEAD`', sql);
  const refs = (await catalog.loadTableMetadata(id)).metadata.refs;
  for (const [name, index] of tags) {
    assert.equal(refs[name]?.type, 'tag', name);
    assert.equal(String(refs[name]['snapshot-id']), snapshots[index], name);
  }
  assert.equal(refs.HEAD.type, 'branch');
  assert.deepEqual((await lake.rows(
    "SELECT name, type FROM gl.refs WHERE type = 'TAG' ORDER BY name", sql,
  )).map(([name]) => name), tags.map(([name]) => name).sort(utf8Compare));

  // Names that cannot be a snapshot ID resolve as tags.
  for (const name of ['2024-12-31', 'FY2024', 'release 1.0', 'v1.2']) {
    assert.deepEqual(await countAt(lake, `VERSION AS OF '${name}'`, sql),
      { status: 200, count: counts[1] }, name);
  }
  assert.deepEqual(await countAt(lake, "VERSION AS OF 'HEAD'", sql),
    { status: 200, count: counts[3] });
  // A number is always a snapshot ID, never a tag that happens to share
  // its digits.
  assert.deepEqual(await countAt(lake, 'VERSION AS OF 20241231', sql),
    { status: 404, code: 'SNAPSHOT_NOT_FOUND' });
  assert.deepEqual(await countAt(lake, `VERSION AS OF ${snapshots[0]}`, sql),
    { status: 200, count: counts[0] });
  // Like Iceberg's SparkCatalog, a quoted ID that names a live snapshot
  // still means that snapshot; the oddly named tag stays reachable by REST.
  assert.deepEqual(await countAt(lake, `VERSION AS OF '${snapshots[0]}'`,
    sql), { status: 200, count: counts[0] });
  // A version that matches nothing fails clearly instead of reading main.
  assert.deepEqual(await countAt(lake, "VERSION AS OF 'FY2023'", sql),
    { status: 404, code: 'SNAPSHOT_NOT_FOUND' });

  await t.test('340b a quoted all-digit name with no such snapshot reads ' +
    'the tag', async () => {
    assert.deepEqual(await countAt(lake, "VERSION AS OF '20241231'", sql),
      { status: 200, count: counts[1] });
    const session = lake.clientSql(catalog, namespace);
    assert.deepEqual(await localRows(session,
      "SELECT COUNT(*) FROM gl VERSION AS OF '20241231'"),
    [[BigInt(counts[1])]]);
  });

  // Timestamps resolve to the snapshot current at that millisecond, the way
  // Spark floors microseconds to milliseconds.
  const { metadata } = await catalog.loadTableMetadata(id);
  const stamps = snapshots.map((snapshot) => Number(metadata.snapshots
    .find((candidate) => String(candidate['snapshot-id']) === snapshot)[
      'timestamp-ms']));
  for (const [index, stamp] of stamps.entries()) {
    const expected = { status: 200, count: counts[index] };
    assert.deepEqual(await countAt(lake, `TIMESTAMP AS OF ${stamp}`, sql),
      expected, `epoch ${index}`);
    assert.deepEqual(await countAt(lake, 'FOR TIMESTAMP AS OF TIMESTAMP ' +
      `'${isoMillis(stamp)}999+00:00'`, sql), expected, `micros ${index}`);
    assert.deepEqual(await countAt(lake, 'FOR SYSTEM_TIME AS OF ' +
      `'${new Date(stamp).toISOString()}'`, sql), expected, `iso ${index}`);
    if (index > 0 && stamps[index - 1] === stamp) {
      continue;
    }
    const earlier = index === 0
      ? { status: 404, code: 'SNAPSHOT_NOT_FOUND' }
      : { status: 200, count: counts[index - 1] };
    assert.deepEqual(await countAt(lake, `TIMESTAMP AS OF ${stamp - 1}`,
      sql), earlier, `epoch before ${index}`);
    assert.deepEqual(await countAt(lake, 'FOR TIMESTAMP AS OF TIMESTAMP ' +
      `'${isoMillis(stamp - 1)}999+00:00'`, sql), earlier,
    `micros before ${index}`);
  }
  assert.deepEqual(await countAt(lake, 'FOR TIMESTAMP AS OF TIMESTAMP ' +
    "'2000-01-01 00:00:00+00:00'", sql),
  { status: 404, code: 'SNAPSHOT_NOT_FOUND' });

  // A close report pinned to the fiscal-year tag follows the tag when the
  // auditors restate the year. Spark's REPLACE TAG is a syntax gap here;
  // it must fail without touching the refs, and the REST call works.
  await lake.execute('CREATE VIEW fy2024_close AS SELECT COUNT(*) AS n ' +
    "FROM gl VERSION AS OF 'FY2024'", sql);
  assert.deepEqual(await lake.rows('SELECT n FROM fy2024_close', sql),
    [[BigInt(counts[1])]]);
  const pointer = (await catalog.loadTableMetadata(id)).metadataLocation;
  for (const statement of [
    `ALTER TABLE gl REPLACE TAG \`FY2024\` AS OF VERSION ${snapshots[2]}`,
    `ALTER TABLE gl CREATE OR REPLACE TAG \`FY2024\` AS OF VERSION ${
      snapshots[2]}`,
    `ALTER TABLE gl CREATE TAG \`FY2024\` AS OF VERSION ${snapshots[2]}`,
    `ALTER TABLE gl CREATE TAG \`main\` AS OF VERSION ${snapshots[0]}`,
  ]) {
    const { status } = await sqlStatus(lake, statement, sql);
    if (status !== 200) {
      assert.ok(status >= 400 && status < 500, `${statement}: ${status}`);
    }
  }
  const after = await catalog.loadTableMetadata(id);
  if (after.metadataLocation === pointer) {
    await catalog.setRef(id, 'FY2024', BigInt(snapshots[2]), 'tag');
  }
  assert.equal(String((await catalog.loadTableMetadata(id)).metadata.refs
    .FY2024['snapshot-id']), snapshots[2]);
  assert.equal((await catalog.loadTableMetadata(id)).metadata.refs.main.type,
    'branch');
  assert.deepEqual(await lake.rows('SELECT n FROM fy2024_close', sql),
    [[BigInt(counts[2])]]);

  // Dropping the numeric tag leaves a clean not-found, not the main branch.
  await lake.execute('ALTER TABLE gl DROP TAG `20241231`', sql);
  assert.deepEqual(await countAt(lake, "VERSION AS OF '20241231'", sql),
    { status: 404, code: 'SNAPSHOT_NOT_FOUND' });
  lake.assertNoServerErrors();
});

// Case 341 -----------------------------------------------------------------

function canonical(value) {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  return `{${Object.keys(value).sort().map((key) =>
    `${JSON.stringify(key)}:${canonical(value[key])}`).join(',')}}`;
}

/** Decodes a hex single-value partition bound for a JS partition value. */
function decodeBound(hex, sample) {
  const bytes = Buffer.from(hex, 'hex');
  if (typeof sample === 'string') {
    return bytes.toString('utf8');
  }
  if (bytes.length === 4) {
    return bytes.readInt32LE(0);
  }
  if (bytes.length === 8) {
    return Number(bytes.readBigInt64LE(0));
  }
  throw new Error(`unexpected partition bound ${hex}`);
}

function withinBound(value, lower, upper) {
  const compare = typeof value === 'string' ? utf8Compare : plainCompare;
  return compare(lower, value) <= 0 && compare(value, upper) <= 0;
}

function entryKey(path, offset) {
  return offset === null || offset === undefined
    ? path
    : `${path}#${offset}`;
}

/**
 * Walks the current snapshot the way Iceberg Java's planner and
 * DeleteFileIndex do and asserts the invariants they rely on.
 */
async function fsck(context, label) {
  const { lake, catalog, id, table, sql, v3Since } = context;
  const { metadata, metadataLocation } = await catalog.loadTableMetadata(id);
  const location = `${metadata.location.replace(/\/+$/u, '')}/`;
  const problems = [];
  const check = (condition, message) => {
    if (!condition) {
      problems.push(message);
    }
  };

  // Sequence numbers strictly increase along main and never pass the table.
  const byId = new Map(metadata.snapshots.map((snapshot) =>
    [String(snapshot['snapshot-id']), snapshot]));
  const last = BigInt(metadata['last-sequence-number']);
  let previous = -1n;
  for (const snapshotId of mainLineage(metadata)) {
    const sequence = BigInt(byId.get(snapshotId)['sequence-number']);
    check(sequence > previous, `sequence ${sequence} after ${previous}`);
    previous = sequence;
  }
  for (const snapshot of metadata.snapshots) {
    check(BigInt(snapshot['sequence-number']) <= last,
      `snapshot sequence past last-sequence-number`);
  }
  const current = byId.get(String(metadata['current-snapshot-id']));
  const currentSequence = BigInt(current['sequence-number']);

  // Live entries of the current snapshot, with their data sequence numbers.
  const live = new Map();
  for (const [status, sequence, file] of await lake.rows(
    `SELECT status, sequence_number, data_file FROM ${table}.entries`, sql,
  )) {
    if (status === 2) {
      continue;
    }
    const parsed = JSON.parse(file);
    // One Puffin file holds many deletion vectors, one entry per blob.
    const key = entryKey(parsed.file_path, parsed.content_offset);
    check(!live.has(key), `${key} listed twice`);
    live.set(key, {
      ...parsed,
      sequence: BigInt(sequence),
      records: BigInt(parsed.record_count),
    });
  }
  const data = [...live.values()].filter(({ content }) => content === 0);
  const deletes = [...live.values()].filter(({ content }) => content !== 0);
  for (const file of live.values()) {
    check(file.sequence <= currentSequence,
      `${file.file_path} sequence past its snapshot`);
    check(file.file_path.startsWith(location),
      `${file.file_path} outside ${location}`);
    check(await exists(file.file_path), `${file.file_path} is missing`);
  }

  // Equality deletes name their columns; deletion vectors name their file.
  const vectors = new Map();
  for (const file of deletes) {
    if (file.content === 2) {
      check(Array.isArray(file.equality_ids) && file.equality_ids.length > 0,
        `${file.file_path} has no equality_ids`);
    }
    if (file.file_format === 'PUFFIN') {
      check(typeof file.referenced_data_file === 'string',
        `${file.file_path} DV without referenced-data-file`);
      check(file.content_offset !== null &&
        file.content_offset !== undefined &&
        file.content_size_in_bytes !== null &&
        file.content_size_in_bytes !== undefined,
      `${file.file_path} DV without content offset or size`);
      const count = (vectors.get(file.referenced_data_file) ?? 0) + 1;
      vectors.set(file.referenced_data_file, count);
      check(count === 1, `two DVs for ${file.referenced_data_file}`);
    } else if (v3Since !== undefined && file.content === 1) {
      check(file.sequence <= v3Since,
        `${file.file_path}: v3 table gained a Parquet position delete`);
    }
  }

  // Position deletes match the spec and partition of the file they delete
  // from, and are new enough to apply to it; a DV holds every position the
  // older position-delete files removed from the same data file.
  const positions = new Map();
  for (const [dataPath, position, deletePath, offset] of await lake.rows(
    'SELECT file_path, pos, delete_file_path, content_offset FROM ' +
      `${table}.position_deletes`, sql,
  )) {
    const target = live.get(dataPath);
    const source = live.get(entryKey(deletePath, offset));
    if (!target || !source) {
      continue;
    }
    check(source.spec_id === target.spec_id &&
      canonical(source.partition) === canonical(target.partition),
    `${deletePath} (spec ${source.spec_id} ${canonical(source.partition)}) ` +
      `deletes from ${dataPath} (spec ${target.spec_id} ${
        canonical(target.partition)})`);
    check(source.sequence >= target.sequence,
      `${deletePath} is older than ${dataPath}; Java will not apply it`);
    const key = `${dataPath}\n${source.file_format === 'PUFFIN'}`;
    const set = positions.get(key) ?? new Set();
    set.add(String(position));
    positions.set(key, set);
  }
  for (const dataPath of vectors.keys()) {
    const vector = positions.get(`${dataPath}\ntrue`) ?? new Set();
    for (const position of positions.get(`${dataPath}\nfalse`) ?? []) {
      check(vector.has(position),
        `the DV for ${dataPath} forgot position ${position}`);
    }
  }

  // Manifest-list partition summaries contain every partition value.
  const manifests = await lake.rows(
    `SELECT path, content, partition_spec_id, partition_summaries FROM ${
      table}.manifests`, sql,
  );
  for (const [path] of manifests) {
    check(path.startsWith(location), `${path} outside ${location}`);
    check(await exists(path), `${path} is missing`);
  }
  check(await exists(current['manifest-list']), 'manifest list is missing');
  check(await exists(metadataLocation), 'metadata file is missing');
  for (const file of live.values()) {
    const spec = metadata['partition-specs'].find((candidate) =>
      candidate['spec-id'] === file.spec_id);
    const covered = manifests.some(([, content, specId, summaries]) => {
      if (specId !== file.spec_id || (content === 0) !==
        (file.content === 0)) {
        return false;
      }
      const parsed = JSON.parse(summaries);
      return spec.fields.every((field, index) => {
        const value = file.partition[field.name];
        const summary = parsed[index];
        if (value === null || value === undefined) {
          return summary.contains_null === true;
        }
        return summary.lower_bound !== null &&
          withinBound(value, decodeBound(summary.lower_bound, value),
            decodeBound(summary.upper_bound, value));
      });
    });
    check(covered, `no manifest summary covers ${file.file_path} ${
      canonical(file.partition)}`);
  }

  // Column bounds contain the rows that are still visible in each file.
  const metrics = new Map((await lake.rows(
    `SELECT file_path, readable_metrics FROM ${table}.data_files`, sql,
  )).map(([path, readable]) => [path, JSON.parse(readable)]));
  const visible = await lake.rows(
    `SELECT _file, COUNT(*), MIN(user_id), MAX(user_id), MIN(page), ` +
      `MAX(page) FROM ${table} GROUP BY _file`, sql,
  );
  const deleted = new Set(deletes.flatMap((file) =>
    file.referenced_data_file ? [file.referenced_data_file] : []));
  for (const key of positions.keys()) {
    deleted.add(key.split('\n')[0]);
  }
  const equalityDeletes = deletes.some(({ content }) => content === 2);
  for (const [path, count, minUser, maxUser, minPage, maxPage] of visible) {
    const file = live.get(path);
    check(file !== undefined, `rows read from a file not in the snapshot`);
    if (!file) {
      continue;
    }
    check(count <= file.records, `${path} shows more rows than it holds`);
    if (!deleted.has(path) && !equalityDeletes) {
      check(count === file.records, `${path} lost rows without deletes`);
    }
    const readable = metrics.get(path);
    const bound = (column, low, high) => {
      const stats = readable?.[column];
      if (!stats || stats.lower_bound === null ||
        stats.lower_bound === undefined) {
        return;
      }
      const compare = typeof low === 'string' ? utf8Compare : plainCompare;
      const lower = typeof low === 'bigint'
        ? BigInt(stats.lower_bound)
        : stats.lower_bound;
      const upper = typeof high === 'bigint'
        ? BigInt(stats.upper_bound)
        : stats.upper_bound;
      check(compare(lower, upper) <= 0, `${path} ${column} bounds inverted`);
      if (low !== null) {
        check(compare(lower, low) <= 0, `${path} ${column} lower bound ${
          lower} above ${low}`);
        check(compare(high, upper) <= 0, `${path} ${column} upper bound ${
          upper} below ${high}`);
      }
    };
    bound('user_id', minUser, maxUser);
    bound('page', minPage, maxPage);
  }

  // Snapshot totals match the files they describe.
  const summary = current.summary ?? {};
  const sum = (files) => files.reduce((total, file) => total + file.records,
    0n);
  check(summary['total-records'] === String(sum(data)),
    `total-records ${summary['total-records']} != ${sum(data)}`);
  check(summary['total-data-files'] === String(data.length),
    'total-data-files');
  check(summary['total-delete-files'] === String(deletes.length),
    'total-delete-files');
  check(summary['total-position-deletes'] === String(sum(deletes.filter(
    ({ content }) => content === 1))), 'total-position-deletes');
  check(summary['total-equality-deletes'] === String(sum(deletes.filter(
    ({ content }) => content === 2))), 'total-equality-deletes');

  // Format v3 row IDs never overlap and stay below next-row-id.
  if (metadata['format-version'] >= 3) {
    const ranges = (await lake.rows(
      `SELECT first_row_id, record_count FROM ${table}.data_files`, sql,
    )).filter(([first]) => first !== null)
      .map(([first, count]) => [BigInt(first), BigInt(first) + count])
      .sort(([left], [right]) => plainCompare(left, right));
    for (let index = 1; index < ranges.length; index += 1) {
      check(ranges[index][0] >= ranges[index - 1][1],
        `row IDs ${ranges[index - 1]} and ${ranges[index]} overlap`);
    }
    const next = BigInt(metadata['next-row-id'] ?? 0);
    check(ranges.every(([, end]) => end <= next), 'row ID past next-row-id');
  }
  assert.deepEqual(problems, [], `${label}: fsck`);
}

const pages = ['home', 'cart', 'spam', 'checkout', 'search'];
const countries = ['DE', 'US', 'VN', 'BR'];

test('341 an fsck for Iceberg Java readers', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['fsck'];
  const sql = { namespace };
  const id = { namespace, name: 'clicks' };
  await lake.execute('CREATE NAMESPACE fsck');
  await lake.execute(
    'CREATE TABLE clicks (topic_identity STRING NOT NULL, ' +
      'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
      'user_id BIGINT, page STRING, country STRING, score DOUBLE, ' +
      'event_ts TIMESTAMPTZ) PARTITIONED BY (days(event_ts)) ' +
      "TBLPROPERTIES ('format-version'='2', " +
      "'write.delete.mode'='merge-on-read', " +
      "'write.update.mode'='merge-on-read', " +
      "'write.merge.mode'='merge-on-read')",
    sql,
  );
  const context = { lake, catalog, id, table: 'clicks', sql };
  const topic = new Topic('clicks', 'clicks-v1', 3);
  const model = new Map();
  const base = Date.UTC(2026, 11, 1, 0, 30);
  let produced = 0;
  const map = withEnvelope((record) => ({
    user_id: BigInt(record.value.user),
    page: record.value.page,
    country: record.value.country,
    score: record.value.score,
    event_ts: new Date(record.value.ts),
  }));
  const { sink } = icebergSink(catalog, id, topic.source(), map);
  const stream = async (batches, size = 40) => {
    for (let batch = 0; batch < batches; batch += 1) {
      const records = topic.burst(size, () => {
        const index = produced++;
        // Ten clicks per six-hour slot, one country per twenty clicks.
        return {
          user: index % 23,
          page: pages[index % pages.length],
          country: countries[Math.floor(index / 20) % countries.length],
          score: index * 1.5,
          ts: base + Math.floor(index / 10) * 6 * 3_600_000 +
            (index % 10) * 60_000,
        };
      });
      for (const record of records) {
        model.set(`${record.partition}/${record.offset}`, {
          user_id: BigInt(record.value.user),
          page: record.value.page,
          country: record.value.country,
          score: record.value.score,
        });
      }
      await sink.processBatch(records);
    }
  };
  const update = (keep, change) => {
    for (const [key, row] of model) {
      if (keep(row)) {
        model.set(key, { ...row, ...change(row) });
      }
    }
  };
  const remove = (match) => {
    for (const [key, row] of model) {
      if (match(row)) {
        model.delete(key);
      }
    }
  };
  const agrees = async (label) => {
    const rows = await lake.rows('SELECT kafka_partition, kafka_offset, ' +
      'user_id, page, country, score FROM clicks', sql);
    const actual = new Map(rows.map(([partition, offset, ...rest]) => [
      `${partition}/${offset}`,
      Object.fromEntries(['user_id', 'page', 'country', 'score']
        .map((name, index) => [name, rest[index]])),
    ]));
    assert.deepEqual(actual, model, `${label}: rows`);
    await fsck(context, label);
  };

  // A week of streaming with merge-on-read fixes on top.
  await stream(3);
  await lake.execute('UPDATE clicks SET score = score * 2 ' +
    'WHERE user_id IN (3, 7, 11)', sql);
  update((row) => [3n, 7n, 11n].includes(row.user_id),
    (row) => ({ score: row.score * 2 }));
  await lake.execute("DELETE FROM clicks WHERE page = 'spam'", sql);
  remove((row) => row.page === 'spam');
  await lake.execute('MERGE INTO clicks t USING (SELECT 5 AS u, ' +
    "'promo' AS p) s ON t.user_id = s.u WHEN MATCHED THEN UPDATE SET " +
    'page = s.p', sql);
  update((row) => row.user_id === 5n, () => ({ page: 'promo' }));
  await agrees('merge-on-read');

  // Hourly partitions plus a country field, then deletes that reach into
  // files written under both specs.
  await lake.execute('ALTER TABLE clicks REPLACE PARTITION FIELD ' +
    'days(event_ts) WITH hours(event_ts)', sql);
  await lake.execute('ALTER TABLE clicks ADD PARTITION FIELD country', sql);
  await stream(2);
  await lake.execute('DELETE FROM clicks WHERE score < 20', sql);
  remove((row) => row.score < 20);
  await lake.execute("UPDATE clicks SET page = 'vn' " +
    "WHERE lower(country) = 'vn'", sql);
  update((row) => row.country === 'VN', () => ({ page: 'vn' }));
  await agrees('spec evolution');

  await lake.execute("CALL system.rewrite_data_files(table => 'fsck.clicks')",
    sql);
  await lake.execute("CALL system.rewrite_manifests('fsck.clicks')", sql);
  await agrees('compaction');

  // Format v3: deletion vectors from here on, merged with older deletes.
  await stream(1);
  await lake.execute('DELETE FROM clicks WHERE user_id = 13', sql);
  remove((row) => row.user_id === 13n);
  const v3Since = BigInt((await catalog.loadTableMetadata(id))
    .metadata['last-sequence-number']);
  await lake.execute("CALL system.upgrade_table('fsck.clicks', 3)", sql);
  context.v3Since = v3Since;
  await stream(1);
  await lake.execute('DELETE FROM clicks WHERE user_id = 1', sql);
  remove((row) => row.user_id === 1n);
  await lake.execute('DELETE FROM clicks WHERE user_id = 2', sql);
  remove((row) => row.user_id === 2n);
  await lake.execute("DELETE FROM clicks WHERE lower(page) = 'cart'", sql);
  remove((row) => row.page === 'cart');
  await agrees('deletion vectors');
  lake.assertNoServerErrors();
});

// Case 342 -----------------------------------------------------------------

const bigintText = (key, value) =>
  (typeof value === 'bigint' ? String(value) : value);

const shipperColumns = '_file STRING, _pos BIGINT, _partition STRING, ' +
  '_spec_id INT, _deleted BOOLEAN, level STRING, msg STRING';

test('342 log-shipper columns named like metadata columns', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['logs'];
  const sql = { namespace };
  await lake.execute('CREATE NAMESPACE logs');

  // Fluent Bit's tail input adds the file and byte offset it read from.
  const topic = new Topic('nginx-logs', 'nginx-logs-v1', 2);
  const lines = [];
  for (let index = 0; index < 24; index += 1) {
    lines.push({
      _file: `/var/log/nginx/${index % 3 === 0 ? 'error' : 'access'}.log`,
      _pos: BigInt(index * 512),
      _partition: `shard-${index % 4}`,
      _spec_id: index % 5,
      _deleted: index % 7 === 0,
      level: ['INFO', 'DEBUG', 'WARN'][index % 3],
      msg: index === 4 ? 'X' : `request ${index}`,
    });
  }
  topic.burst(lines.length, (index) => lines[index]);
  const map = withEnvelope((record) => ({ ...record.value }));
  const tables = [
    ['logs_mor', '2', 'merge-on-read'],
    ['logs_cow', '2', 'copy-on-write'],
    ['logs_v3', '3', 'merge-on-read'],
  ];
  for (const [name, version, mode] of tables) {
    await t.test(`${name} keeps user values through every write`, async () => {
      await lake.execute(`CREATE TABLE ${name} (topic_identity STRING ` +
        'NOT NULL, kafka_partition INT NOT NULL, kafka_offset BIGINT ' +
        `NOT NULL, ${shipperColumns}) PARTITIONED BY (level) ` +
        'TBLPROPERTIES (' +
        `'format-version'='${version}', 'write.delete.mode'='${mode}', ` +
        `'write.update.mode'='${mode}', 'write.merge.mode'='${mode}')`, sql);
      const id = { namespace, name };
      await icebergSink(catalog, id, topic.source(), map).sink
        .processBatch(topic.log);
      // A direct SQL insert writes the same shapes.
      await lake.execute(`INSERT INTO ${name} VALUES ('manual', 9, 0, ` +
        "'/var/log/syslog', 7, 'shard-9', 2147483647, false, 'INFO', " +
        "'manual')", sql);
      const model = new Map(lines.map((line, index) => [
        `request-${index}`, { ...line },
      ]));
      model.set('manual', {
        _file: '/var/log/syslog', _pos: 7n, _partition: 'shard-9',
        _spec_id: 2147483647, _deleted: false, level: 'INFO', msg: 'manual',
      });
      const rekey = async () => (await lake.rows('SELECT _file, _pos, ' +
        `_partition, _spec_id, _deleted, level, msg FROM ${name}`, sql))
        .map((row) => JSON.stringify(row, bigintText)).sort();
      const expected = () => [...model.values()].map((row) => JSON.stringify([
        row._file, row._pos, row._partition, row._spec_id, row._deleted,
        row.level, row.msg,
      ], bigintText)).sort();
      assert.deepEqual(await rekey(), expected(), 'SELECT returns user values');

      // The runtime path: no predicate the scan can push down.
      await lake.execute(`DELETE FROM ${name} WHERE lower(msg) = 'x'`, sql);
      model.delete('request-4');
      // A predicate on the user's own _file column.
      await lake.execute(`DELETE FROM ${name} WHERE _file = ` +
        "'/var/log/nginx/error.log' AND _pos >= 3072", sql);
      for (const [key, row] of model) {
        if (row._file === '/var/log/nginx/error.log' && row._pos >= 3072n) {
          model.delete(key);
        }
      }
      await lake.execute(`UPDATE ${name} SET msg = upper(msg) ` +
        "WHERE lower(level) = 'debug' AND _pos < 4096", sql);
      for (const row of model.values()) {
        if (row.level === 'DEBUG' && row._pos < 4096n) {
          row.msg = row.msg.toUpperCase();
        }
      }
      await lake.execute(`MERGE INTO ${name} t USING (SELECT 1024 AS p, ` +
        "'/var/log/nginx/access.log' AS f) s ON t._pos = s.p AND " +
        't._file = s.f WHEN MATCHED THEN UPDATE SET _deleted = true', sql);
      for (const row of model.values()) {
        if (row._pos === 1024n && row._file === '/var/log/nginx/access.log') {
          row._deleted = true;
        }
      }
      assert.deepEqual(await rekey(), expected(), 'DML touched the wrong rows');

      // Position deletes point at real data files, never at a user string.
      const dataFiles = new Set((await lake.rows(
        `SELECT file_path FROM ${name}.data_files`, sql,
      )).map(([path]) => path));
      for (const [path] of await lake.rows(
        `SELECT file_path FROM ${name}.position_deletes`, sql,
      )) {
        assert.ok(dataFiles.has(path), `a position delete targets ${path}`);
      }

      await lake.execute(`CALL system.rewrite_data_files(table => ` +
        `'logs.${name}')`, sql);
      assert.deepEqual(await rekey(), expected(), 'compaction');
      // The change feed carries the user's _file next to the change type.
      const snapshots = await snapshotSummaries(catalog, id);
      const changes = await lake.rows('SELECT _file, _change_type FROM ' +
        `TABLE_CHANGES(${name}, ${snapshots[0].id}, ${snapshots[1].id})`, sql);
      assert.deepEqual(changes, [['/var/log/syslog', 'INSERT']]);
    });
  }

  await t.test('v3 row lineage next to a user _row_id', async () => {
    await lake.execute('CREATE TABLE lineage (_row_id BIGINT, ' +
      '_last_updated_sequence_number BIGINT, msg STRING) TBLPROPERTIES (' +
      "'format-version'='3', 'write.delete.mode'='merge-on-read', " +
      "'write.update.mode'='merge-on-read')", sql);
    await lake.execute("INSERT INTO lineage VALUES (900, 77, 'a'), " +
      "(901, 78, 'b'), (902, 79, 'c')", sql);
    await lake.execute("UPDATE lineage SET msg = 'B' WHERE lower(msg) = 'b'",
      sql);
    await lake.execute('DELETE FROM lineage WHERE _row_id = 902', sql);
    await lake.execute("CALL system.rewrite_data_files(table => " +
      "'logs.lineage')", sql);
    assert.deepEqual(await lake.rows('SELECT _row_id, ' +
      '_last_updated_sequence_number, msg FROM lineage ORDER BY msg', sql),
    [[901n, 78n, 'B'], [900n, 77n, 'a']]);
  });

  await t.test('a Debezium-style table refuses a change feed cleanly',
    async () => {
      await lake.execute('CREATE TABLE orders_cdc (order_id BIGINT, ' +
        '_change_type STRING, _change_ordinal BIGINT, ' +
        '_commit_snapshot_id BIGINT, status STRING)', sql);
      await lake.execute("INSERT INTO orders_cdc VALUES (1, 'c', 0, 42, " +
        "'new')", sql);
      await lake.execute("INSERT INTO orders_cdc VALUES (1, 'u', 1, 43, " +
        "'paid')", sql);
      const snapshots = await snapshotSummaries(catalog,
        { namespace, name: 'orders_cdc' });
      assert.deepEqual(await lake.rows('SELECT order_id, _change_type, ' +
        '_change_ordinal, _commit_snapshot_id FROM orders_cdc ' +
        'ORDER BY _change_ordinal', sql), [[1n, 'c', 0n, 42n], [1n, 'u', 1n,
        43n]]);
      const { status, body } = await sqlStatus(lake, 'SELECT * FROM ' +
        `TABLE_CHANGES(orders_cdc, ${snapshots[0].id}, ${snapshots[1].id})`,
      sql);
      assert.ok(status >= 400 && status < 500, `${status}`);
      assert.equal(body.error.sqlCode, 'INVALID_ARGUMENT');
    });
  lake.assertNoServerErrors();
});

// Case 343 -----------------------------------------------------------------

/** Every answer must show whole batches 0..k-1; returns k. */
function wholeBatches(rows, size, label) {
  const sorted = rows.map(([batch, count]) => [Number(batch), Number(count)])
    .sort(([left], [right]) => left - right);
  sorted.forEach(([batch, count], index) => {
    assert.equal(batch, index, `${label}: batch ${index} missing`);
    assert.equal(count, size, `${label}: batch ${batch} torn (${count})`);
  });
  return sorted.length;
}

async function ndjsonRows(lake, query, sql) {
  const response = await lake.sqlRequest(query, {
    ...sql, accept: 'application/x-ndjson',
  });
  const text = await response.text();
  if (response.status !== 200) {
    return { status: response.status, text };
  }
  const frames = text.split('\n').filter(Boolean).map((line) =>
    JSON.parse(line));
  const failure = frames.find((frame) => frame.type === 'error');
  if (failure) {
    return { status: 'stream-error', text: JSON.stringify(failure) };
  }
  const rows = frames.flatMap((frame) => {
    if (frame.type === 'row') {
      return [frame.row ?? frame.values];
    }
    if (frame.type === 'rows') {
      return frame.rows;
    }
    return Array.isArray(frame) ? [frame] : [];
  });
  assert.ok(frames.some((frame) => frame.type === 'complete'),
    `stream ended without completing: ${text.slice(-200)}`);
  return { status: 200, rows: decodeSqlValue(rows) };
}

test('343 a dashboard during a commit storm', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['dash'];
  const sql = { namespace };
  const id = { namespace, name: 'tiles' };
  await lake.execute('CREATE NAMESPACE dash');
  await lake.execute('CREATE TABLE tiles (topic_identity STRING NOT NULL, ' +
    'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
    'batch_id BIGINT, tile STRING)', sql);
  const size = 24;
  const batches = 20;
  const topic = new Topic('tiles', 'tiles-v1', 3);
  const map = withEnvelope((record) => ({
    batch_id: BigInt(record.value.batch),
    tile: record.value.tile,
  }));
  const query = 'SELECT batch_id, COUNT(*) FROM tiles GROUP BY batch_id';
  let committed = 0;
  let done = false;
  const failures = [];
  const writerFailures = [];
  // Nightly maintenance squeezed into the stream: one procedure per batch.
  let tick;
  let ticked = new Promise((resolve) => {
    tick = resolve;
  });
  const nextTick = () => {
    const resolve = tick;
    ticked = new Promise((next) => {
      tick = next;
    });
    resolve();
  };
  // The sink pod restarts after a failed batch and replays it, as a Kafka
  // consumer would; its checkpoint keeps the replay exactly-once.
  const writer = (async () => {
    try {
      for (let batch = 0; batch < batches; batch += 1) {
        const records = topic.burst(size, (index) => ({
          batch, tile: `tile-${batch}-${index}`,
        }));
        for (;;) {
          try {
            await icebergSink(catalog, id, topic.source(), map,
              { conflictRetries: 50 }).sink.processBatch(records);
            break;
          } catch (error) {
            const cause = [...(error.statuses?.values() ?? [])][0]?.error;
            writerFailures.push(cause?.message ?? error.message);
            assert.ok(writerFailures.length < 200, writerFailures.at(-1));
          }
        }
        committed = batch + 1;
        nextTick();
      }
    } finally {
      done = true;
      nextTick();
    }
  })();
  const maintenance = (async () => {
    const statements = [
      "CALL system.rewrite_data_files(table => 'dash.tiles')",
      "CALL system.rewrite_manifests('dash.tiles')",
      "CALL system.expire_snapshots(table => 'dash.tiles', " +
        `older_than => ${farFuture}, retain_last => 2)`,
    ];
    let runs = 0;
    while (!done) {
      await ticked;
      const statement = statements[runs % statements.length];
      runs += 1;
      const { status, body } = await sqlStatus(lake, statement, sql);
      if (status !== 200 && status !== 409) {
        failures.push(`maintenance ${status} ${body.error?.code}`);
      }
    }
    return runs;
  })();
  const answers = { server: 0, ndjson: 0, local: 0 };
  const reader = async (kind, index) => {
    const session = kind === 'local'
      ? lake.clientSql(await lake.connect(), namespace)
      : undefined;
    let seen = 0;
    while (!done) {
      let rows;
      if (kind === 'server') {
        const { status, body } = await sqlStatus(lake, query, sql);
        if (status !== 200) {
          failures.push(`server ${status} ${body.error?.code}`);
          continue;
        }
        rows = decodeSqlValue(body.rows);
      } else if (kind === 'ndjson') {
        const result = await ndjsonRows(lake, query, sql);
        if (result.status !== 200) {
          failures.push(`ndjson ${result.status} ${result.text.slice(0, 120)}`);
          continue;
        }
        rows = result.rows;
      } else {
        try {
          rows = await localRows(session, query);
        } catch (error) {
          failures.push(`local ${error.code ?? error.name} ${error.message}`);
          continue;
        }
      }
      const visible = wholeBatches(rows, size, `${kind} ${index}`);
      assert.ok(visible >= seen, `${kind} ${index} went back in time`);
      assert.ok(visible <= committed + 1, `${kind} ${index} saw the future`);
      seen = visible;
      answers[kind] += 1;
    }
  };
  const kinds = [
    ...Array(10).fill('server'), ...Array(3).fill('ndjson'),
    ...Array(3).fill('local'),
  ];
  await Promise.all([writer, maintenance,
    ...kinds.map((kind, index) => reader(kind, index))]);
  assert.ok(answers.server > 0 && answers.ndjson > 0 && answers.local > 0,
    JSON.stringify(answers));
  t.diagnostic(`answers ${JSON.stringify(answers)}; reader failures ${
    failures.length}; writer failures ${writerFailures.length}: ${
    [...new Set([...failures, ...writerFailures])].slice(0, 4).join(' | ')}`);
  assert.equal(wholeBatches(await lake.rows(query, sql), size, 'final'),
    batches);
  const [[rows, distinct]] = await lake.rows('SELECT COUNT(*), ' +
    'COUNT(DISTINCT kafka_partition, kafka_offset) FROM tiles', sql);
  assert.deepEqual([rows, distinct], [BigInt(batches * size),
    BigInt(batches * size)]);
  const serverErrors = lake.takeServerErrors()
    .map(({ path, status, message }) => `${status} ${path} ${message}`);
  await t.test('343b commits and reads never fail with 5xx during ' +
    'maintenance', () => {
    assert.deepEqual([...new Set(serverErrors)], []);
    assert.deepEqual(writerFailures, []);
    assert.deepEqual(failures.filter((failure) =>
      /\s(?:5\d\d|404)\s|INTERNAL|not found/iu.test(failure)), []);
  });
});

// Case 344 -----------------------------------------------------------------

const tripDays = ['2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04'];

function tripRows(first, count, dayOf) {
  return Array.from({ length: count }, (_, index) => {
    const id = first + index;
    return {
      id,
      ts: `${dayOf(id)} ${String(id % 24).padStart(2, '0')}:00:00`,
      fare: id * 2.5,
      day: dayOf(id),
    };
  });
}

function tripValues(rows) {
  return rows.map(({ id, ts, fare, day }) => `(${id}, ${sqlInstant(ts)}, ` +
    `${sqlDouble(fare)}, ${sqlDay(day)})`).join(', ');
}

/** Spark's ORDER BY with explicit null placement and NaN largest. */
function sparkSort(rows, column, direction, nulls) {
  return [...rows].sort((left, right) => {
    const a = left[column];
    const b = right[column];
    if (a === null || b === null) {
      if (a === b) {
        return Number(left.id - right.id);
      }
      return (a === null) === (nulls === 'first') ? -1 : 1;
    }
    const order = compareFor(a)(a, b) * direction;
    return order || Number(left.id - right.id);
  }).map(({ id }) => id);
}

async function topNAgree(context, label, model) {
  const { lake, sql, session } = context;
  const rows = (await lake.rows('SELECT id, ts, fare, day FROM trips', sql))
    .map(([id, ts, fare, day]) => ({ id, ts, fare, day }));
  assert.deepEqual(rows.map(({ id }) => Number(id)).sort((a, b) => a - b),
    [...model.keys()].sort((a, b) => a - b), `${label}: full scan`);
  const days = [...new Set(rows.map(({ day }) => day))].sort();
  const queries = [
    ['SELECT DISTINCT day FROM trips ORDER BY day', days.map((day) => [day])],
    ['SELECT MIN(day), MAX(day), COUNT(DISTINCT day) FROM trips',
      [[days[0] ?? null, days.at(-1) ?? null, BigInt(days.length)]]],
    ['SELECT day, COUNT(*) FROM trips GROUP BY day ORDER BY day',
      days.map((day) => [day, BigInt(rows.filter((row) => row.day === day)
        .length)])],
    ['SELECT MAX(ts), MAX(fare), MIN(fare) FROM trips', [[
      extremum(rows.map(({ ts }) => ts), 1),
      extremum(rows.map(({ fare }) => fare), 1),
      extremum(rows.map(({ fare }) => fare), -1),
    ]]],
    ['SELECT id FROM trips ORDER BY ts DESC NULLS LAST, id LIMIT 5',
      sparkSort(rows, 'ts', -1, 'last').slice(0, 5).map((value) => [value])],
    ['SELECT id FROM trips ORDER BY ts ASC NULLS FIRST, id LIMIT 5',
      sparkSort(rows, 'ts', 1, 'first').slice(0, 5).map((value) => [value])],
    ['SELECT id FROM trips ORDER BY fare DESC NULLS LAST, id LIMIT 5',
      sparkSort(rows, 'fare', -1, 'last').slice(0, 5)
        .map((value) => [value])],
    ['SELECT id FROM trips ORDER BY fare ASC NULLS FIRST, id LIMIT 5',
      sparkSort(rows, 'fare', 1, 'first').slice(0, 5)
        .map((value) => [value])],
    ['SELECT id FROM trips ORDER BY id DESC LIMIT 3 OFFSET 2',
      sparkSort(rows, 'id', -1, 'last').slice(2, 5).map((value) => [value])],
    ['SELECT id FROM trips LIMIT 0', []],
    ['SELECT id FROM trips ORDER BY id LIMIT 5 OFFSET 1000', []],
    [`SELECT id FROM trips ORDER BY id LIMIT 5 OFFSET ${rows.length - 1}`,
      sparkSort(rows, 'id', 1, 'last').slice(-1).map((value) => [value])],
    ['SELECT COUNT(*) FROM (SELECT id FROM trips LIMIT 3) x',
      [[BigInt(Math.min(3, rows.length))]]],
  ];
  for (const [query, expected] of queries) {
    assert.deepEqual(await lake.rows(query, sql), expected,
      `${label}: ${query}`);
    assert.deepEqual(await localRows(session, query), expected,
      `${label}: in-process ${query}`);
  }
  const { columns } = await lake.query('SELECT id, fare FROM trips LIMIT 0',
    sql);
  assert.deepEqual(columns, ['id', 'fare']);
  const [first] = await lake.rows('SELECT * FROM trips LIMIT 1', sql);
  assert.ok(model.has(Number(first[0])), `${label}: LIMIT 1 read ${first[0]}`);
  for (const day of tripDays) {
    const picked = await lake.rows(
      `SELECT id FROM trips WHERE day = DATE '${day}' LIMIT 1`, sql);
    const live = rows.filter((row) => row.day === day);
    assert.equal(picked.length, Math.min(1, live.length), `${label}: ${day}`);
    for (const [key] of picked) {
      assert.ok(live.some((row) => row.id === key), `${label}: ${day} ${key}`);
    }
  }

  // The partitions table aggregates the live files of each partition, the
  // way Iceberg Java builds it, and its exact live count when it has one.
  const files = new Map();
  for (const [status, file] of await lake.rows(
    'SELECT status, data_file FROM trips.entries', sql,
  )) {
    if (status !== 2) {
      const parsed = JSON.parse(file);
      files.set(entryKey(parsed.file_path, parsed.content_offset), parsed);
    }
  }
  const liveRows = new Map((await lake.rows(
    'SELECT _file, COUNT(*) FROM trips GROUP BY _file', sql,
  )).map(([path, count]) => [path, count]));
  const expected = new Map();
  const keyOf = (spec, partition) => `${spec}|${canonical(
    Object.fromEntries(Object.entries(partition)
      .filter(([, value]) => value !== null && value !== undefined)))}`;
  for (const file of files.values()) {
    const key = keyOf(file.spec_id, file.partition);
    const entry = expected.get(key) ?? {
      records: 0n, files: 0, positions: 0n, live: 0n,
    };
    if (file.content === 0) {
      entry.records += BigInt(file.record_count);
      entry.files += 1;
      entry.live += liveRows.get(file.file_path) ?? 0n;
    } else if (file.content === 1) {
      entry.positions += BigInt(file.record_count);
    }
    expected.set(key, entry);
  }
  const partitions = await lake.rows('SELECT partition, spec_id, ' +
    'record_count, file_count, position_delete_record_count, ' +
    'total_record_count FROM trips.partitions', sql);
  for (const [partition, spec, records, count, positions, total] of
    partitions) {
    const entry = expected.get(keyOf(spec, JSON.parse(partition)));
    assert.ok(entry, `${label}: unexpected partition ${partition}`);
    assert.deepEqual([records, count, positions],
      [entry.records, entry.files, entry.positions],
      `${label}: partitions row ${partition}`);
    if (total !== null) {
      assert.equal(total, entry.live, `${label}: live rows in ${partition}`);
    }
  }
  const listed = new Set(partitions.map(([partition, spec]) =>
    keyOf(spec, JSON.parse(partition))));
  for (const [key, { files: count }] of expected) {
    assert.ok(count === 0 || listed.has(key), `${label}: ${key} missing`);
  }
}

test('344 partition metadata and top-N answers after deletes', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['fleet'];
  const sql = { namespace };
  await lake.execute('CREATE NAMESPACE fleet');
  const session = lake.clientSql(catalog, namespace);
  const context = { lake, sql, session };
  await lake.execute('CREATE TABLE trips (id BIGINT NOT NULL, ' +
    'ts TIMESTAMPTZ, fare DOUBLE, day DATE) PARTITIONED BY (day) ' +
    "TBLPROPERTIES ('format-version'='2', " +
    "'write.delete.mode'='merge-on-read', " +
    "'write.update.mode'='merge-on-read')", sql);
  const dayOf = (id) => tripDays[id % 4];
  const rows = [...tripRows(1, 16, dayOf), ...tripRows(17, 16, dayOf)];
  Object.assign(rows[2], { ts: null });
  Object.assign(rows[4], { fare: Number.NaN });
  Object.assign(rows[1], { fare: null });
  Object.assign(rows[29], { ts: '2026-12-03 23:59:59', fare: 1e9 });
  Object.assign(rows[30], { fare: 5e9 });
  const model = new Map(rows.map((row) => [row.id, row]));
  await lake.execute(`INSERT INTO trips VALUES ${
    tripValues(rows.slice(0, 16))}`, sql);
  await lake.execute(`INSERT INTO trips VALUES ${tripValues(rows.slice(16))}`,
    sql);
  await topNAgree(context, 'loaded', model);

  // Position deletes empty one partition through the runtime path and
  // remove the latest trip and the largest fare.
  await lake.execute("DELETE FROM trips WHERE CAST(day AS STRING) = " +
    "'2026-12-04'", sql);
  await lake.execute('DELETE FROM trips WHERE id IN (30, 31)', sql);
  for (const [key, row] of model) {
    if (row.day === '2026-12-04' || key === 30 || key === 31) {
      model.delete(key);
    }
  }
  await topNAgree(context, 'position deletes', model);

  // A bucket field joins the spec; new files land under spec 1.
  await lake.execute('ALTER TABLE trips ADD PARTITION FIELD bucket(4, id)',
    sql);
  const added = tripRows(33, 8, (id) => (id === 40 ? '2026-12-05' :
    tripDays[id % 2]));
  await lake.execute(`INSERT INTO trips VALUES ${tripValues(added)}`, sql);
  for (const row of added) {
    model.set(row.id, row);
  }
  await lake.execute("DELETE FROM trips WHERE CAST(id AS STRING) = '40'",
    sql);
  model.delete(40);
  await topNAgree(context, 'spec evolution', model);

  // Format v3: a deletion vector empties the file LIMIT 1 reads first.
  await lake.execute("CALL system.upgrade_table('fleet.trips', 3)", sql);
  const [[firstFile]] = await lake.rows('SELECT _file FROM trips LIMIT 1',
    sql);
  const doomed = (await lake.rows('SELECT id FROM trips WHERE _file = ' +
    `'${firstFile}'`, sql)).map(([key]) => Number(key));
  assert.ok(doomed.length > 0);
  await lake.execute(`DELETE FROM trips WHERE id IN (${doomed.join(', ')})`,
    sql);
  for (const key of doomed) {
    model.delete(key);
  }
  const [[nextFile]] = await lake.rows('SELECT _file FROM trips LIMIT 1',
    sql);
  assert.notEqual(nextFile, firstFile, 'LIMIT 1 read a fully deleted file');
  await topNAgree(context, 'deletion vectors', model);
  // Deletion vectors empty a whole day; the files stay in the manifests.
  await lake.execute("DELETE FROM trips WHERE CAST(day AS STRING) = " +
    "'2026-12-03'", sql);
  for (const [key, row] of model) {
    if (row.day === '2026-12-03') {
      model.delete(key);
    }
  }
  await topNAgree(context, 'emptied by deletion vectors', model);
  lake.assertNoServerErrors();
});
