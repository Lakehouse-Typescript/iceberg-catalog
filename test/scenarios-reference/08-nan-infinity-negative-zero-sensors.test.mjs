// Reference scenario 08: NaN, infinities, and signed zeros in sensor feeds
// on Apache Spark + Iceberg Java + Apache Polaris.
//
// The reference port of test/scenarios/08-nan-infinity-negative-zero-
// sensors.test.mjs. A plant ingests seven sensor feeds, one data file each:
// a burst of NaN faults, a feed of -0.0 readings, a +0.0 feed, saturated and
// frozen sensors (+/-Infinity, +/-Number.MAX_VALUE, subnormals), ordinary
// readings, an offline feed of NULLs, and values that only survive as
// single-precision floats. The metrics of every file must count NaNs and
// keep them out of the bounds; Spark SQL must follow its own semantics (NaN
// equals NaN and sorts above every number, -0.0 equals 0.0) for predicates,
// ordering, grouping, aggregates, and joins, even when a file holds only
// NaNs or only -0.0; a calibration table partitions by identity on a
// double; and the HTTP wire must carry every special value.
//
// What differs from the catalog trio: the TypeScript client still writes
// the feeds, Spark replaces the catalog's SQL, and metadata tables are
// namespace-qualified and return maps and structs instead of JSON text.
// Polaris has no REST scan planning, so client scans plan locally. The wire
// format is the Spark shim's (no `icebergType`, float columns typed
// `float`); the catalog's rule that a tagged double must be non-finite is a
// codec detail of the catalog (HARNESS), and Spark implements isnan(), which
// the catalog answers with 501. "Pushed-down" checks are compared with the
// same predicate on an unpushed read (a LIMIT subquery stops Spark from
// pushing filters into the Iceberg scan), which separates Spark's own
// semantics from Iceberg file pruning.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const floatMax = 3.4028234663852886e38;
const max = Number.MAX_VALUE;

/** Spark SQL ordering for doubles: NaN is the largest, -0.0 equals 0.0. */
function sparkCompare(left, right) {
  if (Number.isNaN(left)) {
    return Number.isNaN(right) ? 0 : 1;
  }
  if (Number.isNaN(right)) {
    return -1;
  }
  return left < right ? -1 : Number(left > right);
}

/** Equal under SQL value semantics: NaN matches NaN, -0.0 matches 0.0. */
function sameNumber(actual, expected) {
  if (expected === null || actual === null) {
    return actual === expected;
  }
  return sparkCompare(actual, expected) === 0;
}

function numberWire(value) {
  if (value === null) {
    return null;
  }
  if (Number.isNaN(value)) {
    return { $type: 'double', value: 'NaN' };
  }
  if (Object.is(value, -0)) {
    return { $type: 'double', value: '-0' };
  }
  if (!Number.isFinite(value)) {
    return { $type: 'double', value: value > 0 ? 'Infinity' : '-Infinity' };
  }
  return value;
}

function buildFeeds() {
  const random = seededRandom(808);
  return [
    ['nan-burst', [Number.NaN, Number.NaN, Number.NaN]],
    ['neg-zero', [-0, -0]],
    ['pos-zero', [0]],
    ['extremes', [
      Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, max, -max, 5e-324,
      -5e-324, Number.NaN, null,
    ]],
    // Quarter steps keep every sum exact in binary floating point.
    ['normal', Array.from({ length: 12 }, () =>
      random.integer(-400, 400) / 4)],
    ['offline', [null, null]],
    ['float-edge', [
      0.1, 16_777_217, 3.4028235677973366e38, 1e-46, -1e-46, floatMax,
    ]],
  ];
}

function buildRows(feeds) {
  let k = 0n;
  return feeds.flatMap(([feed, values]) => values.map((reading) => {
    k += 1n;
    return {
      k,
      feed,
      reading,
      temp: reading === null ? null : Math.fround(reading),
    };
  }));
}

const keys = (rows) => rows.map(({ k }) => k);

function decodeBound(hex, width) {
  const bytes = Buffer.from(hex, 'hex');
  assert.equal(bytes.length, width, `bound ${hex}`);
  return width === 8 ? bytes.readDoubleLE(0) : bytes.readFloatLE(0);
}

/**
 * Spark returns `.files` metrics as wire maps. Converts one into the shape
 * the catalog's JSON text has: counts as decimal strings, bounds as hex.
 */
function metricMap(value) {
  return Object.fromEntries((value?.entries ?? []).map(([id, item]) => {
    if (item === null) {
      return [id, undefined];
    }
    return [id, item.$type === 'binary'
      ? Buffer.from(item.base64, 'base64').toString('hex')
      : item.value];
  }));
}

/** A key that keeps -0.0, NaN, and NULL apart. */
const zeroAware = (value) => (Object.is(value, -0) ? '-0' : String(value));

test('08 NaN, infinities, and signed zeros across sensor feeds', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['iot'] };
  const readings = { namespace: ['iot'], name: 'readings' };
  const calibration = { namespace: ['iot'], name: 'calibration' };
  const feeds = buildFeeds();
  const rows = buildRows(feeds);
  const calibrationRows = [
    [1n, Number.NaN], [2n, -0], [3n, 0], [4n, null], [5n, 1.5],
    [6n, Number.NaN], [7n, Number.POSITIVE_INFINITY],
  ].map(([k, bias]) => ({ k, bias }));

  const sqlKeys = async (predicate) => (await lake.rows(
    `SELECT k FROM readings WHERE ${predicate} ORDER BY k`, sql))
    .map(([k]) => k);
  // Spark does not push a filter below a LIMIT, so this reads every file.
  const unprunedKeys = async (predicate) => (await lake.rows(
    'SELECT k FROM (SELECT * FROM readings LIMIT 1000) all_rows ' +
      `WHERE ${predicate} ORDER BY k`, sql))
    .map(([k]) => k);

  await t.test('ingest seven sensor feeds as one data file each', async () => {
    await catalog.createNamespace(['iot'], { owner: 'plant-telemetry' });
    await catalog.createTable(readings, {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'k', required: true, type: 'long' },
        { id: 2, name: 'feed', required: true, type: 'string' },
        { id: 3, name: 'reading', required: false, type: 'double' },
        { id: 4, name: 'temp', required: false, type: 'float' },
      ],
    }, { formatVersion: 2 });
    for (const [feed] of feeds) {
      await catalog.append(readings, rows.filter((row) => row.feed === feed));
    }
    await catalog.createTable(calibration, {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'k', required: true, type: 'long' },
        { id: 2, name: 'bias', required: false, type: 'double' },
      ],
    }, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 2, 'field-id': 1000, name: 'bias', transform: 'identity',
        }],
      },
    });
    await catalog.append(calibration, calibrationRows);
    const [[count, files]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT _file) FROM readings', sql);
    assert.deepEqual([count, files], [BigInt(rows.length), 7n]);
    const scanned = await collect(catalog.scan(readings));
    scanned.sort((left, right) => (left.k < right.k ? -1 : 1));
    for (const [index, row] of scanned.entries()) {
      assert.ok(Object.is(row.reading, rows[index].reading), `k ${row.k}`);
      assert.ok(Object.is(row.temp, rows[index].temp), `temp k ${row.k}`);
    }
  });

  await t.test('count NaNs per file and keep them out of the bounds', async () => {
    const owners = new Map((await lake.rows(
      'SELECT DISTINCT _file, feed FROM readings', sql)));
    const files = await lake.rows(
      'SELECT file_path, value_counts, null_value_counts, ' +
        'nan_value_counts, lower_bounds, upper_bounds FROM iot.readings.files',
      sql,
    );
    assert.equal(files.length, feeds.length);
    for (const [path, ...metrics] of files) {
      const feed = owners.get(path);
      const [values, nulls, nans, lower, upper] = metrics.map(metricMap);
      for (const [id, column, width] of [[3, 'reading', 8], [4, 'temp', 4]]) {
        const data = rows.filter((row) => row.feed === feed)
          .map((row) => row[column]);
        const finite = data.filter((value) =>
          value !== null && !Number.isNaN(value));
        const label = `${feed} ${column}`;
        assert.equal(values[id], String(data.length), label);
        assert.equal(
          nulls[id], String(data.filter((value) => value === null).length),
          label);
        assert.equal(
          nans[id], String(data.filter((value) => Number.isNaN(value)).length),
          label);
        if (finite.length === 0) {
          assert.equal(lower[id], undefined, `${label} lower`);
          assert.equal(upper[id], undefined, `${label} upper`);
          continue;
        }
        const low = decodeBound(lower[id], width);
        const high = decodeBound(upper[id], width);
        assert.ok(!Number.isNaN(low) && !Number.isNaN(high), label);
        // Either zero sign is a sound bound for a file holding -0.0 and 0.0.
        const min = finite.reduce((a, b) => (b < a ? b : a));
        const highest = finite.reduce((a, b) => (b > a ? b : a));
        assert.ok(low === min, `${label} lower ${low} vs ${min}`);
        assert.ok(high === highest, `${label} upper ${high} vs ${highest}`);
      }
    }
  });

  await t.test('answer unambiguous NaN, infinity, and NULL predicates exactly', async () => {
    const isNan = Number.isNaN;
    const cases = [
      ['reading IS NULL', (v) => v === null],
      ['reading IS NOT NULL', (v) => v !== null],
      ["reading = CAST('NaN' AS DOUBLE)", (v) => v !== null && isNan(v)],
      ["reading <=> CAST('NaN' AS DOUBLE)", (v) => v !== null && isNan(v)],
      ["reading = CAST('-Infinity' AS DOUBLE)", (v) => v === -Infinity],
      ["reading BETWEEN CAST('-Infinity' AS DOUBLE) AND " +
        "CAST('Infinity' AS DOUBLE)", (v) => v !== null && !isNan(v)],
      ['reading <= 0', (v) => v !== null && sparkCompare(v, 0) <= 0],
      ['reading < -1e308', (v) => v !== null && v < -1e308],
      ['reading < 1e-323', (v) => v !== null && v < 1e-323],
      ['reading = 5e-324', (v) => v === 5e-324],
      ['reading = 1.7976931348623157e308', (v) => v === max],
      ["reading IN (0.0, CAST('NaN' AS DOUBLE))",
        (v) => v !== null && (isNan(v) || v === 0)],
      ['reading NOT IN (0.0)', (v) => v !== null && sparkCompare(v, 0) !== 0],
      ['reading <> reading', () => false],
      ["reading < CAST('NaN' AS DOUBLE)", (v) => v !== null && !isNan(v)],
      ["reading > CAST('NaN' AS DOUBLE)", () => false],
      ["temp = CAST('NaN' AS FLOAT)", (v, row) =>
        row.temp !== null && isNan(row.temp)],
      ['temp <= 0', (v, row) => row.temp !== null && row.temp <= 0],
    ];
    for (const [predicate, matches] of cases) {
      const expected = keys(rows.filter((row) =>
        matches(row.reading, row)));
      assert.deepEqual(await sqlKeys(predicate), expected, predicate);
    }
    const scans = [
      [{ column: 'reading', op: 'is-nan' },
        (v) => v !== null && Number.isNaN(v)],
      [{ column: 'reading', op: 'not-nan' },
        (v) => v === null || !Number.isNaN(v)],
      [{ column: 'reading', op: 'is-null' }, (v) => v === null],
      [{ column: 'reading', op: 'lt', value: -1e308 },
        (v) => v !== null && v < -1e308],
      [{ column: 'reading', op: 'eq', value: 5e-324 }, (v) => v === 5e-324],
    ];
    for (const [where, matches] of scans) {
      const expected = keys(rows.filter((row) => matches(row.reading)));
      const scanned = await collect(catalog.scan(readings, {
        planning: 'client', columns: ['k'], where,
      }));
      assert.deepEqual(
        keys(scanned).sort((a, b) => (a < b ? -1 : 1)),
        expected,
        `client ${JSON.stringify(where)}`,
      );
    }
  });

  await t.test('answer NaN predicates through server-side scan planning', {
    skip: 'UNSUPPORTED Polaris: no REST scan-planning endpoints ' +
      '(planTableScan is not advertised in /v1/config)',
  }, () => {});

  await t.test('order NaN last ascending and group -0.0 with 0.0', async () => {
    const ascending = [...rows].sort((left, right) => {
      if (left.reading === null || right.reading === null) {
        if (left.reading === right.reading) {
          return Number(left.k - right.k);
        }
        return left.reading === null ? -1 : 1;
      }
      return sparkCompare(left.reading, right.reading) ||
        Number(left.k - right.k);
    });
    assert.deepEqual(
      (await lake.rows('SELECT k FROM readings ORDER BY reading, k', sql))
        .map(([k]) => k),
      keys(ascending),
    );
    const descending = [...rows].sort((left, right) => {
      if (left.reading === null || right.reading === null) {
        if (left.reading === right.reading) {
          return Number(left.k - right.k);
        }
        return left.reading === null ? 1 : -1;
      }
      return sparkCompare(right.reading, left.reading) ||
        Number(left.k - right.k);
    });
    assert.deepEqual(
      (await lake.rows(
        'SELECT k FROM readings ORDER BY reading DESC, k', sql))
        .map(([k]) => k),
      keys(descending),
    );
    const groups = [];
    for (const { reading } of rows) {
      const group = groups.find(([key]) =>
        (key === null ? reading === null : reading !== null &&
          sparkCompare(key, reading) === 0));
      if (group) {
        group[1] += 1n;
      } else {
        groups.push([reading === 0 ? 0 : reading, 1n]);
      }
    }
    groups.sort(([left], [right]) => {
      if (left === null || right === null) {
        return left === null ? -1 : 1;
      }
      return sparkCompare(left, right);
    });
    const grouped = await lake.rows(
      'SELECT reading, COUNT(*) FROM readings GROUP BY reading ' +
        'ORDER BY reading',
      sql,
    );
    assert.equal(grouped.length, groups.length);
    for (const [index, [key, count]] of grouped.entries()) {
      const [expectedKey, expectedCount] = groups[index];
      assert.ok(
        expectedKey === null ? key === null : Object.is(key, expectedKey) ||
          (Number.isNaN(key) && Number.isNaN(expectedKey)),
        `group ${index}: ${key} vs ${expectedKey}`,
      );
      assert.equal(count, expectedCount, `group ${expectedKey}`);
    }
    const [[distinct]] = await lake.rows(
      'SELECT COUNT(DISTINCT reading) FROM readings', sql);
    assert.equal(distinct, BigInt(groups.filter(([key]) =>
      key !== null).length));
  });

  await t.test('aggregate NaN and infinities per feed with Spark semantics', async () => {
    const result = await lake.rows(
      'SELECT feed, MIN(reading), MAX(reading), SUM(reading), ' +
        'AVG(reading), COUNT(reading) FROM readings GROUP BY feed ' +
        'ORDER BY feed',
      sql,
    );
    const expected = feeds.map(([feed, values]) => {
      const present = values.filter((value) => value !== null);
      if (present.length === 0) {
        return [feed, null, null, null, null, 0n];
      }
      const sorted = [...present].sort(sparkCompare);
      const sum = present.reduce((total, value) => total + value, 0);
      return [
        feed, sorted[0], sorted.at(-1), sum, sum / present.length,
        BigInt(present.length),
      ];
    }).sort(([left], [right]) => (left < right ? -1 : 1));
    assert.deepEqual(result.map(([feed]) => feed),
      expected.map(([feed]) => feed));
    for (const [index, row] of result.entries()) {
      const want = expected[index];
      for (const column of [1, 2, 3, 4]) {
        assert.ok(
          sameNumber(row[column], want[column]),
          `${want[0]} column ${column}: ${row[column]} vs ${want[column]}`,
        );
      }
      assert.equal(row[5], want[5], `${want[0]} count`);
    }
  });

  await t.test('join readings to thresholds on NaN and signed-zero keys', async () => {
    await lake.execute(
      'CREATE TABLE thresholds (key DOUBLE, label STRING)', sql);
    const thresholds = [
      [Number.NaN, 'fault'], [-0, 'idle'], [Number.POSITIVE_INFINITY,
        'saturated'], [Number.NEGATIVE_INFINITY, 'frozen'],
    ];
    await lake.execute(
      'INSERT INTO thresholds VALUES ($1, $2), ($3, $4), ($5, $6), ($7, $8)',
      { ...sql, parameters: thresholds.flatMap(([key, label]) =>
        [numberWire(key), label]) },
    );
    const joined = await lake.rows(
      'SELECT r.k, t.label FROM readings r JOIN thresholds t ' +
        'ON r.reading = t.key ORDER BY r.k',
      sql,
    );
    const expected = rows.flatMap((row) => {
      const match = row.reading === null
        ? undefined
        : thresholds.find(([key]) => sparkCompare(key, row.reading) === 0);
      return match ? [[row.k, match[1]]] : [];
    });
    assert.deepEqual(joined, expected);
    const [[unmatched]] = await lake.rows(
      'SELECT COUNT(*) FROM readings r LEFT JOIN thresholds t ' +
        'ON r.reading = t.key WHERE t.label IS NULL AND ' +
        'r.reading IS NOT NULL',
      sql,
    );
    assert.equal(unmatched, BigInt(rows.filter(({ reading }) =>
      reading !== null).length - expected.length));
  });

  await t.test('partition calibration by identity on a double with NaN and -0.0', async () => {
    const response = await lake.sqlRequest(
      'SELECT partition, record_count FROM iot.calibration.files', sql);
    const body = await response.json();
    const files = body.rows.map(([partition, count]) =>
      `${JSON.stringify(partition.fields.bias)}=${count.value}`).sort();
    assert.deepEqual(files, [
      '-0', '0', null, 1.5, 'Infinity', 'NaN',
    ].map((value) => {
      let wire = value;
      if (typeof value === 'string' && value !== '0') {
        wire = { $type: 'double', value };
      } else if (value === '0') {
        wire = 0;
      }
      return `${JSON.stringify(wire)}=${value === 'NaN' ? 2 : 1}`;
    }).sort());
    const partitions = await lake.rows(
      'SELECT k, bias, _partition FROM calibration ORDER BY k', sql);
    for (const [k, bias, partition] of partitions) {
      const expected = calibrationRows.find((row) => row.k === k).bias;
      assert.ok(Object.is(bias, expected), `bias of ${k}`);
      assert.ok(Object.is(partition.fields.bias, expected), `partition ${k}`);
    }
    const probe = async (predicate) => (await lake.rows(
      `SELECT k FROM calibration WHERE ${predicate} ORDER BY k`, sql))
      .map(([k]) => k);
    assert.deepEqual(await probe("bias = CAST('NaN' AS DOUBLE)"), [1n, 6n]);
    assert.deepEqual(await probe('bias IS NULL'), [4n]);
    assert.deepEqual(
      await probe("bias = CAST('Infinity' AS DOUBLE)"), [7n]);
    assert.deepEqual(await probe('bias < 1'), [2n, 3n]);
    const grouped = await lake.rows(
      'SELECT bias, COUNT(*) FROM calibration GROUP BY bias ORDER BY bias',
      sql,
    );
    assert.deepEqual(
      grouped.map(([bias, count]) => [zeroAware(bias), count]),
      [['null', 1n], ['0', 2n], ['1.5', 1n], ['Infinity', 1n], ['NaN', 2n]],
    );
  });

  await t.test('carry special doubles through JSON, NDJSON, and parameters', async () => {
    const query = 'SELECT k, reading, temp FROM readings ' +
      "WHERE feed IN ('extremes', 'neg-zero', 'float-edge') ORDER BY k";
    const expected = rows
      .filter(({ feed }) => ['extremes', 'neg-zero', 'float-edge']
        .includes(feed))
      .map((row) => [
        { $type: 'bigint', value: String(row.k) },
        numberWire(row.reading),
        numberWire(row.temp),
      ]);
    const json = await (await lake.sqlRequest(query, sql)).json();
    // Spark's type names; the shim reports no Iceberg type.
    assert.deepEqual(json.columns.map(({ type }) => type),
      ['bigint', 'double', 'float']);
    assert.deepEqual(json.rows, expected);
    const frames = (await (await lake.sqlRequest(query, {
      ...sql, accept: 'application/x-ndjson',
    })).text()).split('\n').filter(Boolean).map((line) => JSON.parse(line));
    assert.deepEqual(
      frames.filter(({ type }) => type === 'row').map(({ values }) => values),
      expected,
    );
    const specials = ['NaN', '-0', 'Infinity', '-Infinity'].map((value) =>
      ({ $type: 'double', value }));
    const echoed = await (await lake.sqlRequest(
      'SELECT $1, $2, $3, $4', { ...sql, parameters: specials })).json();
    assert.deepEqual(echoed.rows, [specials]);
    // The catalog answers isnan() with 501; Spark implements it.
    const [[nanCount]] = await lake.rows(
      'SELECT COUNT(*) FROM readings WHERE isnan(reading)', sql);
    assert.equal(nanCount, BigInt(rows.filter(({ reading }) =>
      reading !== null && Number.isNaN(reading)).length));
    const tenth = rows.find(({ reading }) => reading === 0.1);
    const single = await lake.query(
      'SELECT CAST(0.1 AS FLOAT), CAST(16777217 AS FLOAT), ' +
        'CAST(3.5e38 AS FLOAT), temp * temp, temp + temp FROM readings ' +
        'WHERE k = $1',
      { ...sql, parameters: [tenth.k] },
    );
    const f = Math.fround(0.1);
    assert.deepEqual(single.rows, [[
      f, 16_777_216, Number.POSITIVE_INFINITY, Math.fround(f * f),
      Math.fround(f + f),
    ]]);
    assert.deepEqual(single.types.slice(3), ['float', 'float']);
    lake.assertNoServerErrors();
  });

  await t.test('reject a finite number sent as a tagged double parameter', {
    skip: 'HARNESS: `{ $type: "double" }` tags belong to the HTTP value ' +
      'codec; the Spark shim inlines any tagged double as a literal',
  }, () => {});

  await t.test('treat -0.0 and 0.0 as equal in pushed-down comparisons', {
    todo: 'BUG Iceberg Java: Spark pushes `reading = 0` (and IN, <=>, >= 0) ' +
      'into the Iceberg scan as equal(0.0); InclusiveMetricsEvaluator and ' +
      'the partition evaluator compare with Double.compare (-0.0 < 0.0), ' +
      'so files whose bounds or identity partition are -0.0 are dropped and ' +
      '"= 0" misses the -0.0 rows that the same query returns on an ' +
      'unpushed read (also for files Spark wrote itself)',
  }, async () => {
    assert.deepEqual(
      await lake.rows("SELECT CAST('-0.0' AS DOUBLE) = 0, " +
        "CAST('-0.0' AS DOUBLE) < 0, CAST('-0.0' AS DOUBLE) >= 0", sql),
      [[true, false, true]],
    );
    const zero = (v) => v !== null && !Number.isNaN(v) && v === 0;
    const cases = [
      ['reading = 0', (row) => zero(row.reading)],
      ['reading < 0', (row) => row.reading !== null && row.reading < 0],
      ['reading <> 0', (row) => row.reading !== null &&
        sparkCompare(row.reading, 0) !== 0],
      ['reading BETWEEN 0 AND 1', (row) => row.reading !== null &&
        row.reading >= 0 && row.reading <= 1],
      ['temp = 0', (row) => zero(row.temp)],
      ['temp < 0', (row) => row.temp !== null && row.temp < 0],
    ];
    const failures = [];
    for (const [predicate, matches] of cases) {
      const expected = keys(rows.filter(matches));
      // Spark's own semantics agree with the oracle when nothing is pruned.
      assert.deepEqual(await unprunedKeys(predicate), expected,
        `unpruned ${predicate}`);
      const actual = await sqlKeys(predicate);
      if (JSON.stringify(actual.map(String)) !==
        JSON.stringify(expected.map(String))) {
        failures.push(predicate);
      }
    }
    for (const parameter of [0, { $type: 'double', value: '-0' }]) {
      const actual = (await lake.rows(
        'SELECT k FROM readings WHERE reading = $1 ORDER BY k',
        { ...sql, parameters: [parameter] })).map(([k]) => k);
      if (actual.length !== rows.filter((row) => zero(row.reading)).length) {
        failures.push(`reading = ${JSON.stringify(parameter)}`);
      }
    }
    const calibrated = (await lake.rows(
      'SELECT k FROM calibration WHERE bias = 0 ORDER BY k', sql))
      .map(([k]) => k);
    if (calibrated.length !== 2) {
      failures.push('bias = 0');
    }
    assert.deepEqual(failures, []);
  });

  await t.test('rank NaN above every number in pushed-down range predicates', {
    todo: 'BUG Iceberg Java: Spark ranks NaN above every number, but ' +
      'pushes `reading > 1e308` into the Iceberg scan as greaterThan, and ' +
      'InclusiveMetricsEvaluator.gt/gtEq return ROWS_CANNOT_MATCH for a ' +
      'NaN-only file (containsNaNsOnly), so the nan-burst rows vanish ' +
      'while NaN rows in mixed files (k 13) are returned; the unpushed read ' +
      'returns all of them',
  }, async () => {
    const [[literal]] = await lake.rows(
      "SELECT COUNT(*) FROM VALUES (CAST('NaN' AS DOUBLE)) AS v(x) " +
        'WHERE x > 1e308',
      sql,
    );
    assert.equal(literal, 1n);
    const cases = [
      ['reading > 1e308', 'reading', 1e308],
      ['reading > 0', 'reading', 0],
      ['reading >= 1', 'reading', 1],
      ['temp > 3.4e38', 'temp', 3.4e38],
    ];
    for (const [predicate, column, bound] of cases) {
      const expected = keys(rows.filter((row) => row[column] !== null &&
        sparkCompare(row[column], bound) > (predicate.includes('>=') ? -1 :
          0)));
      assert.deepEqual(await unprunedKeys(predicate), expected,
        `unpruned ${predicate}`);
      assert.deepEqual(await sqlKeys(predicate), expected, predicate);
    }
  });

  await t.test('keep NaN, infinity, and -0.0 partitions apart in .partitions', async () => {
    const partitions = await lake.rows(
      'SELECT partition, record_count FROM iot.calibration.partitions', sql);
    assert.equal(partitions.length, 6);
    assert.equal(new Set(partitions.map(([partition]) =>
      zeroAware(partition.fields.bias))).size, 6);
  });

  await t.test('return +0.0 for DISTINCT like GROUP BY, whatever the input order', async () => {
    const negative = rows.find(({ reading }) => Object.is(reading, -0)).k;
    const positive = rows.find(({ reading }) => Object.is(reading, 0)).k;
    for (const [first, second] of [
      [negative, positive],
      [positive, negative],
    ]) {
      const result = await lake.rows(
        'SELECT DISTINCT x FROM (SELECT reading AS x FROM readings ' +
          'WHERE k = $1 UNION ALL SELECT reading FROM readings WHERE k = $2) u',
        { ...sql, parameters: [first, second] },
      );
      assert.equal(result.length, 1);
      assert.ok(Object.is(result[0][0], 0),
        `k ${first} first: ${Object.is(result[0][0], -0) ? '-0' : 'other'}`);
    }
  });
});
