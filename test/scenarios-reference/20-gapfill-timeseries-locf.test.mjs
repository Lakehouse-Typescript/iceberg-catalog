// Reference port of test/scenarios/20-gapfill-timeseries-locf.test.mjs on
// Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs from the TypeScript-trio scenario: SQL runs on Spark SQL
// (ANSI mode) through the reference shim, which returns timestamps as UTC
// wall-clock text without a `Z` (`isoMicros()` here formats that way),
// day-time intervals as Java Duration text (`PT0.000001S`), Spark type
// names (`int`, `timestamp`), and no row counts (the CTAS is checked
// through the snapshot's `added-records`). Spark rejects a correlated
// scalar subquery beside GROUP BY, so the deduplication report groups in a
// CTE first (same rows). Spark 4.1 accepts the same
// `MAX RECURSION LEVEL` syntax with the same default of 100 levels; the
// limit error is Spark's RECURSION_LEVEL_LIMIT_EXCEEDED (a client error
// from the shim) instead of the catalog's 422 LIMIT_EXCEEDED. Each report
// is replayed in an in-process iceberg-sql session over Polaris;
// differences are checked in the last subtest.
//
// Scenario 20: gap-filling irregular IoT telemetry.
//
// Freezer sensors send heartbeats at irregular intervals with microsecond
// timestamps. The four-hour window under study runs from 22:00 on the
// 2024 leap day across midnight and the month end to 02:00 on 1 March.
// One sensor has a 25-minute outage and readings exactly ten minutes
// apart, one reports around midnight down to the last microsecond of
// February and sends a NULL temperature, one never reports at all, and
// one is redelivered so several readings share a microsecond.
//
// The platform builds a dense minute calendar (recursively and from digit
// tables), deduplicates, carries the last observation forward with a
// staleness limit, interpolates linearly with exact decimals, finds
// outages with LAG, downsamples to hours including silent ones, and
// computes trailing RANGE-interval windows. Every number is recomputed in
// JavaScript with BigInt microseconds and Spark's decimal rounding.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
  units,
} from './reference-lakehouse.mjs';

const sensors = ['s-01', 's-02', 's-03', 's-04'];
const minuteMicros = 60_000_000n;
const gridMinutes = 240;
const startMicros = BigInt(Date.UTC(2024, 1, 29, 22)) * 1000n;
const endMicros = startMicros + BigInt(gridMinutes) * minuteMicros;
const staleMinutes = 10;
const outageMicros = 10n * minuteMicros;

const sensorSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'sensor_id', required: true, type: 'string' },
    { id: 2, name: 'site', required: true, type: 'string' },
  ],
};

const readingSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'sensor_id', required: true, type: 'string' },
    { id: 2, name: 'reading_ts', required: true, type: 'timestamptz' },
    { id: 3, name: 'temp_c', required: false, type: 'decimal(6,2)' },
    { id: 4, name: 'ingest_id', required: true, type: 'long' },
  ],
};

const micros = (iso, extra = 0n) => BigInt(Date.parse(iso)) * 1000n + extra;

/** The shim's timestamp text: UTC wall clock, no `Z`. */
function isoMicros(value) {
  const base = new Date(Number(value / 1000n)).toISOString().slice(0, 19);
  const fraction = String(value % 1_000_000n).padStart(6, '0')
    .replace(/0+$/u, '');
  return `${base}${fraction ? `.${fraction}` : ''}`;
}

/** Reads a timestamp with or without an explicit UTC designator. */
function utcMs(text) {
  return Date.parse(/(?:Z|[+-]\d\d:\d\d)$/u.test(text) ? text : `${text}Z`);
}

/** Java Duration text of a sub-minute day-time interval in microseconds. */
function durationText(value) {
  const sign = value < 0n ? '-' : '';
  const absolute = value < 0n ? -value : value;
  const fraction = String(absolute % 1_000_000n).padStart(6, '0')
    .replace(/0+$/u, '');
  return `PT${sign}${absolute / 1_000_000n}${fraction ? `.${fraction}` : ''}S`;
}

function generateReadings() {
  const random = seededRandom(20_2402);
  const readings = [];
  let ingest = 1n;
  const push = (sensor, ts, cents) => {
    readings.push({
      sensor_id: sensor,
      reading_ts: ts,
      temp_c: cents === null ? null : money(cents),
      ingest_id: ingest,
    });
    ingest += 1n;
  };
  const jitter = (seconds) =>
    BigInt(random.integer(...seconds)) * 1_000_000n +
    BigInt(random.integer(0, 999_999));
  let temp = 300;
  const drift = () => {
    temp += random.integer(-25, 25);
    return random.chance(0.03) ? null : temp;
  };
  let ts = startMicros + jitter([0, 59]);
  while (ts < micros('2024-03-01T00:50:00Z')) {
    push('s-01', ts, drift());
    ts += jitter([60, 240]);
    if (ts > micros('2024-02-29T23:30:00Z') &&
      ts < micros('2024-02-29T23:55:00Z')) {
      // A 25-minute outage.
      ts = micros('2024-02-29T23:55:00Z') + jitter([0, 59]);
    }
  }
  // Exactly ten minutes apart, then ten minutes and one microsecond.
  push('s-01', micros('2024-03-01T01:00:00Z'), 310);
  push('s-01', micros('2024-03-01T01:10:00Z'), 290);
  push('s-01', micros('2024-03-01T01:20:00Z', 1n), 270);
  temp = 270;
  ts = micros('2024-03-01T01:21:00Z') + jitter([0, 59]);
  while (ts < endMicros) {
    push('s-01', ts, drift());
    ts += jitter([60, 240]);
  }
  for (const [iso, extra, cents] of [
    ['2024-02-29T22:15:00Z', 250_000n, 150],
    ['2024-02-29T22:45:30Z', 0n, 140],
    ['2024-02-29T23:50:00Z', 500_000n, 120],
    ['2024-02-29T23:59:00Z', 1n, 110],
    ['2024-02-29T23:59:59Z', 999_999n, null],
    ['2024-03-01T00:00:00Z', 0n, 100],
    ['2024-03-01T00:00:00Z', 1n, 95],
    ['2024-03-01T00:07:30Z', 0n, 90],
    ['2024-03-01T01:30:00Z', 0n, 60],
    ['2024-03-01T01:59:59Z', 999_999n, 50],
    ['2024-03-01T02:00:00Z', 0n, 45],
  ]) {
    push('s-02', micros(iso, extra), cents);
  }
  temp = -180;
  const freezer = [];
  for (let minute = 2; minute < gridMinutes; minute += 5) {
    const at = startMicros + BigInt(minute) * minuteMicros + jitter([0, 59]);
    push('s-04', at, drift() ?? temp);
    freezer.push(readings.at(-1));
  }
  // A redelivery: corrected values at the same microsecond, and one
  // byte-for-byte duplicate.
  const late = [];
  for (const index of [3, 17, 30]) {
    const original = freezer[index];
    push('s-04', original.reading_ts, units(original.temp_c) + 7n);
    late.push(readings.at(-1));
  }
  push('s-04', freezer[40].reading_ts, units(freezer[40].temp_c));
  late.push(readings.at(-1));
  return { readings, late };
}

/** Rounds n / d half away from zero, like Spark decimal arithmetic. */
function divideHalfUp(numerator, denominator) {
  const negative = (numerator < 0n) !== (denominator < 0n);
  const [n, d] = [numerator < 0n ? -numerator : numerator,
    denominator < 0n ? -denominator : denominator];
  const quotient = (n * 2n + d) / (d * 2n);
  return negative ? -quotient : quotient;
}

function scaled(value, scale) {
  const sign = value < 0n ? '-' : '';
  const digits = String(value < 0n ? -value : value)
    .padStart(scale + 1, '0');
  return `${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

const average = (centsList) => centsList.length
  ? scaled(divideHalfUp(centsList.reduce((sum, value) => sum + value, 0n) *
    10_000n, BigInt(centsList.length)), 6)
  : null;

function deduplicate(readings) {
  const kept = new Map();
  for (const row of readings) {
    const key = `${row.sensor_id}|${row.reading_ts}`;
    if (!kept.has(key) || kept.get(key).ingest_id < row.ingest_id) {
      kept.set(key, row);
    }
  }
  return [...kept.values()].sort((left, right) =>
    left.sensor_id.localeCompare(right.sensor_id) ||
    Number(left.reading_ts - right.reading_ts));
}

/** One row per sensor and minute of [22:00, 02:00). */
function minuteGrid(readings) {
  const clean = deduplicate(readings);
  const grid = [];
  for (const sensor of sensors) {
    for (let index = 0; index < gridMinutes; index += 1) {
      const from = startMicros + BigInt(index) * minuteMicros;
      const inside = clean.filter((row) => row.sensor_id === sensor &&
        row.reading_ts >= from && row.reading_ts < from + minuteMicros);
      const observed = inside.filter((row) => row.temp_c !== null).at(-1);
      grid.push({
        sensor,
        index,
        minute: from,
        readings: BigInt(inside.length),
        observed: observed ? units(observed.temp_c) : null,
      });
    }
  }
  return grid;
}

function locf(grid) {
  let carried = null;
  let carriedIndex = null;
  let sensor = null;
  return grid.map((cell) => {
    if (cell.sensor !== sensor) {
      [sensor, carried, carriedIndex] = [cell.sensor, null, null];
    }
    if (cell.observed !== null) {
      [carried, carriedIndex] = [cell.observed, cell.index];
    }
    const staleness = carriedIndex === null
      ? null
      : cell.index - carriedIndex;
    return [cell.sensor, isoMicros(cell.minute), cell.readings,
      cell.observed === null ? null : money(cell.observed),
      staleness !== null && staleness <= staleMinutes
        ? money(carried)
        : null,
      staleness];
  });
}

function interpolate(grid) {
  return grid.map((cell, position) => {
    const same = (other) => other.sensor === cell.sensor &&
      other.observed !== null;
    let value = null;
    if (cell.observed !== null) {
      value = cell.observed * 10n;
    } else {
      const before = grid.slice(0, position).filter(same).at(-1);
      const after = grid.slice(position + 1).find(same);
      if (before && after) {
        // decimal(7,2) * int / int is decimal(29,13); adding decimal(6,2)
        // gives decimal(30,13); the CAST rounds to three places.
        const step = divideHalfUp(
          (after.observed - before.observed) *
            BigInt(cell.index - before.index) * 10n ** 11n,
          BigInt(after.index - before.index));
        value = divideHalfUp(before.observed * 10n ** 11n + step,
          10n ** 10n);
      }
    }
    return [cell.sensor, isoMicros(cell.minute),
      value === null ? null : scaled(value, 3)];
  });
}

function outages(readings) {
  const clean = deduplicate(readings);
  const gaps = [];
  for (let index = 1; index < clean.length; index += 1) {
    const [previous, current] = [clean[index - 1], clean[index]];
    if (previous.sensor_id === current.sensor_id &&
      current.reading_ts - previous.reading_ts > outageMicros) {
      gaps.push([current.sensor_id, isoMicros(previous.reading_ts),
        isoMicros(current.reading_ts),
        current.reading_ts - previous.reading_ts]);
    }
  }
  return gaps;
}

function hourly(grid) {
  const rows = [];
  for (const sensor of sensors) {
    for (let hour = 0; hour < gridMinutes / 60; hour += 1) {
      const cells = grid.filter((cell) => cell.sensor === sensor &&
        Math.floor(cell.index / 60) === hour);
      const values = cells.map((cell) => cell.observed)
        .filter((value) => value !== null);
      rows.push([
        sensor,
        isoMicros(startMicros + BigInt(hour * 60) * minuteMicros),
        cells.reduce((sum, cell) => sum + cell.readings, 0n),
        BigInt(values.length),
        average(values),
        values.length ? money(values.reduce((a, b) => a < b ? a : b)) : null,
        values.length ? money(values.reduce((a, b) => a > b ? a : b)) : null,
      ]);
    }
  }
  return rows;
}

function trailing(readings) {
  return [...readings]
    .sort((left, right) => left.sensor_id.localeCompare(right.sensor_id) ||
      Number(left.reading_ts - right.reading_ts) ||
      Number(left.ingest_id - right.ingest_id))
    .map((row) => {
      const frame = readings.filter((other) =>
        other.sensor_id === row.sensor_id &&
        other.reading_ts >= row.reading_ts - outageMicros &&
        other.reading_ts <= row.reading_ts);
      const values = frame.filter((other) => other.temp_c !== null)
        .map((other) => units(other.temp_c));
      return [row.sensor_id, isoMicros(row.reading_ts), row.ingest_id,
        BigInt(frame.length), BigInt(values.length),
        values.length
          ? money(values.reduce((sum, value) => sum + value, 0n))
          : null,
        average(values)];
    });
}

const recursiveMinutes = `
  minutes(idx, minute_ts) MAX RECURSION LEVEL ${gridMinutes} AS (
    SELECT 0, TIMESTAMP '2024-02-29T22:00:00Z'
    UNION ALL
    SELECT idx + 1, minute_ts + INTERVAL 1 MINUTE FROM minutes
    WHERE idx < ${gridMinutes - 1}
  )`;

const digits = (alias) => `(VALUES (0), (1), (2), (3), (4), (5), (6), (7),
  (8), (9)) AS ${alias}(d)`;

const digitMinutes = `
  SELECT idx, TIMESTAMP '2024-02-29T22:00:00Z' +
         CAST(idx AS INTERVAL MINUTE) AS minute_ts
  FROM (
    SELECT h.d * 100 + t.d * 10 + u.d AS idx
    FROM ${digits('h')} CROSS JOIN ${digits('t')} CROSS JOIN ${digits('u')}
  ) n
  WHERE idx < ${gridMinutes}`;

const cleanReadings = `
  clean AS (
    SELECT sensor_id, reading_ts, temp_c FROM (
      SELECT r.*, ROW_NUMBER() OVER (
               PARTITION BY sensor_id, reading_ts
               ORDER BY ingest_id DESC) AS keep
      FROM readings r) d
    WHERE keep = 1
  )`;

const gridCtes = `
  WITH RECURSIVE ${recursiveMinutes}, ${cleanReadings}, per_minute AS (
    SELECT sensor_id, DATE_TRUNC('MINUTE', reading_ts) AS minute_ts,
           COUNT(*) AS readings,
           MAX_BY(temp_c, reading_ts) FILTER (WHERE temp_c IS NOT NULL)
             AS observed
    FROM clean
    GROUP BY sensor_id, DATE_TRUNC('MINUTE', reading_ts)
  ), grid AS (
    SELECT s.sensor_id, m.idx, m.minute_ts,
           COALESCE(p.readings, 0) AS readings, p.observed
    FROM sensors s
    CROSS JOIN minutes m
    LEFT JOIN per_minute p
      ON p.sensor_id = s.sensor_id AND p.minute_ts = m.minute_ts
  )`;

const locfQuery = `${gridCtes}, filled AS (
    SELECT sensor_id, idx, minute_ts, readings, observed,
           LAST_VALUE(observed) IGNORE NULLS OVER w AS carried,
           LAST_VALUE(CASE WHEN observed IS NOT NULL THEN idx END)
             IGNORE NULLS OVER w AS carried_idx
    FROM grid g
    WINDOW w AS (PARTITION BY sensor_id ORDER BY idx
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
  )
  SELECT sensor_id, minute_ts, readings, observed,
         CASE WHEN idx - carried_idx <= ${staleMinutes} THEN carried END
           AS locf,
         idx - carried_idx AS staleness
  FROM filled
  ORDER BY sensor_id, minute_ts`;

const interpolationQuery = `${gridCtes}, neighbours AS (
    SELECT sensor_id, idx, minute_ts, observed,
           LAST_VALUE(observed) IGNORE NULLS OVER before_w AS prev_v,
           LAST_VALUE(CASE WHEN observed IS NOT NULL THEN idx END)
             IGNORE NULLS OVER before_w AS prev_i,
           FIRST_VALUE(observed) IGNORE NULLS OVER after_w AS next_v,
           FIRST_VALUE(CASE WHEN observed IS NOT NULL THEN idx END)
             IGNORE NULLS OVER after_w AS next_i
    FROM grid g
    WINDOW before_w AS (PARTITION BY sensor_id ORDER BY idx
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
           after_w AS (PARTITION BY sensor_id ORDER BY idx
             ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)
  )
  SELECT sensor_id, minute_ts,
         CAST(CASE WHEN observed IS NOT NULL THEN observed
                   WHEN prev_i IS NULL OR next_i IS NULL THEN NULL
                   ELSE prev_v + (next_v - prev_v) * (idx - prev_i) /
                        (next_i - prev_i)
              END AS DECIMAL(8,3)) AS interpolated
  FROM neighbours
  ORDER BY sensor_id, minute_ts`;

test('20 gap-fill time series: dense calendars, LOCF, interpolation, outages, RANGE windows', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const { readings, late } = generateReadings();
  const sensorsId = { namespace: ['iot'], name: 'sensors' };
  const readingsId = { namespace: ['iot'], name: 'readings' };
  const sql = { namespace: ['iot'] };
  let crossChecks = 0;
  const differences = [];
  // iceberg-sql values in the shim's text: timestamps lose the `Z`, and
  // `toWire` maps what else differs (intervals).
  const withoutZone = (rows) => rows.map((row) => row.map((value) =>
    typeof value === 'string' &&
      /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z$/u.test(value)
      ? value.slice(0, -1)
      : value));
  const report = async (query, parameters = [], toWire = (rows) => rows) => {
    const result = await lake.query(query, { ...sql, parameters });
    try {
      const local = await lake.clientSql(catalog, ['iot'])
        .query(query, { parameters });
      assert.deepEqual(toWire(withoutZone(normalizeSqlRows(local.rows))),
        result.rows);
    } catch (error) {
      differences.push(`${query.trim().slice(0, 60)}: ${error.message
        .split('\n')[0]}`);
    }
    crossChecks += 1;
    return result;
  };
  const grid = minuteGrid(readings);

  await t.test('load irregular heartbeats with outages, duplicates and a silent sensor', async () => {
    await catalog.createNamespace(['iot'], { owner: 'cold-chain' });
    await catalog.createTable(sensorsId, sensorSchema, { formatVersion: 2 });
    await catalog.createTable(readingsId, readingSchema, {
      formatVersion: 2,
    });
    await catalog.append(sensorsId, sensors.map((sensor) =>
      ({ sensor_id: sensor, site: sensor === 's-04' ? 'depot' : 'store' })));
    const lateIds = new Set(late.map((row) => row.ingest_id));
    await catalog.append(readingsId,
      readings.filter((row) => !lateIds.has(row.ingest_id)));
    await catalog.append(readingsId, late);
    const { rows } = await report(
      'SELECT s.sensor_id, COUNT(r.ingest_id) FROM sensors s ' +
        'LEFT JOIN readings r ON r.sensor_id = s.sensor_id ' +
        'GROUP BY s.sensor_id ORDER BY s.sensor_id');
    assert.deepEqual(rows, sensors.map((sensor) => [sensor,
      BigInt(readings.filter((row) => row.sensor_id === sensor).length)]));
    assert.equal(rows[2][1], 0n);
  });

  await t.test('keep microsecond timestamps exact across midnight, month end and the leap day', async () => {
    const { rows } = await report(`
      SELECT reading_ts, unix_micros(reading_ts), CAST(reading_ts AS DATE),
             DATE_TRUNC('HOUR', reading_ts), DATE_TRUNC('MONTH', reading_ts),
             CAST(reading_ts AS STRING)
      FROM readings
      WHERE sensor_id = 's-02'
        AND reading_ts BETWEEN TIMESTAMP '2024-02-29T23:59:00Z'
                           AND TIMESTAMP '2024-03-01T00:00:01Z'
      ORDER BY reading_ts`);
    assert.deepEqual(rows, [
      ['2024-02-29T23:59:00.000001', micros('2024-02-29T23:59:00Z', 1n),
        '2024-02-29', '2024-02-29T23:00:00', '2024-02-01T00:00:00',
        '2024-02-29 23:59:00.000001'],
      ['2024-02-29T23:59:59.999999',
        micros('2024-02-29T23:59:59Z', 999_999n), '2024-02-29',
        '2024-02-29T23:00:00', '2024-02-01T00:00:00',
        '2024-02-29 23:59:59.999999'],
      ['2024-03-01T00:00:00', micros('2024-03-01T00:00:00Z'), '2024-03-01',
        '2024-03-01T00:00:00', '2024-03-01T00:00:00',
        '2024-03-01 00:00:00'],
      ['2024-03-01T00:00:00.000001', micros('2024-03-01T00:00:00Z', 1n),
        '2024-03-01', '2024-03-01T00:00:00', '2024-03-01T00:00:00',
        '2024-03-01 00:00:00.000001'],
    ]);
    // The last February reading and the first March one are 1 us apart.
    const { rows: [[gap]], types } = await report(`
      SELECT MIN(reading_ts) FILTER (
               WHERE reading_ts >= TIMESTAMP '2024-03-01T00:00:00Z') -
             MAX(reading_ts) FILTER (
               WHERE reading_ts < TIMESTAMP '2024-03-01T00:00:00Z')
      FROM readings
      WHERE sensor_id = 's-02'`, [], (local) => local.map((row) =>
      row.map((value) => value?.kind === 'interval'
        ? durationText(value.value)
        : value)));
    assert.deepEqual(types, ['interval day to second']);
    assert.equal(gap, 'PT0.000001S');
  });

  await t.test('build the same dense minute calendar recursively and from digit tables', async () => {
    const recursive = await report(`WITH RECURSIVE ${recursiveMinutes}
      SELECT idx, minute_ts FROM minutes ORDER BY idx`);
    const fromDigits = await report(`${digitMinutes} ORDER BY idx`);
    assert.deepEqual(fromDigits.rows, recursive.rows);
    assert.deepEqual(recursive.rows, Array.from({ length: gridMinutes },
      (_, index) => [index,
        isoMicros(startMicros + BigInt(index) * minuteMicros)]));
    assert.deepEqual(recursive.types, ['int', 'timestamp']);
    // Without a level, the 240-step calendar trips the default of 100.
    const failure = await lake.sqlFailure(
      `WITH RECURSIVE ${recursiveMinutes.replace(/MAX RECURSION LEVEL \d+/u,
        '')} SELECT COUNT(*) FROM minutes`, sql);
    // Spark's error class; the shim answers 400 for it.
    assert.equal(failure.status, 400);
    assert.equal(failure.error.code, 'RECURSION_LEVEL_LIMIT_EXCEEDED');
  });

  await t.test('deduplicate same-microsecond readings, latest ingestion wins', async () => {
    // Spark rejects a correlated scalar subquery beside GROUP BY
    // (SCALAR_SUBQUERY_IS_IN_GROUP_BY_OR_AGGREGATE_FUNCTION), so the port
    // groups first and correlates the raw count afterwards.
    const { rows } = await report(`
      WITH ${cleanReadings}, grouped AS (
        SELECT sensor_id, COUNT(*) AS kept, SUM(temp_c) AS total
        FROM clean GROUP BY sensor_id
      )
      SELECT c.sensor_id, c.kept, c.total,
             (SELECT COUNT(*) FROM readings r
              WHERE r.sensor_id = c.sensor_id) AS raw_rows
      FROM grouped c ORDER BY c.sensor_id`);
    const clean = deduplicate(readings);
    const expected = sensors
      .filter((sensor) => clean.some((row) => row.sensor_id === sensor))
      .map((sensor) => {
        const list = clean.filter((row) => row.sensor_id === sensor);
        return [sensor, BigInt(list.length),
          money(list.filter((row) => row.temp_c !== null)
            .reduce((sum, row) => sum + units(row.temp_c), 0n)),
          BigInt(readings.filter((row) => row.sensor_id === sensor).length)];
      });
    assert.deepEqual(rows, expected);
    const freezer = rows.find(([sensor]) => sensor === 's-04');
    assert.equal(freezer[3] - freezer[1], 4n);
  });

  await t.test('carry the last observation forward with a staleness limit', async () => {
    const { rows } = await report(locfQuery);
    assert.deepEqual(rows, locf(grid));
    const silent = rows.filter(([sensor]) => sensor === 's-03');
    assert.equal(silent.length, gridMinutes);
    assert.ok(silent.every(([, , count, observed, carried]) =>
      count === 0n && observed === null && carried === null));
    // During the outage the carried value goes stale after ten minutes.
    const outage = rows.filter(([sensor, minute]) => sensor === 's-01' &&
      minute >= '2024-02-29T23:31' && minute < '2024-02-29T23:55');
    assert.ok(outage.some(([, , , , carried]) => carried !== null));
    assert.ok(outage.some(([, , , , carried, staleness]) =>
      carried === null && staleness > staleMinutes));
    // The last reading of minute 23:59 is NULL; the earlier one counts.
    assert.deepEqual(rows.find(([sensor, minute]) => sensor === 's-02' &&
      minute === '2024-02-29T23:59:00').slice(2, 4), [2n, '1.10']);
  });

  await t.test('interpolate linearly between neighbouring observations with exact decimals', async () => {
    const { rows, types } = await report(interpolationQuery);
    assert.deepEqual(types, ['string', 'timestamp', 'decimal(8,3)']);
    assert.deepEqual(rows, interpolate(grid));
    const s02 = rows.filter(([sensor]) => sensor === 's-02');
    // Nothing before the first or after the last observation.
    assert.equal(s02[0][2], null);
    assert.equal(s02.at(-1)[2], '0.500');
    // 23:50 holds 1.20 and 23:59 holds 1.10: 23:52 is 1.20 - 0.10 * 2/9.
    assert.equal(s02.find(([, minute]) =>
      minute === '2024-02-29T23:52:00')[2], '1.178');
  });

  await t.test('detect outages longer than ten minutes with LAG', async () => {
    const query = (predicate) => `
      WITH ${cleanReadings}, gaps AS (
        SELECT sensor_id,
               LAG(reading_ts) OVER (
                 PARTITION BY sensor_id ORDER BY reading_ts) AS gap_start,
               reading_ts AS gap_end,
               unix_micros(reading_ts) - LAG(unix_micros(reading_ts)) OVER (
                 PARTITION BY sensor_id ORDER BY reading_ts) AS gap_micros
        FROM clean c
      )
      SELECT sensor_id, gap_start, gap_end, gap_micros FROM gaps
      WHERE ${predicate}
      ORDER BY sensor_id, gap_start`;
    const byMicros = await report(query(`gap_micros > ${outageMicros}`));
    const byInterval = await report(
      query('gap_end - gap_start > INTERVAL 10 MINUTES'));
    assert.deepEqual(byMicros.rows, outages(readings));
    assert.deepEqual(byInterval.rows, byMicros.rows);
    const s01 = byMicros.rows.filter(([sensor]) => sensor === 's-01')
      .map(([, from, to]) => [from, to]);
    // Exactly ten minutes is not an outage; one microsecond more is.
    assert.ok(!s01.some(([from]) => from === '2024-03-01T01:00:00'));
    assert.ok(s01.some(([from, to]) => from === '2024-03-01T01:10:00' &&
      to === '2024-03-01T01:20:00.000001'));
    assert.ok(s01.some(([from]) => from < '2024-02-29T23:31' &&
      from > '2024-02-29T23:2'));
  });

  await t.test('downsample the filled grid to hours, including silent ones', async () => {
    const { rows, types } = await report(`${gridCtes}
      SELECT sensor_id, DATE_TRUNC('HOUR', minute_ts) AS hour_ts,
             SUM(readings), COUNT(observed), AVG(observed), MIN(observed),
             MAX(observed)
      FROM grid
      GROUP BY sensor_id, DATE_TRUNC('HOUR', minute_ts)
      ORDER BY sensor_id, hour_ts`);
    assert.equal(types[4], 'decimal(10,6)');
    assert.deepEqual(rows, hourly(grid));
    assert.deepEqual(rows.filter(([sensor]) => sensor === 's-03')
      .map(([, hour, count]) => [hour, count]), [
      ['2024-02-29T22:00:00', 0n], ['2024-02-29T23:00:00', 0n],
      ['2024-03-01T00:00:00', 0n], ['2024-03-01T01:00:00', 0n],
    ]);
  });

  await t.test('average over trailing 10-minute RANGE frames with inclusive bounds and peers', async () => {
    const { rows } = await report(`
      SELECT sensor_id, reading_ts, ingest_id,
             COUNT(*) OVER w, COUNT(temp_c) OVER w, SUM(temp_c) OVER w,
             AVG(temp_c) OVER w
      FROM readings r
      WINDOW w AS (PARTITION BY sensor_id ORDER BY reading_ts
                   RANGE BETWEEN INTERVAL 10 MINUTES PRECEDING
                             AND CURRENT ROW)
      ORDER BY sensor_id, reading_ts, ingest_id`);
    assert.deepEqual(rows, trailing(readings));
    const at = (iso) => rows.find(([sensor, ts]) => sensor === 's-01' &&
      ts === iso);
    // [01:00, 01:10] includes 01:00; (01:10 + 1 us) - 10 min excludes it.
    assert.equal(at('2024-03-01T01:10:00')[3], 2n);
    assert.equal(at('2024-03-01T01:20:00.000001')[3], 1n);
    // Duplicates at one microsecond are peers inside each other's frame.
    const duplicate = rows.filter(([sensor, ts]) => sensor === 's-04' &&
      ts === isoMicros(late[0].reading_ts));
    assert.equal(duplicate.length, 2);
    assert.equal(duplicate[0][3], duplicate[1][3]);
  });

  await t.test('materialize reading-to-reading deltas with LAG via CTAS', async () => {
    const select = `
      SELECT sensor_id, reading_ts,
             temp_c - LAG(temp_c) OVER (
               PARTITION BY sensor_id ORDER BY reading_ts) AS delta
      FROM (
        SELECT sensor_id, reading_ts, temp_c FROM (
          SELECT r.*, ROW_NUMBER() OVER (
                   PARTITION BY sensor_id, reading_ts
                   ORDER BY ingest_id DESC) AS keep
          FROM readings r) d
        WHERE keep = 1) c`;
    await lake.execute(
      `CREATE TABLE reading_deltas AS ${select}`,
      { ...sql, mode: 'execute' },
    );
    const clean = deduplicate(readings);
    // Spark reports no row count; the CTAS snapshot records it.
    const [[written]] = await lake.rows(
      "SELECT summary['added-records'] FROM iot.reading_deltas.snapshots",
      sql);
    assert.equal(BigInt(written), BigInt(clean.length));
    const { rows, types } = await lake.query(
      'SELECT sensor_id, reading_ts, delta FROM reading_deltas ' +
        'ORDER BY sensor_id, reading_ts', sql);
    // Spark keeps decimal(6,2) through LAG, so the delta is decimal(7,2).
    assert.equal(types[2], 'decimal(7,2)');
    assert.deepEqual(rows, clean.map((row, index) => {
      const previous = clean[index - 1];
      const delta = previous?.sensor_id === row.sensor_id &&
        previous.temp_c !== null && row.temp_c !== null
        ? money(units(row.temp_c) - units(previous.temp_c))
        : null;
      return [row.sensor_id, isoMicros(row.reading_ts), delta];
    }));
  });

  await t.test('return timestamps written with a UTC offset as timestamps', async () => {
    // A gateway in CET stamps 00:30 local time, i.e. 23:30 UTC on the
    // leap day.
    const query = `
      SELECT TIMESTAMP '2024-03-01T00:30:00+01:00' AS gateway_ts,
             CAST('2024-03-01T00:30:00+01:00' AS TIMESTAMP_LTZ) AS cast_ts,
             COUNT(*) AS earlier
      FROM readings
      WHERE reading_ts < TIMESTAMP '2024-03-01T00:30:00+01:00'`;
    const instant = Date.UTC(2024, 1, 29, 23, 30);
    const earlier = BigInt(readings.filter((row) =>
      row.reading_ts < BigInt(instant) * 1000n).length);
    const { rows } = await lake.query(query, sql);
    assert.equal(rows[0][2], earlier);
    for (const value of rows[0].slice(0, 2)) {
      assert.equal(typeof value, 'string', JSON.stringify(value,
        (_, item) => typeof item === 'bigint' ? String(item) : item));
      assert.equal(utcMs(value), instant);
    }
    const frames = await lake.stream(query, sql);
    const row = frames.find((frame) => frame.type === 'row');
    assert.equal(utcMs(row.values[0]), instant);
  });

  await t.test('match every report in an in-process SQL session', () => {
    assert.ok(crossChecks >= 12);
    assert.deepEqual(differences, []);
    lake.assertNoServerErrors();
  });
});
