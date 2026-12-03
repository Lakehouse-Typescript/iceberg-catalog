// Reference scenario 10: flight operations across daylight-saving edges on
// Apache Spark + Iceberg Java + Apache Polaris.
//
// The reference port of test/scenarios/10-dst-timezones-flight-ops.
// An airline operations table stores every departure and arrival twice: as
// a UTC instant (`timestamptz`) and as the airport's wall clock
// (`timestamp` without zone). The schedule is built to hurt: two Berlin
// departures at 02:30 on the 2026-10-25 fall-back night (one per offset),
// two departures one microsecond apart across the missing 2026-03-29 spring
// hour, Lord Howe Island's 30-minute DST shift, Kathmandu's +05:45, a
// Kiritimati (+14) to Honolulu (-10) hop that lands "before" it departs in
// local time, New York's repeated 01:30, a leap-day red-eye, and departures
// a microsecond before the Unix epoch (one from London during the 1968-71
// British Standard Time experiment). Partitions are UTC hours and local
// days, so pre-epoch instants must floor into hour -1. Every expected value
// is computed in JavaScript with Intl.DateTimeFormat.
//
// What differs from the catalog trio: Spark SQL replaces the catalog's SQL.
// Spark's unix_micros() takes TIMESTAMP only, so wall clocks are cast first
// (the shim's session time zone is UTC, so the cast keeps their micros).
// The catalog's EXPLAIN ANALYZE file counts become the row count that
// Iceberg's scan reports to Spark's EXPLAIN COST (one flight per file).
// Polaris has no REST scan planning, so client scans plan locally. On the
// wire the Spark shim names the types `timestamp` / `timestamp_ntz` and
// writes a zoned value as its UTC wall clock without a trailing `Z`; the
// catalog's refusal of a zoned parameter without an offset is a rule of
// its HTTP value codec (HARNESS), since the shim reads such text as UTC.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  isoDate,
  normalizeSqlRows,
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const microsPerSecond = 1_000_000n;
const microsPerMinute = 60n * microsPerSecond;
const microsPerHour = 60n * microsPerMinute;
const microsPerDay = 24n * microsPerHour;

function floorDivide(left, right) {
  const quotient = left / right;
  return left % right !== 0n && (left < 0n) !== (right < 0n)
    ? quotient - 1n
    : quotient;
}

/** Parses an ISO instant with up to six fractional digits into micros. */
function instant(text) {
  const match = /^(.*?)(?:\.(\d{1,6}))?Z$/u.exec(text);
  const seconds = BigInt(Date.parse(`${match[1]}Z`)) / 1000n;
  return seconds * microsPerSecond +
    BigInt((match[2] ?? '').padEnd(6, '0'));
}

const formatters = new Map();

/** Wall-clock micros (as if UTC) of an instant in an IANA zone. */
function wallClock(micros, zone) {
  if (!formatters.has(zone)) {
    formatters.set(zone, new Intl.DateTimeFormat('en-US', {
      timeZone: zone,
      hourCycle: 'h23',
      year: 'numeric',
      month: 'numeric',
      day: 'numeric',
      hour: 'numeric',
      minute: 'numeric',
      second: 'numeric',
    }));
  }
  const seconds = floorDivide(micros, microsPerSecond);
  const parts = Object.fromEntries(formatters.get(zone)
    .formatToParts(new Date(Number(seconds * 1000n)))
    .map(({ type, value }) => [type, Number(value)]));
  const wall = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour,
    parts.minute, parts.second);
  return BigInt(wall) * 1000n + (micros - seconds * microsPerSecond);
}

/** The HTTP wire text of a timestamp: ISO, trimmed fraction, Z if zoned. */
function formatMicros(micros, zoned) {
  const day = floorDivide(micros, microsPerDay);
  let rest = micros - day * microsPerDay;
  const fraction = rest % microsPerSecond;
  rest /= microsPerSecond;
  const clock = [rest / 3600n, (rest / 60n) % 60n, rest % 60n]
    .map((part) => String(part).padStart(2, '0')).join(':');
  const digits = String(fraction).padStart(6, '0').replace(/0+$/u, '');
  return `${isoDate(Number(day))}T${clock}${digits ? `.${digits}` : ''}` +
    (zoned ? 'Z' : '');
}

const schedule = [
  [1, 'LH1830', 'Europe/Berlin', 'Europe/Berlin', '2026-10-25T00:30:00Z', 60],
  [2, 'LH1832', 'Europe/Berlin', 'Europe/Berlin', '2026-10-25T01:30:00Z', 55],
  [3, 'LH1700', 'Europe/Berlin', 'Europe/Vienna',
    '2026-03-29T00:59:59.999999Z', 75],
  [4, 'LH1702', 'Europe/Berlin', 'Europe/Vienna', '2026-03-29T01:00:00Z', 75],
  [5, 'QF2201', 'Australia/Lord_Howe', 'Australia/Sydney',
    '2026-04-04T14:45:00Z', 120],
  [6, 'QF2203', 'Australia/Lord_Howe', 'Australia/Sydney',
    '2026-04-04T15:15:00Z', 120],
  [7, 'RA0211', 'Asia/Kathmandu', 'Asia/Kolkata', '2026-06-30T18:25:00Z', 95],
  [8, 'RA0209', 'Asia/Kathmandu', 'Asia/Kolkata',
    '2026-06-30T18:14:59.999999Z', 95],
  [9, 'FJ0311', 'Pacific/Kiritimati', 'Pacific/Honolulu',
    '2026-01-01T18:00:00Z', 180],
  [10, 'BA0001', 'Europe/London', 'UTC', '1969-12-31T22:59:59.999999Z', 60],
  [11, 'ZZ0000', 'UTC', 'UTC', '1969-12-31T23:59:59.999999Z', 0],
  [12, 'AA0001', 'America/New_York', 'America/Los_Angeles',
    '2024-03-01T04:30:00Z', 360],
  [13, 'AA0003', 'America/New_York', 'America/Los_Angeles',
    '2026-11-01T05:30:00Z', 330],
  [14, 'AA0005', 'America/New_York', 'America/Los_Angeles',
    '2026-11-01T06:30:00Z', 330],
];

const flights = schedule.map(([id, flight, origin, dest, departs, minutes]) => {
  const depUtc = instant(departs);
  // Flight ZZ0000 lands two microseconds later, straddling the epoch.
  const arrUtc = depUtc + (minutes ? BigInt(minutes) * microsPerMinute : 2n);
  return {
    id: BigInt(id), flight, origin, dest, depUtc, arrUtc,
    depLocal: wallClock(depUtc, origin),
    arrLocal: wallClock(arrUtc, dest),
  };
});

/** Micros of a TIMESTAMP_NTZ column: Spark's unix_micros needs TIMESTAMP. */
const wallMicros = (column) => `unix_micros(CAST(${column} AS TIMESTAMP))`;

/**
 * Rows the Iceberg scan plans to read, from Spark's EXPLAIN COST: Iceberg
 * reports the record count of the data files left after pruning.
 */
async function plannedRows(lake, query, options) {
  const [[plan]] = await lake.rows(`EXPLAIN COST ${query}`, options);
  const rowCountPattern = [
    'RelationV2\\[[^\\]]*\\] \\S+,',
    ' Statistics\\(sizeInBytes=[^,)]+, rowCount=(\\d+)\\)',
  ].join('');
  const match = new RegExp(rowCountPattern, 'u').exec(plan);
  assert.ok(match, plan);
  return BigInt(match[1]);
}

const byId = (id) => flights.find((flight) => flight.id === BigInt(id));
const ids = (list) => list.map(({ id }) => id);

function row(flight) {
  return {
    id: flight.id,
    flight: flight.flight,
    origin_tz: flight.origin,
    dest_tz: flight.dest,
    dep_utc: flight.depUtc,
    arr_utc: flight.arrUtc,
    dep_local: flight.depLocal,
    arr_local: flight.arrLocal,
  };
}

test('10 flight operations across DST transitions and time zones', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['ops'] };
  const table = { namespace: ['ops'], name: 'flights' };
  const query = async (predicate, parameters = []) => (await lake.rows(
    `SELECT id FROM flights WHERE ${predicate} ORDER BY id`,
    { ...sql, parameters },
  )).map(([id]) => id);

  await t.test('schedule flights with UTC instants and airport wall clocks', async () => {
    assert.equal(byId(1).depLocal, byId(2).depLocal);
    assert.equal(byId(4).depUtc - byId(3).depUtc, 1n);
    assert.equal(byId(10).depLocal, instant('1969-12-31T23:59:59.999999Z'));
    await catalog.createNamespace(['ops'], { owner: 'flight-ops' });
    await lake.execute(
      'CREATE TABLE flights (id BIGINT NOT NULL, flight STRING, ' +
        'origin_tz STRING, dest_tz STRING, dep_utc TIMESTAMP_LTZ, ' +
        'arr_utc TIMESTAMP_LTZ, dep_local TIMESTAMP_NTZ, ' +
        'arr_local TIMESTAMP_NTZ) ' +
        'PARTITIONED BY (hours(dep_utc), days(dep_local))',
      sql,
    );
    // Berlin's fall-back pair arrives through SQL literals with offsets.
    await lake.execute(
      'INSERT INTO flights VALUES ' +
        "(1, 'LH1830', 'Europe/Berlin', 'Europe/Berlin', " +
        "TIMESTAMP_LTZ '2026-10-25T02:30:00+02:00', " +
        "TIMESTAMP_LTZ '2026-10-25T02:30:00+01:00', " +
        "TIMESTAMP_NTZ '2026-10-25 02:30:00', " +
        "TIMESTAMP_NTZ '2026-10-25 02:30:00'), " +
        "(2, 'LH1832', 'Europe/Berlin', 'Europe/Berlin', " +
        "TIMESTAMP_LTZ '2026-10-25T02:30:00+01:00', " +
        "TIMESTAMP_LTZ '2026-10-25T03:25:00+01:00', " +
        "TIMESTAMP_NTZ '2026-10-25 02:30:00', " +
        "TIMESTAMP_NTZ '2026-10-25 03:25:00')",
      sql,
    );
    await catalog.append(table, flights.slice(2).map(row));
    const stored = await lake.rows(
      'SELECT id, unix_micros(dep_utc), unix_micros(arr_utc), ' +
        `${wallMicros('dep_local')}, ${wallMicros('arr_local')} ` +
        'FROM flights ' +
        'ORDER BY id',
      sql,
    );
    assert.deepEqual(stored, flights.map((flight) => [
      flight.id, flight.depUtc, flight.arrUtc, flight.depLocal,
      flight.arrLocal,
    ]));
  });

  await t.test('partition by UTC hour with floor division and by local day', async () => {
    const rows = await lake.rows(
      'SELECT id, _partition FROM flights ORDER BY id', sql);
    assert.deepEqual(rows.map(([id, partition]) => [id, partition.fields]),
      flights.map((flight) => [flight.id, {
        dep_utc_hour: Number(floorDivide(flight.depUtc, microsPerHour)),
        dep_local_day: isoDate(Number(floorDivide(flight.depLocal,
          microsPerDay))),
      }]));
    assert.equal(rows.find(([id]) => id === 11n)[1].fields.dep_utc_hour, -1);
    assert.equal(rows.find(([id]) => id === 10n)[1].fields.dep_utc_hour, -2);
    // The two Berlin 02:30 departures share a local day, not a UTC hour.
    const [[berlin]] = await lake.rows(
      'SELECT COUNT(DISTINCT _file) FROM flights WHERE id IN (1, 2)', sql);
    assert.equal(berlin, 2n);
    const window = {
      op: 'and',
      predicates: [
        {
          column: 'dep_utc', op: 'gte', value: instant('2026-10-25T01:00:00Z'),
        },
        {
          column: 'dep_utc', op: 'lt', value: instant('2026-10-25T02:00:00Z'),
        },
      ],
    };
    const plan = await catalog.planTableFiles(table, {
      planning: 'client', where: window,
    });
    assert.deepEqual(
      plan.tasks.map(({ file }) => file.partition.dep_utc_hour),
      [Number(floorDivide(byId(2).depUtc, microsPerHour))],
    );
  });

  await t.test('keep repeated fall-back wall clocks apart only in UTC', async () => {
    assert.deepEqual(
      await query("dep_local = TIMESTAMP_NTZ '2026-10-25 02:30:00'"),
      [1n, 2n]);
    assert.deepEqual(
      await query("dep_utc = TIMESTAMP_LTZ '2026-10-25T02:30:00+02:00'"),
      [1n]);
    assert.deepEqual(
      await query("dep_utc = TIMESTAMP_LTZ '2026-10-25T02:30:00+01:00'"),
      [2n]);
    assert.deepEqual(
      await query("dep_local = TIMESTAMP_NTZ '2026-04-05 01:45:00'"),
      [5n, 6n]);
    assert.deepEqual(
      await query("dep_utc = TIMESTAMP_LTZ '2026-04-05T01:45:00+11:00'"),
      [5n]);
    assert.deepEqual(
      await query("dep_utc = TIMESTAMP_LTZ '2026-04-05T01:45:00+10:30'"),
      [6n]);
    assert.deepEqual(
      await query("dep_utc IN (TIMESTAMP_LTZ '2026-11-01T01:30:00-04:00', " +
        "TIMESTAMP_LTZ '2026-11-01T01:30:00-05:00')"),
      [13n, 14n]);
    const compare = (key) => (left, right) =>
      (left[key] < right[key] ? -1 : Number(left[key] > right[key])) ||
      Number(left.id - right.id);
    assert.deepEqual(
      (await lake.rows('SELECT id FROM flights ORDER BY dep_utc, id', sql))
        .map(([id]) => id),
      ids([...flights].sort(compare('depUtc'))));
    assert.deepEqual(
      (await lake.rows('SELECT id FROM flights ORDER BY dep_local, id', sql))
        .map(([id]) => id),
      ids([...flights].sort(compare('depLocal'))));
    // Every flight sits in its own file, so one planned row means that
    // all other files were pruned.
    const [[files]] = await lake.rows(
      'SELECT COUNT(*) FROM ops.flights.files', sql);
    assert.equal(files, BigInt(flights.length));
    const planned = await plannedRows(lake,
      'SELECT id FROM flights ' +
        "WHERE dep_utc = TIMESTAMP_LTZ '2026-10-25T02:30:00+01:00'",
      sql,
    );
    assert.equal(files - planned, BigInt(flights.length - 1));
  });

  await t.test('measure block times across the missing hour and the date line', async () => {
    const durations = await lake.rows(
      'SELECT id, unix_micros(arr_utc) - unix_micros(dep_utc), ' +
        `${wallMicros('arr_local')} - ${wallMicros('dep_local')}, ` +
        "(arr_utc - dep_utc) = INTERVAL '75' MINUTE FROM flights ORDER BY id",
      sql,
    );
    assert.deepEqual(durations, flights.map((flight) => [
      flight.id, flight.arrUtc - flight.depUtc,
      flight.arrLocal - flight.depLocal,
      flight.arrUtc - flight.depUtc === 75n * microsPerMinute,
    ]));
    const [[spring]] = await lake.rows(
      `SELECT ${wallMicros('b.dep_local')} - ${wallMicros('a.dep_local')} ` +
        'FROM flights a, flights b WHERE a.id = 3 AND b.id = 4',
      sql,
    );
    assert.equal(spring, microsPerHour + 1n);
    assert.deepEqual(await query('arr_local < dep_local'),
      ids(flights.filter(({ arrLocal, depLocal }) => arrLocal < depLocal)));
    assert.deepEqual(await query('arr_local < dep_local'), [9n]);
    assert.deepEqual(await query('arr_utc < dep_utc'), []);
    // LH1830 lands at 02:30 again; BA0001 flies into the BST offset.
    assert.deepEqual(await query('arr_local = dep_local'), [1n, 10n]);
    const [[days]] = await lake.rows(
      'SELECT datediff(CAST(arr_local AS DATE), CAST(dep_local AS DATE)) ' +
        'FROM flights WHERE id = 9',
      sql,
    );
    assert.equal(days, -1);
    const [[shifted]] = await lake.rows(
      "SELECT unix_micros(dep_utc + INTERVAL '1' HOUR) FROM flights " +
        'WHERE id = 3',
      sql,
    );
    assert.equal(shifted, byId(3).depUtc + microsPerHour);
  });

  await t.test('truncate and extract UTC instants in UTC and wall clocks as written', async () => {
    const rows = await lake.rows(
      "SELECT id, unix_micros(date_trunc('HOUR', dep_utc)), " +
        "unix_micros(date_trunc('DAY', dep_utc)), " +
        "unix_micros(date_trunc('DAY', dep_local)), " +
        'EXTRACT(HOUR FROM dep_utc), EXTRACT(HOUR FROM dep_local), ' +
        'CAST(dep_utc AS DATE), CAST(dep_local AS DATE) ' +
        'FROM flights ORDER BY id',
      sql,
    );
    const floorTo = (value, unit) => floorDivide(value, unit) * unit;
    const hourOf = (value) =>
      Number(floorDivide(value - floorTo(value, microsPerDay), microsPerHour));
    assert.deepEqual(rows, flights.map((flight) => [
      flight.id,
      floorTo(flight.depUtc, microsPerHour),
      floorTo(flight.depUtc, microsPerDay),
      floorTo(flight.depLocal, microsPerDay),
      hourOf(flight.depUtc),
      hourOf(flight.depLocal),
      isoDate(Number(floorDivide(flight.depUtc, microsPerDay))),
      isoDate(Number(floorDivide(flight.depLocal, microsPerDay))),
    ]));
    const leap = rows.find(([id]) => id === 12n);
    assert.deepEqual(leap.slice(6), ['2024-03-01', '2024-02-29']);
  });

  await t.test('resolve zone names in literals for gaps and fixed offsets', async () => {
    const probes = [
      ['2026-07-01 00:10:00 Asia/Kathmandu', [7n]],
      ['2026-06-30 23:59:59.999999 Asia/Kathmandu', [8n]],
      ['2026-01-02 08:00:00 Pacific/Kiritimati', [9n]],
      ['1969-12-31 23:59:59.999999 Europe/London', [10n]],
      ['1969-12-31 23:59:59.999999 UTC', [11n]],
      ['2026-11-01 01:30:00 America/New_York', [13n]],
      ['2026-10-25 02:30:00 UTC+02:00', [1n]],
    ];
    for (const [literal, expected] of probes) {
      assert.deepEqual(
        await query(`dep_utc = TIMESTAMP_LTZ '${literal}'`), expected, literal);
    }
    // A wall clock inside a spring-forward gap moves forward by the gap.
    const gaps = await lake.rows(
      'SELECT unix_micros(' +
        "TIMESTAMP_LTZ '2026-03-29 02:30:00 Europe/Berlin'), " +
        "unix_micros(TIMESTAMP_LTZ '2026-10-04 02:15:00 Australia/Lord_Howe')",
      sql,
    );
    assert.deepEqual(gaps, [[
      instant('2026-03-29T01:30:00Z'), instant('2026-10-03T15:45:00Z'),
    ]]);
  });

  await t.test('keep microsecond precision on both sides of the epoch', async () => {
    assert.deepEqual(
      await query("dep_utc < TIMESTAMP_LTZ '1970-01-01T00:00:00Z'"),
      [10n, 11n]);
    assert.deepEqual(
      await query("dep_utc >= TIMESTAMP_LTZ '1969-12-31T23:59:59.999999Z' " +
        "AND dep_utc < TIMESTAMP_LTZ '1970-01-01T00:00:00.000001Z'"),
      [11n]);
    assert.deepEqual(
      await query("arr_utc = TIMESTAMP_LTZ '1970-01-01T00:00:00.000001Z'"),
      [11n]);
    assert.deepEqual(
      await query("dep_local = TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'"),
      [10n, 11n]);
    // Polaris has no REST scan planning, so only client planning applies.
    for (const planning of ['client']) {
      const scanned = await collect(catalog.scan(table, {
        planning,
        columns: ['id', 'dep_utc', 'dep_local'],
        where: { column: 'dep_utc', op: 'lt', value: 0n },
      }));
      scanned.sort((left, right) => Number(left.id - right.id));
      assert.deepEqual(scanned, [10, 11].map((id) => ({
        id: BigInt(id), dep_utc: byId(id).depUtc, dep_local: byId(id).depLocal,
      })), planning);
    }
    const hours = await catalog.planTableFiles(table, {
      planning: 'client',
      where: { column: 'dep_utc', op: 'lt', value: 0n },
    });
    assert.deepEqual(
      hours.tasks.map(({ file }) => file.partition.dep_utc_hour)
        .sort((left, right) => left - right),
      [-2, -1],
    );
  });

  await t.test('read the fall-back flights through server-side scan planning', {
    skip: 'UNSUPPORTED Polaris: no REST scan-planning endpoints ' +
      '(planTableScan is not advertised in /v1/config)',
  }, () => {});

  await t.test('carry zoned and wall-clock timestamps over the HTTP wire', async () => {
    const select = 'SELECT dep_utc, dep_local FROM flights ORDER BY id';
    // The shim writes a zoned value as its UTC wall clock without a `Z`.
    const expected = flights.map((flight) => [
      { $type: 'timestamp', value: formatMicros(flight.depUtc, false),
        withTimeZone: true },
      { $type: 'timestamp', value: formatMicros(flight.depLocal, false),
        withTimeZone: false },
    ]);
    const json = await (await lake.sqlRequest(select, sql)).json();
    // Spark's names; the shim reports no Iceberg type.
    assert.deepEqual(json.columns.map(({ type }) => type),
      ['timestamp', 'timestamp_ntz']);
    assert.deepEqual(json.rows, expected);
    const frames = (await (await lake.sqlRequest(select, {
      ...sql, accept: 'application/x-ndjson',
    })).text()).split('\n').filter(Boolean).map((line) => JSON.parse(line));
    assert.deepEqual(
      frames.filter(({ type }) => type === 'row').map(({ values }) => values),
      expected);
    // Every result value goes back as a parameter and finds its own row.
    for (const [index, [utc, local]] of json.rows.entries()) {
      const matched = await query('dep_utc = $1 AND dep_local = $2',
        [utc, local]);
      assert.ok(matched.includes(flights[index].id), JSON.stringify(utc));
    }
    const offsets = await query('dep_utc = $1', [{
      $type: 'timestamp', value: '2026-04-05T01:45:00+11:00',
      withTimeZone: true,
    }]);
    assert.deepEqual(offsets, [5n]);
    lake.assertNoServerErrors();
  });

  await t.test('reject a zoned timestamp parameter without an offset', {
    skip: 'HARNESS: typed `$type: "timestamp"` parameters belong to the ' +
      'HTTP value codec; the Spark shim reads a zoned value without an ' +
      'offset as UTC instead of refusing it',
  }, () => {});

  await t.test('read instants and wall clocks back as microseconds', async () => {
    const scanned = await collect(catalog.scan(table));
    scanned.sort((left, right) => Number(left.id - right.id));
    assert.deepEqual(scanned, flights.map(row));
    for (const planning of ['client']) {
      const fallBack = await collect(catalog.scan(table, {
        planning,
        columns: ['id'],
        where: {
          op: 'and',
          predicates: [
            { column: 'dep_local', op: 'eq', value: byId(1).depLocal },
            { column: 'dep_utc', op: 'gt', value: byId(1).depUtc },
          ],
        },
      }));
      assert.deepEqual(fallBack, [{ id: 2n }], planning);
    }
    const session = lake.clientSql(catalog, ['ops']);
    const local = await session.query(
      'SELECT COUNT(*) FROM flights WHERE arr_local < dep_local');
    assert.deepEqual(normalizeSqlRows(local.rows), [[1n]]);
  });

  await t.test('resolve an ambiguous fall-back wall clock to the earlier offset', async () => {
    assert.deepEqual(
      await query("dep_utc = TIMESTAMP_LTZ '2026-11-01 01:30:00 " +
        "America/New_York'"),
      [13n]);
    assert.deepEqual(
      await query("dep_utc = TIMESTAMP_LTZ '2026-10-25 02:30:00 " +
        "Europe/Berlin'"),
      [1n]);
    assert.deepEqual(
      await query("dep_utc = TIMESTAMP_LTZ '2026-04-05 01:45:00 " +
        "Australia/Lord_Howe'"),
      [5n]);
  });

  await t.test('encode literals with offsets as tagged timestamps on the wire', async () => {
    const select = "SELECT TIMESTAMP_LTZ '2026-10-25T02:30:00+02:00', " +
      "TIMESTAMP_LTZ '2026-07-01 00:10:00 Asia/Kathmandu'";
    // The shim writes a zoned value as its UTC wall clock without a `Z`.
    const expected = [
      { $type: 'timestamp', value: '2026-10-25T00:30:00', withTimeZone: true },
      { $type: 'timestamp', value: '2026-06-30T18:25:00', withTimeZone: true },
    ];
    const json = await (await lake.sqlRequest(select, sql)).json();
    assert.deepEqual(json.rows, [expected]);
    const frames = (await (await lake.sqlRequest(select, {
      ...sql, accept: 'application/x-ndjson',
    })).text()).split('\n').filter(Boolean).map((line) => JSON.parse(line));
    assert.deepEqual(frames[1].values, expected);
  });
});
