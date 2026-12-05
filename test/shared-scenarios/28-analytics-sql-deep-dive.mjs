// Workflow 28: an analyst's deep dive over web events and an org chart.
//
// Product analytics asks the questions that break naive SQL engines:
// sessionize clickstreams with LAG and a 30-minute inactivity rule, find
// consecutive-day activity streaks across the 2024 leap day (gaps and
// islands), compute 7-day rolling revenue with RANGE interval frames, build
// ROLLUP/CUBE subtotals where real NULL regions must not be confused with
// subtotal rows, walk an HR hierarchy that contains a reporting cycle, and
// page through purchases with ties. Every answer is recomputed in plain
// JavaScript, and the reports run on both the server SQL endpoint and an
// in-process `iceberg-sql` session attached through the REST catalog.
import assert from 'node:assert/strict';
import {
  money,
  normalizeSqlRows,
  seededRandom,
} from '../workflows/lakehouse.mjs';

const minuteMs = 60_000;
const dayMs = 86_400_000;
const firstDayMs = Date.UTC(2024, 1, 20);
const dayCount = 20;
const userCount = 40;
const regions = ['amer', 'apac', 'emea'];
const channels = ['organic', 'paid', 'email'];
const pages = ['/', '/search', '/product/1', '/product/2', '/product/3',
  '/cart', '/checkout', '/promo/100%_off', '/promo/100x_off'];
// A small price list creates ties for the paging checks.
const priceCents = [1_999, 4_999, 4_999, 9_999, 2_500, 12_345];

const userSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'user_id', required: true, type: 'long' },
    { id: 2, name: 'region', required: false, type: 'string' },
    { id: 3, name: 'referred_by', required: false, type: 'long' },
  ],
};

const eventSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'event_id', required: true, type: 'long' },
    { id: 2, name: 'user_id', required: true, type: 'long' },
    { id: 3, name: 'event_ts', required: true, type: 'timestamptz' },
    { id: 4, name: 'event_type', required: true, type: 'string' },
    { id: 5, name: 'page', required: true, type: 'string' },
    { id: 6, name: 'channel', required: false, type: 'string' },
    { id: 7, name: 'amount', required: false, type: 'decimal(10,2)' },
  ],
};

const orgSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'emp_id', required: true, type: 'long' },
    { id: 2, name: 'manager_id', required: false, type: 'long' },
    { id: 3, name: 'title', required: true, type: 'string' },
  ],
};

function generateData() {
  const random = seededRandom(20240229);
  const users = [];
  for (let id = 1; id <= userCount; id += 1) {
    users.push({
      user_id: BigInt(id),
      region: random.chance(0.12) ? null : random.pick(regions),
      referred_by: id === 1 || random.chance(0.3)
        ? null
        : BigInt(random.integer(1, id - 1)),
    });
  }
  const events = [];
  let eventId = 1n;
  const push = (user, at, type, page, channel, cents) => {
    events.push({
      event_id: eventId,
      user_id: user,
      event_ts: new Date(at),
      event_type: type,
      page,
      channel,
      amount: cents === null ? null : money(cents),
      cents,
    });
    eventId += 1n;
  };
  for (const { user_id: user } of users) {
    for (let day = 0; day < dayCount; day += 1) {
      if (!random.chance(0.45)) {
        continue;
      }
      let at = firstDayMs + day * dayMs + random.integer(0, 600) * minuteMs;
      const sessions = random.integer(1, 2);
      for (let session = 0; session < sessions; session += 1) {
        const channel = random.chance(0.1) ? null : random.pick(channels);
        const length = random.integer(2, 6);
        for (let step = 0; step < length; step += 1) {
          const last = step === length - 1;
          const purchase = last && random.chance(0.35);
          push(
            user,
            at,
            purchase ? 'purchase' : 'page_view',
            purchase ? '/checkout' : random.pick(pages),
            channel,
            purchase ? random.pick(priceCents) : null,
          );
          at += random.integer(1, 12) * minuteMs;
        }
        at += random.integer(61, 240) * minuteMs;
      }
    }
  }
  // A night owl who browses across the leap day: a gap of exactly 30
  // minutes stays in the session, a gap one millisecond longer does not.
  const owl = BigInt(userCount + 1);
  users.push({ user_id: owl, region: 'emea', referred_by: 1n });
  const night = Date.UTC(2024, 1, 28, 23, 50);
  push(owl, night, 'page_view', '/promo/100%_off', 'email', null);
  push(owl, night + 30 * minuteMs, 'page_view', '/promo/100x_off', 'email',
    null);
  push(owl, night + 60 * minuteMs + 1, 'purchase', '/checkout', 'email',
    4_999);
  push(owl, Date.UTC(2024, 2, 1, 0, 5), 'purchase', '/checkout', null,
    1_999);
  return { users, events };
}

function generateOrg() {
  const random = seededRandom(7);
  const org = [{ emp_id: 1n, manager_id: null, title: 'ceo' }];
  for (let id = 2; id <= 30; id += 1) {
    org.push({
      emp_id: BigInt(id),
      manager_id: BigInt(random.integer(Math.max(1, id - 6), id - 1)),
      title: random.pick(['eng', 'sales', 'ops', 'finance']),
    });
  }
  // Corrupt HR data: a reporting loop and an orphan with a missing manager.
  org.push(
    { emp_id: 90n, manager_id: 92n, title: 'loop-a' },
    { emp_id: 91n, manager_id: 90n, title: 'loop-b' },
    { emp_id: 92n, manager_id: 91n, title: 'loop-c' },
    { emp_id: 95n, manager_id: 999n, title: 'orphan' },
  );
  return org;
}

const isoDay = (milliseconds) =>
  new Date(milliseconds).toISOString().slice(0, 10);
const isoSecond = (date) =>
  date.toISOString().slice(0, 23).replace(/\.000$/u, '');
const byKey = (left, right) => {
  for (let index = 0; index < left.length; index += 1) {
    const [a, b] = [left[index], right[index]];
    if (a === b) {
      continue;
    }
    if (a === null) {
      return -1;
    }
    if (b === null) {
      return 1;
    }
    return a < b ? -1 : 1;
  }
  return 0;
};

function byUserAndTime(events) {
  const users = new Map();
  for (const event of [...events].sort((left, right) =>
    left.event_ts - right.event_ts || Number(left.event_id - right.event_id))) {
    const list = users.get(event.user_id) ?? [];
    list.push(event);
    users.set(event.user_id, list);
  }
  return [...users.entries()].sort(([left], [right]) =>
    Number(left - right));
}

function expectedSessions(events) {
  const sessions = [];
  for (const [user, list] of byUserAndTime(events)) {
    let current;
    for (const event of list) {
      const gap = current ? event.event_ts - current.last : Infinity;
      if (gap > 30 * minuteMs) {
        current = {
          user,
          number: (current?.number ?? 0n) + 1n,
          first: event.event_ts,
          last: event.event_ts,
          events: 0n,
        };
        sessions.push(current);
      }
      current.last = event.event_ts;
      current.events += 1n;
    }
  }
  return sessions.map(({ user, number, first, last, events: count }) =>
    [user, number, isoSecond(first), isoSecond(new Date(last)), count]);
}

function expectedStreaks(events) {
  const streaks = [];
  for (const [user, list] of byUserAndTime(events)) {
    const days = [...new Set(list.map((event) =>
      Math.floor(event.event_ts.getTime() / dayMs)))].sort((a, b) => a - b);
    let start = days[0];
    for (let index = 1; index <= days.length; index += 1) {
      if (days[index] !== days[index - 1] + 1) {
        const length = days[index - 1] - start + 1;
        if (length >= 3) {
          streaks.push([user, isoDay(start * dayMs),
            isoDay(days[index - 1] * dayMs), BigInt(length)]);
        }
        start = days[index];
      }
    }
  }
  return streaks;
}

function expectedRolling(events) {
  const daily = new Map();
  for (const event of events) {
    if (event.event_type === 'purchase') {
      const day = Math.floor(event.event_ts.getTime() / dayMs);
      daily.set(day, (daily.get(day) ?? 0n) + BigInt(event.cents));
    }
  }
  const days = [...daily.keys()].sort((a, b) => a - b);
  return days.map((day) => {
    const window = days.filter((other) => other > day - 7 && other <= day);
    return [
      isoDay(day * dayMs),
      money(daily.get(day)),
      money(window.reduce((sum, other) => sum + daily.get(other), 0n)),
      BigInt(window.length),
    ];
  });
}

function expectedRollup(events, users, sets) {
  const regionOf = new Map(users.map((user) => [user.user_id, user.region]));
  const groups = new Map();
  for (const event of events) {
    if (event.event_type !== 'purchase') {
      continue;
    }
    const region = regionOf.get(event.user_id);
    for (const [level, keep] of sets) {
      const key = JSON.stringify([
        level,
        keep.region ? region : null,
        keep.channel ? event.channel : null,
      ]);
      const group = groups.get(key) ?? { orders: 0n, cents: 0n };
      group.orders += 1n;
      group.cents += BigInt(event.cents);
      groups.set(key, group);
    }
  }
  return [...groups.entries()]
    .map(([key, group]) => {
      const [level, region, channel] = JSON.parse(key);
      return [BigInt(level), region, channel, group.orders,
        money(group.cents)];
    })
    .sort((left, right) => byKey(
      [Number(left[0]), left[1], left[2]],
      [Number(right[0]), right[1], right[2]],
    ));
}

function expectedOrgWalk(org) {
  const reports = new Map();
  for (const row of org) {
    const list = reports.get(row.manager_id) ?? [];
    list.push(row.emp_id);
    reports.set(row.manager_id, list);
  }
  const rows = [];
  const queue = [[1n, 0, '/1/']];
  while (queue.length) {
    const [id, depth, path] = queue.shift();
    rows.push([id, depth, path]);
    for (const child of reports.get(id) ?? []) {
      queue.push([child, depth + 1, `${path}${child}/`]);
    }
  }
  return rows.sort((left, right) =>
    left[1] - right[1] || Number(left[0] - right[0]));
}

function multiset(values) {
  const counts = new Map();
  for (const value of values) {
    counts.set(value, (counts.get(value) ?? 0) + 1);
  }
  return counts;
}

const sessionQuery = `
  WITH marked AS (
    SELECT user_id, event_id, event_ts,
           CASE WHEN LAG(event_ts) OVER w IS NULL
                  OR event_ts - LAG(event_ts) OVER w > INTERVAL 30 MINUTES
                THEN 1 ELSE 0 END AS starts_session
    FROM events e
    WINDOW w AS (PARTITION BY user_id ORDER BY event_ts, event_id)
  ), numbered AS (
    SELECT user_id, event_ts,
           SUM(starts_session) OVER (
             PARTITION BY user_id ORDER BY event_ts, event_id
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS session_no
    FROM marked
  )
  SELECT user_id, session_no, MIN(event_ts), MAX(event_ts), COUNT(*)
  FROM numbered
  GROUP BY user_id, session_no
  ORDER BY user_id, session_no`;

const streakQuery = `
  WITH days AS (
    SELECT DISTINCT user_id, CAST(event_ts AS DATE) AS active_day
    FROM events
  ), islands AS (
    SELECT user_id, active_day,
           DATE_ADD(active_day, -CAST(ROW_NUMBER() OVER (
             PARTITION BY user_id ORDER BY active_day) AS INT)) AS island
    FROM days
  )
  SELECT user_id, MIN(active_day), MAX(active_day), COUNT(*) AS length
  FROM islands
  GROUP BY user_id, island
  HAVING COUNT(*) >= 3
  ORDER BY user_id, 2`;

const rollingQuery = `
  WITH daily AS (
    SELECT CAST(event_ts AS DATE) AS sale_day, SUM(amount) AS revenue
    FROM events WHERE event_type = 'purchase'
    GROUP BY CAST(event_ts AS DATE)
  )
  SELECT sale_day, revenue,
         SUM(revenue) OVER r7 AS rolling_revenue,
         COUNT(*) OVER r7 AS selling_days
  FROM daily d
  WINDOW r7 AS (ORDER BY sale_day
                RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW)
  ORDER BY sale_day`;

const groupingQuery = (grouping) => `
  SELECT GROUPING_ID(u.region, e.channel) AS level, u.region, e.channel,
         COUNT(*) AS orders, SUM(e.amount) AS revenue
  FROM events e JOIN users u ON u.user_id = e.user_id
  WHERE e.event_type = 'purchase'
  GROUP BY ${grouping}
  ORDER BY level, u.region NULLS FIRST, e.channel NULLS FIRST`;

const orgWalkQuery = `
  WITH RECURSIVE walk(emp_id, depth, path) MAX RECURSION LEVEL 12 AS (
    SELECT emp_id, 0, CONCAT('/', CAST(emp_id AS STRING), '/')
    FROM org WHERE manager_id IS NULL
    UNION ALL
    SELECT o.emp_id, w.depth + 1,
           CONCAT(w.path, CAST(o.emp_id AS STRING), '/')
    FROM walk w JOIN org o ON o.manager_id = w.emp_id
  )
  SELECT emp_id, depth, path FROM walk ORDER BY depth, emp_id`;

export async function runAnalyticsSqlDeepDive(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const { users, events } = generateData();
  const org = generateOrg();
  const sql = { namespace: ['bi'] };
  const purchases = events.filter((event) =>
    event.event_type === 'purchase');
  const crossChecks = [];
  const report = async (query, options = {}) => {
    const rows = await lake.rows(query, { ...sql, ...options });
    crossChecks.push({ query, options, rows });
    return rows;
  };

  await t.test('load users, events, and the org chart', async () => {
    await catalog.createNamespace(['bi'], { owner: 'product-analytics' });
    await catalog.createTable({ namespace: ['bi'], name: 'users' },
      userSchema, { formatVersion: 2 });
    await catalog.createTable({ namespace: ['bi'], name: 'events' },
      eventSchema, { formatVersion: 2 });
    await catalog.createTable({ namespace: ['bi'], name: 'org' },
      orgSchema, { formatVersion: 2 });
    await catalog.append({ namespace: ['bi'], name: 'users' }, users);
    // Two loads so queries read across files.
    const half = Math.floor(events.length / 2);
    const strip = ({ cents, ...row }) => {
      assert.ok(cents === null || typeof cents === 'number');
      return row;
    };
    await catalog.append({ namespace: ['bi'], name: 'events' },
      events.slice(0, half).map(strip));
    await catalog.append({ namespace: ['bi'], name: 'events' },
      events.slice(half).map(strip));
    await catalog.append({ namespace: ['bi'], name: 'org' }, org);
    const [[count, buyers]] = await lake.rows(
      "SELECT COUNT(*), COUNT(DISTINCT user_id) FILTER (WHERE event_type = " +
        "'purchase') FROM events",
      sql,
    );
    assert.equal(count, BigInt(events.length));
    assert.equal(
      buyers,
      BigInt(new Set(purchases.map((event) => event.user_id)).size),
    );
  });

  await t.test('sessionize clickstreams with a 30-minute inactivity rule', async () => {
    const rows = await report(sessionQuery);
    assert.deepEqual(rows, expectedSessions(events));
    const owl = rows.filter(([user]) => user === BigInt(userCount + 1));
    // Exactly 30 minutes stays in the session; 30 min + 1 ms does not.
    assert.deepEqual(owl.map(([, number, , , count]) => [number, count]),
      [[1n, 2n], [2n, 1n], [3n, 1n]]);
  });

  await t.test('find activity streaks across the leap day', async () => {
    const rows = await report(streakQuery);
    assert.deepEqual(rows, expectedStreaks(events));
    assert.ok(rows.some(([, start, end]) =>
      start <= '2024-02-29' && end >= '2024-03-01'),
    'expected a streak spanning the leap day');
  });

  await t.test('compute 7-day rolling revenue with RANGE interval frames', async () => {
    assert.deepEqual(await report(rollingQuery), expectedRolling(events));
  });

  await t.test('separate NULL regions from ROLLUP subtotals', async () => {
    const rollup = await report(groupingQuery('ROLLUP(u.region, e.channel)'));
    assert.deepEqual(rollup, expectedRollup(events, users, [
      [0, { region: true, channel: true }],
      [1, { region: true, channel: false }],
      [3, { region: false, channel: false }],
    ]));
    // A purchase by a user with no region is a level-0 detail row whose
    // region is NULL, not a subtotal.
    assert.ok(rollup.some(([level, region]) =>
      level === 0n && region === null));
    const total = rollup.find(([level]) => level === 3n);
    assert.equal(total[3], BigInt(purchases.length));
    assert.equal(total[4], money(purchases.reduce((sum, event) =>
      sum + BigInt(event.cents), 0n)));
  });

  await t.test('match CUBE with its equivalent GROUPING SETS', async () => {
    const cube = await report(groupingQuery('CUBE(u.region, e.channel)'));
    const sets = await report(groupingQuery(
      'GROUPING SETS ((u.region, e.channel), (u.region), (e.channel), ())',
    ));
    assert.deepEqual(cube, sets);
    assert.deepEqual(cube, expectedRollup(events, users, [
      [0, { region: true, channel: true }],
      [1, { region: true, channel: false }],
      [2, { region: false, channel: true }],
      [3, { region: false, channel: false }],
    ]));
  });

  await t.test('walk the org chart with a recursive CTE', async () => {
    const rows = await report(orgWalkQuery);
    assert.deepEqual(rows, expectedOrgWalk(org));
    // The reporting loop and the orphan are unreachable from the CEO.
    assert.ok(!rows.some(([id]) => id >= 90n));
  });

  await t.test('stop a reporting cycle with a path guard or a level limit', async () => {
    const guarded = await report(`
      WITH RECURSIVE walk(emp_id, path) MAX RECURSION LEVEL 20 AS (
        SELECT emp_id, CONCAT('/', CAST(emp_id AS STRING), '/')
        FROM org WHERE emp_id = 90
        UNION ALL
        SELECT o.emp_id, CONCAT(w.path, CAST(o.emp_id AS STRING), '/')
        FROM walk w JOIN org o ON o.manager_id = w.emp_id
        WHERE NOT CONTAINS(w.path, CONCAT('/', CAST(o.emp_id AS STRING), '/'))
      )
      SELECT emp_id, path FROM walk ORDER BY emp_id`);
    assert.deepEqual(guarded, [
      [90n, '/90/'], [91n, '/90/91/'], [92n, '/90/91/92/'],
    ]);
    const unguarded = await lake.sqlFailure(`
      WITH RECURSIVE walk(emp_id) MAX RECURSION LEVEL 8 AS (
        SELECT emp_id FROM org WHERE emp_id = 90
        UNION ALL
        SELECT o.emp_id FROM walk w JOIN org o ON o.manager_id = w.emp_id
      )
      SELECT COUNT(*) FROM walk`, sql);
    assert.equal(unguarded.status, reference ? 400 : 422);
    assert.equal(unguarded.error[reference ? 'code' : 'sqlCode'], reference
      ? 'RECURSION_LEVEL_LIMIT_EXCEEDED'
      : 'LIMIT_EXCEEDED');
  });

  await t.test('pick first and last pages with MIN_BY and MAX_BY', async () => {
    const rows = await report(
      'SELECT user_id, MIN_BY(page, event_ts), MAX_BY(page, event_ts), ' +
        'COUNT(DISTINCT page, channel) FROM events ' +
        'GROUP BY user_id ORDER BY user_id',
    );
    assert.deepEqual(rows, byUserAndTime(events).map(([user, list]) => [
      user,
      list[0].page,
      list.at(-1).page,
      BigInt(new Set(list.filter((event) => event.channel !== null)
        .map((event) => `${event.page}|${event.channel}`)).size),
    ]));
  });

  await t.test('respect NULL semantics in NOT IN versus NOT EXISTS', async () => {
    const notIn = await report(
      'SELECT user_id FROM users WHERE user_id NOT IN ' +
        '(SELECT referred_by FROM users) ORDER BY user_id',
    );
    // A single NULL in the subquery makes NOT IN unknown for every row.
    assert.deepEqual(notIn, []);
    const referrers = new Set(users.map((user) => user.referred_by)
      .filter((value) => value !== null));
    const expected = users.filter((user) => !referrers.has(user.user_id))
      .map((user) => [user.user_id]);
    assert.ok(expected.length > 0);
    assert.deepEqual(await report(
      'SELECT user_id FROM users u WHERE NOT EXISTS (SELECT 1 FROM users r ' +
        'WHERE r.referred_by = u.user_id) ORDER BY user_id',
    ), expected);
    assert.deepEqual(await report(
      'SELECT user_id FROM users WHERE user_id NOT IN (SELECT referred_by ' +
        'FROM users WHERE referred_by IS NOT NULL) ORDER BY user_id',
    ), expected);
  });

  await t.test('apply multiset semantics to INTERSECT ALL and EXCEPT ALL', async () => {
    const regionOf = new Map(users.map((user) => [user.user_id, user.region]));
    const pagesIn = (region) => multiset(events
      .filter((event) => regionOf.get(event.user_id) === region)
      .map((event) => event.page));
    const [emea, apac] = [pagesIn('emea'), pagesIn('apac')];
    const branch = (region) =>
      'SELECT e.page FROM events e JOIN users u ON u.user_id = e.user_id ' +
      `WHERE u.region = '${region}'`;
    const counted = (operation) =>
      `SELECT page, COUNT(*) FROM (${branch('emea')} ${operation} ` +
      `${branch('apac')}) x GROUP BY page ORDER BY page`;
    const expected = (combine) => [...new Set([...emea.keys(),
      ...apac.keys()])]
      .sort()
      .map((page) => [page,
        BigInt(combine(emea.get(page) ?? 0, apac.get(page) ?? 0))])
      .filter(([, count]) => count > 0n);
    assert.deepEqual(await report(counted('INTERSECT ALL')),
      expected(Math.min));
    assert.deepEqual(await report(counted('EXCEPT ALL')),
      expected((left, right) => Math.max(left - right, 0)));
  });

  await t.test('page through tied purchase amounts without gaps', async () => {
    const pageSize = 7;
    const seen = [];
    for (let offset = 0; ; offset += pageSize) {
      const page = await lake.rows(
        "SELECT event_id, amount FROM events WHERE event_type = 'purchase' " +
          `ORDER BY amount DESC, event_id LIMIT ${pageSize} ` +
          `OFFSET ${offset}`,
        sql,
      );
      seen.push(...page);
      if (page.length < pageSize) {
        break;
      }
    }
    const expected = [...purchases]
      .sort((left, right) => right.cents - left.cents ||
        Number(left.event_id - right.event_id))
      .map((event) => [event.event_id, event.amount]);
    assert.deepEqual(seen, expected);
    const amounts = new Set(expected.map(([, amount]) => amount));
    assert.ok(amounts.size < expected.length, 'expected tied amounts');
  });

  await t.test('order NULL regions first, last, and by default', async () => {
    const distinct = (order) => lake.rows(
      `SELECT DISTINCT region FROM users ORDER BY region ${order}`,
      sql,
    );
    const known = [...new Set(users.map((user) => user.region))]
      .filter((value) => value !== null).sort();
    assert.ok(users.some((user) => user.region === null));
    assert.deepEqual(await distinct('ASC'),
      [null, ...known].map((value) => [value]));
    assert.deepEqual(await distinct('ASC NULLS LAST'),
      [...known, null].map((value) => [value]));
    assert.deepEqual(await distinct('DESC'),
      [...known.reverse(), null].map((value) => [value]));
  });

  await t.test('match literal wildcards with ILIKE and ESCAPE', async () => {
    const matches = (predicate) => lake.rows(
      `SELECT DISTINCT page FROM events WHERE ${predicate} ORDER BY page`,
      sql,
    );
    assert.deepEqual(
      await matches("page ILIKE '/PROMO/100!%!_OFF' ESCAPE '!'"),
      [['/promo/100%_off']],
    );
    assert.deepEqual(
      await matches("page LIKE '/promo/100\\\\%\\\\_off'"),
      [['/promo/100%_off']],
    );
    assert.deepEqual(await matches("page LIKE '/promo/100%'"),
      [['/promo/100%_off'], ['/promo/100x_off']]);
  });

  await t.test('truncate and diff dates around 2024-02-29', async () => {
    const rows = await report(
      "SELECT CAST(event_ts AS DATE), DATE_TRUNC('MONTH', event_ts), " +
        "DATE_TRUNC('WEEK', event_ts), " +
        "DATEDIFF(CAST(event_ts AS DATE), DATE '2024-02-28'), " +
        "DATE_ADD(CAST(event_ts AS DATE), 1) FROM events " +
        'WHERE user_id = $1 ORDER BY event_ts',
      { parameters: [BigInt(userCount + 1)] },
    );
    assert.deepEqual(rows, [
      ['2024-02-28', '2024-02-01T00:00:00', '2024-02-26T00:00:00', 0,
        '2024-02-29'],
      ['2024-02-29', '2024-02-01T00:00:00', '2024-02-26T00:00:00', 1,
        '2024-03-01'],
      ['2024-02-29', '2024-02-01T00:00:00', '2024-02-26T00:00:00', 1,
        '2024-03-01'],
      ['2024-03-01', '2024-03-01T00:00:00', '2024-02-26T00:00:00', 2,
        '2024-03-02'],
    ]);
    const [[leapDay]] = await lake.rows(
      'SELECT COUNT(*) FROM events WHERE CAST(event_ts AS DATE) = $1',
      { ...sql, parameters: [{ $type: 'date', value: '2024-02-29' }] },
    );
    assert.equal(leapDay, BigInt(events.filter((event) =>
      isoDay(event.event_ts.getTime()) === '2024-02-29').length));
  });

  await t.test(
    'accept a WINDOW clause right after an unaliased table',
    async () => {
      const rows = await lake.rows(
        rollingQuery.replace('FROM daily d', 'FROM daily'),
        sql,
      );
      assert.deepEqual(rows, expectedRolling(events));
    },
  );

  if (reference) {
    await t.test('accept the same WINDOW clause in iceberg-sql', async () => {
      const local = await lake.clientSql(catalog, ['bi']).query(
        rollingQuery.replace('FROM daily d', 'FROM daily'),
      );
      assert.deepEqual(normalizeSqlRows(local.rows), expectedRolling(events));
    });
  }

  await t.test('reproduce every report in an in-process SQL session', async () => {
    const session = lake.clientSql(catalog, ['bi']);
    assert.ok(crossChecks.length >= 12);
    const differences = [];
    for (const { query, options, rows } of crossChecks) {
      try {
        const local = await session.query(query, {
          parameters: options.parameters ?? [],
        });
        assert.deepEqual(normalizeSqlRows(local.rows), rows);
      } catch (error) {
        differences.push(`${query.trim().slice(0, 60)}: ${error.message
          .split('\n')[0]}`);
      }
    }
    assert.deepEqual(differences, []);
    lake.assertNoServerErrors();
  });
}
