import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  icebergSink,
  seededRandom,
  startLakehouse,
  withEnvelope,
} from './pipeline.mjs';

const minute = 60_000_000n;
const hour = 60n * minute;
// 2026-12-01T23:20:00Z in microseconds.
const base = BigInt(Date.UTC(2026, 11, 1, 23, 20)) * 1_000n;

function decimal(units, scale) {
  const sign = units < 0n ? '-' : '';
  const digits = (units < 0n ? -units : units).toString()
    .padStart(scale + 1, '0');
  return `${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

async function head(catalog, id) {
  return (await catalog.loadTableMetadata(id)).metadata['current-snapshot-id'];
}

test(
  '73-78 analytics SQL over Kafka-landed bronze tables',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['analytics'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace, { owner: 'analytics-eng' });

    /** Creates a bronze table and lands `records` through the real sink. */
    async function land(name, fields, topic, records, mapValue) {
      const id = table(name);
      if (!(await catalog.tableExists(id))) {
        await catalog.createTable(id, bronzeSchema(fields), {
          formatVersion: 2,
        });
      }
      const { sink } = icebergSink(catalog, id, topic.source(),
        withEnvelope(mapValue));
      return sink.processBatch(records);
    }

    await t.test(
      '73 sessionization splits on a strict 30-minute gap across midnight',
      async () => {
        const topic = new Topic('web-events', 'web-1', 3);
        const users = { A: 0, B: 1, C: 2 };
        const event = (user, eventId, at) =>
          topic.produce(users[user], { user, eventId, at });
        // Arrival order differs from event time: event 3 lands before 2.
        const records = [
          event('A', 1, 0n),
          event('A', 3, 40n * minute),
          event('A', 2, 10n * minute),
          event('A', 4, 71n * minute),
          event('A', 5, 71n * minute),
          event('A', 6, 200n * minute),
          event('B', 7, 5n * minute),
          event('B', 8, 5n * minute + 24n * hour),
          event('C', 9, 0n),
          event('C', 10, 30n * minute + 1n),
        ];
        await land('web_events', [
          { name: 'user_id', required: true, type: 'string' },
          { name: 'event_id', required: true, type: 'long' },
          { name: 'event_ts', required: true, type: 'timestamptz' },
        ], topic, records, (record) => ({
          user_id: record.value.user,
          event_id: BigInt(record.value.eventId),
          event_ts: base + record.value.at,
        }));
        const order = 'ORDER BY event_ts, kafka_partition, kafka_offset';
        assert.deepEqual(
          await lake.rows(
            'WITH ordered AS (SELECT user_id, event_id, event_ts, ' +
              'LAG(event_ts) OVER (PARTITION BY user_id ' + order +
              ') AS prev_ts, ' +
              'kafka_partition, kafka_offset FROM web_events), ' +
              'flagged AS (SELECT *, CASE WHEN prev_ts IS NULL OR ' +
              "event_ts > prev_ts + INTERVAL '30' MINUTE THEN 1 ELSE 0 END " +
              'AS starts_session FROM ordered), ' +
              'numbered AS (SELECT *, SUM(starts_session) OVER (' +
              `PARTITION BY user_id ${order} ROWS BETWEEN UNBOUNDED ` +
              'PRECEDING AND CURRENT ROW) AS session_no FROM flagged) ' +
              'SELECT user_id, session_no, COUNT(*), MIN(event_id), ' +
              'MAX(event_id), MAX(UNIX_MICROS(event_ts)) - ' +
              'MIN(UNIX_MICROS(event_ts)) FROM numbered ' +
              'GROUP BY user_id, session_no ORDER BY user_id, session_no',
            sql,
          ),
          [
            ['A', 1n, 3n, 1n, 3n, 40n * minute],
            ['A', 2n, 2n, 4n, 5n, 0n],
            ['A', 3n, 1n, 6n, 6n, 0n],
            ['B', 1n, 1n, 7n, 7n, 0n],
            ['B', 2n, 1n, 8n, 8n, 0n],
            ['C', 1n, 1n, 9n, 9n, 0n],
            ['C', 2n, 1n, 10n, 10n, 0n],
          ],
        );
        // The session that starts at 02:40 UTC belongs to the next day.
        assert.deepEqual(
          await lake.rows(
            "SELECT DATE_FORMAT(event_ts, 'yyyy-MM-dd HH:mm') " +
              'FROM web_events ' +
              'WHERE event_id IN (1, 6) ORDER BY event_id',
            sql,
          ),
          [['2026-12-01 23:20'], ['2026-12-02 02:40']],
        );
      },
    );

    await t.test(
      '74 producer-retry dedupe keeps NULL event IDs out of one partition',
      async () => {
        const topic = new Topic('order-events', 'order-events-1', 2);
        const at = (partition, eventId, order, amount) =>
          topic.produce(partition, { eventId, order, amount });
        await land('order_events', [
          { name: 'event_id', required: false, type: 'string' },
          { name: 'order_id', required: true, type: 'long' },
          { name: 'amount', required: true, type: 'decimal(12,2)' },
        ], topic, [
          at(0, 'e1', 1, '10.00'),
          at(1, 'e2', 2, '20.00'),
          at(0, 'e1', 1, '10.00'),
          at(0, 'e3', 3, '30.00'),
          // The retry changed both its key (partition) and its payload.
          at(1, 'e3', 3, '31.00'),
          at(0, null, 4, '1.00'),
          at(1, null, 5, '2.00'),
          at(0, null, 6, '3.00'),
          at(1, 'e2', 2, '20.00'),
        ], (record) => ({
          event_id: record.value.eventId,
          order_id: BigInt(record.value.order),
          amount: record.value.amount,
        }));
        const ranked = 'SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ' +
          'ORDER BY kafka_partition, kafka_offset) AS rn FROM order_events';
        // Naive dedupe: NULL IDs share one window partition and collapse.
        assert.deepEqual(
          await lake.rows(
            `SELECT COUNT(*), SUM(amount) FROM (${ranked}) r WHERE rn = 1`, sql,
          ),
          [[4n, '61.00']],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT event_id, COUNT(*), COUNT(DISTINCT amount) ' +
              'FROM order_events WHERE event_id IS NOT NULL ' +
              'GROUP BY event_id ' +
              'HAVING COUNT(DISTINCT amount) > 1',
            sql,
          ),
          [['e3', 2n, 2n]],
        );
        await lake.execute(
          'CREATE TABLE silver_orders AS SELECT event_id, order_id, amount ' +
            `FROM (${ranked}) r WHERE rn = 1 AND event_id IS NOT NULL`,
          sql,
        );
        await lake.execute(
          'CREATE TABLE quarantine_orders AS SELECT order_id, amount, ' +
            'kafka_partition, kafka_offset FROM order_events ' +
            'WHERE event_id IS NULL',
          sql,
        );
        const silver = await lake.query(
          'SELECT event_id, order_id, amount FROM silver_orders ' +
            'ORDER BY event_id',
          sql,
        );
        assert.deepEqual(silver.types, ['string', 'long', 'decimal(12,2)']);
        assert.deepEqual(silver.rows, [
          ['e1', 1n, '10.00'], ['e2', 2n, '20.00'], ['e3', 3n, '30.00'],
        ]);
        assert.deepEqual(
          await lake.rows(
            'SELECT (SELECT SUM(amount) FROM silver_orders) + ' +
              '(SELECT SUM(amount) FROM quarantine_orders)',
            sql,
          ),
          [['66.00']],
        );
      },
    );

    await t.test(
      '75 late events restate only their own hourly partitions',
      async () => {
        const topic = new Topic('sales', 'sales-1', 2);
        const sale = (id, at, amount) =>
          topic.produce(id % 2, { id, at, amount });
        const map = (record) => ({
          sale_id: BigInt(record.value.id),
          event_ts: base + record.value.at,
          amount: record.value.amount,
        });
        const fields = [
          { name: 'sale_id', required: true, type: 'long' },
          { name: 'event_ts', required: true, type: 'timestamptz' },
          { name: 'amount', required: true, type: 'decimal(10,2)' },
        ];
        // Hours 2026-12-02 10, 11, and 12 (base is 23:20 the day before).
        const at = (hourOfDay, minutes, extra = 0n) =>
          (BigInt(hourOfDay) + 24n) * hour - 23n * hour - 20n * minute +
          BigInt(minutes) * minute + extra;
        await land('sales_events', fields, topic, [
          sale(1, at(10, 5), '10.00'),
          sale(2, at(10, 45), '15.50'),
          sale(3, at(11, 0), '7.25'),
          sale(4, at(11, 59), '2.75'),
          sale(5, at(12, 30), '100.00'),
        ], map);
        const sid = table('sales_events');
        const loaded = await head(catalog, sid);
        const hourKey = "DATE_FORMAT(event_ts, 'yyyy-MM-dd HH')";
        const rollup = `SELECT sale_hour, COUNT(*) AS sales, ` +
          'SUM(amount) AS revenue FROM (SELECT ' +
          `${hourKey} AS sale_hour, amount FROM sales_events) s`;
        await lake.execute(
          'CREATE TABLE hourly_sales USING ICEBERG ' +
            'PARTITIONED BY (sale_hour) ' +
            `AS ${rollup} GROUP BY sale_hour`,
          sql,
        );
        const partitions = async () => new Map((await lake.rows(
          'SELECT file_path, partition FROM hourly_sales.data_files', sql,
        )).map(([path, partition]) => [path, JSON.stringify(partition)]));
        const before = await partitions();
        assert.equal(before.size, 3);
        // Late events right on both edges of hour 11, which stays closed.
        await land('sales_events', fields, topic, [
          sale(6, at(10, 59, 59n * 1_000_000n + 999_999n), '0.01'),
          sale(7, at(12, 0), '0.99'),
        ], map);
        const late = (await lake.rows(
          `SELECT DISTINCT ${hourKey} FROM ` +
            'TABLE_APPENDS(sales_events, $1, $2) ORDER BY 1',
          { ...sql, parameters: [loaded, await head(catalog, sid)] },
        )).map(([key]) => key);
        assert.deepEqual(late, ['2026-12-02 10', '2026-12-02 12']);
        await lake.execute(
          `INSERT OVERWRITE TABLE hourly_sales PARTITIONS ${rollup} ` +
            'WHERE sale_hour IN ($1, $2) GROUP BY sale_hour',
          { ...sql, parameters: late },
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT sale_hour, sales, revenue FROM hourly_sales ' +
              'ORDER BY sale_hour',
            sql,
          ),
          [
            ['2026-12-02 10', 3n, '25.51'],
            ['2026-12-02 11', 2n, '10.00'],
            ['2026-12-02 12', 2n, '100.99'],
          ],
        );
        const after = await partitions();
        assert.equal(after.size, 3);
        const kept = [...after.keys()].filter((path) => before.has(path));
        assert.equal(kept.length, 1, 'only the hour-11 file survives as-is');
        assert.match(after.get(kept[0]), /2026-12-02 11/u);
      },
    );

    await t.test(
      '76 first- and last-touch attribution keeps NULL direct touches',
      async () => {
        const touches = new Topic('touches', 'touches-1', 2);
        const checkouts = new Topic('checkouts', 'checkouts-1', 2);
        const touch = (user, hours, channel) => touches.produce(
          user.length % 2, { user, at: BigInt(hours) * hour, channel },
        );
        const checkout = (user, order, hours, revenue) => checkouts.produce(
          order % 2, { user, order, at: BigInt(hours) * hour, revenue },
        );
        await land('touches', [
          { name: 'user_id', required: true, type: 'string' },
          { name: 'channel', required: false, type: 'string' },
          { name: 'touch_ts', required: true, type: 'timestamptz' },
        ], touches, [
          touch('u1', 0, 'search'),
          touch('u1', 5, null),
          touch('u1', 30, 'email'),
          touch('u2', 0, null),
          touch('u2', 1, 'social'),
          touch('u2', 2, 'affiliate'),
          touch('u3', 0, 'display'),
        ], (record) => ({
          user_id: record.value.user,
          channel: record.value.channel,
          touch_ts: base + record.value.at,
        }));
        await land('conversions', [
          { name: 'user_id', required: true, type: 'string' },
          { name: 'order_id', required: true, type: 'long' },
          { name: 'revenue', required: true, type: 'decimal(12,2)' },
          { name: 'conv_ts', required: true, type: 'timestamptz' },
        ], checkouts, [
          checkout('u1', 1, 10, '100.00'),
          checkout('u1', 2, 40, '50.50'),
          checkout('u2', 3, 1, '20.00'),
          checkout('u3', 4, 200, '75.25'),
          checkout('u4', 5, 3, '9.99'),
        ], (record) => ({
          user_id: record.value.user,
          order_id: BigInt(record.value.order),
          revenue: record.value.revenue,
          conv_ts: base + record.value.at,
        }));
        const perOrder =
          'WITH eligible AS (SELECT c.order_id, c.revenue, t.channel, ' +
          't.touch_ts FROM conversions c LEFT JOIN touches t ' +
          'ON t.user_id = c.user_id AND t.touch_ts <= c.conv_ts AND ' +
          "t.touch_ts > c.conv_ts - INTERVAL '7' DAY), " +
          'per_order AS (SELECT order_id, MAX(revenue) AS revenue, ' +
          'COUNT(touch_ts) AS touches, ' +
          'MIN_BY(channel, touch_ts) AS first_touch, ' +
          'MAX_BY(channel, touch_ts) AS last_touch FROM eligible ' +
          'GROUP BY order_id) ';
        assert.deepEqual(
          await lake.rows(
            perOrder + 'SELECT order_id, touches, first_touch, last_touch ' +
              'FROM per_order ORDER BY order_id',
            sql,
          ),
          [
            [1n, 2n, 'search', null],
            [2n, 3n, 'search', 'email'],
            [3n, 2n, null, 'social'],
            [4n, 0n, null, null],
            [5n, 0n, null, null],
          ],
        );
        const byChannel = (column) => lake.rows(
          perOrder + 'SELECT channel, SUM(revenue) FROM (SELECT CASE WHEN ' +
            "touches = 0 THEN 'unattributed' ELSE " +
            `COALESCE(${column}, 'direct') END AS channel, revenue ` +
            'FROM per_order) a GROUP BY channel ORDER BY channel',
          sql,
        );
        assert.deepEqual(await byChannel('first_touch'), [
          ['direct', '20.00'], ['search', '150.50'],
          ['unattributed', '85.24'],
        ]);
        assert.deepEqual(await byChannel('last_touch'), [
          ['direct', '100.00'], ['email', '50.50'], ['social', '20.00'],
          ['unattributed', '85.24'],
        ]);
      },
    );

    await t.test(
      '77 a data-quality monitor tells offset loss from transaction markers',
      async (t) => {
        const topic = new Topic('payments-txn', 'payments-txn-1', 2);
        // Transactional producers leave one commit-marker offset per
        // transaction; partition 1 also really lost offsets 5 and 6.
        const offsets = [
          [0, [0n, 1n, 2n, 4n, 5n, 7n]],
          [1, [0n, 2n, 3n, 4n, 7n, 8n, 10n]],
        ];
        const records = offsets.flatMap(([partition, list]) =>
          list.map((offset) => topic.produce(
            partition, { amount: '1.00' }, { offset },
          )));
        await land('payments_txn', [
          { name: 'amount', required: true, type: 'decimal(10,2)' },
          { name: 'landed_at', required: true, type: 'timestamptz' },
        ], topic, records, () => ({
          amount: '1.00',
          landed_at: BigInt(Date.now()) * 1_000n,
        }));
        await t.test(
          '77a offset gaps are classified per partition', async () => {
          assert.deepEqual(
            await lake.rows(
              'SELECT kafka_partition, kafka_offset + 1 AS first_missing, ' +
                'next_offset - kafka_offset - 1 AS missing, CASE WHEN ' +
                "next_offset - kafka_offset - 1 = 1 THEN 'commit-marker' " +
                "ELSE 'suspect-loss' END FROM (SELECT kafka_partition, " +
                'kafka_offset, LEAD(kafka_offset) OVER (PARTITION BY ' +
                'kafka_partition ORDER BY kafka_offset) AS next_offset ' +
                'FROM payments_txn) g WHERE next_offset - kafka_offset > 1 ' +
                'ORDER BY kafka_partition, kafka_offset',
              sql,
            ),
            [
              [0, 3n, 1n, 'commit-marker'],
              [0, 6n, 1n, 'commit-marker'],
              [1, 1n, 1n, 'commit-marker'],
              [1, 5n, 2n, 'suspect-loss'],
              [1, 9n, 1n, 'commit-marker'],
            ],
          );
          assert.deepEqual(
            await lake.rows(
              'SELECT COUNT(*) - ' +
                'COUNT(DISTINCT kafka_partition, kafka_offset) ' +
                'FROM payments_txn',
              sql,
            ),
            [[0n]],
          );
        });
        await t.test(
          '77b the freshness SLA uses query-stable current time values',
          async () => {
            assert.deepEqual(
              await lake.rows(
                'SELECT MAX(landed_at) > CURRENT_TIMESTAMP - ' +
                  "INTERVAL '15' MINUTE, " +
                  'MAX(landed_at) <= CURRENT_TIMESTAMP, ' +
                  'CURRENT_DATE >= CAST(MAX(landed_at) AS DATE) ' +
                  'FROM payments_txn',
                sql,
              ),
              [[true, true, true]],
            );
            assert.deepEqual(
              await lake.rows(
                'SELECT CURRENT_TIMESTAMP = CURRENT_TIMESTAMP(), ' +
                  'CURRENT_DATE = CURRENT_DATE()',
                sql,
              ),
              [[true, true]],
            );
          },
        );
      },
    );

    await t.test(
      '78 running ledger balances match a BigInt model to the micro-unit',
      async () => {
        const random = seededRandom(0x1ed6e2);
        const topic = new Topic('ledger', 'ledger-1', 4);
        const accounts = 19;
        const model = new Map();
        const records = [];
        for (let index = 0; index < 1_200; index += 1) {
          const account = random.integer(0, accounts - 1);
          let units = BigInt(random.integer(0, 2 ** 31)) *
            BigInt(random.integer(1, 1_000_000_000));
          if (random.chance(0.01)) {
            units = 10n ** 30n + BigInt(index);
          }
          if (random.chance(0.45)) {
            units = -units;
          }
          const record = topic.produce(account % 4, { account, units });
          records.push(record);
          const entries = model.get(account) ?? [];
          entries.push({ offset: record.offset, units });
          model.set(account, entries);
        }
        const map = (record) => ({
          account_id: BigInt(record.value.account),
          amount: decimal(record.value.units, 6),
        });
        for (let start = 0; start < records.length; start += 250) {
          await land('ledger_entries', [
            { name: 'account_id', required: true, type: 'long' },
            { name: 'amount', required: true, type: 'decimal(38,6)' },
          ], topic, records.slice(start, start + 250), map);
        }
        const expected = [...model].sort(([left], [right]) => left - right)
          .map(([account, entries]) => {
            let balance = 0n;
            let lowest;
            let firstOverdraft = null;
            for (const { offset, units } of entries) {
              balance += units;
              lowest = lowest === undefined || balance < lowest
                ? balance
                : lowest;
              if (balance < 0n && firstOverdraft === null) {
                firstOverdraft = offset;
              }
            }
            return [
              BigInt(account), BigInt(entries.length), decimal(balance, 6),
              decimal(lowest, 6), firstOverdraft,
            ];
          });
        assert.deepEqual(
          await lake.rows(
            'WITH running AS (SELECT account_id, kafka_offset, SUM(amount) ' +
              'OVER (PARTITION BY account_id ORDER BY kafka_offset ROWS ' +
              'BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS balance ' +
              'FROM ledger_entries) SELECT account_id, COUNT(*), ' +
              'MAX_BY(balance, kafka_offset), MIN(balance), ' +
              'MIN(CASE WHEN balance < 0 THEN kafka_offset END) FROM running ' +
              'GROUP BY account_id ORDER BY account_id',
            sql,
          ),
          expected,
        );
      },
    );

    lake.assertNoServerErrors();
  },
);
