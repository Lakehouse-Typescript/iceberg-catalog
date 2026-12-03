import assert from 'node:assert/strict';
import test from 'node:test';
import { startLakehouse } from './migration.mjs';

test(
  '199-204 more Spark SQL a ported pipeline relies on without noticing',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['traps3'];
    const sql = { namespace };
    await catalog.createNamespace(namespace);
    const one = async (query, options = sql) =>
      (await lake.rows(query, options))[0];
    const fails = async (query, status, code) => {
      const result = await lake.sqlFailure(query, sql);
      assert.equal(result.status, status, query);
      if (code) {
        assert.equal(result.error.code, code, query);
      }
    };

    await t.test(
      '199 regex: Java-only features refuse, and SPLIT takes a regex',
      async () => {
        // java.util.regex features the linear-time engine cannot run must
        // fail instead of matching differently.
        for (const pattern of ['(ab)\\\\1', 'price(?=\\\\d)', 'a*+a',
          '(?<!x)y']) {
          await fails(`SELECT 'abab' RLIKE '${pattern}'`, 400,
            'INVALID_ARGUMENT');
        }
        assert.deepEqual(
          await one(
            "SELECT REGEXP_EXTRACT('id=42', '(?<num>[0-9]+)', 1), " +
              "REGEXP_EXTRACT('<a><b>', '<(.+?)>', 1), " +
              "'ABC' RLIKE '(?i)abc', REGEXP_LIKE('abc', '^a'), " +
              "REGEXP_REPLACE('2026-12-03', '([0-9]+)-([0-9]+)', '$2/$1')",
          ),
          ['42', 'a', true, true, '12/2026-03'],
        );
        // Spark's split treats its delimiter as a regex: '.' matches every
        // character and '|' matches the empty string.
        assert.deepEqual(
          await one(
            "SELECT SPLIT('a.b.c', '.'), SPLIT('a.b.c', '[.]'), " +
              "SPLIT('a|b', '|'), SPLIT('a1b22c', '[0-9]+'), " +
              "SPLIT('a,b,c', ',', 2)",
          ),
          [
            { kind: 'list', elements: ['', '', '', '', '', ''] },
            { kind: 'list', elements: ['a', 'b', 'c'] },
            { kind: 'list', elements: ['a', '|', 'b', ''] },
            { kind: 'list', elements: ['a', 'b', 'c'] },
            { kind: 'list', elements: ['a', 'b,c'] },
          ],
        );
      },
    );

    await t.test(
      '200 JSON payloads from Kafka parse like Spark',
      async (t) => {
        await lake.execute(
          'CREATE TABLE traps3.raw_events (id INT, payload STRING)', sql,
        );
        await lake.execute(
          'INSERT INTO raw_events VALUES ' +
            `(1, '{"user":{"id":7,"tags":["a","b"]},"items":` +
            `[{"sku":"x","qty":2},{"sku":"y","qty":5}]}'), ` +
            `(2, '{"user":{"id":"eight"}}'), (3, '{"user":')`,
          sql,
        );
        assert.deepEqual(
          await lake.rows(
            "SELECT id, get_json_object(payload, '$.user.id'), " +
              "get_json_object(payload, '$.items[1].sku'), " +
              "get_json_object(payload, '$.user.tags[0]') " +
              'FROM raw_events ORDER BY id',
            sql,
          ),
          [[1, '7', 'y', 'a'], [2, 'eight', null, null], [3, null, null,
            null]],
        );
        assert.deepEqual(
          await lake.rows(
            "SELECT id, from_json(payload, 'user STRUCT<id: INT>').user.id " +
              'FROM raw_events ORDER BY id',
            sql,
          ),
          [[1, 7], [2, null], [3, null]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT item.sku, item.qty FROM (SELECT explode(from_json(' +
              "get_json_object(payload, '$.items'), " +
              "'ARRAY<STRUCT<sku: STRING, qty: INT>>')) AS item " +
              'FROM raw_events WHERE id = 1) ORDER BY item.sku',
            sql,
          ),
          [['x', 2], ['y', 5]],
        );
        assert.deepEqual(
          await one(`SELECT to_json(from_json('{"id":1}', 'id INT'))`),
          ['{"id":1}'],
        );

        await t.test(
          '200b get_json_object supports the [*] wildcard',
          {
            todo: "Spark returns '[2,5]' for $.items[*].qty; this dialect " +
              'returns NULL without an error',
          },
          async () => {
            assert.deepEqual(
              await one(
                "SELECT get_json_object(payload, '$.items[*].qty') " +
                  'FROM raw_events WHERE id = 1',
              ),
              ['[2,5]'],
            );
          },
        );
      },
    );

    await t.test(
      '201 date arithmetic follows Spark 3+ and ANSI rules',
      async (t) => {
        const { types, rows } = await lake.query(
          "SELECT DATE '2026-01-31' + 1, DATE '2026-03-01' - 1, " +
            "DATE '2026-03-01' - DATE '2026-02-01', " +
            "DATE '2026-01-31' + INTERVAL '1' MONTH, " +
            "DATE '2024-02-29' + INTERVAL '1' YEAR, " +
            'MAKE_DATE(2026, 2, 28), ' +
            "DATEDIFF(DATE '2026-03-01', DATE '2026-02-01'), " +
            "TRY_CAST('2026-02-30' AS DATE)",
          sql,
        );
        assert.equal(types[2], 'interval day');
        assert.deepEqual(
          [rows[0][0], rows[0][1], ...rows[0].slice(3)],
          ['2026-02-01', '2026-02-28', '2026-02-28', '2025-02-28',
            '2026-02-28', 28, null],
        );
        await fails("SELECT TO_DATE('2026-02-30')", 400, 'INVALID_ARGUMENT');
        await fails("SELECT CAST('2026-13-01' AS DATE)", 400,
          'INVALID_ARGUMENT');

        await t.test(
          '201b MAKE_DATE with an impossible day raises an ANSI error',
          {
            todo: 'Spark with ANSI mode (the default in Spark 4) raises ' +
              'DATETIME_FIELD_OUT_OF_BOUNDS; this dialect returns NULL ' +
              'while TO_DATE of the same day raises',
          },
          async () => {
            await fails('SELECT MAKE_DATE(2026, 2, 30)', 400);
          },
        );
      },
    );

    await t.test(
      '202 comparing strings to numbers: ANSI casts and leading zeros',
      async () => {
        await lake.execute(
          'CREATE TABLE traps3.addresses (id INT, zip STRING)', sql,
        );
        await lake.execute(
          "INSERT INTO addresses VALUES (1, '01234'), (2, '1234'), " +
            "(3, 'N1 9GU')",
          sql,
        );
        // The comparison casts zip to a number: a UK postcode is an error.
        await fails('SELECT id FROM addresses WHERE zip = 1234', 400,
          'INVALID_ARGUMENT');
        assert.deepEqual(
          await lake.rows(
            'SELECT id FROM addresses WHERE TRY_CAST(zip AS INT) = 1234 ' +
              'ORDER BY id',
            sql,
          ),
          [[1], [2]],
        );
        assert.deepEqual(
          await lake.rows("SELECT id FROM addresses WHERE zip = '1234'", sql),
          [[2]],
        );
        assert.deepEqual(
          await lake.rows("SELECT zip FROM addresses WHERE id = '3'", sql),
          [['N1 9GU']],
        );
      },
    );

    await t.test(
      '203 subqueries: cardinality errors and the tuple IN rewrite',
      async () => {
        await lake.execute(
          'CREATE TABLE traps3.orders (customer INT, amount INT)', sql,
        );
        await lake.execute(
          'INSERT INTO orders VALUES (1, 10), (1, 20), (2, 5), (3, 7)', sql,
        );
        await fails(
          'SELECT (SELECT amount FROM orders WHERE customer = 1)', 400,
          'CARDINALITY_VIOLATION',
        );
        await fails(
          'SELECT customer, (SELECT amount FROM orders i ' +
            'WHERE i.customer = o.customer) FROM orders o',
          400, 'CARDINALITY_VIOLATION',
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT customer, amount FROM orders o WHERE amount = (SELECT ' +
              'MAX(amount) FROM orders i WHERE i.customer = o.customer) ' +
              'ORDER BY customer',
            sql,
          ),
          [[1, 20], [2, 5], [3, 7]],
        );
        // Spark accepts (a, b) IN (SELECT ...); here it is a parse error,
        // and the join form gives the same rows.
        await fails(
          'SELECT customer FROM orders WHERE (customer, amount) IN ' +
            '(SELECT customer, MAX(amount) FROM orders GROUP BY customer)',
          400, 'SYNTAX_ERROR',
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT o.customer FROM orders o JOIN (SELECT customer, ' +
              'MAX(amount) AS top FROM orders GROUP BY customer) m ' +
              'ON o.customer = m.customer AND o.amount = m.top ' +
              'ORDER BY o.customer',
            sql,
          ),
          [[1], [2], [3]],
        );
      },
    );

    await t.test(
      '204 EXPLAIN ANALYZE proves partition and min/max pruning',
      async () => {
        await lake.execute(
          'CREATE TABLE traps3.daily (day DATE, seq INT, v INT) ' +
            'PARTITIONED BY (day)',
          sql,
        );
        for (let index = 1; index <= 5; index += 1) {
          await lake.execute(
            `INSERT INTO daily VALUES (DATE '2026-12-0${index}', ` +
              `${index * 100}, ${index})`,
            sql,
          );
        }
        await fails('EXPLAIN SELECT * FROM daily', 400, 'SYNTAX_ERROR');
        const scan = async (where) => {
          const { columns, rows } = await lake.query(
            `EXPLAIN ANALYZE SELECT SUM(v) FROM daily WHERE ${where}`, sql,
          );
          const row = rows.find((candidate) =>
            candidate[columns.indexOf('operator')] === 'Scan');
          return [row[columns.indexOf('files_read')],
            row[columns.indexOf('files_pruned')]];
        };
        assert.deepEqual(await scan("day = DATE '2026-12-03'"), [1n, 4n]);
        assert.deepEqual(await scan("day >= DATE '2026-12-04'"), [2n, 3n]);
        // Column bounds prune files even without a partition predicate.
        assert.deepEqual(await scan('seq BETWEEN 150 AND 250'), [1n, 4n]);
        assert.deepEqual(await scan('v + 0 = 3'), [5n, 0n]);
      },
    );
  },
);
