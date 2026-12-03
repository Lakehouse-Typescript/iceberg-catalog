import assert from 'node:assert/strict';
import test from 'node:test';
import {
  metadataOf,
  normalizeSqlRows,
  pointer,
  rejectsWithoutSideEffects,
  startLakehouse,
} from './migration.mjs';

test(
  '139-144 Spark SQL semantics a ported job silently depends on',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();

    await t.test(
      '139 ANSI arithmetic: overflow and bad casts fail instead of wrapping',
      async () => {
        const namespace = ['ansi'];
        const sql = { namespace };
        await lake.execute('CREATE NAMESPACE ansi');
        await lake.execute(
          'CREATE TABLE ansi.ledger (entry_id BIGINT, cents BIGINT, ' +
            'amount DECIMAL(12,2), qty INT)',
          sql,
        );
        await lake.execute(
          'INSERT INTO ledger VALUES ' +
            '(1, 9223372036854775807, 10.00, 2147483647), ' +
            '(2, 1, 20.50, 1), (3, 2, 5.25, NULL)',
          sql,
        );
        const failure = async (query, status, code) => {
          const result = await lake.sqlFailure(query, sql);
          assert.equal(result.status, status, query);
          assert.equal(result.error.code, code, query);
        };
        await failure('SELECT SUM(cents) FROM ledger', 422,
          'NUMERIC_OUT_OF_RANGE');
        await failure('SELECT qty + 1 FROM ledger WHERE entry_id = 1', 422,
          'NUMERIC_OUT_OF_RANGE');
        await failure('SELECT amount / 0 FROM ledger', 400,
          'DIVISION_BY_ZERO');
        await failure("SELECT CAST('12abc' AS INT)", 400, 'INVALID_ARGUMENT');

        const { types, rows } = await lake.query(
          'SELECT SUM(amount), AVG(amount), ' +
            'SUM(cents) FILTER (WHERE entry_id > 1), ' +
            "TRY_CAST('12abc' AS INT), 7 DIV 2, 7 / 2, ROUND(2.5), " +
            'ROUND(-2.5), BROUND(2.5), ' +
            'ROUND(CAST(2.675 AS DOUBLE), 2), ' +
            "'a' || NULL, CONCAT('a', NULL) FROM ledger",
          sql,
        );
        // Spark's decimal rules: SUM widens precision by 10, AVG adds 4
        // digits of scale.
        assert.deepEqual(types.slice(0, 2), ['decimal(22,2)', 'decimal(16,6)']);
        assert.deepEqual(rows, [[
          '35.75', '11.916667', 3n, null, 3n, 3.5, '3', '-3', '2', 2.68,
          null, null,
        ]]);
      },
    );

    await t.test(
      '140 TIMESTAMP means wall-clock time here, not Spark session time',
      async () => {
        const namespace = ['clock'];
        const sql = { namespace };
        const id = { namespace, name: 'flights' };
        await lake.execute('CREATE NAMESPACE clock');
        await lake.execute(
          'CREATE TABLE clock.flights (flight STRING, local_departure ' +
            'TIMESTAMP, departure TIMESTAMP_LTZ, scheduled TIMESTAMP_NTZ)',
          sql,
        );
        // Spark 3.4+ maps TIMESTAMP to timestamptz; this dialect maps it to
        // the zone-less Iceberg type, so a copied DDL changes semantics.
        const metadata = await metadataOf(catalog, id);
        assert.deepEqual(
          metadata.schemas.at(-1).fields.map(({ type }) => type),
          ['string', 'timestamp', 'timestamptz', 'timestamp'],
        );
        await lake.execute(
          "INSERT INTO flights VALUES ('LH1', " +
            "TIMESTAMP '2026-03-29 02:30:00', " +
            "TIMESTAMP '2026-03-29T02:30:00+02:00', " +
            "TIMESTAMP '2026-03-29 02:30:00')",
          sql,
        );
        await lake.execute(
          "INSERT INTO flights (flight, departure) VALUES ('LH2', " +
            "TIMESTAMP_LTZ '2026-03-29 00:30:00')",
          sql,
        );
        await lake.execute(
          "INSERT INTO flights (flight, local_departure) VALUES ('LH3', " +
            "CAST('2026-10-25 02:30:00' AS TIMESTAMP))",
          sql,
        );
        // No implicit shifting between the two kinds of timestamp.
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "INSERT INTO flights (flight, local_departure) VALUES ('X', " +
            "TIMESTAMP '2026-03-29T02:30:00+02:00')",
          "INSERT INTO flights (flight, departure) VALUES ('X', " +
            "TIMESTAMP '2026-03-29 02:30:00')",
          "INSERT INTO flights (flight, departure) VALUES ('X', " +
            "'2026-03-29T02:30:00Z')",
        ], { status: 400, code: 'INVALID_ARGUMENT' }, sql);

        const query = 'SELECT flight, local_departure, departure, scheduled ' +
          'FROM flights ORDER BY flight';
        const expected = [
          ['LH1', '2026-03-29T02:30:00', '2026-03-29T00:30:00',
            '2026-03-29T02:30:00'],
          ['LH2', null, '2026-03-29T00:30:00', null],
          ['LH3', '2026-10-25T02:30:00', null, null],
        ];
        assert.deepEqual(await lake.rows(query, sql), expected);
        const client = lake.clientSql(catalog, namespace);
        assert.deepEqual(
          normalizeSqlRows((await client.query(query)).rows), expected,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*) FROM flights WHERE departure = ' +
              "TIMESTAMP '2026-03-29T01:30:00+01:00'",
            sql,
          ),
          [[2n]],
        );
      },
    );

    await t.test(
      '141 MERGE with UPDATE SET * and INSERT * binds columns by name',
      async () => {
        const namespace = ['crm'];
        const sql = { namespace };
        const id = { namespace, name: 'customers' };
        await lake.execute('CREATE NAMESPACE crm');
        await lake.execute(
          'CREATE TABLE crm.customers (customer_id INT, name STRING, ' +
            "tier STRING) TBLPROPERTIES ('format-version'='2')",
          sql,
        );
        await lake.execute(
          "INSERT INTO customers VALUES (1, 'ana', 'gold'), " +
            "(2, 'bo', 'silver'), (3, 'cy', 'silver')",
          sql,
        );
        // The upstream extract lists columns in a different order and
        // case and carries an extra audit column.
        await lake.execute(
          'MERGE INTO customers t USING (' +
            "SELECT 'platinum' AS TIER, 'ana b.' AS Name, 1 AS CUSTOMER_ID, " +
            "'crm-export' AS extracted_by UNION ALL " +
            "SELECT 'bronze', 'dee', 4, 'crm-export') s " +
            'ON t.customer_id = s.CUSTOMER_ID ' +
            'WHEN MATCHED THEN UPDATE SET * ' +
            'WHEN NOT MATCHED THEN INSERT * ' +
            "WHEN NOT MATCHED BY SOURCE AND t.tier = 'silver' AND " +
            't.customer_id > 2 THEN DELETE',
          sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT * FROM customers ORDER BY customer_id', sql),
          [[1, 'ana b.', 'platinum'], [2, 'bo', 'silver'],
            [4, 'dee', 'bronze']],
        );
        await rejectsWithoutSideEffects(lake, catalog, id, [
          'MERGE INTO customers t USING (SELECT 5 AS customer_id, ' +
            "'eve' AS name) s ON t.customer_id = s.customer_id " +
            'WHEN NOT MATCHED THEN INSERT *',
        ], { status: 400, code: 'COLUMN_NOT_FOUND' }, sql);
        // Duplicate source keys are refused before anything is written,
        // as Spark's cardinality check does.
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "MERGE INTO customers t USING (SELECT 2 AS customer_id, 'x' AS " +
            "name, 'gold' AS tier UNION ALL SELECT 2, 'y', 'gold') s " +
            'ON t.customer_id = s.customer_id ' +
            'WHEN MATCHED THEN UPDATE SET *',
        ], { status: 400, code: 'INVALID_ARGUMENT' }, sql);
      },
    );

    await t.test(
      '142 INSERT binds by position and OVERWRITE needs PARTITIONS',
      async () => {
        const namespace = ['loads'];
        const sql = { namespace };
        await lake.execute('CREATE NAMESPACE loads');
        await lake.execute(
          'CREATE TABLE loads.contacts (contact_id INT, first_name STRING, ' +
            'last_name STRING)',
          sql,
        );
        // As in Spark, aliases do not reorder a positional INSERT.
        await lake.execute(
          "INSERT INTO contacts SELECT 1, 'Nguyen' AS last_name, " +
            "'An' AS first_name",
          sql,
        );
        await lake.execute(
          'INSERT INTO contacts (last_name, contact_id, first_name) ' +
            "VALUES ('Silva', 2, 'Bo')",
          sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT * FROM contacts ORDER BY contact_id', sql),
          [[1, 'Nguyen', 'An'], [2, 'Bo', 'Silva']],
        );
        const contacts = { namespace, name: 'contacts' };
        await rejectsWithoutSideEffects(lake, catalog, contacts, [
          "INSERT INTO contacts SELECT 'An', 'Nguyen', 3",
        ], { status: 400, code: 'INVALID_ARGUMENT' }, sql);

        await lake.execute(
          'CREATE TABLE loads.daily_sales (store STRING, sales_day DATE, ' +
            'total DECIMAL(12,2)) PARTITIONED BY (sales_day)',
          sql,
        );
        const sales = { namespace, name: 'daily_sales' };
        await lake.execute(
          'INSERT INTO daily_sales VALUES ' +
            "('lyon', DATE '2026-12-01', 10.00), " +
            "('lyon', DATE '2026-12-02', 20.00), " +
            "('porto', DATE '2026-12-02', 5.00)",
          sql,
        );
        // Dynamic overwrite replaces only the days present in the input.
        await lake.execute(
          'INSERT OVERWRITE daily_sales PARTITIONS ' +
            "SELECT 'lyon', DATE '2026-12-02', 25.00",
          sql,
        );
        const byDay = () => lake.rows(
          'SELECT sales_day, SUM(total), COUNT(*) FROM daily_sales ' +
            'GROUP BY sales_day ORDER BY sales_day',
          sql,
        );
        assert.deepEqual(await byDay(), [
          ['2026-12-01', '10.00', 1n], ['2026-12-02', '25.00', 1n],
        ]);
        // An upstream job that produced nothing must not wipe anything.
        const before = await pointer(catalog, sales);
        await lake.execute(
          'INSERT OVERWRITE daily_sales PARTITIONS SELECT * FROM ' +
            "daily_sales WHERE store = 'nowhere'",
          sql,
        );
        assert.equal(await pointer(catalog, sales), before);
        // A static partition overwrite with no rows empties that partition,
        // as Spark's static mode does.
        await lake.execute(
          "INSERT OVERWRITE daily_sales PARTITION (sales_day = '2026-12-01') " +
            "SELECT store, total FROM daily_sales WHERE store = 'nowhere'",
          sql,
        );
        assert.deepEqual(await byDay(), [['2026-12-02', '25.00', 1n]]);
        // Spark overwrites an unpartitioned table wholesale; here the
        // dynamic form refuses instead of guessing.
        await rejectsWithoutSideEffects(lake, catalog, contacts, [
          'INSERT OVERWRITE contacts PARTITIONS ' +
            "SELECT 9, 'Zed', 'Zulu'",
        ], { status: 400, code: 'INVALID_OPERATION' }, sql);
      },
    );

    await t.test(
      '143 a ported KPI job: Spark functions agree or refuse with 4xx/501',
      async () => {
        const namespace = ['kpi'];
        const sql = { namespace };
        await lake.execute('CREATE NAMESPACE kpi');
        await lake.execute(
          'CREATE TABLE kpi.sales (id BIGINT, store STRING, day DATE, ' +
            'amount DECIMAL(12,2), qty INT, ts TIMESTAMP_LTZ, raw STRING)',
          sql,
        );
        await lake.execute(
          "INSERT INTO sales VALUES (1, 'lyon', DATE '2026-11-30', 10.00, " +
            `1, TIMESTAMP '2026-11-30T10:00:00Z', '{"channel":"web"}'), ` +
            "(2, 'lyon', DATE '2026-12-01', 20.50, 2, " +
            `TIMESTAMP '2026-12-01T11:00:00Z', '{"channel":"store"}'), ` +
            "(3, 'porto', DATE '2026-12-01', 5.25, NULL, " +
            "TIMESTAMP '2026-12-01T12:00:00Z', NULL)",
          sql,
        );
        const one = async (query) => (await lake.rows(query, sql))[0];
        assert.deepEqual(
          await one(
            'SELECT COUNT_IF(qty IS NULL), MIN_BY(store, amount), ' +
              'MAX_BY(id, ts), APPROX_COUNT_DISTINCT(store), ' +
              'STDDEV_SAMP(qty), VARIANCE(qty) FROM sales',
          ),
          [1n, 'porto', 3n, 2n, Math.SQRT1_2, 0.5],
        );
        assert.deepEqual(
          await one(
            "SELECT DATE_TRUNC('MONTH', TIMESTAMP '2026-11-30T10:00:00Z'), " +
              "DATEDIFF(DATE '2026-12-01', DATE '2026-11-01'), " +
              "DATE_ADD(DATE '2028-02-28', 1), LAST_DAY(DATE '2026-02-10'), " +
              "DAYOFWEEK(DATE '2026-12-03'), WEEKOFYEAR(DATE '2026-12-31'), " +
              "ADD_MONTHS(DATE '2026-01-31', 1), " +
              "MONTHS_BETWEEN(DATE '2026-03-31', DATE '2026-02-28'), " +
              "TO_DATE('01/12/2026', 'dd/MM/yyyy'), " +
              "DATE_FORMAT(DATE '2026-12-01', 'yyyy-MM')",
          ),
          ['2026-11-01T00:00:00', 30, '2028-02-29', '2026-02-28', 5, 53,
            '2026-02-28', 1, '2026-12-01', '2026-12'],
        );
        assert.deepEqual(
          await one(
            "SELECT CONCAT_WS('-', 'a', NULL, 'b'), LPAD('7', 3, '0'), " +
              "INITCAP('hello world'), " +
              "REGEXP_EXTRACT('order-123', 'order-([0-9]+)', 1), " +
              "REGEXP_REPLACE('a1b2', '[0-9]', ''), MD5('a'), " +
              "GET_JSON_OBJECT(raw, '$.channel') FROM sales WHERE id = 2",
          ),
          ['a-b', '007', 'Hello World', '123', 'ab',
            '0cc175b9c0f1b6a831c399e269772661', 'store'],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT store, day, SUM(amount), GROUPING_ID(store, day) ' +
              'FROM sales GROUP BY ROLLUP(store, day) ' +
              'ORDER BY store NULLS LAST, day NULLS LAST',
            sql,
          ),
          [
            ['lyon', '2026-11-30', '10.00', 0n],
            ['lyon', '2026-12-01', '20.50', 0n],
            ['lyon', null, '30.50', 1n],
            ['porto', '2026-12-01', '5.25', 0n],
            ['porto', null, '5.25', 1n],
            [null, null, '35.75', 3n],
          ],
        );
        // What the port still has to rewrite. Each must be a clean client
        // error, never a 500 and never a different answer.
        for (const expression of [
          'SUBSTRING_INDEX(store, \'.\', 1)',
          'FROM_UNIXTIME(0)',
          "UNIX_TIMESTAMP(TIMESTAMP '1970-01-01T00:00:01Z')",
          'NVL2(qty, 1, 0)',
          'PERCENTILE_APPROX(amount, 0.5)',
          'MEDIAN(amount)',
          'UUID()',
          "ARRAY_JOIN(ARRAY('a'), ',')",
          'ELEMENT_AT(ARRAY(1, 2), 1)',
          'SIZE(ARRAY(1))',
          "NAMED_STRUCT('a', id)",
          'TRANSFORM(ARRAY(1, 2), x -> x + 1)',
        ]) {
          const query = `SELECT ${expression} FROM sales`;
          const { status } = await lake.sqlFailure(query, sql);
          assert.ok(status === 400 || status === 501,
            `${expression} answered ${status}`);
        }
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '144 nested columns follow Spark ANSI indexing and naming',
      async (t) => {
        const namespace = ['nested'];
        const sql = { namespace };
        const id = { namespace, name: 'profiles' };
        await lake.execute('CREATE NAMESPACE nested');
        await lake.execute(
          'CREATE TABLE nested.profiles (id INT, tags ARRAY<STRING>, ' +
            'attrs MAP<STRING, STRING>, ' +
            'address STRUCT<city: STRING, zip: STRING>)',
          sql,
        );
        await catalog.append(id, [
          {
            id: 1, tags: ['vip', 'eu'], attrs: new Map([['lang', 'fr']]),
            address: { city: 'Lyon', zip: '69001' },
          },
          { id: 2, tags: [], attrs: new Map(), address: null },
          { id: 3, tags: null, attrs: null, address: { city: null, zip: '1' } },
        ]);
        // Arrays are zero-based and out-of-range access is an error.
        const oob = await lake.sqlFailure('SELECT tags[0] FROM profiles',
          sql);
        assert.equal(oob.status, 400);
        assert.equal(oob.error.code, 'INVALID_ARRAY_INDEX');
        assert.deepEqual(
          await lake.rows(
            "SELECT id, tags[0], attrs['lang'], attrs['missing'], " +
              'address.city, CARDINALITY(tags) FROM profiles ' +
              'WHERE id = 1',
            sql,
          ),
          [[1, 'vip', 'fr', null, 'Lyon', 2]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT id, address.city, address.zip FROM profiles ' +
              'ORDER BY id',
            sql,
          ),
          [[1, 'Lyon', '69001'], [2, null, null], [3, null, '1']],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT p.id, t.tag, t.position FROM profiles p ' +
              'CROSS JOIN UNNEST(p.tags) WITH ORDINALITY AS t(tag, position) ' +
              'ORDER BY p.id, t.position',
            sql,
          ),
          [[1, 'vip', 1n], [1, 'eu', 2n]],
        );

        await t.test(
          '144b STRUCT(col, col) keeps the column names, as in Spark',
          async () => {
            await lake.execute(
              'CREATE TABLE nested.snapshot AS SELECT STRUCT(id, city) ' +
                'AS who FROM (SELECT id, address.city AS city FROM profiles)',
              sql,
            );
            const created = await metadataOf(catalog,
              { namespace, name: 'snapshot' });
            assert.deepEqual(
              created.schemas.at(-1).fields[0].type.fields
                .map(({ name }) => name),
              ['id', 'city'],
            );
            assert.deepEqual(
              await lake.rows(
                'SELECT who.id, who.city FROM nested.snapshot ORDER BY who.id',
                sql,
              ),
              [[1, 'Lyon'], [2, null], [3, null]],
            );
          },
        );
      },
    );
  },
);
