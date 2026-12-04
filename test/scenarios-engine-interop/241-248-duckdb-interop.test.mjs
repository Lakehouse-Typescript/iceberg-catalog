import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  collect,
  duckdb,
  duckdbWithRetries,
  icebergSink,
  metadataOf,
  skip,
  startLakehouse,
  utc,
  withEnvelope,
} from './engines.mjs';

const byId = (rows, key = 'id') => [...rows].sort((left, right) =>
  Number(left[key]) - Number(right[key]));

test(
  '241-248 DuckDB and the TypeScript stack share one REST catalog',
  { skip },
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['shared'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const tsRows = (query, options = sql) => lake.rows(query, options);

    await t.test(
      '241 values written by TypeScript read back exactly in DuckDB',
      async () => {
        await lake.execute(
          'CREATE TABLE shared.values_matrix (id BIGINT, big BIGINT, ' +
            'amount DECIMAL(38,9), score DOUBLE, day DATE, at TIMESTAMP_LTZ, ' +
            'local_at TIMESTAMP_NTZ, label STRING, flag BOOLEAN)',
          sql,
        );
        await lake.execute(
          'INSERT INTO values_matrix VALUES ' +
            '(1, 9223372036854775807, ' +
            '12345678901234567890123456789.123456789, ' +
            "1.5, DATE '0001-01-01', " +
            "TIMESTAMP '2026-12-01T10:00:00.123456Z'," +
            " TIMESTAMP_NTZ '2026-03-29 02:30:00', 'ζ 😀', TRUE), " +
            "(2, -9223372036854775808, -0.000000001, CAST('-0.0' AS DOUBLE), " +
            "DATE '9999-12-31', TIMESTAMP '1969-12-31T23:59:59.999999Z', " +
            "NULL, '', FALSE), " +
            "(3, 0, 0, CAST('NaN' AS DOUBLE), NULL, NULL, NULL, NULL, NULL)",
          sql,
        );
        const rows = byId(await duckdb(lake,
          'SELECT id, CAST(big AS VARCHAR) AS big, ' +
            'CAST(amount AS VARCHAR) AS amount, CAST(score AS VARCHAR) AS ' +
            'score, CAST(day AS VARCHAR) AS day, ' +
            'CAST("at" AS VARCHAR) AS "at", ' +
            'CAST(local_at AS VARCHAR) AS local_at, label, flag ' +
            'FROM lake.shared.values_matrix'));
        assert.deepEqual(rows.map((row) => [
          row.id, row.big, row.amount, row.score, row.day, utc(row.at),
          row.local_at && utc(row.local_at), row.label, row.flag,
        ]), [
          [1, '9223372036854775807',
            '12345678901234567890123456789.123456789', '1.5', '0001-01-01',
            '2026-12-01T10:00:00.123456', '2026-03-29T02:30:00', 'ζ 😀', true],
          [2, '-9223372036854775808', '-0.000000001', '-0.0', '9999-12-31',
            '1969-12-31T23:59:59.999999', null, '', false],
          [3, '0', '0.000000000', 'nan', null, null, null, null, null],
        ]);
        const types = Object.fromEntries((await duckdb(lake,
          'SELECT column_name, column_type FROM (DESCRIBE ' +
            'lake.shared.values_matrix)'))
          .map(({ column_name: name, column_type: type }) => [name, type]));
        assert.deepEqual(types, {
          id: 'BIGINT', big: 'BIGINT', amount: 'DECIMAL(38,9)',
          score: 'DOUBLE', day: 'DATE', at: 'TIMESTAMP WITH TIME ZONE',
          local_at: 'TIMESTAMP', label: 'VARCHAR', flag: 'BOOLEAN',
        });
      },
    );

    await t.test(
      '242 equality deletes with NULL keys hide the same rows in both',
      async () => {
        const id = table('members');
        await lake.execute(
          'CREATE TABLE shared.members (id INT, tenant STRING, ' +
            "user_id INT) TBLPROPERTIES ('format-version'='2', " +
            "'write.delete.mode'='merge-on-read')",
          sql,
        );
        await lake.execute(
          "INSERT INTO members VALUES (1, 'a', 1), (2, 'a', NULL), " +
            "(3, NULL, 2), (4, NULL, NULL), (5, 'b', NULL), (6, 'c', 6)",
          sql,
        );
        // Flink-style equality deletes, including NULL keys.
        await catalog.deleteEqual(id, ['tenant'], [{ tenant: null }]);
        await catalog.deleteEqual(id, ['tenant', 'user_id'],
          [{ tenant: 'a', user_id: null }]);
        // And a position delete from SQL.
        await lake.execute('DELETE FROM members WHERE id = 6', sql);
        await lake.execute('ALTER TABLE members RENAME COLUMN tenant TO org',
          sql);
        const expected = [[1, 'a'], [5, 'b']];
        assert.deepEqual(
          await tsRows('SELECT id, org FROM members ORDER BY id'), expected,
        );
        assert.deepEqual(
          (await duckdb(lake,
            'SELECT id, org FROM lake.shared.members ORDER BY id'))
            .map(({ id: key, org }) => [key, org]),
          expected,
        );
      },
    );

    await t.test(
      '243 v3 deletion vectors and column defaults in DuckDB',
      async () => {
        await lake.execute(
          'CREATE TABLE shared.sessions (id INT, page STRING) ' +
            "TBLPROPERTIES ('format-version'='3', " +
            "'write.delete.mode'='merge-on-read')",
          sql,
        );
        await lake.execute(
          "INSERT INTO sessions VALUES (1, 'a'), (2, 'b'), (3, 'c'), " +
            "(4, 'd')",
          sql,
        );
        await lake.execute('DELETE FROM sessions WHERE id IN (2, 3)', sql);
        await lake.execute(
          "ALTER TABLE sessions ADD COLUMN source STRING DEFAULT 'web'", sql,
        );
        await lake.execute("INSERT INTO sessions (id, page) VALUES (5, 'e')",
          sql);
        const expected = [[1, 'a', 'web'], [4, 'd', 'web'], [5, 'e', 'web']];
        assert.deepEqual(
          await tsRows('SELECT id, page, source FROM sessions ORDER BY id'),
          expected,
        );
        // DuckDB may not read v3 yet; it must never resurrect deleted rows
        // or drop the defaults.
        let rows;
        try {
          rows = await duckdb(lake,
            'SELECT id, page, source FROM lake.shared.sessions ORDER BY id');
        } catch (error) {
          assert.match(error.message, /version|v3|not supported|unsupported/iu);
          return;
        }
        assert.deepEqual(
          rows.map(({ id, page, source }) => [id, page, source]), expected,
        );
      },
    );

    await t.test(
      '244 DuckDB writes; TypeScript reads, edits, and compacts',
      async () => {
        await duckdb(lake,
          'CREATE TABLE lake.shared.duck_orders (id INTEGER, ' +
            'customer VARCHAR, amount DECIMAL(18,3), ordered DATE, ' +
            'paid TIMESTAMPTZ, express BOOLEAN);\n' +
            'INSERT INTO lake.shared.duck_orders VALUES ' +
            "(1, 'ana', 10.125, DATE '2026-12-01', " +
            "TIMESTAMPTZ '2026-12-01 10:00:00+00', true), " +
            "(2, 'bo', 20.000, DATE '2026-12-02', NULL, false), " +
            "(3, 'cy', 0.001, DATE '2026-12-03', " +
            "TIMESTAMPTZ '2026-12-03 23:59:59.5+00', NULL);\n" +
            'DELETE FROM lake.shared.duck_orders WHERE id = 2;\n' +
            "UPDATE lake.shared.duck_orders SET customer = 'CY' WHERE id = 3;");
        const id = table('duck_orders');
        assert.deepEqual(
          (await metadataOf(catalog, id)).schemas.at(-1).fields
            .map(({ name, type }) => [name, type]),
          [['id', 'int'], ['customer', 'string'], ['amount', 'decimal(18, 3)'],
            ['ordered', 'date'], ['paid', 'timestamptz'],
            ['express', 'boolean']],
        );
        const read = () => tsRows(
          'SELECT id, customer, amount, ordered, paid, express ' +
            'FROM duck_orders ORDER BY id',
        );
        assert.deepEqual((await read()).map((row) =>
          [...row.slice(0, 4), utc(row[4]), row[5]]), [
          [1, 'ana', '10.125', '2026-12-01', '2026-12-01T10:00:00', true],
          [3, 'CY', '0.001', '2026-12-03', '2026-12-03T23:59:59.5', null],
        ]);
        // TypeScript DML on top of DuckDB's delete files.
        await lake.execute(
          "MERGE INTO duck_orders t USING (SELECT 1 AS id, 'ANA' AS c " +
            "UNION ALL SELECT 4, 'dee') s ON t.id = s.id " +
            'WHEN MATCHED THEN UPDATE SET customer = s.c ' +
            'WHEN NOT MATCHED THEN INSERT (id, customer, amount) ' +
            'VALUES (s.id, s.c, 1.000)',
          sql,
        );
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'shared.duck_orders', " +
            'rewrite_all => TRUE)',
          sql,
        );
        const final = [[1, 'ANA'], [3, 'CY'], [4, 'dee']];
        assert.deepEqual(
          await tsRows('SELECT id, customer FROM duck_orders ORDER BY id'),
          final,
        );
        assert.deepEqual(
          (await duckdb(lake, 'SELECT id, customer FROM ' +
            'lake.shared.duck_orders ORDER BY id'))
            .map(({ id: key, customer }) => [key, customer]),
          final,
        );
        assert.deepEqual(
          (await collect(catalog.scan(id))).map(({ id: key }) => key).sort(),
          [1, 3, 4],
        );
      },
    );

    await t.test(
      '245 writers from both engines race on one table and lose nothing',
      async () => {
        await lake.execute('CREATE TABLE shared.ledger (id INT, writer STRING)',
          sql);
        const tsInsert = async (value) => {
          for (;;) {
            const response = await lake.sqlRequest(
              `INSERT INTO ledger VALUES (${value}, 'ts')`,
              { ...sql, mode: 'execute' },
            );
            await response.text();
            if (response.status === 200) {
              return;
            }
            assert.equal(response.status, 409);
          }
        };
        await Promise.all([
          ...Array.from({ length: 6 }, (_, index) => duckdbWithRetries(lake,
            'INSERT INTO lake.shared.ledger VALUES ' +
              `(${100 + index}, 'duckdb')`)),
          ...Array.from({ length: 6 }, (_, index) => tsInsert(index)),
        ]);
        const expected = [['duckdb', 6n, 6n], ['ts', 6n, 6n]];
        assert.deepEqual(
          await tsRows(
            'SELECT writer, COUNT(*), COUNT(DISTINCT id) FROM ledger ' +
              'GROUP BY writer ORDER BY writer',
          ),
          expected,
        );
        assert.deepEqual(
          (await duckdb(lake,
            'SELECT writer, COUNT(*) AS n FROM lake.shared.ledger ' +
              'GROUP BY writer ORDER BY writer'))
            .map(({ writer, n }) => [writer, BigInt(n)]),
          expected.map(([writer, count]) => [writer, count]),
        );
      },
    );

    await t.test(
      '246 a Kafka sink keeps exactly-once while DuckDB edits its table',
      async () => {
        const id = table('events_bronze');
        await catalog.createTable(id, bronzeSchema([
          { name: 'payload', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        const topic = new Topic('events', 'events-1', 2);
        const map = withEnvelope((record) => ({ payload: record.value }));
        const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
        await sink().processBatch(topic.burst(6, (index) => `e${index}`));
        const first = (await metadataOf(catalog, id))['current-snapshot-id'];
        // An analyst backfills one row and removes a poison record in
        // DuckDB between two sink batches.
        await duckdb(lake,
          'INSERT INTO lake.shared.events_bronze VALUES ' +
            "('backfill', 0, 0, 'manual');\n" +
            "DELETE FROM lake.shared.events_bronze WHERE payload = 'e3';");
        await sink().processBatch(topic.burst(4, (index) => `f${index}`));
        const replay = await sink().processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
        assert.deepEqual(
          await tsRows(
            'SELECT COUNT(*), COUNT(DISTINCT payload) FROM events_bronze',
          ),
          [[10n, 10n]],
        );
        // Both engines agree on what the first sink commit contained.
        assert.deepEqual(
          (await duckdb(lake,
            'SELECT COUNT(*) AS n FROM lake.shared.events_bronze ' +
              `AT (VERSION => ${first})`)).map(({ n }) => n),
          [6],
        );
        assert.deepEqual(
          await tsRows('SELECT COUNT(*) FROM events_bronze VERSION AS OF $1',
            { ...sql, parameters: [first] }),
          [[6n]],
        );
      },
    );

    await t.test(
      '247 time travel and history agree between the engines',
      async () => {
        const id = table('prices');
        await lake.execute('CREATE TABLE shared.prices (sku STRING, p INT)',
          sql);
        await lake.execute("INSERT INTO prices VALUES ('a', 1)", sql);
        await duckdb(lake, "INSERT INTO lake.shared.prices VALUES ('b', 2);");
        await lake.execute("UPDATE prices SET p = 10 WHERE sku = 'a'", sql);
        await duckdb(lake, "DELETE FROM lake.shared.prices WHERE sku = 'b';");
        const snapshots = (await metadataOf(catalog, id)).snapshots;
        assert.equal(snapshots.length, 4);
        for (const snapshot of snapshots) {
          const version = snapshot['snapshot-id'];
          const ts = await tsRows(
            'SELECT sku, p FROM prices VERSION AS OF $1 ORDER BY sku',
            { ...sql, parameters: [version] },
          );
          const duck = (await duckdb(lake,
            'SELECT sku, p FROM lake.shared.prices ' +
              `AT (VERSION => ${version}) ORDER BY sku`))
            .map(({ sku, p }) => [sku, p]);
          assert.deepEqual(duck, ts, `snapshot ${version}`);
        }
        const duckHistory = await duckdb(lake,
          "SELECT CAST(snapshot_id AS VARCHAR) AS id FROM " +
            "iceberg_snapshots('lake.shared.prices') ORDER BY sequence_number");
        assert.deepEqual(duckHistory.map(({ id: value }) => value),
          snapshots.map((snapshot) => String(snapshot['snapshot-id'])));
      },
    );

    await t.test(
      '248 names and namespaces created by one engine resolve in the other',
      async (t) => {
        await duckdb(lake,
          'CREATE SCHEMA lake.analytics;\n' +
            'CREATE TABLE lake.analytics.daily_revenue (day DATE, ' +
            'total DECIMAL(12,2));\n' +
            'INSERT INTO lake.analytics.daily_revenue VALUES ' +
            "(DATE '2026-12-01', 99.95);");
        assert.deepEqual(
          await catalog.listTables(['analytics']),
          [{ namespace: ['analytics'], name: 'daily_revenue' }],
        );
        assert.deepEqual(
          await lake.rows('SELECT * FROM daily_revenue',
            { namespace: ['analytics'] }),
          [['2026-12-01', '99.95']],
        );
        // Names with spaces, umlauts, `#`, and `%` created here work in
        // DuckDB for reads and writes.
        for (const name of ['Daily Revenue', 'Größe Ü', 'a#b', 'pct%41']) {
          await lake.execute(`CREATE TABLE shared.\`${name}\` (n INT)`, sql);
          await lake.execute(`INSERT INTO \`${name}\` VALUES (7)`, sql);
          await duckdb(lake,
            `INSERT INTO lake.shared."${name.replaceAll('"', '""')}" ` +
              'VALUES (8);');
          assert.deepEqual(
            (await duckdb(lake, 'SELECT n FROM lake.shared.' +
              `"${name}" ORDER BY n`)).map(({ n }) => n),
            [7, 8], name,
          );
          assert.deepEqual(
            await lake.rows(`SELECT n FROM \`${name}\` ORDER BY n`, sql),
            [[7], [8]], name,
          );
        }
        await duckdb(lake, 'DROP TABLE lake.analytics.daily_revenue;');
        assert.equal(await catalog.tableExists(
          { namespace: ['analytics'], name: 'daily_revenue' }), false);

        await t.test(
          '248b staged creates keep raw locations, like plain creates',
          {
            todo: 'stage-create=true returns a percent-encoded location ' +
              '(table-Daily%20Revenue) where a plain create returns the raw ' +
              'path, so DuckDB CREATE TABLE + INSERT fails and Java engines ' +
              'would write into a literal %20 directory',
          },
          async () => {
            const staged = await lake.rest('POST',
              '/v1/namespaces/shared/tables', {
                name: 'Staged Revenue',
                'stage-create': true,
                schema: { type: 'struct', 'schema-id': 0, fields: [
                  { id: 1, name: 'n', required: false, type: 'int' },
                ] },
              });
            assert.match(staged.body.metadata.location,
              /\/table-Staged Revenue$/u);
            await duckdb(lake,
              'CREATE TABLE lake.shared."Duck Made" (n INTEGER);\n' +
                'INSERT INTO lake.shared."Duck Made" VALUES (1);');
            assert.deepEqual(
              await lake.rows('SELECT n FROM `Duck Made`', sql), [[1]],
            );
          },
        );
        lake.takeServerErrors();
      },
    );
  },
);
