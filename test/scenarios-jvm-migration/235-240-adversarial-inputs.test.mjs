import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  metadataOf,
  pointer,
  startLakehouse,
} from './migration.mjs';

test(
  '235-240 adversarial inputs a public endpoint will eventually receive',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['hostile'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const status = async (query, options = {}) => {
      const response = await lake.sqlRequest(query, { ...sql, ...options });
      await response.text();
      return response.status;
    };

    await t.test(
      '235 parser abuse is refused with 4xx and the server keeps serving',
      async () => {
        await lake.execute('CREATE TABLE hostile.t (id INT, s STRING)', sql);
        await lake.execute("INSERT INTO t VALUES (1, 'a')", sql);
        const before = await pointer(catalog, table('t'));
        const abusive = [
          `SELECT ${'('.repeat(20_000)}1${')'.repeat(20_000)}`,
          `SELECT ${'NOT '.repeat(50_000)}TRUE`,
          `SELECT ${Array.from({ length: 20_000 }, () => '1').join(' + ')}`,
          `SELECT id FROM t WHERE id IN (${Array.from({ length: 100_000 },
            (_, index) => index).join(', ')})`,
          Array.from({ length: 5_000 }, () => 'SELECT 1').join(' UNION ALL '),
          `SELECT ${'CASE WHEN TRUE THEN '.repeat(5_000)}1${' END'.repeat(
            5_000)}`,
          `SELECT * FROM ${'(SELECT * FROM '.repeat(2_000)}t${') x'.repeat(
            2_000)}`,
          `SELECT '${'x'.repeat(8 * 1024 * 1024)}'`,
          'SELECT 1; DROP TABLE t',
          "SELECT 1 /* unterminated",
          'SELECT 1 -- ; DROP TABLE t\n; DELETE FROM t',
        ];
        for (const query of abusive) {
          const code = await status(query, { mode: 'execute' });
          assert.ok(code >= 400 && code < 500,
            `${query.slice(0, 40)}… answered ${code}`);
        }
        assert.equal(await pointer(catalog, table('t')), before);
        assert.deepEqual(await lake.rows('SELECT * FROM t', sql),
          [[1, 'a']]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '236 strings UTF-8 cannot encode never reach a data file',
      async () => {
        const samples = ['nul\u0000inside', '😀 four-byte', '﻿bom',
          'rtl‮override', 'ζ greek', '', ' '.repeat(3)];
        for (const format of ['parquet', 'orc', 'avro']) {
          const name = `texts_${format}`;
          const id = table(name);
          await catalog.createTable(id, {
            type: 'struct',
            'schema-id': 0,
            fields: [
              { id: 1, name: 'n', required: true, type: 'int' },
              { id: 2, name: 's', required: false, type: 'string' },
            ],
          }, { formatVersion: 2,
            properties: { 'write.format.default': format } });
          await catalog.append(id, samples.map((s, n) => ({ n, s })));
          const before = await pointer(catalog, id);
          // A lone surrogate has no UTF-8 encoding.
          await assert.rejects(catalog.append(id, [{ n: 99, s: '\uD800x' }]));
          const viaSql = await status(`INSERT INTO ${name} VALUES (98, $1)`,
            { mode: 'execute', parameters: ['bad\uDC00'] });
          assert.ok(viaSql >= 400 && viaSql < 500, `${format}: ${viaSql}`);
          assert.equal(await pointer(catalog, id), before);
          assert.deepEqual(
            await lake.rows(`SELECT n, s FROM ${name} ORDER BY n`, sql),
            samples.map((s, n) => [n, s]), format,
          );
          for (const [n, s] of samples.entries()) {
            assert.deepEqual(
              await lake.rows(`SELECT n FROM ${name} WHERE s = $1`,
                { ...sql, parameters: [s] }),
              [[n]], `${format} ${JSON.stringify(s)}`,
            );
          }
          assert.deepEqual(
            (await collect(catalog.scan(id)))
              .sort((left, right) => left.n - right.n)
              .map(({ s }) => s),
            samples,
          );
        }
      },
    );

    await t.test(
      '237 timestamps at the ends of time and of the time zones',
      async (t) => {
        await lake.execute(
          'CREATE TABLE hostile.moments (label STRING, at TIMESTAMP_LTZ) ' +
            'PARTITIONED BY (days(at))',
          sql,
        );
        await lake.execute(
          "INSERT INTO moments VALUES ('first', " +
            "TIMESTAMP '0001-01-01T00:00:00Z'), ('last', " +
            "TIMESTAMP '9999-12-31T23:59:59.999999Z'), ('kiribati', " +
            "TIMESTAMP '2026-01-01T00:00:00+14:00'), ('baker', " +
            "TIMESTAMP '2025-12-31T00:00:00-12:00')",
          sql,
        );
        // +14:00 midnight and -12:00 midnight are the same UTC day.
        assert.deepEqual(
          (await lake.rows(
            'SELECT partition, record_count FROM moments.partitions', sql,
          )).map(([partition, count]) => [JSON.parse(partition).at_day, count])
            .sort(([left], [right]) => left - right),
          [[-719_162, 1n], [20_453, 2n], [2_932_896, 1n]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT label FROM moments WHERE at < ' +
              "TIMESTAMP '0001-01-02T00:00:00Z' OR at > " +
              "TIMESTAMP '9999-12-31T23:59:59.999998Z' ORDER BY at",
            sql,
          ),
          [['first'], ['last']],
        );
        assert.deepEqual(
          await lake.rows(
            "SELECT label FROM moments WHERE at = TIMESTAMP " +
              "'2025-12-31T10:00:00Z' ORDER BY label",
            sql,
          ),
          [['kiribati']],
        );
        for (const literal of [
          '2026-12-31T23:59:60Z', '10000-01-01T00:00:00Z',
          '2026-02-29T00:00:00Z', '2026-01-01T24:00:01Z',
        ]) {
          const code = await status(
            `INSERT INTO moments VALUES ('bad', TIMESTAMP '${literal}')`,
            { mode: 'execute' },
          );
          assert.ok(code >= 400 && code < 500, `${literal}: ${code}`);
        }
        assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM moments', sql),
          [[4n]]);

        await t.test(
          '237b offsets beyond +/-18:00 are refused, as java.time does',
          {
            todo: 'offsets from +/-18:01 to +/-23:59 are accepted (for ' +
              'example +23:59), so SQL that runs here fails in Spark',
          },
          async () => {
            const code = await status(
              "SELECT TIMESTAMP '2026-01-01T00:00:00+18:01'",
            );
            assert.equal(code, 400);
          },
        );
      },
    );

    await t.test(
      '238 decimals at the edges round half up and never wrap',
      async () => {
        const one = async (query) => (await lake.rows(query, sql))[0];
        assert.deepEqual(
          await one(
            'SELECT CAST(0.5 AS DECIMAL(1,0)), CAST(-0.5 AS DECIMAL(1,0)), ' +
              'CAST(2.345 AS DECIMAL(3,2)), CAST(-2.345 AS DECIMAL(3,2)), ' +
              'CAST(2 AS DECIMAL(38,0)) / 3, CAST(-2 AS DECIMAL(38,0)) / 3',
          ),
          ['1', '-1', '2.35', '-2.35', '0.666667', '-0.666667'],
        );
        const max = '9'.repeat(38);
        for (const query of [
          `SELECT CAST('${max}' AS DECIMAL(38,0)) + 1`,
          `SELECT SUM(v) FROM VALUES (CAST('${max}' AS DECIMAL(38,0))), ` +
            `(CAST('${max}' AS DECIMAL(38,0))) AS x(v)`,
          'SELECT CAST(100 AS DECIMAL(2,0))',
          'SELECT CAST(99.995 AS DECIMAL(4,2))',
        ]) {
          const code = await status(query);
          assert.ok(code === 422 || code === 400, `${query}: ${code}`);
        }
        // Scale differences are not value differences.
        await lake.execute(
          'CREATE TABLE hostile.money_a (k DECIMAL(10,2), v STRING)', sql,
        );
        await lake.execute(
          'CREATE TABLE hostile.money_b (k DECIMAL(12,4), w STRING)', sql,
        );
        await lake.execute(
          "INSERT INTO money_a VALUES (1.50, 'a'), (2.00, 'b')", sql,
        );
        await lake.execute(
          "INSERT INTO money_b VALUES (1.5000, 'x'), (2.0001, 'y')", sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT a.v, b.w FROM money_a a JOIN money_b b ON a.k = b.k',
            sql,
          ),
          [['a', 'x']],
        );
        assert.deepEqual(
          await one(
            'SELECT COUNT(DISTINCT v) FROM VALUES ' +
              '(CAST(1.0 AS DECIMAL(3,1))), (CAST(1.00 AS DECIMAL(4,2))) ' +
              'AS x(v)',
          ),
          [1n],
        );
        assert.deepEqual(
          await lake.rows('SELECT v FROM money_a WHERE k IN (1.5, 2.000)',
            sql).then((rows) => rows.map(([v]) => v).sort()),
          ['a', 'b'],
        );
      },
    );

    await t.test(
      '239 names that collide with Spark selectors and metadata tables',
      async (t) => {
        await lake.execute('CREATE NAMESPACE shop');
        await lake.execute('CREATE NAMESPACE orders');
        await lake.execute('CREATE NAMESPACE system');
        const shop = { namespace: ['shop'] };
        await lake.execute('CREATE TABLE shop.orders (id INT)', shop);
        await lake.execute('INSERT INTO shop.orders VALUES (1), (2)', shop);
        // A table literally called `snapshots` in a namespace `orders`.
        await lake.execute('CREATE TABLE orders.snapshots (note STRING)',
          shop);
        await lake.execute(
          'CREATE TABLE system.rewrite_manifests (x INT)', shop,
        );
        for (const name of ['tag_eod', 'snapshot_id_1', 'at_timestamp_1']) {
          await lake.execute(`CREATE TABLE shop.${name} (v INT)`, shop);
          await lake.execute(`INSERT INTO shop.${name} VALUES (7)`, shop);
          assert.deepEqual(
            await lake.rows(`SELECT v FROM shop.${name}`, shop), [[7]], name,
          );
        }
        await t.test(
          '239b orders.snapshots means the table, not shop.orders metadata',
          {
            todo: 'with session namespace shop, `orders.snapshots` resolves ' +
              'to the snapshots metadata table of shop.orders: INSERT ' +
              'fails and SELECT silently reads the wrong data; Spark loads ' +
              'the real table orders.snapshots first',
          },
          async () => {
            await lake.execute(
              "INSERT INTO orders.snapshots VALUES ('mine')", shop,
            );
            assert.deepEqual(
              await lake.rows('SELECT * FROM orders.snapshots', shop),
              [['mine']],
            );
          },
        );
        // The unambiguous spelling reaches the real table.
        await catalog.append({ namespace: ['orders'], name: 'snapshots' },
          [{ note: 'mine' }]);
        assert.deepEqual(
          await lake.rows('SELECT * FROM snapshots',
            { namespace: ['orders'] }),
          [['mine']],
        );
        assert.equal(
          (await lake.rows('SELECT COUNT(*) FROM shop.orders.snapshots', shop))
            [0][0],
          1n,
        );
        // A namespace called `system` does not hijack procedures.
        await lake.execute("CALL system.rewrite_manifests('shop.orders')",
          shop);
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM system.rewrite_manifests',
            shop),
          [[0n]],
        );
        await lake.execute(
          'CREATE TABLE shop.keywords (`version` INT, `timestamp` INT, ' +
            '`default` INT, `select` INT)',
          shop,
        );
        await lake.execute('INSERT INTO shop.keywords VALUES (1, 2, 3, 4)',
          shop);
        assert.deepEqual(
          await lake.rows(
            'SELECT `version`, `timestamp`, `default`, `select` ' +
              'FROM shop.keywords',
            shop,
          ),
          [[1, 2, 3, 4]],
        );
      },
    );

    await t.test(
      '240 forged snapshots in a REST commit are refused',
      async () => {
        await lake.execute('CREATE TABLE hostile.ledger (id INT)', sql);
        await lake.execute('INSERT INTO ledger VALUES (1)', sql);
        await lake.execute('INSERT INTO ledger VALUES (2)', sql);
        const metadata = await metadataOf(catalog, table('ledger'));
        const current = metadata.snapshots.find((snapshot) =>
          snapshot['snapshot-id'] === metadata['current-snapshot-id']);
        const forge = (overrides) => ({
          'snapshot-id': 4242424242424242n,
          'parent-snapshot-id': current['snapshot-id'],
          'sequence-number': metadata['last-sequence-number'] + 1n,
          'timestamp-ms': BigInt(Date.now()),
          'manifest-list': current['manifest-list'],
          summary: { operation: 'append' },
          'schema-id': metadata['current-schema-id'],
          ...overrides,
        });
        const commit = (snapshot) => lake.rest(
          'POST', '/v1/namespaces/hostile/tables/ledger', {
            requirements: [{ type: 'assert-ref-snapshot-id', ref: 'main',
              'snapshot-id': current['snapshot-id'] }],
            updates: [
              { action: 'add-snapshot', snapshot },
              { action: 'set-snapshot-ref', 'ref-name': 'main', type: 'branch',
                'snapshot-id': snapshot['snapshot-id'] },
            ],
          },
        );
        const before = await pointer(catalog, table('ledger'));
        const outside = `file:///tmp/forged-${Date.now()}/snap.avro`;
        for (const [label, snapshot] of [
          ['duplicate id', forge({ 'snapshot-id': current['snapshot-id'] })],
          ['stale sequence', forge({
            'sequence-number': current['sequence-number'] })],
          ['unknown parent', forge({ 'parent-snapshot-id': 777n })],
          ['foreign manifest list', forge({ 'manifest-list': outside })],
          ['missing manifest list', forge({ 'manifest-list':
            current['manifest-list'].replace(/[^/]+$/u, 'nope.avro') })],
          ['unknown schema', forge({ 'schema-id': 99 })],
        ]) {
          const response = await commit(snapshot);
          assert.ok(response.status >= 400 && response.status < 500,
            `${label}: ${response.status} ${JSON.stringify(response.body)}`);
        }
        assert.equal(await pointer(catalog, table('ledger')), before);
        assert.deepEqual(
          await lake.rows('SELECT id FROM ledger ORDER BY id', sql),
          [[1], [2]],
        );
        lake.assertNoServerErrors();
      },
    );
  },
);
