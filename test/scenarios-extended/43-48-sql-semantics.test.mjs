import assert from 'node:assert/strict';
import test from 'node:test';
import { normalizeSqlRows, startLakehouse } from '../scenarios/lakehouse.mjs';

test(
  '43-48 SQL correctness for HFT rollups and model-training data',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['sql_brutal'];
    const options = { namespace };
    await catalog.createNamespace(namespace);

    await t.test(
      '43 model token batches distinguish missing, empty, and NULL token slots',
      async () => {
        await lake.execute(
          'CREATE TABLE array_states (id INT, values ARRAY<INT>)', options,
        );
        for (const row of [
          [1, null],
          [2, []],
          [3, [null]],
          [4, [7, null]],
        ]) {
          await lake.execute(
            'INSERT INTO array_states VALUES ($1, $2)',
            { ...options, parameters: row },
          );
        }
        const rows = await lake.rows(
          'SELECT a.id, u.pos, u.value FROM array_states a ' +
            'LEFT JOIN UNNEST(a.values) WITH ORDINALITY ' +
              'AS u(value, pos) ON TRUE ' +
            'ORDER BY a.id, u.pos',
          options,
        );
        assert.deepEqual(rows, [
          [1, null, null],
          [2, null, null],
          [3, 1n, null],
          [4, 1n, 7],
          [4, 2n, null],
        ]);
    });

    await t.test(
      '44 HFT venue rollups distinguish real NULL venues from generated totals',
      async () => {
        await lake.execute(
          'CREATE TABLE venue_pnl (' +
            'venue STRING, symbol STRING, pnl_cents BIGINT)',
          options,
        );
        await lake.execute(
          "INSERT INTO venue_pnl VALUES ('XNAS', 'ACME', 100), " +
            "('XNAS', NULL, 50), (NULL, 'ES', 25), (NULL, NULL, 10)",
          options,
        );
        const rows = await lake.rows(
          'SELECT venue, symbol, GROUPING(venue) AS venue_subtotal, ' +
            'GROUPING(symbol) AS symbol_subtotal, SUM(pnl_cents) ' +
        'FROM venue_pnl GROUP BY GROUPING SETS ' +
          '((venue, symbol), (venue), ()) ' +
            'ORDER BY venue_subtotal, symbol_subtotal, venue, symbol',
          options,
        );
        assert.equal(rows.length, 7);
        assert.ok(rows.some(([
          venue, symbol, venueSubtotal, symbolSubtotal, sum,
        ]) => venue === null && symbol === null &&
          Number(venueSubtotal) === 0 && Number(symbolSubtotal) === 0 &&
          sum === 10n));
        assert.ok(rows.some(([
          venue, symbol, venueSubtotal, symbolSubtotal, sum,
        ]) => venue === null && symbol === null &&
          Number(venueSubtotal) === 1 && Number(symbolSubtotal) === 1 &&
          sum === 185n));
    });

    await t.test(
      '45 duplicate HFT order corrections fail without publishing a partial snapshot',
      async () => {
        await lake.execute(
        'CREATE TABLE open_orders (order_id STRING, ' +
          'remaining_qty BIGINT)',
        options,
        );
        await lake.execute(
        "INSERT INTO open_orders VALUES ('XNAS-A17', 8), " +
          "('XNAS-B02', 3)",
        options,
        );
        const before = await lake.rows(
        'SELECT snapshot_id FROM open_orders.snapshots ORDER BY committed_at',
        options,
        );
        const failed = await lake.sqlFailure(
          'MERGE INTO open_orders t USING (VALUES (\'XNAS-A17\', 9), ' +
          "('XNAS-A17', 10)) s(order_id, remaining_qty) " +
          'ON t.order_id = s.order_id ' +
            'WHEN MATCHED THEN UPDATE SET remaining_qty = s.remaining_qty',
          options,
        );
        assert.equal(failed.status, 400);
        assert.deepEqual(
          await lake.rows(
            'SELECT order_id, remaining_qty FROM open_orders ' +
              'ORDER BY order_id',
            options,
          ),
          [['XNAS-A17', 8n], ['XNAS-B02', 3n]],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT snapshot_id FROM open_orders.snapshots ' +
              'ORDER BY committed_at',
            options,
          ),
          before,
        );
    });

    await t.test(
      '46 one poison example aborts an 80-row model ingest atomically',
      async () => {
        await lake.execute(
        'CREATE TABLE training_examples (' +
          'example_id BIGINT, token_count BIGINT)',
        options,
        );
        const values = Array.from({ length: 80 }, (_, index) => {
          const tokenCount = index === 39
            ? "'not-a-count'"
            : String(100 + index);
          return `(${index + 1}, ${tokenCount})`;
        });
        const failed = await lake.sqlFailure(
          `INSERT INTO training_examples VALUES ${values.join(', ')}`,
          options,
        );
        assert.ok(failed.status >= 400 && failed.status < 500);
        assert.deepEqual(
          await lake.rows(
            'SELECT example_id, token_count FROM training_examples', options,
          ),
          [],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT snapshot_id FROM training_examples.snapshots', options,
          ),
          [],
        );
    });

    await t.test(
      '47 model token-cost decimals retain exact scale through UNION and aggregation',
      async () => {
        await lake.execute(
          'CREATE TABLE token_costs (' +
            'run_id BIGINT, amount DECIMAL(18,6))',
          options,
        );
        await lake.execute(
          "INSERT INTO token_costs VALUES (1, 0.100001), (1, 0.200009), " +
            '(2, -0.000010)',
          options,
        );
        const [server] = await lake.rows(
          'SELECT SUM(amount) FROM (SELECT amount FROM token_costs ' +
            'UNION ALL SELECT CAST(NULL AS DECIMAL(18,6))) legs',
          options,
        );
        const client = normalizeSqlRows((await lake.clientSql(
          await lake.connect(), namespace,
        ).query(
          'SELECT SUM(amount) FROM (SELECT amount FROM token_costs ' +
            'UNION ALL SELECT CAST(NULL AS DECIMAL(18,6))) legs',
        )).rows);
        assert.deepEqual(server, ['0.300000']);
        assert.deepEqual(client, [server]);
        const [[unrepresentable]] = await lake.rows(
          "SELECT TRY_CAST('99999999999999999999999999999999999999' " +
            'AS DECIMAL(4,2))',
          options,
        );
        assert.equal(unrepresentable, null);
    });

    await t.test(
      '48 late HFT trade busts yield stable state and auditable change records',
      async () => {
        await lake.execute(
          'CREATE TABLE trade_state (trade_id BIGINT, status STRING, ' +
            'revision BIGINT) TBLPROPERTIES (\'format-version\' = \'2\')',
          options,
        );
        await lake.execute(
          "INSERT INTO trade_state VALUES (91, 'executed', 1), " +
            "(92, 'executed', 1)",
          options,
        );
        const before = (await lake.rows(
          'SELECT snapshot_id FROM trade_state.snapshots ORDER BY committed_at',
          options,
        )).at(-1)[0];
        await lake.execute(
          'MERGE INTO trade_state t USING (VALUES (91, \'busted\', 2), ' +
            "(93, 'executed', 1)) s(trade_id, status, revision) " +
            'ON t.trade_id = s.trade_id ' +
            'WHEN MATCHED AND s.revision > t.revision THEN UPDATE SET ' +
            'status = s.status, revision = s.revision ' +
            'WHEN NOT MATCHED THEN INSERT (trade_id, status, revision) ' +
            'VALUES (s.trade_id, s.status, s.revision)',
          options,
        );
        const after = (await lake.rows(
          'SELECT snapshot_id FROM trade_state.snapshots ORDER BY committed_at',
          options,
        )).at(-1)[0];
        assert.deepEqual(
          await lake.rows(
            'SELECT trade_id, status, revision FROM trade_state ' +
              'ORDER BY trade_id',
            options,
          ),
          [[91n, 'busted', 2n], [92n, 'executed', 1n], [93n, 'executed', 1n]],
        );
        const changes = await lake.rows(
          'SELECT trade_id, status, _change_type FROM TABLE_CHANGES(' +
            'trade_state, $1, $2) ORDER BY trade_id, _change_type',
          { ...options, parameters: [before, after] },
        );
        assert.deepEqual(changes, [
          [91n, 'executed', 'DELETE'],
          [91n, 'busted', 'INSERT'],
          [93n, 'executed', 'INSERT'],
        ]);
    });
});
