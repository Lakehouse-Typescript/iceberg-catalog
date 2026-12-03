import assert from 'node:assert/strict';
import test from 'node:test';
import {
  connect,
  execute,
  objectExists,
  rows,
  skip,
  sqlSession,
  uniqueNamespace,
} from './lakekeeper.mjs';

const future = "TIMESTAMP '2999-01-01 00:00:00'";

async function snapshotIds(catalog, id) {
  const { metadata } = await catalog.loadTableMetadata(id);
  return [...metadata.snapshots]
    .sort((left, right) =>
      Number(left['sequence-number'] - right['sequence-number']))
    .map((snapshot) => snapshot['snapshot-id']);
}

test(
  '97-102 iceberg-sql runs warehouse workloads on Lakekeeper tables',
  { skip },
  async (t) => {
    const catalog = await connect();

    /** A namespace and an SQL session scoped to it. */
    async function workspace(label) {
      const namespace = uniqueNamespace(label);
      await catalog.createNamespace(namespace);
      const session = sqlSession([['lk', catalog, namespace]]);
      const table = (name) => ({ namespace, name });
      return { namespace, session, table };
    }

    await t.test(
      '97 an order lifecycle replays exactly at every snapshot',
      async () => {
        const { session, table } = await workspace('orders');
        await execute(session,
          'CREATE TABLE orders (order_id BIGINT, status STRING, ' +
            "total DECIMAL(12,2)) TBLPROPERTIES ('format-version' = '2')");
        const states = [];
        const read = (version) => rows(session,
          'SELECT order_id, status, total FROM orders' +
            (version === undefined ? '' : ' VERSION AS OF $1') +
            ' ORDER BY order_id',
          version === undefined ? [] : [version]);
        await execute(session,
          "INSERT INTO orders VALUES (1, 'placed', 10.00), " +
            "(2, 'placed', 20.50), (3, 'placed', 30.25), " +
            "(4, 'cancelled', 0.00), (5, 'placed', 99999999.99)");
        states.push(await read());
        await execute(session,
          "UPDATE orders SET status = 'shipped' WHERE order_id IN (1, 2)");
        states.push(await read());
        await execute(session, "DELETE FROM orders WHERE status = 'cancelled'");
        states.push(await read());
        await execute(session,
          'MERGE INTO orders t USING (VALUES (3, 31.75), (6, 0.01)) ' +
            's(order_id, total) ON t.order_id = s.order_id ' +
            'WHEN MATCHED THEN UPDATE SET total = s.total ' +
            'WHEN NOT MATCHED THEN INSERT VALUES ' +
            "(s.order_id, 'placed', s.total)");
        states.push(await read());
        assert.deepEqual(states.at(-1), [
          [1n, 'shipped', '10.00'], [2n, 'shipped', '20.50'],
          [3n, 'placed', '31.75'], [5n, 'placed', '99999999.99'],
          [6n, 'placed', '0.01'],
        ]);
        const ids = await snapshotIds(catalog, table('orders'));
        assert.equal(ids.length, 4);
        for (const [index, snapshot] of ids.entries()) {
          assert.deepEqual(await read(snapshot), states[index]);
        }
        const { metadata } = await catalog.loadTableMetadata(table('orders'));
        const second = metadata.snapshots.find((snapshot) =>
          snapshot['snapshot-id'] === ids[1]);
        assert.deepEqual(
          await rows(session,
            'SELECT order_id, status FROM orders TIMESTAMP AS OF ' +
              `${second['timestamp-ms']} ORDER BY order_id`),
          states[1].map(([order, status]) => [order, status]),
        );
        const keyed = await connect({ signing: false });
        assert.deepEqual(
          await rows(sqlSession([['lk', keyed, table('orders').namespace]]),
            'SELECT order_id, status, total FROM orders ORDER BY order_id'),
          states.at(-1),
        );
      },
    );

    await t.test(
      '98 a partitioned CTAS restates one region without touching others',
      async () => {
        const { session } = await workspace('sales');
        await execute(session,
          'CREATE TABLE raw_sales (sale_id BIGINT, region STRING, ' +
            'day DATE, amount DECIMAL(10,2))');
        const regions = ['EU', 'US', 'APAC'];
        const values = Array.from({ length: 12 }, (_, index) =>
          `(${index}, '${regions[index % 3]}', ` +
          `DATE '2026-12-0${1 + (index % 2)}', ` +
          `${index}.${String(index * 7 % 100).padStart(2, '0')})`);
        await execute(session,
          `INSERT INTO raw_sales VALUES ${values.join(', ')}`);
        const rollup = 'SELECT region, day, COUNT(*) AS sales, ' +
          'SUM(amount) AS revenue FROM raw_sales';
        await execute(session,
          'CREATE TABLE daily_sales USING ICEBERG PARTITIONED BY (region) ' +
            `AS ${rollup} GROUP BY region, day`);
        const files = async () => new Map(await rows(session,
          'SELECT file_path, record_count FROM daily_sales.files'));
        const before = await files();
        assert.equal(before.size, 3);
        for (const path of before.keys()) {
          assert.match(path, /\/data\/region=(EU|US|APAC)\//u);
          assert.ok(await objectExists(path));
        }
        await execute(session,
          "INSERT INTO raw_sales VALUES (100, 'EU', DATE '2026-12-02', 0.99)");
        await execute(session,
          `INSERT OVERWRITE TABLE daily_sales PARTITIONS ${rollup} ` +
            "WHERE region = 'EU' GROUP BY region, day");
        const after = await files();
        const kept = [...after.keys()].filter((path) => before.has(path));
        assert.equal(kept.length, 2);
        assert.ok(kept.every((path) => !path.includes('region=EU')));
        assert.deepEqual(
          await rows(session,
            'SELECT region, SUM(sales), SUM(revenue) FROM daily_sales ' +
              'GROUP BY region ORDER BY region'),
          await rows(session,
            'SELECT region, COUNT(*), SUM(amount) FROM raw_sales ' +
              'GROUP BY region ORDER BY region'),
        );
      },
    );

    await t.test(
      '99 write-audit-publish on a branch, and a publish that cannot fast-forward',
      async () => {
        const { session, namespace } = await workspace('wap');
        await execute(session,
          "CREATE TABLE inventory (sku STRING, qty BIGINT) TBLPROPERTIES " +
            "('format-version' = '2')");
        await execute(session,
          "INSERT INTO inventory VALUES ('A', 5), ('B', 7)");
        await execute(session, 'ALTER TABLE inventory CREATE BRANCH audit');
        await execute(session,
          "INSERT INTO inventory.branch_audit VALUES ('X', -5), ('Y', 10)");
        const audit = () => rows(session,
          'SELECT COUNT(*), COUNT_IF(qty < 0) FROM inventory ' +
            "VERSION AS OF 'audit'");
        assert.deepEqual(await audit(), [[4n, 1n]]);
        assert.deepEqual(
          await rows(session, 'SELECT COUNT(*) FROM inventory'), [[2n]]);
        await execute(session,
          'DELETE FROM inventory.branch_audit WHERE qty < 0');
        assert.deepEqual(await audit(), [[3n, 0n]]);
        await execute(session,
          "CALL system.fast_forward(table => 'inventory', branch => 'main', " +
            "to => 'audit')");
        await execute(session,
          'ALTER TABLE inventory CREATE TAG `release-2026-12-03`');
        const fresh = sqlSession([['lk', await connect(), namespace]]);
        assert.deepEqual(
          await rows(fresh, 'SELECT sku, qty FROM inventory ORDER BY sku'),
          [['A', 5n], ['B', 7n], ['Y', 10n]],
        );

        // Second round: main moves on while the branch is under review.
        await execute(session, 'ALTER TABLE inventory CREATE BRANCH audit2');
        await execute(session,
          "INSERT INTO inventory.branch_audit2 VALUES ('Z', 1)");
        await execute(fresh, "INSERT INTO inventory VALUES ('C', 3)");
        await assert.rejects(execute(session,
          "CALL system.fast_forward(table => 'inventory', branch => 'main', " +
            "to => 'audit2')"));
        assert.deepEqual(
          await rows(fresh, 'SELECT sku FROM inventory ORDER BY sku'),
          [['A'], ['B'], ['C'], ['Y']],
        );
        assert.deepEqual(
          await rows(fresh,
            "SELECT sku FROM inventory VERSION AS OF 'release-2026-12-03' " +
              'ORDER BY sku'),
          [['A'], ['B'], ['Y']],
        );
        assert.deepEqual(
          await rows(fresh,
            'SELECT name, type FROM inventory.refs ORDER BY name'),
          [['audit', 'BRANCH'], ['audit2', 'BRANCH'], ['main', 'BRANCH'],
            ['release-2026-12-03', 'TAG']],
        );
      },
    );

    await t.test(
      '100 identifier-field changelogs pair updates and skip MERGE appends',
      async () => {
        const { session, table } = await workspace('ledger');
        await execute(session,
          'CREATE TABLE accounts (account_id BIGINT NOT NULL, tier STRING, ' +
            "balance DECIMAL(12,2)) TBLPROPERTIES ('format-version' = '2')");
        await execute(session,
          'ALTER TABLE accounts SET IDENTIFIER FIELDS account_id');
        await execute(session,
          "INSERT INTO accounts VALUES (1, 'gold', 100.00), " +
            "(2, 'silver', 50.00), (3, 'bronze', 5.00), (4, 'gold', 0.00)");
        const [start] = await snapshotIds(catalog, table('accounts'));
        await execute(session,
          "UPDATE accounts SET tier = 'platinum' WHERE account_id = 1");
        await execute(session, 'DELETE FROM accounts WHERE account_id = 2');
        await execute(session,
          'MERGE INTO accounts t USING (VALUES (3, 7.50), (5, 1.00)) ' +
            's(account_id, balance) ON t.account_id = s.account_id ' +
            'WHEN MATCHED THEN UPDATE SET balance = s.balance ' +
            'WHEN NOT MATCHED THEN INSERT VALUES ' +
            "(s.account_id, 'new', s.balance)");
        const end = (await snapshotIds(catalog, table('accounts'))).at(-1);
        const changes = await rows(session,
          'SELECT account_id, tier, balance, _change_type FROM ' +
            'TABLE_CHANGES(accounts, $1, $2, TRUE) ' +
            'ORDER BY _change_ordinal, account_id, _change_type',
          [start, end]);
        // `_change_type` sorts UPDATE_AFTER before UPDATE_BEFORE.
        assert.deepEqual(changes, [
          [1n, 'platinum', '100.00', 'UPDATE_AFTER'],
          [1n, 'gold', '100.00', 'UPDATE_BEFORE'],
          [2n, 'silver', '50.00', 'DELETE'],
          [3n, 'bronze', '7.50', 'UPDATE_AFTER'],
          [3n, 'bronze', '5.00', 'UPDATE_BEFORE'],
          [5n, 'new', '1.00', 'INSERT'],
        ]);
        const client = [];
        for await (const entry of catalog.scanChanges(table('accounts'), {
          fromSnapshotExclusive: start, toSnapshot: end, computeUpdates: true,
          identifierColumns: ['account_id'],
        })) {
          client.push(`${entry.row.account_id}|${entry.type}`);
        }
        assert.deepEqual(client.sort(), changes
          .map(([account, , , type]) => `${account}|${type}`).sort());
        // Only append commits count as appends; the MERGE insert of 5 does
        // not, exactly as Spark's incremental append read behaves.
        assert.deepEqual(
          await rows(session,
            'SELECT account_id FROM TABLE_APPENDS(accounts, $1, $2)',
            [start, end]),
          [],
        );
      },
    );

    await t.test(
      '101 schema and partition evolution keep every snapshot readable',
      async () => {
        const { session, table, namespace } = await workspace('evolve');
        await execute(session,
          'CREATE TABLE telemetry (device STRING, reading DOUBLE, ' +
            'day DATE) PARTITIONED BY (day) ' +
            "TBLPROPERTIES ('format-version' = '2')");
        await execute(session,
          "INSERT INTO telemetry VALUES ('d1', 1.5, DATE '2026-12-01'), " +
            "('d2', -2.5, DATE '2026-12-02')");
        await execute(session,
          'ALTER TABLE telemetry ADD COLUMN firmware STRING');
        await execute(session,
          'ALTER TABLE telemetry RENAME COLUMN reading TO reading_c');
        await execute(session,
          'ALTER TABLE telemetry ADD PARTITION FIELD bucket(4, device)');
        await execute(session,
          "INSERT INTO telemetry VALUES ('d3', 3.0, DATE '2026-12-02', 'v2')");
        const [, withFirmware] = await snapshotIds(catalog, table('telemetry'));
        await execute(session, 'ALTER TABLE telemetry DROP COLUMN firmware');
        await execute(session,
          'ALTER TABLE telemetry ADD COLUMN firmware STRING');
        await execute(session,
          "INSERT INTO telemetry VALUES ('d4', 4.0, DATE '2026-12-03', 'v3')");
        const fresh = sqlSession([['lk', await connect(), namespace]]);
        assert.deepEqual(
          await rows(fresh,
            'SELECT device, reading_c, firmware FROM telemetry ' +
              'ORDER BY device'),
          [['d1', 1.5, null], ['d2', -2.5, null], ['d3', 3, null],
            ['d4', 4, 'v3']],
        );
        assert.deepEqual(
          await rows(fresh,
            'SELECT device, firmware FROM telemetry VERSION AS OF $1 ' +
              'ORDER BY device',
            [withFirmware]),
          [['d1', null], ['d2', null], ['d3', 'v2']],
        );
        assert.deepEqual(
          await rows(fresh,
            'SELECT spec_id, COUNT(*) FROM telemetry.files ' +
              'GROUP BY spec_id ORDER BY spec_id'),
          [[0, 2n], [1, 2n]],
        );
        assert.deepEqual(
          await rows(fresh,
            "SELECT COUNT(*) FROM telemetry WHERE device = 'd3' AND " +
              "day = DATE '2026-12-02'"),
          [[1n]],
        );
      },
    );

    await t.test(
      '102 compaction and expiry leave S3 holding only live files',
      async (t) => {
        const { session, table } = await workspace('maintenance');
        await execute(session,
          "CREATE TABLE clicks (id BIGINT, page STRING) TBLPROPERTIES " +
            "('format-version' = '2')");
        for (let index = 0; index < 10; index += 1) {
          await execute(session,
            `INSERT INTO clicks VALUES (${index}, '/p/${index % 4}')`);
        }
        await execute(session, 'DELETE FROM clicks WHERE id % 3 = 0');
        const smallFiles = (await rows(session,
          'SELECT file_path FROM clicks.all_files')).map(([path]) => path);
        // Each delete removes a whole one-row file, so no delete files exist.
        assert.equal(smallFiles.length, 10);
        await execute(session,
          "CALL system.rewrite_data_files(table => 'clicks', " +
            'rewrite_all => TRUE)');
        await execute(session,
          "CALL system.rewrite_manifests(table => 'clicks')");
        await execute(session,
          "CALL system.expire_snapshots(table => 'clicks', retain_last => 1, " +
            `older_than => ${future})`);
        assert.equal((await snapshotIds(catalog, table('clicks'))).length, 1);
        assert.deepEqual(
          await rows(session,
            'SELECT COUNT(*), SUM(id) FROM clicks'),
          [[6n, 1n + 2n + 4n + 5n + 7n + 8n]],
        );
        const live = new Set((await rows(session,
          'SELECT file_path FROM clicks.all_files')).map(([path]) => path));
        assert.equal(live.size, 1);
        assert.ok(smallFiles.every((path) => !live.has(path)));

        await t.test(
          '102b SQL expire_snapshots deletes the files it expired, as Spark does',
          async () => {
            for (const path of smallFiles) {
              assert.equal(await objectExists(path), false,
                `expired file still in S3: ${path}`);
            }
          },
        );

        // The orphan sweep stays available for files left by failed writes.
        const { metadata } = await catalog.loadTableMetadata(table('clicks'));
        await catalog.removeOrphanFiles(table('clicks'), {
          olderThan: new Date(), dryRun: false,
          trustedLocation: metadata.location,
        });
        for (const path of live) {
          assert.ok(await objectExists(path), `live file swept: ${path}`);
        }
        assert.deepEqual(
          await rows(session, 'SELECT COUNT(*), SUM(id) FROM clicks'),
          [[6n, 27n]],
        );
      },
    );
  },
);
