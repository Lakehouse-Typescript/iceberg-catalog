// Workflow 20: empty and degenerate tables.
//
// A data platform team provisions tables days before the first load, runs
// jobs that legitimately produce nothing, deletes every row for a reprocess,
// and inherits odd shapes from upstream teams: a zero-column table, a
// one-column table full of NULLs, a 1,000-column export, and a table that
// is committed to once per micro-batch. Dashboards and orchestrators query
// all of them, so every reader must answer with correct empty results,
// empty writes must not create snapshots, and table maintenance costs must
// not grow with the table's history.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const median = (values) => {
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)];
};

test('20 empty, all-deleted, zero-column, wide, and many-commit tables', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['staging'] };
  const pending = { namespace: ['staging'], name: 'pending_orders' };
  const metadataTables = [
    'snapshots', 'files', 'partitions', 'history', 'refs', 'manifests',
    'entries',
  ];

  await t.test('provision a partitioned table before its first load', async () => {
    await catalog.createNamespace(['staging'], { owner: 'platform' });
    await lake.execute(
      'CREATE TABLE pending_orders (id BIGINT, region STRING, ' +
        'amount DECIMAL(10,2)) PARTITIONED BY (region)',
      sql,
    );
    const { metadata } = await catalog.loadTableMetadata(pending);
    assert.equal(metadata['current-snapshot-id'] ?? -1n, -1n);
    assert.deepEqual(metadata.snapshots ?? [], []);
  });

  await t.test('answer every reader on a table with no snapshots', async () => {
    assert.deepEqual(await lake.rows('SELECT * FROM pending_orders', sql), []);
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), SUM(amount), MIN(id), AVG(amount), ' +
          'COUNT(DISTINCT region) FROM pending_orders',
        sql,
      ),
      [[0n, null, null, null, 0n]],
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT region, SUM(amount) FROM pending_orders ' +
          'GROUP BY ROLLUP(region)',
        sql,
      ),
      [],
    );
    for (const name of metadataTables) {
      assert.deepEqual(
        await lake.rows(`SELECT * FROM pending_orders.${name}`, sql),
        [],
        `${name} of a table without snapshots`,
      );
    }
    assert.deepEqual(await lake.stream('SELECT id FROM pending_orders', sql),
      [
        {
          type: 'columns',
          columns: [{ name: 'id', type: 'bigint', icebergType: 'long' }],
        },
        { type: 'complete', rowCount: 0 },
      ]);
    assert.deepEqual(await collect(catalog.scan(pending)), []);
    assert.equal(await catalog.countRows(pending), 0n);
    const session = lake.clientSql(catalog, ['staging']);
    const counted = await session.query(
      'SELECT COUNT(*) FROM pending_orders');
    assert.deepEqual(counted.rows, [[0n]]);
    const travel = await lake.sqlFailure(
      "SELECT COUNT(*) FROM pending_orders TIMESTAMP AS OF '2000-01-01'",
      sql,
    );
    assert.equal(travel.status, 404);
    assert.equal(travel.error.sqlCode, 'SNAPSHOT_NOT_FOUND');
  });

  await t.test('treat every empty write as a no-op without new snapshots', async () => {
    const before = (await catalog.loadTableMetadata(pending)).metadataLocation;
    const appended = await catalog.append(pending, []);
    assert.equal(appended.metadata.snapshots?.length ?? 0, 0);
    const statements = [
      ['INSERT INTO pending_orders SELECT * FROM pending_orders',
        'rowsAffected'],
      ['INSERT OVERWRITE pending_orders PARTITIONS SELECT * FROM ' +
        'pending_orders WHERE id < 0', 'rowsWritten'],
      ["DELETE FROM pending_orders WHERE region = 'eu'"],
      ["UPDATE pending_orders SET amount = 1 WHERE region = 'eu'"],
    ];
    for (const [statement, counter] of statements) {
      const result = await lake.execute(statement, sql);
      assert.equal(result.metadataLocation, before, statement);
      if (counter) {
        assert.equal(result[counter], 0n, statement);
      }
    }
    const copied = await lake.execute(
      'CREATE TABLE pending_copy AS SELECT * FROM pending_orders', sql);
    assert.equal(copied.rowsWritten, 0n);
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM pending_copy.snapshots', sql),
      [[0n]],
    );
    assert.equal(
      (await catalog.loadTableMetadata(pending)).metadataLocation,
      before,
    );
  });

  await t.test('return to zero rows by deleting everything', async () => {
    await lake.execute(
      "INSERT INTO pending_orders VALUES (1, 'eu', 10.50), (2, NULL, NULL)",
      sql,
    );
    const [[loaded]] = await lake.rows(
      'SELECT snapshot_id FROM pending_orders.snapshots', sql);
    await lake.execute(
      'DELETE FROM pending_orders WHERE id IS NULL OR id IS NOT NULL', sql);
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), SUM(amount), MAX(region) FROM pending_orders', sql),
      [[0n, null, null]],
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT region, SUM(amount) FROM pending_orders ' +
          'GROUP BY GROUPING SETS ((region), ())',
        sql,
      ),
      [],
    );
    const snapshots = await lake.rows(
      "SELECT operation, summary['total-records'] FROM " +
        'pending_orders.snapshots ORDER BY committed_at',
      sql,
    );
    assert.deepEqual(snapshots, [['append', '2'], ['delete', '0']]);
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM pending_orders.files', sql),
      [[0n]],
    );
    assert.equal(await catalog.countRows(pending), 0n);
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), SUM(amount) FROM pending_orders VERSION AS OF $1',
        { ...sql, parameters: [loaded] },
      ),
      [[2n, '10.50']],
    );
  });

  await t.test('hide every row behind equality delete files', async () => {
    const ghosts = { namespace: ['staging'], name: 'ghost_rows' };
    await catalog.createTable(ghosts, {
      type: 'struct',
      'schema-id': 0,
      'identifier-field-ids': [1],
      fields: [
        { id: 1, name: 'id', required: true, type: 'long' },
        { id: 2, name: 'note', required: false, type: 'string' },
      ],
    }, { formatVersion: 2 });
    const rows = Array.from({ length: 25 }, (_, index) => ({
      id: BigInt(index), note: `row ${index}`,
    }));
    await catalog.append(ghosts, rows.slice(0, 12));
    await catalog.append(ghosts, rows.slice(12));
    await catalog.deleteEqual(ghosts, ['id'], rows.map(({ id }) => ({ id })));
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), MIN(id), COUNT(note) FROM ghost_rows', sql),
      [[0n, null, 0n]],
    );
    const [[dataFiles, deleteFiles]] = await lake.rows(
      'SELECT COUNT_IF(content = 0), COUNT_IF(content = 2) ' +
        'FROM ghost_rows.files',
      sql,
    );
    assert.equal(dataFiles, 2n);
    assert.ok(deleteFiles >= 1n);
    assert.equal(await catalog.countRows(ghosts), 0n);
    assert.deepEqual(await collect(catalog.scan(ghosts)), []);
    const session = lake.clientSql(catalog, ['staging']);
    assert.deepEqual(
      (await session.query('SELECT COUNT(*) FROM ghost_rows')).rows,
      [[0n]],
    );
  });

  const zero = { namespace: ['staging'], name: 'zero_columns' };

  await t.test('count a zero-column table inherited from another team', async () => {
    await catalog.createTable(zero, {
      type: 'struct', 'schema-id': 0, fields: [],
    });
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM zero_columns', sql),
      [[0n]],
    );
  });

  await t.test('select star from a zero-column table', async () => {
    const result = await lake.query('SELECT * FROM zero_columns', sql);
    assert.deepEqual(result.columns, []);
    assert.deepEqual(result.rows, []);
  });

  await t.test('aggregate a single all-NULL column', async () => {
    await lake.execute('CREATE TABLE only_nulls (c STRING)', sql);
    await lake.execute(
      'INSERT INTO only_nulls VALUES (NULL), (NULL), (NULL), (NULL), (NULL)',
      sql,
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), COUNT(c), COUNT(DISTINCT c), MIN(c), ' +
          'MAX(LENGTH(c)) FROM only_nulls',
        sql,
      ),
      [[5n, 0n, 0n, null, null]],
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT c, COUNT(*) FROM only_nulls GROUP BY c', sql),
      [[null, 5n]],
    );
    assert.deepEqual(
      await lake.rows(
        "SELECT COUNT(*) FROM only_nulls WHERE c = '' OR c <> ''", sql),
      [[0n]],
    );
    const [[nullCounts]] = await lake.rows(
      'SELECT null_value_counts FROM only_nulls.files', sql);
    assert.deepEqual(JSON.parse(nullCounts), { 1: '5' });
  });

  await t.test('load, project, and aggregate a 1,000-column table', async () => {
    const wide = { namespace: ['staging'], name: 'wide_export' };
    const types = ['long', 'string', 'double'];
    const fields = Array.from({ length: 1_000 }, (_, index) => ({
      id: index + 1,
      name: `c${String(index).padStart(4, '0')}`,
      required: false,
      type: types[index % 3],
    }));
    await catalog.createTable(wide, {
      type: 'struct', 'schema-id': 0, fields,
    });
    const random = seededRandom(20);
    const rows = Array.from({ length: 40 }, (_, row) =>
      Object.fromEntries(fields.map(({ name, type }, index) => {
        if (random.chance(0.1)) {
          return [name, null];
        }
        if (type === 'long') {
          return [name, BigInt(row * 1_000 + index)];
        }
        return [name, type === 'string' ? `r${row}c${index}` : row + 0.25];
      })));
    await catalog.append(wide, rows);
    const all = await lake.query('SELECT * FROM wide_export', sql);
    assert.equal(all.columns.length, 1_000);
    assert.equal(all.rows.length, rows.length);
    assert.equal(all.columns.at(-1), 'c0999');
    const [[count, total, nonNull]] = await lake.rows(
      'SELECT COUNT(*), SUM(c0999), COUNT(c0500) FROM wide_export', sql);
    assert.equal(count, BigInt(rows.length));
    assert.equal(total, rows.reduce((sum, row) => sum + (row.c0999 ?? 0n), 0n));
    assert.equal(nonNull, BigInt(rows.filter((row) =>
      row.c0500 !== null).length));
    const projected = await collect(catalog.scan(wide, {
      columns: ['c0000', 'c0998'],
    }));
    assert.deepEqual(
      projected.map((row) => Object.keys(row).sort()),
      rows.map(() => ['c0000', 'c0998']),
    );
  });

  const micro = { namespace: ['staging'], name: 'micro_batches' };
  const commitLatencies = [];

  await t.test('append one row per commit and keep a linear history', async () => {
    await catalog.createTable(micro, {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'n', required: true, type: 'int' }],
    });
    for (let batch = 0; batch < 30; batch += 1) {
      const started = performance.now();
      await catalog.append(micro, [{ n: batch }]);
      commitLatencies.push(performance.now() - started);
    }
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), SUM(n), COUNT(DISTINCT n) FROM micro_batches', sql),
      [[30n, 435n, 30n]],
    );
    const history = await lake.rows(
      'SELECT snapshot_id, parent_id FROM micro_batches.snapshots ' +
        'ORDER BY committed_at',
      sql,
    );
    assert.equal(history.length, 30);
    assert.equal(history[0][1], null);
    for (let index = 1; index < history.length; index += 1) {
      assert.equal(history[index][1], history[index - 1][0]);
    }
    for (const index of [0, 9, 19, 29]) {
      assert.deepEqual(
        await lake.rows(
          'SELECT COUNT(*) FROM micro_batches VERSION AS OF $1',
          { ...sql, parameters: [history[index][0]] },
        ),
        [[BigInt(index + 1)]],
      );
    }
    lake.assertNoServerErrors();
  });

  await t.test('keep commit latency flat as snapshot history grows', () => {
    const early = median(commitLatencies.slice(2, 12));
    const late = median(commitLatencies.slice(-10));
    assert.ok(
      late < early * 3,
      `commit latency grew from ${early.toFixed(1)} ms to ` +
        `${late.toFixed(1)} ms after 30 snapshots`,
    );
  });
});
