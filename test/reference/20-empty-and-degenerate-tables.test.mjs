// Reference workflow 20: empty and degenerate tables on Spark + Polaris.
//
// The same scenario as test/workflows/20, run against Apache Polaris and
// Spark SQL with the Iceberg Java runtime. A platform team provisions tables
// before the first load, runs jobs that legitimately produce nothing,
// deletes every row for a reprocess, and inherits odd shapes: a zero-column
// table, a one-column table full of NULLs, a 1,000-column export, and a
// table committed to once per micro-batch. Every reader must answer with
// correct empty results, empty writes must not create snapshots, and commit
// costs must not grow with the table's history.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const median = (values) => {
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)];
};

/** Decodes a `{ $type: 'map' }` wire value into `[key, value]` pairs. */
function mapEntries(value) {
  return value.entries.map(([key, item]) => [
    key,
    typeof item === 'object' && item?.$type === 'bigint'
      ? BigInt(item.value)
      : item,
  ]);
}

const dynamicOverwrite = {
  'spark.sql.sources.partitionOverwriteMode': 'dynamic',
};

test('20 reference: empty, all-deleted, zero-column, wide, many-commit', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['staging'] };
  const pending = { namespace: ['staging'], name: 'pending_orders' };
  const metadataTables = [
    'snapshots', 'files', 'partitions', 'history', 'refs', 'manifests',
    'entries',
  ];
  const snapshotCount = async (id) =>
    (await catalog.loadTableMetadata(id)).metadata.snapshots?.length ?? 0;

  await t.test('provision a partitioned table before its first load',
    async () => {
      await catalog.createNamespace(['staging'], { owner: 'platform' });
      await lake.execute(
        'CREATE TABLE pending_orders (id BIGINT, region STRING, ' +
          'amount DECIMAL(10,2)) USING iceberg PARTITIONED BY (region)',
        sql,
      );
      const { metadata } = await catalog.loadTableMetadata(pending);
      assert.equal(metadata['current-snapshot-id'] ?? -1n, -1n);
      assert.deepEqual(metadata.snapshots ?? [], []);
    });

  await t.test('answer every reader on a table with no snapshots',
    async () => {
      assert.deepEqual(
        await lake.rows('SELECT * FROM pending_orders', sql), []);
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
          await lake.rows(`SELECT * FROM staging.pending_orders.${name}`, sql),
          [],
          `${name} of a table without snapshots`,
        );
      }
      assert.deepEqual(
        await lake.stream('SELECT id FROM pending_orders', sql),
        [
          {
            type: 'columns',
            columns: [{ name: 'id', type: 'bigint', nullable: true }],
          },
          { type: 'complete', rowCount: 0 },
        ],
      );
      assert.deepEqual(await collect(catalog.scan(pending)), []);
      assert.equal(await catalog.countRows(pending), 0n);
      const session = lake.clientSql(catalog, ['staging']);
      const counted = await session.query(
        'SELECT COUNT(*) FROM pending_orders');
      assert.deepEqual(counted.rows, [[0n]]);
      // Spark reports a missing snapshot as an IllegalArgumentException.
      const travel = await lake.sqlFailure(
        "SELECT COUNT(*) FROM pending_orders TIMESTAMP AS OF '2000-01-01'",
        sql,
      );
      assert.equal(travel.status, 400);
      assert.match(travel.error.message, /Cannot find a snapshot older/u);
    });

  await t.test('skip empty TypeScript appends and empty partition overwrites',
    async () => {
      const before = (await catalog.loadTableMetadata(pending))
        .metadataLocation;
      const appended = await catalog.append(pending, []);
      assert.equal(appended.metadata.snapshots?.length ?? 0, 0);
      await lake.execute(
        'INSERT OVERWRITE pending_orders SELECT * FROM pending_orders ' +
          'WHERE id < 0',
        { ...sql, sparkConf: dynamicOverwrite },
      );
      assert.equal(
        (await catalog.loadTableMetadata(pending)).metadataLocation,
        before,
      );
    });

  await t.test('treat empty INSERT, DELETE, UPDATE, and CTAS as no-ops', {
    todo: 'BUG Iceberg Spark: SparkWrite/SparkPositionDeltaWrite commit a ' +
      'snapshot even when nothing changed, so an INSERT of zero rows adds ' +
      'an empty append, a DELETE or UPDATE that matches nothing adds an ' +
      'empty delete/overwrite, and CTAS from an empty query adds a snapshot',
  }, async () => {
    const before = await snapshotCount(pending);
    for (const statement of [
      'INSERT INTO pending_orders SELECT * FROM pending_orders',
      "DELETE FROM pending_orders WHERE region = 'eu'",
      "UPDATE pending_orders SET amount = 1 WHERE region = 'eu'",
    ]) {
      await lake.execute(statement, sql);
    }
    await lake.execute(
      'CREATE TABLE pending_copy USING iceberg AS ' +
        'SELECT * FROM pending_orders',
      sql,
    );
    const operations = (await catalog.loadTableMetadata(pending)).metadata
      .snapshots?.map(({ summary }) => summary.operation) ?? [];
    assert.deepEqual(operations.slice(before), [], 'empty-write snapshots');
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*) FROM staging.pending_copy.snapshots', sql),
      [[0n]],
    );
  });

  await t.test('return to zero rows by deleting everything', async () => {
    await lake.execute(
      "INSERT INTO pending_orders VALUES (1, 'eu', 10.50), (2, NULL, NULL)",
      sql,
    );
    const [[loaded]] = await lake.rows(
      'SELECT snapshot_id FROM staging.pending_orders.snapshots ' +
        'ORDER BY committed_at DESC LIMIT 1',
      sql,
    );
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
        'staging.pending_orders.snapshots ORDER BY committed_at',
      sql,
    );
    // Earlier empty writes may add snapshots, so these checks use the latest
    // pair.
    assert.deepEqual(snapshots.slice(-2), [['append', '2'], ['delete', '0']]);
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*) FROM staging.pending_orders.files', sql),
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
        'FROM staging.ghost_rows.files',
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

  await t.test('count a zero-column table inherited from another team',
    async () => {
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
    await lake.execute('CREATE TABLE only_nulls (c STRING) USING iceberg', sql);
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
    // Spark splits the five VALUES rows across tasks, so the null counts
    // are spread over several files; their sum must still be 5.
    const counts = await lake.rows(
      'SELECT null_value_counts FROM staging.only_nulls.files', sql);
    let nulls = 0n;
    for (const [value] of counts) {
      for (const [fieldId, count] of mapEntries(value)) {
        assert.equal(fieldId, 1);
        nulls += count;
      }
    }
    assert.equal(nulls, 5n);
  });

  await t.test('load, project, and aggregate a 1,000-column table',
    async () => {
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
      assert.equal(
        total, rows.reduce((sum, row) => sum + (row.c0999 ?? 0n), 0n));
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

  await t.test('append one row per commit and keep a linear history',
    async () => {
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
          'SELECT COUNT(*), SUM(n), COUNT(DISTINCT n) FROM micro_batches',
          sql),
        [[30n, 435n, 30n]],
      );
      const history = await lake.rows(
        'SELECT snapshot_id, parent_id FROM staging.micro_batches.snapshots ' +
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

  await t.test('keep commit latency flat as snapshot history grows',
    async () => {
      // The stack is shared with other workflows, so compare interleaved
      // commits to the 30-snapshot table and to a fresh table instead of
      // early and late commits measured minutes apart.
      const fresh = { namespace: ['staging'], name: 'micro_fresh' };
      await catalog.createTable(fresh, {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'n', required: true, type: 'int' }],
      });
      const timings = { old: [], fresh: [] };
      for (let round = 0; round < 8; round += 1) {
        for (const [key, id] of [['old', micro], ['fresh', fresh]]) {
          const started = performance.now();
          await catalog.append(id, [{ n: round }]);
          timings[key].push(performance.now() - started);
        }
      }
      const early = median(timings.fresh);
      const late = median(timings.old);
      assert.ok(
        late < early * 2,
        `commit latency grew from ${early.toFixed(1)} ms to ` +
          `${late.toFixed(1)} ms after 30 snapshots`,
      );
    });
});
