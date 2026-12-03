// Reference workflow 21: merge-on-read inventory corrections on Spark +
// Polaris.
//
// The same scenario as test/workflows/21, run against Apache Polaris and
// Spark SQL with the Iceberg Java runtime. A stock table partitioned by
// warehouse is configured for merge-on-read, so Spark DELETE, stacked
// UPDATEs, and a stock-count MERGE with NOT MATCHED BY SOURCE write delete
// files instead of rewriting data files. The TypeScript client adds position
// deletes for quarantined pallets and partition-scoped equality deletes for
// a recall (including NULL keys), then restocks a recalled key. The workflow
// runs on format v2 (position delete files) and v3 (deletion vectors). After
// every step Spark, the TypeScript scan and row count, and an in-process
// iceberg-sql session must agree with a plain JavaScript model. The shift
// ends with Spark maintenance procedures folding deletes into data files.
//
// Spark evaluates any DELETE filter by scanning, so the trio's "refuse a
// non-representable filter with 501" step becomes a successful row-level
// delete here; its status-logging check is catalog-specific and omitted.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const warehouses = ['ams', 'fra', 'waw'];
const skuCount = 400;
const mergeOnRead = {
  'write.delete.mode': 'merge-on-read',
  'write.update.mode': 'merge-on-read',
  'write.merge.mode': 'merge-on-read',
};

const stockSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    // Scanners emit rows for unlabeled pallets with a NULL SKU.
    { id: 1, name: 'sku', required: false, type: 'long' },
    { id: 2, name: 'warehouse', required: true, type: 'string' },
    { id: 3, name: 'qty', required: true, type: 'int' },
  ],
};

/** Stock model: one entry per row, keyed so that NULL SKUs can repeat. */
class StockModel {
  constructor() {
    this.rows = new Map();
    this.nulls = 0;
  }

  key(warehouse, sku) {
    if (sku === null) {
      this.nulls += 1;
      return `${warehouse}|null|${this.nulls}`;
    }
    return `${warehouse}|${sku}`;
  }

  insert(warehouse, sku, qty) {
    this.rows.set(this.key(warehouse, sku), { warehouse, sku, qty });
  }

  get(warehouse, sku) {
    return this.rows.get(`${warehouse}|${sku}`);
  }

  deleteWhere(predicate) {
    for (const [key, row] of this.rows) {
      if (predicate(row)) {
        this.rows.delete(key);
      }
    }
  }

  sorted() {
    return [...this.rows.values()]
      .sort((left, right) => {
        if (left.warehouse !== right.warehouse) {
          return left.warehouse.localeCompare(right.warehouse);
        }
        if (left.sku === right.sku) {
          return left.qty - right.qty;
        }
        if (left.sku === null || right.sku === null) {
          return left.sku === null ? -1 : 1;
        }
        return Number(left.sku - right.sku);
      })
      .map(({ warehouse, sku, qty }) => [warehouse, sku, qty]);
  }
}

function bigintLiteral(value) {
  return value === null ? 'CAST(NULL AS BIGINT)' : `CAST(${value} AS BIGINT)`;
}

for (const formatVersion of [2, 3]) {
  const title = '21 reference: merge-on-read stock corrections on format ' +
    `v${formatVersion}`;
  test(title, { skip: referenceSkip }, async (t) => {
    const lake = await startReferenceLakehouse(t);
    const catalog = await lake.connect();
    const random = seededRandom(2100 + formatVersion);
    const name = `stock_v${formatVersion}`;
    const qualified = `inventory.${name}`;
    const stock = { namespace: ['inventory'], name };
    const sql = { namespace: ['inventory'] };
    const model = new StockModel();
    const deleteFormat = formatVersion === 2 ? 'PARQUET' : 'PUFFIN';
    let loaded;
    let originalFiles;
    let repeatedDelete;

    const currentSnapshot = async () =>
      (await catalog.loadTableMetadata(stock)).metadata['current-snapshot-id'];

    const deleteFiles = () => lake.rows(
      `SELECT content, file_format, referenced_data_file FROM ${qualified}` +
        '.delete_files ORDER BY content',
      sql,
    );

    const reconcile = async () => {
      const expected = model.sorted();
      const query = 'SELECT warehouse, sku, qty FROM ' +
        `${name} ORDER BY warehouse, sku, qty`;
      assert.deepEqual(await lake.rows(query, sql), expected);
      assert.equal(await catalog.countRows(stock, { planning: 'client' }),
        BigInt(expected.length));
      const scanned = await collect(catalog.scan(stock, {
        columns: ['qty'],
        planning: 'client',
      }));
      assert.equal(scanned.length, expected.length);
      if (formatVersion >= 3) {
        // The v3 spec allows at most one deletion vector per data file.
        const vectors = (await deleteFiles())
          .filter(([content]) => content === 1)
          .map(([, , referenced]) => referenced);
        assert.equal(new Set(vectors).size, vectors.length,
          'each data file has at most one deletion vector');
      }
    };

    // Default row counts and an in-process iceberg-sql session attached to
    // the TypeScript REST client must agree with Spark.
    const readThroughClients = async () => {
      const rows = await collect(catalog.scan(stock, { columns: ['qty'] }));
      assert.equal(rows.length, model.rows.size);
      assert.equal(await catalog.countRows(stock), BigInt(model.rows.size));
      const session = lake.clientSql(catalog, ['inventory']);
      const client = normalizeSqlRows((await session.query(
        `SELECT warehouse, COUNT(*), SUM(qty) FROM lake.inventory.${name} ` +
          'GROUP BY warehouse ORDER BY warehouse',
      )).rows);
      const spark = await lake.rows(
        `SELECT warehouse, COUNT(*), SUM(qty) FROM ${name} ` +
          'GROUP BY warehouse ORDER BY warehouse',
        sql,
      );
      assert.deepEqual(client, spark);
    };

    await t.test('load one data file per warehouse', async () => {
      await catalog.createNamespace(['inventory'], { domain: 'logistics' });
      await catalog.createTable(stock, stockSchema, {
        formatVersion,
        partitionSpec: {
          'spec-id': 0,
          fields: [{
            'source-id': 2,
            'field-id': 1000,
            name: 'warehouse',
            transform: 'identity',
          }],
        },
        properties: mergeOnRead,
      });
      for (const warehouse of warehouses) {
        // Row position N holds SKU N; the last position is the NULL SKU.
        const rows = Array.from({ length: skuCount }, (_, sku) => ({
          sku: BigInt(sku),
          warehouse,
          qty: random.integer(0, 500),
        }));
        rows.push({ sku: null, warehouse, qty: random.integer(1, 9) });
        await catalog.append(stock, rows);
        for (const row of rows) {
          model.insert(row.warehouse, row.sku, row.qty);
        }
      }
      loaded = await currentSnapshot();
      originalFiles = await lake.rows(
        `SELECT file_path, record_count, partition.warehouse FROM ` +
          `${qualified}.files WHERE content = 0 ` +
          'ORDER BY partition.warehouse',
        sql,
      );
      assert.deepEqual(originalFiles.map(([, count, warehouse]) =>
        [count, warehouse]), warehouses.map((warehouse) =>
        [BigInt(skuCount + 1), warehouse]));
      await reconcile();
    });

    await t.test('discontinue SKUs with a merge-on-read DELETE', async () => {
      await lake.execute(
        `DELETE FROM ${name} WHERE warehouse = 'ams' ` +
          'AND sku >= 100 AND sku < 120',
        sql,
      );
      model.deleteWhere(({ warehouse, sku }) => warehouse === 'ams' &&
        sku !== null && sku >= 100n && sku < 120n);
      const dataFiles = await lake.rows(
        `SELECT file_path FROM ${qualified}.files WHERE content = 0 ` +
          'ORDER BY partition.warehouse',
        sql,
      );
      assert.deepEqual(dataFiles.flat(),
        originalFiles.map(([path]) => path),
        'merge-on-read must not rewrite data files');
      assert.deepEqual((await deleteFiles()).map(([content, format]) =>
        [content, format]), [[1, deleteFormat]]);

      // The same request again matches nothing.
      const before = await currentSnapshot();
      await lake.execute(
        `DELETE FROM ${name} WHERE warehouse = 'ams' ` +
          'AND sku >= 100 AND sku < 120',
        sql,
      );
      repeatedDelete = { before, after: await currentSnapshot() };

      // Spark evaluates filters Iceberg cannot express by scanning rows.
      await lake.execute(
        `DELETE FROM ${name} WHERE warehouse = 'ams' AND sku % 97 = 13`,
        sql,
      );
      model.deleteWhere(({ warehouse, sku }) => warehouse === 'ams' &&
        sku !== null && sku % 97n === 13n);
      await reconcile();
    });

    await t.test('skip the commit when a DELETE matches nothing', {
      todo: 'BUG Iceberg Spark: a merge-on-read DELETE that matches no ' +
        'rows still commits an empty "delete" snapshot ' +
        '(SparkPositionDeltaWrite commits without delete files)',
    }, () => {
      assert.equal(repeatedDelete.after, repeatedDelete.before);
    });

    await t.test('stack two cycle-count UPDATEs on the same rows',
      async () => {
        for (const limit of [50n, 25n]) {
          await lake.execute(
            `UPDATE ${name} SET qty = qty + 1000 ` +
              `WHERE warehouse = 'fra' AND sku < ${limit}`,
            sql,
          );
          for (const row of model.rows.values()) {
            if (row.warehouse === 'fra' && row.sku !== null &&
              row.sku < limit) {
              row.qty += 1000;
            }
          }
        }
        assert.equal(model.get('fra', 0n).qty >= 2000, true);
        await reconcile();
      });

    await t.test('reconcile a stock count with MERGE', async () => {
      const counted = [];
      for (let index = 0; index < 40; index += 1) {
        // Leave waw SKUs below 10 alone for the pallet quarantine below.
        const sku = BigInt(random.integer(10, skuCount + 20));
        const warehouse = random.pick(warehouses);
        if (!counted.some((row) => row.sku === sku &&
          row.warehouse === warehouse)) {
          counted.push({
            sku,
            warehouse,
            qty: random.chance(0.2) ? 0 : random.integer(1, 300),
          });
        }
      }
      // A NULL source key can never match, so the pallet is inserted.
      counted.push({ sku: null, warehouse: 'ams', qty: 3 });
      const values = counted.map(({ sku, warehouse, qty }) =>
        `(${bigintLiteral(sku)}, '${warehouse}', ${qty})`).join(', ');
      await lake.execute(
        `MERGE INTO ${name} t USING (SELECT * FROM VALUES ${values} ` +
          'AS s(sku, warehouse, counted)) s ' +
          'ON t.sku = s.sku AND t.warehouse = s.warehouse ' +
          'WHEN MATCHED AND s.counted = 0 THEN DELETE ' +
          'WHEN MATCHED THEN UPDATE SET qty = s.counted ' +
          'WHEN NOT MATCHED THEN INSERT (sku, warehouse, qty) ' +
          'VALUES (s.sku, s.warehouse, s.counted) ' +
          "WHEN NOT MATCHED BY SOURCE AND t.warehouse = 'waw' " +
          'AND t.sku >= 390 THEN DELETE',
        sql,
      );
      for (const { sku, warehouse, qty } of counted) {
        const existing = sku === null ? undefined : model.get(warehouse, sku);
        if (existing && qty === 0) {
          model.rows.delete(`${warehouse}|${sku}`);
        } else if (existing) {
          existing.qty = qty;
        } else {
          model.insert(warehouse, sku, qty);
        }
      }
      const source = new Set(counted.map(({ sku, warehouse }) =>
        `${warehouse}|${sku}`));
      model.deleteWhere(({ warehouse, sku }) => warehouse === 'waw' &&
        sku !== null && sku >= 390n && !source.has(`${warehouse}|${sku}`));
      await reconcile();
    });

    await t.test('read through the TypeScript client and iceberg-sql',
      () => readThroughClients());

    await t.test('read through server-side scan planning', {
      skip: 'UNSUPPORTED Polaris: no REST scan-planning endpoints ' +
        '(planTableScan is not advertised in /v1/config)',
    }, () => {});

    await t.test('quarantine pallets with position deletes', async () => {
      const [path] = originalFiles.find(([, , warehouse]) =>
        warehouse === 'waw');
      const before = await currentSnapshot();
      for (const position of [401n, -1n]) {
        await assert.rejects(
          catalog.deletePositions(stock, [{ path, position }]),
          /Invalid position/u,
        );
      }
      assert.equal(await currentSnapshot(), before);
      // Duplicates within one request and across requests are harmless.
      await catalog.deletePositions(stock, [5n, 6n, 6n, 7n].map((position) =>
        ({ path, position })));
      await catalog.deletePositions(stock, [{ path, position: 6n }]);
      model.deleteWhere(({ warehouse, sku }) => warehouse === 'waw' &&
        (sku === 5n || sku === 6n || sku === 7n));
      await reconcile();
    });

    await t.test('recall a SKU with partition-scoped equality deletes',
      async () => {
        // A global equality delete needs an unpartitioned spec.
        await assert.rejects(
          catalog.deleteEqual(stock, ['sku'], [{ sku: 42n }]),
          /unpartitioned spec/u,
        );
        await assert.rejects(
          catalog.deleteEqual(stock, ['sku'], [{ sku: 42n }], {
            partitionSpec: 'current',
          }),
          /Missing partition source warehouse/u,
        );
        const recalled = await catalog.deleteEqual(stock, ['sku'], [
          { sku: 42n, warehouse: 'ams' },
          // Equality deletes compare NULL as a value: unlabeled pallets go.
          { sku: null, warehouse: 'fra' },
        ], { partitionSpec: 'current' });
        const summary = recalled.metadata.snapshots.at(-1).summary;
        assert.equal(summary['added-equality-deletes'], '2');
        model.deleteWhere(({ warehouse, sku }) =>
          (warehouse === 'ams' && sku === 42n) ||
          (warehouse === 'fra' && sku === null));
        assert.ok(model.get('fra', 42n), 'other warehouses keep the SKU');
        assert.ok([...model.rows.values()].some(({ warehouse, sku }) =>
          warehouse === 'ams' && sku === null));
        const empty = await catalog.deleteEqual(stock, ['sku'], [], {
          partitionSpec: 'current',
        });
        assert.equal(empty.metadata['current-snapshot-id'],
          recalled.metadata['current-snapshot-id']);
        await reconcile();
      });

    await t.test('restock a recalled SKU after its equality delete',
      async () => {
        // The newer data sequence number keeps the restocked row visible.
        await catalog.append(stock, [{ sku: 42n, warehouse: 'ams', qty: 77 }]);
        model.insert('ams', 42n, 77);
        assert.deepEqual(
          await lake.rows(
            `SELECT qty FROM ${name} WHERE warehouse = 'ams' AND sku = 42`,
            sql,
          ),
          [[77]],
        );
        await reconcile();
      });

    await t.test('read the shift-start snapshot after all corrections',
      async () => {
        const [[rows, nulls]] = await lake.rows(
          `SELECT COUNT(*), COUNT_IF(sku IS NULL) FROM ${name} ` +
            'VERSION AS OF $1',
          { ...sql, parameters: [loaded] },
        );
        assert.equal(rows, BigInt(warehouses.length * (skuCount + 1)));
        assert.equal(nulls, BigInt(warehouses.length));
        const contents = new Set((await deleteFiles()).map(([content]) =>
          content));
        assert.deepEqual([...contents].sort(), [1, 2]);
      });

    if (formatVersion >= 3) {
      await t.test('convert equality deletes into deletion vectors', {
        skip: 'UNSUPPORTED Iceberg Spark: no procedure or action converts ' +
          'equality deletes to deletion vectors',
      }, () => {});
    }

    await t.test('fold delete files back into data files', async () => {
      if (formatVersion === 2) {
        await lake.execute(
          "CALL system.rewrite_position_delete_files(table => '" +
            `${qualified}', options => map('rewrite-all', 'true'))`,
          sql,
        );
        await reconcile();
      }
      await lake.execute(
        `CALL system.rewrite_data_files(table => '${qualified}', ` +
          "options => map('rewrite-all', 'true', " +
          "'remove-dangling-deletes', 'true'))",
        sql,
      );
      assert.deepEqual(await deleteFiles(), []);
      await reconcile();
      await readThroughClients();
      lake.assertNoServerErrors();
    });
  });
}
