import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  icebergSink,
  offsetPairs,
  rejectsWithCode,
  withEnvelope,
} from '../scenarios-pipelines/pipeline.mjs';
import {
  collect,
  connect,
  createWarehouse,
  execute,
  management,
  objectExists,
  rows,
  skip,
  sqlSession,
  uniqueNamespace,
  warehouseId,
} from './lakekeeper.mjs';

const idSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'label', required: false, type: 'string' },
  ],
};

test(
  '115-120 Lakekeeper operations seen through iceberg-typescript and SQL',
  { skip },
  async (t) => {
    const catalog = await connect();

    await t.test(
      '115 a soft-deleted table undrops intact, but never over its successor',
      async () => {
        const warehouse = await createWarehouse('soft', {
          'delete-profile': { type: 'soft', 'expiration-seconds': 3_600 },
        });
        const soft = await connect({ warehouse: warehouse.name });
        const namespace = uniqueNamespace('undrop');
        await soft.createNamespace(namespace);
        const id = { namespace, name: 'invoices' };
        await soft.createTable(id, idSchema, { formatVersion: 2 });
        await soft.append(id, [{ id: 1n, label: 'original' },
          { id: 2n, label: 'original' }]);
        const { metadata } = await soft.loadTableMetadata(id);
        const original = metadata['table-uuid'];
        const session = sqlSession([['lk', soft, namespace]]);
        const files = (await rows(session,
          'SELECT file_path FROM invoices.files'))
          .map(([path]) => path);
        await soft.dropTable(id, true);
        assert.equal(await soft.tableExists(id), false);
        for (const path of files) {
          assert.ok(await objectExists(path), 'soft delete removed data early');
        }
        const deleted = await management(
          `/warehouse/${warehouse.id}/deleted-tabulars`);
        assert.equal(deleted.status, 200);
        assert.deepEqual(
          deleted.body.tabulars.map(({ id: tabular, name }) => [tabular, name]),
          [[original, 'invoices']],
        );

        // Someone recreates the table before the undrop request arrives.
        await soft.createTable(id, idSchema, { formatVersion: 2 });
        await soft.append(id, [{ id: 9n, label: 'successor' }]);
        const undrop = () => management(
          `/warehouse/${warehouse.id}/deleted-tabulars/undrop`,
          {
            method: 'POST',
            body: { targets: [{ type: 'table', id: original }] },
          },
        );
        const clash = await undrop();
        assert.ok(clash.status >= 400,
          `undrop over a live table: ${clash.status}`);
        assert.deepEqual(await collect(soft.scan(id)),
          [{ id: 9n, label: 'successor' }]);

        await soft.renameTable(id, { namespace, name: 'invoices_successor' });
        const restored = await undrop();
        assert.equal(restored.status, 204);
        assert.equal(
          (await soft.loadTableMetadata(id)).metadata['table-uuid'], original);
        assert.deepEqual(
          await rows(session, 'SELECT id, label FROM invoices ORDER BY id'),
          [[1n, 'original'], [2n, 'original']],
        );
      },
    );

    await t.test(
      '116 a protected table survives drops until protection is lifted',
      async (t) => {
        const namespace = uniqueNamespace('protect');
        await catalog.createNamespace(namespace);
        const id = { namespace, name: 'gl_balances' };
        await catalog.createTable(id, idSchema, { formatVersion: 2 });
        await catalog.append(id, [{ id: 1n, label: 'closing' }]);
        const tableId = (await catalog.loadTableMetadata(id))
          .metadata['table-uuid'];
        const protection = (value) => management(
          `/warehouse/${warehouseId()}/table/${tableId}/protection`,
          value === undefined ? {} : {
            method: 'POST', body: { protected: value },
          });
        assert.equal((await protection(true)).status, 200);
        assert.equal((await protection()).body.protected, true);
        await assert.rejects(catalog.dropTable(id, false));
        await assert.rejects(catalog.dropTable(id, true));
        // Protection is about deletion, not about moving the table.
        const moved = { namespace, name: 'gl_balances_2026' };
        await catalog.renameTable(id, moved);
        assert.deepEqual(await collect(catalog.scan(moved)),
          [{ id: 1n, label: 'closing' }]);
        const { namespace_id: namespaceId } =
          await catalog.loadNamespace(namespace);
        assert.equal((await management(
          `/warehouse/${warehouseId()}/namespace/${namespaceId}/protection`,
          { method: 'POST', body: { protected: true } },
        )).status, 200);
        await protection(false);
        await catalog.dropTable(moved, true);
        await assert.rejects(catalog.dropNamespace(namespace));
        assert.ok(await catalog.namespaceExists(namespace));

        await t.test(
          '116b SQL DROP TABLE reaches the catalog and honors protection',
          async () => {
            const session = sqlSession([['lk', catalog, namespace]]);
            await execute(session, 'CREATE TABLE scratch (id BIGINT)');
            await execute(session, 'DROP TABLE scratch');
          },
        );
      },
    );

    await t.test(
      '117 a v2-only warehouse refuses v3 tables and upgrades until relaxed',
      async () => {
        const warehouse = await createWarehouse('v2only', {
          'allowed-format-versions': [2],
          'default-format-version': 2,
        });
        const strict = await connect({ warehouse: warehouse.name });
        const namespace = uniqueNamespace('policy');
        await strict.createNamespace(namespace);
        const session = sqlSession([['lk', strict, namespace]]);
        await assert.rejects(strict.createTable(
          { namespace, name: 'v3_attempt' }, idSchema, { formatVersion: 3 }));
        await assert.rejects(strict.createTable(
          { namespace, name: 'v1_attempt' }, idSchema, { formatVersion: 1 }));
        await assert.rejects(execute(session,
          'CREATE TABLE sql_v3 (id BIGINT) ' +
            "TBLPROPERTIES ('format-version' = '3')"));
        await execute(session, 'CREATE TABLE events (id BIGINT, label STRING)');
        await execute(session, "INSERT INTO events VALUES (1, 'a'), (2, 'b')");
        const id = { namespace, name: 'events' };
        const version = async () =>
          (await strict.loadTableMetadata(id)).metadata['format-version'];
        assert.equal(await version(), 2);
        await assert.rejects(execute(session,
          "CALL system.upgrade_table(table => 'events', format_version => 3)"));
        assert.equal(await version(), 2);
        const relaxed = await management(
          `/warehouse/${warehouse.id}/format-version-policy`,
          { method: 'POST', body: { 'allowed-format-versions': [2, 3] } },
        );
        assert.ok(relaxed.status < 300, JSON.stringify(relaxed.body));
        await execute(session,
          "CALL system.upgrade_table(table => 'events', format_version => 3)");
        assert.equal(await version(), 3);
        await execute(session, "INSERT INTO events VALUES (3, 'c')");
        assert.deepEqual(
          await rows(session, 'SELECT COUNT(*), MAX(id) FROM events'),
          [[3n, 3n]],
        );
        // The first v3 commit assigns row IDs to the two pre-upgrade rows as
        // well as the new one, so lineage covers the whole table.
        const { metadata } = await strict.loadTableMetadata(id);
        assert.equal(metadata['next-row-id'], 3n);
      },
    );

    await t.test(
      '118 a Lakekeeper view keeps its versions; SQL expands it by hand',
      async (t) => {
        const namespace = uniqueNamespace('views');
        await catalog.createNamespace(namespace);
        const session = sqlSession([['lk', catalog, namespace]]);
        await execute(session,
          'CREATE TABLE orders (order_id BIGINT, status STRING, ' +
            "total DECIMAL(12,2)) TBLPROPERTIES ('format-version' = '2')");
        await execute(session,
          "INSERT INTO orders VALUES (1, 'paid', 5.00), (2, 'void', 9.00), " +
            "(3, 'paid', 12.50)");
        const view = { namespace, name: 'paid_orders' };
        const definition = (sql) => ({
          schema: {
            type: 'struct', 'schema-id': 0,
            fields: [
              { id: 1, name: 'order_id', required: false, type: 'long' },
              { id: 2, name: 'total', required: false, type: 'decimal(12,2)' },
            ],
          },
          representations: [{ type: 'sql', sql, dialect: 'spark' }],
          defaultNamespace: namespace,
        });
        await catalog.createView(view, definition(
          "SELECT order_id, total FROM orders WHERE status = 'paid'"));
        await catalog.replaceView(view, definition(
          "SELECT order_id, total FROM orders WHERE status = 'paid' " +
            'AND total > 10'));
        const expand = async () => {
          const { metadata } = await catalog.loadView(view);
          const current = metadata.versions.find((version) =>
            version['version-id'] === metadata['current-version-id']);
          const [{ sql }] = current.representations;
          return rows(session, `${sql} ORDER BY order_id`);
        };
        assert.deepEqual(await expand(), [[3n, '12.50']]);
        await catalog.rollbackView(view, 1);
        assert.deepEqual(await expand(), [[1n, '5.00'], [3n, '12.50']]);
        assert.deepEqual(
          (await catalog.listViews(namespace)).map(({ name }) => name),
          ['paid_orders'],
        );

        await t.test(
          '118b SQL selects from a REST catalog view',
          async () => {
            assert.deepEqual(
              await rows(session,
                'SELECT * FROM paid_orders ORDER BY order_id'),
              [[1n, '5.00'], [3n, '12.50']],
            );
          },
        );
        await t.test(
          '118c SQL creates a view in a REST catalog',
          async () => {
            await execute(session,
              'CREATE VIEW big_orders AS SELECT * FROM orders WHERE total > 9');
            assert.ok(await catalog.viewExists(
              { namespace, name: 'big_orders' }));
          },
        );
      },
    );

    await t.test(
      '119 a Kafka sink lands exactly once in Lakekeeper over remote signing',
      async () => {
        const namespace = uniqueNamespace('kafka');
        await catalog.createNamespace(namespace);
        const id = { namespace, name: 'payments' };
        await catalog.createTable(id, bronzeSchema([
          { name: 'payment_id', required: true, type: 'long' },
          { name: 'cents', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('payments', 'payments-2026', 3);
        const map = withEnvelope((record) => ({
          payment_id: BigInt(record.value.id),
          cents: BigInt(record.value.cents),
        }));
        const produce = (count, start) => topic.burst(count, (index) => ({
          id: start + index, cents: (start + index) * 3,
        }));
        const leader = icebergSink(catalog, id, topic.source(), map,
          { writerEpoch: 5n }).sink;
        await leader.processBatch(produce(9, 0));
        const replay = await icebergSink(await connect({ signing: false }), id,
          topic.source(), map, { writerEpoch: 5n }).sink
          .processBatch([...topic.log, ...produce(3, 9)]);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 3);
        assert.deepEqual(offsetPairs(replay.safeOffsets),
          [[0, 4n], [1, 4n], [2, 4n]]);
        const zombie = icebergSink(catalog, id, topic.source(), map,
          { writerEpoch: 4n }).sink;
        await rejectsWithCode(zombie.processBatch(produce(3, 12)),
          'WRITER_FENCED');
        const session = sqlSession([['lk', catalog, namespace]]);
        assert.deepEqual(
          await rows(session,
            'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset), ' +
              'SUM(cents) FROM payments'),
          [[12n, 12n, BigInt(3 * (11 * 12) / 2)]],
        );
        assert.deepEqual(
          await rows(session,
            "SELECT summary['kafka.lakehouse-ts.commit-id'] FROM " +
              'payments.snapshots ORDER BY committed_at'),
          [['payments|payments-2026|0:0-2,1:0-2,2:0-2'],
            ['payments|payments-2026|0:0-3,1:0-3,2:0-3']],
        );
      },
    );

    await t.test(
      '120 a metadata poller sees each change and loses the table on rename',
      async (t) => {
        const [home] = uniqueNamespace('poll');
        const archive = `${home}_archive`;
        await catalog.createNamespace([home]);
        await catalog.createNamespace([archive]);
        const id = { namespace: [home], name: 'dim_product' };
        await catalog.createTable(id, idSchema, { formatVersion: 2 });
        const first = await catalog.loadTableMetadata(id);
        assert.match(first.etag ?? '', /^W\/"/u);
        await catalog.append(id, [{ id: 1n, label: 'widget' }]);
        const changed = await catalog.loadTableMetadataIfChanged(id,
          first.etag);
        assert.ok(changed, 'a commit must be visible to the poller');
        assert.notEqual(changed.etag, first.etag);
        assert.notEqual(changed.metadataLocation, first.metadataLocation);

        await t.test(
          '120b an unchanged table answers the poller with 304',
          {
            todo: 'Lakekeeper 0.15.1 sends weak ETags but answers a matching ' +
              'If-None-Match with 200 and the full metadata',
          },
          async () => {
            assert.equal(
              await catalog.loadTableMetadataIfChanged(id, changed.etag),
              undefined,
            );
          },
        );

        const session = sqlSession([['lk', catalog, [home]]]);
        assert.deepEqual(
          await rows(session, 'SELECT COUNT(*) FROM dim_product'),
          [[1n]]);
        const moved = { namespace: [archive], name: 'dim_product_v1' };
        await catalog.renameTable(id, moved);
        await assert.rejects(
          catalog.loadTableMetadataIfChanged(id, changed.etag));
        await assert.rejects(rows(session, 'SELECT COUNT(*) FROM dim_product'));
        const after = await catalog.loadTableMetadata(moved);
        assert.equal(after.metadata['table-uuid'],
          changed.metadata['table-uuid']);
        assert.deepEqual(
          await rows(sqlSession([['lk', catalog, [archive]]]),
            'SELECT id, label FROM dim_product_v1'),
          [[1n, 'widget']],
        );
      },
    );
  },
);
