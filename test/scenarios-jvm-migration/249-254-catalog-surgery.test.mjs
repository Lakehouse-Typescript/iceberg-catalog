import assert from 'node:assert/strict';
import { cp, readFile, writeFile } from 'node:fs/promises';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import {
  Topic,
  bronzeSchema,
  exists,
  filesUnder,
  head,
  icebergSink,
  metadataOf,
  pointer,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

// Things engineers do to a catalog behind its back once they learn that an
// Iceberg table is "just a pointer to a JSON file": clone by re-registering,
// edit metadata by hand, move tables with unregister/register, swap tables
// by rename, undrop, and keep pipeline state in table properties.
test(
  '249-254 catalog surgery engineers do behind the catalog\'s back',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['surgery'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const register = (name, location, overwrite = false) =>
      lake.rest('POST', '/v1/namespaces/surgery/register', {
        name, 'metadata-location': location, ...(overwrite && { overwrite }),
      });
    const dataFiles = async (name) => (await lake.rows(
      `SELECT file_path FROM ${name}.files ORDER BY file_path`, sql,
    )).map(([path]) => path);

    await t.test(
      '249 zero-copy clones are refused; a CTAS copy is independent',
      async () => {
        await lake.execute(
          'CREATE TABLE surgery.orders (id BIGINT, amount INT)', sql,
        );
        await lake.execute('INSERT INTO orders VALUES (1, 10), (2, 20)', sql);
        const id = table('orders');
        const loaded = await catalog.loadTableMetadata(id);

        // A second name for the same metadata would let either table's
        // purge or orphan cleanup delete the other's files.
        let response = await register('orders_clone', loaded.metadataLocation);
        assert.equal(response.status, 400);
        assert.match(response.body.error.message,
          /overlaps another catalog table/u);

        // `cp -r` keeps absolute paths to the original files.
        const source = loaded.metadata.location;
        const copy = `${source}_copy`;
        await cp(fileURLToPath(source), fileURLToPath(copy),
          { recursive: true });
        const copied =
          `${copy}/metadata/${loaded.metadataLocation.split('/').pop()}`;
        response = await register('orders_copy', copied);
        assert.equal(response.status, 403);
        // Editing the location leaves the manifests pointing at the source.
        const edited = parseIcebergJson(
          await readFile(fileURLToPath(copied), 'utf8'),
        );
        edited.location = copy;
        const editedLocation = `${copy}/metadata/00001-hand.metadata.json`;
        await writeFile(fileURLToPath(editedLocation),
          stringifyIcebergJson(edited));
        response = await register('orders_copy', editedLocation);
        assert.equal(response.status, 403);
        assert.match(response.body.error.message,
          /outside its table location/u);
        assert.equal(await pointer(catalog, id), loaded.metadataLocation);
        const listed = await lake.rest('GET', '/v1/namespaces/surgery/tables');
        assert.deepEqual(listed.body.identifiers.map(({ name }) => name),
          ['orders']);

        // `table-orders_copy` shares a string prefix with `table-orders`.
        // Orphan cleanup must compare path segments, not prefixes.
        const copyFiles = await filesUnder(copy);
        await lake.execute(
          "CALL system.remove_orphan_files(table => 'surgery.orders', " +
            'older_than => CURRENT_TIMESTAMP)',
          sql,
        );
        for (const path of copyFiles) {
          assert.ok(await exists(path), `orphan cleanup deleted ${path}`);
        }

        // The sanctioned copy owns its own files.
        await lake.execute(
          'CREATE TABLE surgery.orders_ctas AS SELECT * FROM orders', sql,
        );
        const originalFiles = await dataFiles('orders');
        const ctasFiles = await dataFiles('orders_ctas');
        assert.equal(
          ctasFiles.filter((path) => originalFiles.includes(path)).length, 0,
        );
        response = await lake.rest('DELETE',
          '/v1/namespaces/surgery/tables/orders_ctas?purgeRequested=true');
        assert.equal(response.status, 204);
        for (const path of originalFiles) {
          assert.ok(await exists(path), `purging the copy deleted ${path}`);
        }
        assert.deepEqual(await lake.rows('SELECT * FROM orders ORDER BY id',
          sql), [[1n, 10], [2n, 20]]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '250 hand-edited metadata.json is validated before it is registered',
      async () => {
        const id = table('orders');
        const loaded = await catalog.loadTableMetadata(id);
        const original = parseIcebergJson(
          await readFile(fileURLToPath(loaded.metadataLocation), 'utf8'),
        );
        const directory = loaded.metadataLocation.replace(/[^/]+$/u, '');
        const handEdit = async (name, edit) => {
          const metadata = structuredClone(original);
          edit(metadata);
          const location = `${directory}00099-${name}.metadata.json`;
          await writeFile(fileURLToPath(location),
            stringifyIcebergJson(metadata));
          return location;
        };
        const broken = [
          ['missing-current', (metadata) => {
            metadata['current-snapshot-id'] = 123n;
          }, 400, /Missing current snapshot 123/u],
          ['low-column-id', (metadata) => {
            metadata['last-column-id'] = 1;
          }, 400, /exceeds last-column-id/u],
          ['sequence-regress', (metadata) => {
            metadata['last-sequence-number'] = 0n;
          }, 400, /sequence-number/u],
          ['duplicate-field', (metadata) => {
            metadata.schemas[0].fields[1].id = 1;
          }, 400, /duplicate field ID 1/u],
          ['missing-spec', (metadata) => {
            metadata['default-spec-id'] = 7;
          }, 400, /partition spec/u],
          ['missing-schema', (metadata) => {
            metadata['current-schema-id'] = 9;
          }, 400, /Missing schema 9/u],
          ['dangling-ref', (metadata) => {
            metadata.refs = { main: { 'snapshot-id': 999n, type: 'branch' } };
          }, 400, /missing snapshot 999/u],
          ['escaped-location', (metadata) => {
            metadata.location = 'file:///etc';
          }, 403, /inside the configured warehouse/u],
          ['downgrade-v1', (metadata) => {
            metadata['format-version'] = 1;
          }, 400, undefined],
        ];
        for (const [name, edit, status, message] of broken) {
          const location = await handEdit(name, edit);
          const response = await register('orders', location, true);
          assert.equal(response.status, status, name);
          if (message) {
            assert.match(response.body.error.message, message, name);
          }
          assert.equal(await pointer(catalog, id), loaded.metadataLocation,
            `${name} moved the table`);
        }
        assert.deepEqual(await lake.rows('SELECT * FROM orders ORDER BY id',
          sql), [[1n, 10], [2n, 20]]);

        // A careful edit is accepted and becomes part of the history.
        const fixed = await handEdit('owner', (metadata) => {
          metadata.properties = { ...metadata.properties, owner: 'payments' };
        });
        const response = await register('orders', fixed, true);
        assert.equal(response.status, 200);
        assert.equal((await metadataOf(catalog, id)).properties.owner,
          'payments');
        await lake.execute('INSERT INTO orders VALUES (3, 30)', sql);
        const after = await metadataOf(catalog, id);
        assert.ok(after['metadata-log'].some(
          (entry) => entry['metadata-file'] === fixed,
        ), 'the hand-edited file is missing from metadata-log');
        assert.equal(after.properties.owner, 'payments');
        assert.equal(BigInt(after['last-sequence-number']),
          BigInt(original['last-sequence-number']) + 1n);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '251 unregister and register cannot smuggle a table across namespaces',
      async () => {
        await catalog.createNamespace(['staging']);
        await catalog.createNamespace(['prod']);
        const staging = { namespace: ['staging'], name: 'clicks' };
        await catalog.createTable(staging, bronzeSchema([
          { name: 'value', required: false, type: 'string' },
        ]));
        const topic = new Topic('clicks', 'clicks-v1', 2);
        const mapRecord = withEnvelope((record) => ({ value: record.value }));
        const first = icebergSink(catalog, staging, topic.source(), mapRecord);
        await first.sink.processBatch(topic.burst(4, (index) => `a${index}`));
        const replayed = topic.burst(4, (index) => `b${index}`);
        await first.sink.processBatch(replayed);
        const before = await catalog.loadTableMetadata(staging);

        const unregistered = await catalog.unregisterTable(staging);
        assert.equal(unregistered.metadataLocation, before.metadataLocation);
        assert.equal((await lake.rest('GET',
          '/v1/namespaces/staging/tables/clicks')).status, 404);

        // Table locations stay inside their namespace, as with Polaris'
        // default. Registering the staging files under prod is refused, and
        // so is pointing prod's location at staging's directory.
        let response = await lake.rest('POST', '/v1/namespaces/prod/register',
          {
            name: 'clicks',
            'metadata-location': unregistered.metadataLocation,
          });
        assert.equal(response.status, 403);
        assert.match(response.body.error.message,
          /inside their namespace location/u);
        const stagingDirectory = before.metadata.location
          .replace(/\/table-clicks$/u, '');
        response = await lake.rest('POST', '/v1/namespaces/prod/properties',
          { updates: { location: stagingDirectory } });
        assert.equal(response.status, 400);
        assert.match(response.body.error.message, /cannot overlap/u);
        response = await lake.rest('POST', '/v1/namespaces', {
          namespace: ['prod_alias'], properties: { location: stagingDirectory },
        });
        assert.equal(response.status, 400);

        // The unregistered pointer goes back where it came from, intact.
        await catalog.registerTable(staging, unregistered.metadataLocation);
        const after = await catalog.loadTableMetadata(staging);
        assert.equal(after.metadata['table-uuid'],
          before.metadata['table-uuid']);
        assert.deepEqual(
          after.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
          before.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
        );

        // The Kafka checkpoint lives in the table: a redelivered batch is
        // skipped and the next one lands exactly once.
        const second = icebergSink(catalog, staging, topic.source(),
          mapRecord);
        await second.sink.processBatch(replayed);
        assert.equal(await head(catalog, staging),
          after.metadata['current-snapshot-id']);
        await second.sink.processBatch(topic.burst(4, (index) => `c${index}`));
        assert.deepEqual(await lake.rows(
          'SELECT COUNT(*), COUNT(DISTINCT kafka_partition * 1000 + ' +
            'kafka_offset) FROM staging.clicks',
          sql,
        ), [[12n, 12n]]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '252 a blue/green swap by rename fences writers that loaded blue',
      async () => {
        await lake.execute(
          'CREATE TABLE surgery.invoices (id BIGINT, total INT)', sql,
        );
        await lake.execute('INSERT INTO invoices VALUES (1, 100)', sql);
        await lake.execute(
          'CREATE VIEW surgery.open_invoices AS ' +
            'SELECT id, total FROM invoices',
          sql,
        );
        await lake.execute(
          'CREATE TABLE surgery.invoices_next (id BIGINT, total INT)', sql,
        );
        await lake.execute(
          'INSERT INTO invoices_next VALUES (1, 100), (2, 200)', sql,
        );
        const blue = await catalog.loadTableMetadata(table('invoices'));
        const loaded = await lake.rest('GET',
          '/v1/namespaces/surgery/tables/invoices');
        const etag = loaded.headers.get('etag');
        assert.ok(etag, 'table loads carry an ETag');

        await catalog.renameTable(table('invoices'), table('invoices_blue'));
        await catalog.renameTable(table('invoices_next'), table('invoices'));

        // A reader revalidating its cache gets the green table, not a 304.
        const revalidated = await lake.rest('GET',
          '/v1/namespaces/surgery/tables/invoices', undefined,
          { headers: { 'if-none-match': etag } });
        assert.equal(revalidated.status, 200);
        assert.notEqual(revalidated.body.metadata['table-uuid'],
          blue.metadata['table-uuid']);

        // A Spark job that loaded blue before the swap must not commit to
        // green, whichever requirement its commit carries.
        const update = [{
          action: 'set-properties', updates: { writer: 'stale-job' },
        }];
        const stale = [
          [{ type: 'assert-table-uuid', uuid: blue.metadata['table-uuid'] }],
          [{
            type: 'assert-ref-snapshot-id', ref: 'main',
            'snapshot-id': blue.metadata['current-snapshot-id'],
          }],
        ];
        for (const requirements of stale) {
          const response = await lake.rest('POST',
            '/v1/namespaces/surgery/tables/invoices',
            { requirements, updates: update });
          assert.equal(response.status, 409, requirements[0].type);
        }
        const transaction = await lake.rest('POST', '/v1/transactions/commit', {
          'table-changes': [{
            identifier: table('invoices'),
            requirements: stale[0],
            updates: update,
          }],
        });
        assert.equal(transaction.status, 409);
        assert.equal(
          (await metadataOf(catalog, table('invoices'))).properties.writer,
          undefined,
        );

        // Views bind by name, as in Spark.
        assert.deepEqual(
          await lake.rows('SELECT * FROM open_invoices ORDER BY id', sql),
          [[1n, 100], [2n, 200]],
        );
        assert.deepEqual(await lake.rows('SELECT * FROM invoices_blue', sql),
          [[1n, 100]]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '253 undrop registers a dropped table beside its replacement',
      async () => {
        await lake.execute('CREATE TABLE surgery.ledger (id BIGINT)', sql);
        await lake.execute('INSERT INTO ledger VALUES (1), (2)', sql);
        const dropped = await catalog.loadTableMetadata(table('ledger'));
        // Dropped without PURGE: the files stay, the name is free.
        await lake.execute('DROP TABLE ledger', sql);
        await lake.execute('CREATE TABLE surgery.ledger (id BIGINT)', sql);
        await lake.execute('INSERT INTO ledger VALUES (9)', sql);
        const fresh = await catalog.loadTableMetadata(table('ledger'));
        assert.notEqual(fresh.metadata.location, dropped.metadata.location);

        let response = await register('ledger', dropped.metadataLocation);
        assert.equal(response.status, 409);
        response = await register('ledger_restored',
          dropped.metadataLocation);
        assert.equal(response.status, 200);
        const restored = await catalog.loadTableMetadata(
          table('ledger_restored'),
        );
        const ids = ({ metadata }) =>
          metadata.snapshots.map((snapshot) => snapshot['snapshot-id']);
        assert.deepEqual(ids(restored), ids(dropped));

        // Orphan cleanup on either table leaves the other's files alone,
        // even where one location is a string prefix of the other.
        const kept = [
          ...await dataFiles('ledger'),
          ...await dataFiles('ledger_restored'),
        ];
        for (const name of ['ledger', 'ledger_restored']) {
          await lake.execute(
            'CALL system.remove_orphan_files(table => ' +
              `'surgery.${name}', older_than => CURRENT_TIMESTAMP)`,
            sql,
          );
        }
        for (const path of kept) {
          assert.ok(await exists(path), `orphan cleanup deleted ${path}`);
        }
        assert.deepEqual(
          await lake.rows('SELECT * FROM ledger_restored ORDER BY id', sql),
          [[1n], [2n]],
        );

        response = await lake.rest('DELETE',
          '/v1/namespaces/surgery/tables/ledger_restored?purgeRequested=true');
        assert.equal(response.status, 204);
        assert.deepEqual(await lake.rows('SELECT * FROM ledger', sql), [[9n]]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '254 pipeline watermarks in table properties need retries: 0',
      async () => {
        const create = (name) => lake.execute(
          `CREATE TABLE surgery.${name} (slot INT, owner STRING) ` +
            "TBLPROPERTIES ('pipeline.watermark'='0')",
          sql,
        );
        // Each job processes the slot after the watermark, then moves the
        // watermark in the same commit.
        const job = (id, name, options = {}, gate = async () => {}) => {
          let calls = 0;
          return catalog.transaction(id, async (transaction) => {
            calls += 1;
            const next = Number(
              transaction.table.metadata.properties['pipeline.watermark'],
            ) + 1;
            await gate();
            await transaction.append([{ slot: next, owner: name }]);
            transaction.updateProperties({
              'pipeline.watermark': String(next),
            });
          }, options).then(() => calls);
        };

        // The trap: on a conflict the client replays the staged append and
        // property onto the new head. It does not run the callback again, so
        // a watermark read inside the callback is stale.
        await create('slots');
        const slots = table('slots');
        let arrived = 0;
        let release;
        const bothRead = new Promise((resolve) => {
          release = resolve;
        });
        const gate = async () => {
          arrived += 1;
          if (arrived === 2) {
            release();
          }
          await bothRead;
        };
        const calls = await Promise.all([
          job(slots, 'a', {}, gate), job(slots, 'b', {}, gate),
        ]);
        assert.deepEqual(calls, [1, 1]);
        assert.deepEqual(
          await lake.rows('SELECT slot, COUNT(*) FROM slots GROUP BY slot',
            sql),
          [[1, 2n]],
          'both jobs processed slot 1',
        );
        assert.equal((await metadataOf(catalog, slots))
          .properties['pipeline.watermark'], '1');

        // The fix: no automatic replay. A losing job re-reads the
        // watermark and processes the next slot.
        await create('slots_safe');
        const safe = table('slots_safe');
        const conflicts = [];
        const safeJob = async (name) => {
          for (;;) {
            try {
              return await job(safe, name, { retries: 0 });
            } catch (error) {
              if (!/409|conflict|CommitFailed|changed/iu.test(
                `${error.status} ${error.name} ${error.code} ${error.message}`,
              )) {
                throw error;
              }
              conflicts.push(name);
            }
          }
        };
        await Promise.all(['a', 'b', 'c', 'd', 'e', 'f'].map(safeJob));
        assert.ok(conflicts.length > 0, 'the jobs never raced');
        assert.deepEqual(
          await lake.rows(
            'SELECT slot, COUNT(*) FROM slots_safe GROUP BY slot ORDER BY slot',
            sql,
          ),
          [1, 2, 3, 4, 5, 6].map((slot) => [slot, 1n]),
        );
        assert.equal((await metadataOf(catalog, safe))
          .properties['pipeline.watermark'], '6');
        lake.assertNoServerErrors();
      },
    );
  },
);
