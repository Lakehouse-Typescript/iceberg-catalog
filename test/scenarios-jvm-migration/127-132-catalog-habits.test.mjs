import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  exists,
  filesUnder,
  icebergSink,
  namespacePath,
  pointer,
  sinkErrors,
  startLakehouse,
  startTwoWarehouses,
  withEnvelope,
} from './migration.mjs';

const idSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

test(
  '127-132 Polaris and Lakekeeper habits against iceberg-catalog',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();

    await t.test(
      '127 Spark, PyIceberg, and Polaris client bootstrap probes',
      async (t) => {
        // A Polaris client asks for a token before anything else.
        const anonymous = await fetch(`${lake.base}/v1/oauth/tokens`, {
          method: 'POST',
          headers: { 'content-type': 'application/x-www-form-urlencoded' },
          body: 'grant_type=client_credentials&client_id=root&' +
            'client_secret=s3cr3t&scope=PRINCIPAL_ROLE:ALL',
        });
        assert.equal(anonymous.status, 401);
        assert.match(anonymous.headers.get('www-authenticate') ?? '',
          /^Bearer /u);
        assert.equal((await anonymous.json()).error.type,
          'NotAuthorizedException');
        // With a static bearer token the deprecated route is simply absent.
        const tokenRoute = await lake.rest('POST', '/v1/oauth/tokens', {});
        assert.equal(tokenRoute.status, 404);
        assert.equal(tokenRoute.body.error.type, 'NotFoundException');

        const config = await lake.rest('GET', '/v1/config');
        assert.equal(config.status, 200);
        assert.equal(config.body.defaults['namespace-separator'], '%1F');
        assert.ok(config.body.endpoints.includes(
          'POST /v1/{prefix}/transactions/commit',
        ));

        // A two-warehouse deployment, as Polaris catalogs or Lakekeeper
        // warehouses would be set up.
        const platform = await startTwoWarehouses(t);
        const selected = await platform.rest('GET', '/v1/config');
        assert.equal(selected.body.overrides.prefix, 'analytics');
        const finance = await platform.rest(
          'GET', '/v1/config?warehouse=finance',
        );
        assert.equal(finance.body.overrides.prefix, 'finance');
        for (const [query, status] of [
          ['?warehouse=fiance', 400],
          ['?warehouse=finance&warehouse=analytics', 400],
          ['?warehouse=..', 400],
        ]) {
          const response = await platform.rest('GET', `/v1/config${query}`);
          assert.equal(response.status, status, query);
          assert.equal(response.body.error.type, 'BadRequestException');
        }
        const typo = await platform.rest(
          'POST', '/v1/fiance/namespaces', { namespace: ['ledger'] },
        );
        assert.ok(typo.status >= 400 && typo.status < 500, typo.status);
        platform.assertNoServerErrors();

        const financeClient = await platform.connect({ warehouse: 'finance' });
        const analyticsClient = await platform.connect();
        await financeClient.createNamespace(['ledger']);
        await financeClient.createTable(
          { namespace: ['ledger'], name: 'entries' }, idSchema,
        );
        assert.deepEqual(await financeClient.listTables(['ledger']),
          [{ namespace: ['ledger'], name: 'entries' }]);
        assert.equal(await analyticsClient.namespaceExists(['ledger']), false);
        await assert.rejects(platform.connect({ warehouse: 'fiance' }));

        // Spark always sends this header; a server without vending must
        // still serve the table and must not invent credentials.
        await catalog.createNamespace(['bootstrap']);
        await catalog.createTable(
          { namespace: ['bootstrap'], name: 'probe' }, idSchema,
        );
        const vended = await lake.rest(
          'GET', '/v1/namespaces/bootstrap/tables/probe', undefined,
          { headers: { 'x-iceberg-access-delegation': 'vended-credentials' } },
        );
        assert.equal(vended.status, 200);
        assert.equal(vended.body['storage-credentials'], undefined);
        const refsOnly = await lake.rest(
          'GET', '/v1/namespaces/bootstrap/tables/probe?snapshots=refs',
        );
        assert.equal(refsOnly.status, 200);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '128 register with overwrite rewinds a table and its Kafka checkpoint',
      async () => {
        const namespace = ['adoption'];
        const sql = { namespace };
        const id = { namespace, name: 'payments_bronze' };
        await catalog.createNamespace(namespace);
        await catalog.createTable(id, bronzeSchema([
          { name: 'payment_id', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        const topic = new Topic('payments', 'payments-prod-1', 2);
        const map = withEnvelope((record) => ({ payment_id: record.value }));
        const { sink } = icebergSink(catalog, id, topic.source(), map);
        const pointers = [];
        for (let batch = 0; batch < 3; batch += 1) {
          await sink.processBatch(topic.burst(4, (index) =>
            `pay-${batch}-${index}`));
          pointers.push(await pointer(catalog, id));
        }
        const register = (body, path = 'adoption') => lake.rest(
          'POST', `/v1/namespaces/${path}/register`,
          { name: 'payments_bronze', ...body },
        );
        // Lakekeeper/Polaris habits that must be refused.
        const plain = await register({ 'metadata-location': pointers[1] });
        assert.equal(plain.status, 409);
        assert.equal(plain.body.error.type, 'AlreadyExistsException');
        const stringFlag = await register({
          'metadata-location': pointers[1], overwrite: 'true',
        });
        assert.equal(stringFlag.status, 400);
        assert.equal(stringFlag.body.error.message,
          'overwrite must be a boolean');
        const alias = await lake.rest('POST',
          '/v1/namespaces/adoption/register',
          { name: 'payments_alias', 'metadata-location': pointers[2] });
        assert.equal(alias.status, 400);
        await catalog.createNamespace(['elsewhere']);
        const moved = await register(
          { 'metadata-location': pointers[2], overwrite: true }, 'elsewhere',
        );
        assert.equal(moved.status, 403);
        assert.equal(await pointer(catalog, id), pointers[2]);

        // The migration script re-points the table at the old catalog's
        // stale pointer: one batch of history disappears.
        const rewound = await register({
          'metadata-location': pointers[1], overwrite: true,
        });
        assert.equal(rewound.status, 200);
        assert.equal(await pointer(catalog, id), pointers[1]);
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM payments_bronze', sql),
          [[8n]],
        );
        // The checkpoint travels with the metadata, so a full replay lands
        // exactly the lost batch and nothing else.
        const replay = await icebergSink(catalog, id, topic.source(), map)
          .sink.processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 4);
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT payment_id), ' +
              'COUNT(DISTINCT kafka_partition * 100 + kafka_offset) ' +
              'FROM payments_bronze',
            sql,
          ),
          [[12n, 12n, 12n]],
        );
        const forward = await register({
          'metadata-location': pointers[2], overwrite: true,
        });
        assert.equal(forward.status, 200);
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM payments_bronze', sql),
          [[12n]],
        );
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '129 DROP TABLE habits: keep files, purge, and register back',
      async (t) => {
        const namespace = ['drops'];
        const sql = { namespace };
        await catalog.createNamespace(namespace);
        const table = (name) => ({ namespace, name });
        const seed = async (name) => {
          await lake.execute(`CREATE TABLE drops.${name} (id BIGINT)`, sql);
          await lake.execute(`INSERT INTO ${name} VALUES (1), (2), (3)`, sql);
          const metadata = await catalog.loadTableMetadata(table(name));
          return {
            location: metadata.metadata.location,
            metadataLocation: metadata.metadataLocation,
          };
        };

        // Spark's REST catalog drops without purge by default.
        const kept = await seed('kept');
        const keptFiles = await filesUnder(kept.location);
        const dropped = await lake.rest(
          'DELETE', '/v1/namespaces/drops/tables/kept',
        );
        assert.equal(dropped.status, 204);
        assert.equal(await catalog.tableExists(table('kept')), false);
        assert.deepEqual(await filesUnder(kept.location), keptFiles);
        // Iceberg Java's register_table puts it back from the files.
        await catalog.registerTable(table('kept'), kept.metadataLocation);
        assert.deepEqual(await lake.rows('SELECT SUM(id) FROM kept', sql),
          [[6n]]);

        // gc.enabled=false wins over a purge request: the name goes away
        // but no file is deleted, as Spark's purge guard intends.
        const shared = await seed('shared');
        await lake.execute(
          "ALTER TABLE shared SET TBLPROPERTIES ('gc.enabled'='false')", sql,
        );
        const sharedFiles = await filesUnder(shared.location);
        const guarded = await lake.rest(
          'DELETE', '/v1/namespaces/drops/tables/shared?purgeRequested=true',
        );
        assert.equal(guarded.status, 204);
        for (const file of sharedFiles) {
          assert.equal(await exists(file), true, `purged ${file}`);
        }

        const purged = await seed('purged');
        const purgedFiles = await filesUnder(purged.location);
        const purge = await lake.rest(
          'DELETE', '/v1/namespaces/drops/tables/purged?purgeRequested=true',
        );
        assert.equal(purge.status, 204);
        for (const file of purgedFiles) {
          assert.equal(await exists(file), false, `kept ${file}`);
        }
        await assert.rejects(
          catalog.registerTable(table('purged'), purged.metadataLocation),
        );
        lake.assertNoServerErrors();

        await t.test(
          '129b SQL DROP TABLE either drops the table or refuses with 4xx',
          async () => {
            await seed('spark_drop');
            const response = await lake.sqlRequest(
              'DROP TABLE IF EXISTS drops.spark_drop', {
                ...sql, mode: 'execute',
              },
            );
            await response.body?.cancel();
            lake.takeServerErrors();
            assert.equal(response.status, 200,
              `DROP TABLE answered ${response.status}`);
            const missing = await lake.sqlFailure(
              'SELECT * FROM spark_drop', sql,
            );
            assert.equal(missing.status, 404);
          },
        );
      },
    );

    await t.test(
      '130 branch and tag lifecycle in SQL, with a sink on a branch',
      async () => {
        const namespace = ['refs'];
        const sql = { namespace };
        const id = { namespace, name: 'inventory' };
        await catalog.createNamespace(namespace);
        await catalog.createTable(id, bronzeSchema([
          { name: 'sku', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        await catalog.append(id, [{
          topic_identity: 'backfill', kafka_partition: 0, kafka_offset: 0n,
          sku: 'legacy',
        }]);
        await lake.execute('ALTER TABLE inventory CREATE BRANCH staging', sql);
        await lake.execute('ALTER TABLE inventory CREATE TAG before_wap', sql);
        const topic = new Topic('inventory', 'inventory-1', 2);
        const map = withEnvelope((record) => ({ sku: record.value }));
        // Flink's write.wap habit: the stream lands on a staging branch.
        const staged = () => icebergSink(catalog, id, topic.source(), map, {
          branch: 'staging', initialization: 'allow-existing',
        }).sink;
        await staged().processBatch(topic.burst(4, (index) => `sku-${index}`));
        const count = async (version) => (await lake.rows(
          `SELECT COUNT(*) FROM inventory VERSION AS OF '${version}'`, sql,
        ))[0][0];
        assert.equal(await count('staging'), 5n);
        assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM inventory',
          sql), [[1n]]);

        const before = await pointer(catalog, id);
        await lake.execute('ALTER TABLE inventory DROP TAG IF EXISTS nope',
          sql);
        assert.equal(await pointer(catalog, id), before);
        for (const statement of [
          'ALTER TABLE inventory DROP TAG nope',
          'ALTER TABLE inventory DROP BRANCH main',
          'ALTER TABLE inventory DROP TAG staging',
          'ALTER TABLE inventory DROP BRANCH before_wap',
        ]) {
          const { status } = await lake.sqlFailure(statement, {
            ...sql, mode: 'execute',
          });
          assert.equal(status, 400, statement);
        }
        assert.equal(await pointer(catalog, id), before);

        // Someone drops the staging branch under the running stream.
        await lake.execute('ALTER TABLE inventory DROP BRANCH staging', sql);
        const sink = staged();
        await assert.rejects(
          sink.processBatch(topic.burst(2, (index) => `late-${index}`)),
          (error) => {
            assert.match(String(sinkErrors(error)), /Unknown branch staging/u);
            return true;
          },
        );
        assert.deepEqual(
          (await lake.rows('SELECT name FROM inventory.refs', sql)).sort(),
          [['before_wap'], ['main']],
        );
        // Rebuild staging from main; the stream re-lands everything.
        await lake.execute('ALTER TABLE inventory CREATE BRANCH staging', sql);
        await staged().processBatch(topic.log);
        // Records written to the dropped branch must land again on the
        // rebuilt one; no checkpoint may outlive its branch.
        assert.equal(await count('staging'), 7n,
          'a checkpoint from the dropped staging branch skipped records');
        await lake.execute(
          "CALL system.fast_forward('refs.inventory', 'main', 'staging')",
          sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT COUNT(*), COUNT(DISTINCT sku) FROM inventory', sql,
          ),
          [[7n, 7n]],
        );
        await lake.execute('ALTER TABLE inventory DROP TAG before_wap', sql);
        assert.equal(await count('main'), 7n);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '131 Polaris-style nested namespaces from SQL and REST',
      async () => {
        await lake.execute('CREATE NAMESPACE finance');
        await lake.execute('CREATE NAMESPACE finance.ap');
        await lake.execute('CREATE NAMESPACE IF NOT EXISTS finance.ap');
        await lake.execute('CREATE NAMESPACE finance.ar');
        const ap = { namespace: ['finance', 'ap'] };
        await lake.execute(
          'CREATE TABLE finance.ap.invoices (invoice_id BIGINT, ' +
            'vendor STRING, amount DECIMAL(12,2))',
          ap,
        );
        await lake.execute(
          'CREATE TABLE finance.ar.receipts (invoice_id BIGINT, ' +
            'paid DECIMAL(12,2))',
          ap,
        );
        await lake.execute(
          "INSERT INTO invoices VALUES (1, 'acme', 100.00), " +
            "(2, 'globex', 50.00)",
          ap,
        );
        await lake.execute(
          'INSERT INTO finance.ar.receipts VALUES (1, 60.00), (1, 40.00)',
          ap,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT i.vendor, i.amount - COALESCE(SUM(r.paid), 0) ' +
              'FROM finance.ap.invoices i LEFT JOIN finance.ar.receipts r ' +
              'ON i.invoice_id = r.invoice_id ' +
              'GROUP BY i.vendor, i.amount ORDER BY i.vendor',
            ap,
          ),
          [['acme', '0.00'], ['globex', '50.00']],
        );
        assert.deepEqual(await lake.rows('SHOW TABLES IN finance.ap', ap),
          [['finance.ap', 'invoices']]);
        assert.deepEqual(
          (await lake.rest('GET', '/v1/namespaces?parent=finance')).body
            .namespaces.sort(),
          [['finance', 'ap'], ['finance', 'ar']],
        );
        // Polaris accepts a dot inside one level; this catalog refuses it.
        const dotted = await lake.rest('POST', '/v1/namespaces',
          { namespace: ['finance.tax'] });
        assert.equal(dotted.status, 400);

        const path = namespacePath(['finance', 'ap']);
        const update = await lake.rest(
          'POST', `/v1/namespaces/${path}/properties`,
          { removals: ['owner', 'missing'], updates: { owner: 'ap-team' } },
        );
        // The REST spec answers a key in both lists with 422.
        assert.equal(update.status, 422);
        const properties = await lake.rest(
          'POST', `/v1/namespaces/${path}/properties`,
          { removals: ['missing'], updates: { owner: 'ap-team' } },
        );
        assert.equal(properties.status, 200);
        assert.deepEqual(properties.body.missing, ['missing']);
        assert.equal(
          (await lake.rest('GET', `/v1/namespaces/${path}`)).body.properties
            .owner,
          'ap-team',
        );
        const busy = await lake.rest('DELETE', `/v1/namespaces/${path}`);
        assert.equal(busy.status, 409);
        await catalog.dropTable({ ...ap, name: 'invoices' });
        const empty = await lake.rest('DELETE', `/v1/namespaces/${path}`);
        assert.equal(empty.status, 204);
        const parent = await lake.rest('DELETE', '/v1/namespaces/finance');
        assert.equal(parent.status, 409);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '132 views written by Spark and Trino read correctly or not at all',
      async (t) => {
        const namespace = ['semantic'];
        const sql = { namespace };
        await lake.execute('CREATE NAMESPACE semantic');
        await lake.execute('CREATE TABLE semantic.stores (code STRING)', sql);
        await lake.execute("INSERT INTO stores VALUES ('lyon'), ('porto')",
          sql);
        const view = (name, representations) => lake.rest(
          'POST', '/v1/namespaces/semantic/views', {
            name,
            schema: {
              type: 'struct',
              'schema-id': 0,
              fields: [{ id: 1, name: 'label', required: false,
                type: 'string' }],
            },
            'view-version': {
              'version-id': 1,
              'schema-id': 0,
              'timestamp-ms': Date.now(),
              summary: { 'engine-name': representations[0].dialect },
              'default-namespace': namespace,
              representations: representations.map((representation) => ({
                type: 'sql', ...representation,
              })),
            },
            properties: {},
          },
        );
        const sparkSql = 'SELECT UPPER(`code`) AS label FROM stores';
        assert.equal((await view('spark_labels', [
          { dialect: 'spark', sql: sparkSql },
        ])).status, 200);
        assert.deepEqual(
          await lake.rows('SELECT * FROM spark_labels ORDER BY label', sql),
          [['LYON'], ['PORTO']],
        );
        // A view saved by both engines: the Spark text is the one to run.
        assert.equal((await view('both_labels', [
          { dialect: 'trino', sql: 'SELECT upper("code") AS label FROM ' +
            'stores' },
          { dialect: 'spark', sql: sparkSql },
        ])).status, 200);
        assert.deepEqual(
          await lake.rows('SELECT * FROM both_labels ORDER BY label', sql),
          [['LYON'], ['PORTO']],
        );
        assert.equal((await view('dremio_labels', [
          { dialect: 'dremio', sql: 'SELECT code AS label FROM stores' },
        ])).status, 200);
        const foreign = await lake.sqlFailure('SELECT * FROM dremio_labels',
          sql);
        assert.equal(foreign.status, 501);
        // Views created here carry the iceberg-sql dialect, which Spark's
        // view catalog will not pick up.
        await lake.execute(
          'CREATE VIEW semantic.native_labels AS SELECT code FROM stores', sql,
        );
        const native = await lake.rest(
          'GET', '/v1/namespaces/semantic/views/native_labels',
        );
        assert.deepEqual(
          native.body.metadata.versions.at(-1).representations
            .map(({ dialect }) => dialect),
          ['iceberg-sql'],
        );

        await t.test(
          '132b a Trino-only view never returns quoted names as text',
          async () => {
            assert.equal((await view('trino_labels', [
              { dialect: 'trino', sql: 'SELECT "code" AS label FROM stores' },
            ])).status, 200);
            const response = await lake.sqlRequest(
              'SELECT * FROM trino_labels ORDER BY label', sql,
            );
            const body = await response.json();
            assert.equal(response.status, 200);
            assert.deepEqual(body.rows, [['lyon'], ['porto']]);
          },
        );
      },
    );
  },
);
