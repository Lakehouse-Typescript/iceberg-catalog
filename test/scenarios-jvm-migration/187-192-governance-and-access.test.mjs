import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  createSQLiteCatalogServer,
  engineerToken,
  startLakehouse,
} from './migration.mjs';

// Polaris-style principals, each with one bearer token.
const principals = {
  [engineerToken]: 'platform-admin',
  'sink-token': 'svc-kafka-sink',
  'analyst-token': 'analyst-alice',
  'auditor-token': 'auditor-bob',
};

function authenticate(request) {
  const token = (request.headers.authorization ?? '')
    .replace(/^Bearer /u, '');
  const subject = principals[token];
  return subject === undefined ? undefined : { subject };
}

const bronze = (resource) =>
  resource.kind === 'table' && resource.identifier.name.endsWith('_bronze');
const inHr = (resource) =>
  (resource.kind === 'table' && resource.identifier.namespace[0] === 'hr') ||
  (resource.kind === 'namespace' && resource.namespace[0] === 'hr') ||
  (resource.kind === 'view' && resource.identifier.namespace[0] === 'hr');

test(
  '187-192 governance a Polaris administrator expects to rebuild',
  async (t) => {
    const policy = { strictSink: false };
    const vended = [];
    const lake = await startLakehouse(t, {
      authenticate,
      authorize: async ({ subject }, action, request, resource) => {
        switch (subject) {
          case 'platform-admin':
            return true;
          case 'svc-kafka-sink': {
            if (resource.kind === 'catalog' || resource.kind === 'namespace') {
              return action === 'read';
            }
            if (!bronze(resource)) {
              return false;
            }
            // Polaris separates TABLE_WRITE_DATA from TABLE_DROP; with
            // read/write actions the request itself tells them apart.
            const url = new URL(request.url, 'http://catalog.local');
            const destructive = request.method === 'DELETE' ||
              url.pathname.endsWith('/tables/rename');
            return !(policy.strictSink && destructive);
          }
          case 'analyst-alice':
            return action === 'read' && !bronze(resource) && !inHr(resource);
          case 'auditor-bob':
            return action === 'read';
          default:
            return false;
        }
      },
      loadStorageCredentials: async ({ identifier, metadata, access }) => {
        vended.push([identifier.name, access]);
        return [{
          prefix: metadata.location,
          config: {
            's3.access-key-id': 'ASIA-TEST',
            's3.session-token': `session-${access}`,
          },
        }];
      },
    });
    const admin = await lake.connect();
    const namespace = ['gov'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await admin.createNamespace(namespace);
    for (const name of ['orders_bronze', 'scratch_bronze', 'orders_silver']) {
      await lake.execute(`CREATE TABLE gov.${name} (id INT, region STRING)`,
        sql);
      await lake.execute(`INSERT INTO ${name} VALUES (1, 'eu'), (2, 'us')`,
        sql);
    }
    const as = (token) => lake.connect({ token });
    const sqlAs = async (token, query, mode = 'query', options = sql) => {
      const response = await lake.sqlRequest(query,
        { ...options, mode, token });
      const body = await response.json();
      return { status: response.status, body };
    };

    await t.test(
      '187 a Kafka sink account can append but must not drop its table',
      async () => {
        const sink = await as('sink-token');
        await sink.append(table('orders_bronze'), [{ id: 3, region: 'eu' }]);
        await assert.rejects(
          sink.append(table('orders_silver'), [{ id: 3, region: 'eu' }]),
          /not allowed/u,
        );
        // Read/write alone is too coarse: the same account can drop.
        const scratch = await admin.loadTableMetadata(table('scratch_bronze'));
        await sink.dropTable(table('scratch_bronze'));
        assert.equal(await admin.tableExists(table('scratch_bronze')), false);
        // Files stay, so the platform team can put the table back.
        await admin.registerTable(table('scratch_bronze'),
          scratch.metadataLocation);

        policy.strictSink = true;
        await assert.rejects(sink.dropTable(table('scratch_bronze')),
          /not allowed/u);
        await assert.rejects(
          sink.renameTable(table('scratch_bronze'), table('stolen_bronze')),
          /not allowed/u,
        );
        const purge = await lake.rest(
          'DELETE',
          '/v1/namespaces/gov/tables/scratch_bronze?purgeRequested=true',
          undefined, { token: 'sink-token' },
        );
        assert.equal(purge.status, 403);
        await sink.append(table('scratch_bronze'), [{ id: 9, region: 'us' }]);
        assert.deepEqual(
          await lake.rows('SELECT COUNT(*) FROM scratch_bronze', sql),
          [[3n]],
        );
        // The sink account has no business in SQL at all.
        const insert = await sqlAs('sink-token',
          'INSERT INTO orders_bronze VALUES (4, NULL)', 'execute');
        assert.equal(insert.status, 403);
      },
    );

    await t.test(
      '188 analysts read curated data; bronze stays closed every way',
      async () => {
        assert.equal(
          (await sqlAs('analyst-token', 'SELECT COUNT(*) FROM orders_silver'))
            .status,
          200,
        );
        await lake.execute(
          'CREATE VIEW gov.bronze_peek AS SELECT * FROM orders_bronze', sql,
        );
        for (const query of [
          'SELECT * FROM orders_bronze',
          'SELECT s.id FROM orders_silver s JOIN orders_bronze b ' +
            'ON s.id = b.id',
          'SELECT id FROM orders_silver UNION ALL SELECT id FROM ' +
            'orders_bronze',
          'SELECT * FROM orders_bronze.snapshots',
          'SELECT * FROM orders_bronze.files',
          // Iceberg views run with the reader's rights, as in Spark.
          'SELECT * FROM bronze_peek',
          'SELECT * FROM orders_silver WHERE id IN ' +
            '(SELECT id FROM orders_bronze)',
        ]) {
          const { status, body } = await sqlAs('analyst-token', query);
          assert.equal(status, 403, query);
          assert.equal(body.error.code, 'ACCESS_DENIED', query);
        }
        for (const statement of [
          "INSERT INTO orders_silver VALUES (5, 'eu')",
          'DELETE FROM orders_silver WHERE id = 1',
          "CALL system.expire_snapshots(table => 'gov.orders_silver')",
        ]) {
          assert.equal(
            (await sqlAs('analyst-token', statement, 'execute')).status,
            403, statement,
          );
        }
        const analyst = await as('analyst-token');
        await assert.rejects(collect(analyst.scan(table('orders_bronze'))),
          /not allowed/u);
        assert.equal(
          (await collect(analyst.scan(table('orders_silver')))).length, 2,
        );
      },
    );

    await t.test(
      '189 the SQL namespace field is a default, not a sandbox',
      async () => {
        await lake.execute('CREATE NAMESPACE hr');
        await lake.execute('CREATE TABLE hr.salaries (who STRING, pay INT)',
          { namespace: ['hr'] });
        await lake.execute("INSERT INTO hr.salaries VALUES ('ceo', 1000)",
          { namespace: ['hr'] });
        for (const query of [
          'SELECT * FROM hr.salaries',
          'SELECT * FROM hr.salaries.snapshots',
          'SHOW TABLES IN hr',
          'SELECT id FROM orders_silver UNION ALL SELECT pay FROM hr.salaries',
        ]) {
          assert.equal((await sqlAs('analyst-token', query)).status, 403,
            query);
        }
        // Listing hides what the principal may not read.
        const visible = (await sqlAs('analyst-token', 'SHOW NAMESPACES'))
          .body.rows.map(([name]) => name);
        assert.ok(visible.includes('gov'));
        assert.equal(visible.includes('hr'), false);
        const listed = await lake.rest('GET', '/v1/namespaces', undefined,
          { token: 'analyst-token' });
        assert.equal(listed.body.namespaces.some(([name]) => name === 'hr'),
          false);
        const tables = await lake.rest('GET', '/v1/namespaces/hr/tables',
          undefined, { token: 'analyst-token' });
        assert.equal(tables.status, 403);
        assert.equal((await sqlAs('auditor-token',
          'SELECT COUNT(*) FROM hr.salaries')).status, 200);
      },
    );

    await t.test(
      '190 vended credentials follow the caller, not the table',
      async () => {
        const path = '/v1/namespaces/gov/tables/orders_silver';
        const delegation = {
          'x-iceberg-access-delegation': 'vended-credentials',
        };
        vended.length = 0;
        await lake.rest('GET', path);
        assert.deepEqual(vended, [], 'credentials without the header');
        const writer = await lake.rest('GET', path, undefined,
          { headers: delegation });
        const reader = await lake.rest('GET', path, undefined,
          { token: 'auditor-token', headers: delegation });
        assert.deepEqual(vended, [
          ['orders_silver', 'read-write'], ['orders_silver', 'read-only'],
        ]);
        const location = (await admin.loadTableMetadata(
          table('orders_silver'))).metadata.location;
        for (const [response, access] of [[writer, 'read-write'],
          [reader, 'read-only']]) {
          assert.deepEqual(response.body['storage-credentials'], [{
            prefix: location,
            config: {
              's3.access-key-id': 'ASIA-TEST',
              's3.session-token': `session-${access}`,
            },
          }]);
        }
        const refresh = await lake.rest('GET', `${path}/credentials`,
          undefined, { token: 'auditor-token' });
        assert.equal(refresh.status, 200);
        assert.equal(
          refresh.body['storage-credentials'][0].config['s3.session-token'],
          'session-read-only',
        );
        const denied = await lake.rest(
          'GET', '/v1/namespaces/gov/tables/orders_bronze/credentials',
          undefined, { token: 'analyst-token' },
        );
        assert.equal(denied.status, 403);
      },
    );

    await t.test(
      '191 server-defined read restrictions bind every reader',
      async (t) => {
        const restricted = await startLakehouse(t, {
          loadTableEnrichment: async ({ identifier }) =>
            identifier.name === 'patients'
              ? {
                readRestrictions: {
                  'required-row-filter': {
                    type: 'eq', term: 'region', value: 'eu',
                  },
                  'required-column-projections': ['id', 'region'],
                },
              }
              : {},
        });
        const client = await restricted.connect();
        await client.createNamespace(['clinic']);
        const clinic = { namespace: ['clinic'] };
        await restricted.execute(
          'CREATE TABLE clinic.patients (id INT, region STRING, ssn STRING)',
          clinic,
        );
        await restricted.execute(
          "INSERT INTO patients VALUES (1, 'eu', '111'), (2, 'us', '222')",
          clinic,
        );
        const loaded = await restricted.rest(
          'GET', '/v1/namespaces/clinic/tables/patients',
        );
        assert.deepEqual(loaded.body['read-restrictions'], {
          'required-row-filter': { type: 'eq', term: 'region', value: 'eu' },
          'required-column-projections': ['id', 'region'],
        });
        // The TypeScript client fails closed rather than over-reading.
        const id = { namespace: ['clinic'], name: 'patients' };
        await assert.rejects(collect(client.scan(id)),
          /read restrictions/u);
        await assert.rejects(
          restricted.clientSql(client, ['clinic'])
            .query('SELECT * FROM patients'),
          /read restrictions/u,
        );

        await t.test(
          '191b POST /v1/sql applies the same restrictions',
          {
            todo: 'the server SQL endpoint never consults ' +
              'loadTableEnrichment, so it returns every row and the ssn ' +
              'column that REST clients are told they must not see',
          },
          async () => {
            const response = await restricted.sqlRequest(
              'SELECT * FROM patients ORDER BY id', clinic,
            );
            const body = await response.json();
            if (response.status === 200) {
              assert.deepEqual(body.rows, [[1, 'eu']]);
            } else {
              assert.equal(response.status, 403);
            }
          },
        );
      },
    );

    await t.test(
      '192 Polaris clients that log in with client credentials',
      async (t) => {
        const form = new URLSearchParams({
          grant_type: 'client_credentials', client_id: 'spark-etl',
          client_secret: 's3cr3t', scope: 'PRINCIPAL_ROLE:ALL',
        });
        const login = await fetch(`${lake.base}/v1/oauth/tokens`, {
          method: 'POST',
          headers: { 'content-type': 'application/x-www-form-urlencoded' },
          body: form,
        });
        assert.equal(login.status, 401);
        assert.match(login.headers.get('www-authenticate') ?? '', /^Bearer/u);
        const expired = await lake.rest('GET', '/v1/namespaces', undefined,
          { token: 'expired-token' });
        assert.equal(expired.status, 401);
        const sqlExpired = await lake.sqlRequest('SELECT 1',
          { ...sql, token: 'expired-token' });
        assert.equal(sqlExpired.status, 401);
        await sqlExpired.text();
        await assert.rejects(lake.connect({ token: 'expired-token' }));

        await t.test(
          '192b iceberg-catalog exposes the OAuth token endpoint',
          {
            todo: 'iceberg-typescript servers accept issueOAuthToken, but ' +
              'createSQLiteCatalogServer rejects it as an unknown option, ' +
              'so Spark and PyIceberg `credential=` configs cannot log in',
          },
          async (t) => {
            const directory = lake.directory;
            const server = await createSQLiteCatalogServer({
              database: `${directory}/oauth.sqlite`,
              warehouse: `${directory}/oauth-warehouse`,
              authenticate,
              issueOAuthToken: async ({ clientId, clientSecret }) =>
                clientId === 'spark-etl' && clientSecret === 's3cr3t'
                  ? { accessToken: 'auditor-token', expiresIn: 3600 }
                  : { error: 'invalid_client' },
            });
            t.after(() => server.close());
            const { port } = await server.listen(0, '127.0.0.1');
            const token = await fetch(
              `http://127.0.0.1:${port}/v1/oauth/tokens`,
              { method: 'POST', body: form, headers: {
                'content-type': 'application/x-www-form-urlencoded',
              } },
            );
            assert.equal(token.status, 200);
            assert.equal((await token.json()).access_token, 'auditor-token');
          },
        );
      },
    );
  },
);
