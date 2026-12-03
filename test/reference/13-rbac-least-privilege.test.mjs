// Reference workflow 13: least-privilege access on Spark + Polaris.
//
// The same personas as test/workflows/13 (an ingestion bot that writes raw
// `bronze` data, analysts who read curated `gold` tables, a PII auditor, and
// a contractor allowed one gold table) are modeled with Polaris principals,
// principal roles, catalog roles, and privileges instead of an `authorize`
// callback. Every client path is exercised as each principal: Polaris
// Iceberg REST, the iceberg-typescript client, and Spark SQL with the
// principal's token. Denials must be total, cover metadata tables, change
// feeds, CTAS, and views, and avoid leaking storage paths.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  money,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const kpiSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'customer_id', required: true, type: 'long' },
    { id: 2, name: 'revenue', required: true, type: 'decimal(14,2)' },
    { id: 3, name: 'orders', required: true, type: 'int' },
  ],
};
const customerSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'customer_id', required: true, type: 'long' },
    { id: 2, name: 'email', required: true, type: 'string' },
    { id: 3, name: 'ssn_last4', required: true, type: 'string' },
  ],
};
const eventSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'event_id', required: true, type: 'long' },
    { id: 2, name: 'customer_id', required: true, type: 'long' },
    { id: 3, name: 'payload', required: true, type: 'string' },
  ],
};

function generateLake() {
  const random = seededRandom(1313);
  const customers = Array.from({ length: 120 }, (_, index) => ({
    customer_id: BigInt(index + 1),
    email: `user${index + 1}@example.test`,
    ssn_last4: String(random.integer(0, 9_999)).padStart(4, '0'),
  }));
  const kpis = customers
    .filter(() => random.chance(0.7))
    .map((customer) => ({
      customer_id: customer.customer_id,
      cents: BigInt(random.integer(1_000, 5_000_000)),
      orders: random.integer(1, 40),
    }));
  return { customers, kpis };
}

const kpiRow = (kpi) => ({
  customer_id: kpi.customer_id,
  revenue: money(kpi.cents),
  orders: kpi.orders,
});

/** Namespace-scoped read privileges, like a "reader" catalog role. */
function readGrants(namespace) {
  return ['TABLE_READ_DATA', 'TABLE_LIST', 'NAMESPACE_READ_PROPERTIES',
    'VIEW_LIST', 'VIEW_READ_PROPERTIES'].map((privilege) => ({
    type: 'namespace',
    namespace: [namespace],
    privilege,
  }));
}

test('13 least-privilege RBAC on Polaris across REST, TypeScript, and Spark', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const admin = await lake.connect();
  const data = generateLake();
  const id = {
    kpis: { namespace: ['gold'], name: 'daily_kpis' },
    margins: { namespace: ['gold'], name: 'margins' },
    customers: { namespace: ['pii'], name: 'customers' },
    events: { namespace: ['bronze'], name: 'events' },
  };
  const denials = [];
  const piiSnapshots = [];
  const personas = {};
  const sqlAs = (persona, query, namespace = ['gold'], parameters = []) =>
    lake.sqlRequest(query, {
      token: personas[persona].token,
      namespace,
      parameters,
    });
  const expectDenied = async (response, status = 403) => {
    const body = await response.json();
    assert.equal(response.status, status, JSON.stringify(body));
    assert.equal(body.rows, undefined);
    assert.equal(body.columns, undefined);
    denials.push(body);
    return body;
  };
  const restAs = (persona, method, path) => lake.rest(method, path, undefined,
    { token: personas[persona].token });

  await t.test('provision the lake and the personas as the admin', async () => {
    for (const namespace of ['bronze', 'gold', 'pii']) {
      await admin.createNamespace([namespace], { owner: 'platform' });
    }
    await admin.createTable(id.kpis, kpiSchema, { formatVersion: 2 });
    await admin.createTable(id.margins, kpiSchema, { formatVersion: 2 });
    await admin.createTable(id.customers, customerSchema, {
      formatVersion: 2,
    });
    await admin.createTable(id.events, eventSchema, { formatVersion: 2 });
    await admin.append(id.kpis, data.kpis.map(kpiRow));
    await admin.append(id.margins, data.kpis.slice(0, 10).map(kpiRow));
    for (const half of [data.customers.slice(0, 60),
      data.customers.slice(60)]) {
      const committed = await admin.append(id.customers, half);
      piiSnapshots.push(committed.metadata['current-snapshot-id']);
    }
    personas.bot = await lake.principal('ingest_bot', [
      ...readGrants('bronze'),
      ...['TABLE_WRITE_DATA', 'TABLE_CREATE'].map((privilege) => ({
        type: 'namespace', namespace: ['bronze'], privilege,
      })),
    ]);
    // Listing namespaces needs a catalog-level privilege in Polaris.
    personas.analyst = await lake.principal('analyst', [
      ...readGrants('gold'),
      { type: 'catalog', privilege: 'NAMESPACE_LIST' },
    ]);
    personas.auditor = await lake.principal('pii_auditor', [
      ...readGrants('gold'),
      ...readGrants('pii'),
    ]);
    personas.contractor = await lake.principal('contractor', [
      {
        type: 'table',
        namespace: ['gold'],
        tableName: 'daily_kpis',
        privilege: 'TABLE_READ_DATA',
      },
      { type: 'namespace', namespace: ['gold'], privilege: 'TABLE_LIST' },
      {
        type: 'namespace',
        namespace: ['gold'],
        privilege: 'NAMESPACE_READ_PROPERTIES',
      },
    ]);
  });

  await t.test('reject unauthenticated callers with WWW-Authenticate', async () => {
    for (const token of [undefined, 'stolen-token', '']) {
      const rest = await fetch(
        `${lake.base}/api/catalog/v1/${lake.catalogName}/namespaces`,
        {
          headers: token === undefined
            ? {}
            : { authorization: `Bearer ${token}` },
        },
      );
      assert.equal(rest.status, 401);
      assert.match(rest.headers.get('www-authenticate') ?? '', /^Bearer/u);
      await rest.body?.cancel();
      // The Spark shim does not forward challenge headers; the status is
      // what Iceberg Java reports (NotAuthorizedException).
      const sql = await lake.sqlRequest('SELECT COUNT(*) FROM daily_kpis', {
        token: token || 'stolen-token',
        namespace: ['gold'],
      });
      assert.equal(sql.status, 401);
      await sql.body?.cancel();
    }
  });

  await t.test('let the ingest bot write bronze and nothing else', async () => {
    const bot = await lake.connect({ token: personas.bot.token });
    await bot.append(id.events, data.customers.map((customer, index) => ({
      event_id: BigInt(index + 1),
      customer_id: customer.customer_id,
      payload: '{"type":"login"}',
    })));
    await lake.execute(
      "INSERT INTO events VALUES (9001, 1, '{\"type\":\"logout\"}')",
      { namespace: ['bronze'], token: personas.bot.token },
    );
    await assert.rejects(
      bot.append(id.kpis, [kpiRow(data.kpis[0])]),
      (error) => error.status === 403,
    );
    await assert.rejects(
      bot.createTable({ namespace: ['gold'], name: 'shadow' }, kpiSchema),
      (error) => error.status === 403,
    );
    await expectDenied(await sqlAs(
      'bot',
      'INSERT INTO gold.daily_kpis VALUES (1, 1.00, 1)',
      ['bronze'],
    ));
    assert.equal(await admin.countRows(id.kpis), BigInt(data.kpis.length));
    assert.equal(
      await admin.countRows(id.events),
      BigInt(data.customers.length + 1),
    );
  });

  await t.test('let analysts read gold through every client path', async () => {
    const analyst = await lake.connect({ token: personas.analyst.token });
    const rows = await collect(analyst.scan(id.kpis, {
      columns: ['customer_id', 'revenue'],
    }));
    assert.equal(rows.length, data.kpis.length);
    const [[total]] = await lake.rows(
      'SELECT SUM(revenue) FROM daily_kpis',
      { token: personas.analyst.token, namespace: ['gold'] },
    );
    assert.equal(total, money(data.kpis.reduce((sum, kpi) =>
      sum + kpi.cents, 0n)));
    await assert.rejects(
      analyst.loadTable(id.customers),
      (error) => error.status === 403,
    );
    // Read access to gold is not write access, even through SQL.
    await expectDenied(await sqlAs(
      'analyst',
      'DELETE FROM daily_kpis WHERE customer_id = 1',
    ));
    assert.equal(await admin.countRows(id.kpis), BigInt(data.kpis.length));
  });

  await t.test('deny any statement touching PII as a whole', async () => {
    const leaks = [
      'SELECT k.customer_id, c.email FROM daily_kpis k ' +
        'JOIN pii.customers c ON k.customer_id = c.customer_id',
      'SELECT k.customer_id, c.email FROM daily_kpis k ' +
        'LEFT JOIN pii.customers c ON k.customer_id = c.customer_id',
      'SELECT customer_id FROM daily_kpis WHERE customer_id IN ' +
        "(SELECT customer_id FROM pii.customers WHERE ssn_last4 = '0000')",
      'SELECT customer_id FROM daily_kpis UNION ALL ' +
        'SELECT customer_id FROM pii.customers',
      'SELECT (SELECT MAX(email) FROM pii.customers) AS probe',
    ];
    for (const query of leaks) {
      await expectDenied(await sqlAs('analyst', query));
    }
    // The auditor holds both grants and gets the full joined answer.
    const [[matched]] = await lake.rows(
      'SELECT COUNT(*) FROM daily_kpis k ' +
        'JOIN pii.customers c ON k.customer_id = c.customer_id',
      { token: personas.auditor.token, namespace: ['gold'] },
    );
    assert.equal(matched, BigInt(data.kpis.length));
  });

  await t.test('guard metadata tables, time travel, and change feeds', async () => {
    // Spark resolves only one-part names against the current namespace, so
    // metadata tables are namespace-qualified.
    for (const [query, parameters] of [
      ['SELECT * FROM pii.customers.snapshots', []],
      ['SELECT * FROM pii.customers.files', []],
      ['SELECT * FROM pii.customers.history', []],
      ['SELECT COUNT(*) FROM pii.customers VERSION AS OF $1',
        [piiSnapshots[0]]],
    ]) {
      await expectDenied(await sqlAs('analyst', query, ['gold'],
        parameters));
    }
    // Spark's change feed is a procedure. Iceberg Spark first resolves
    // `pii.customers.changes` and reports the denied fallback load of
    // `pii.customers` as not found, so the denial arrives as a 404.
    const changelog = {
      namespace: ['gold'],
      setup: ["CALL system.create_changelog_view(table => 'pii.customers', " +
        "changelog_view => 'pii_changes')"],
    };
    const changes = await lake.sqlRequest('SELECT * FROM pii_changes', {
      ...changelog,
      token: personas.analyst.token,
    });
    assert.ok([403, 404].includes(changes.status), String(changes.status));
    await expectDenied(changes, changes.status);
    const [[changed]] = await lake.rows(
      'SELECT COUNT(*) FROM pii_changes',
      { ...changelog, token: personas.auditor.token },
    );
    assert.equal(changed, BigInt(data.customers.length));
    const [[firstHalf]] = await lake.rows(
      'SELECT COUNT(*) FROM pii.customers VERSION AS OF $1',
      {
        token: personas.auditor.token,
        namespace: ['gold'],
        parameters: [piiSnapshots[0]],
      },
    );
    assert.equal(firstHalf, 60n);
  });

  await t.test('read metadata tables of a permitted table', async () => {
    const [[count]] = await lake.rows(
      'SELECT COUNT(*) FROM gold.daily_kpis.snapshots',
      { token: personas.analyst.token, namespace: ['gold'] },
    );
    assert.equal(count, 1n);
    const snapshots = await lake.rows(
      'SELECT snapshot_id FROM pii.customers.snapshots ' +
        'ORDER BY committed_at',
      { token: personas.auditor.token, namespace: ['gold'] },
    );
    assert.deepEqual(snapshots.map(([snapshot]) => snapshot), piiSnapshots);
  });

  await t.test('stop CTAS and INSERT SELECT from laundering data', async () => {
    const before = await admin.countRows(id.events);
    await expectDenied(await sqlAs(
      'bot',
      'CREATE TABLE bronze.customer_dump AS SELECT * FROM pii.customers',
      ['bronze'],
    ));
    await expectDenied(await sqlAs(
      'bot',
      'INSERT INTO events SELECT customer_id, customer_id, ' +
        'CAST(revenue AS STRING) FROM gold.margins',
      ['bronze'],
    ));
    assert.deepEqual(await admin.listTables(['bronze']), [id.events]);
    assert.equal(await admin.countRows(id.events), before);
  });

  await t.test('keep restricted names out of listings', {
    skip: 'UNSUPPORTED Polaris: listings are all-or-nothing per parent ' +
      '(NAMESPACE_LIST / TABLE_LIST), never filtered by per-object grants',
  }, async () => {
    const listed = await restAs('analyst', 'GET', '/v1/namespaces');
    assert.deepEqual(listed.body.namespaces, [['gold']]);
    const contractorListed = await restAs('contractor', 'GET',
      '/v1/namespaces/gold/tables');
    assert.deepEqual(contractorListed.body.identifiers, [id.kpis]);
  });

  await t.test('show what Polaris listings reveal to each persona', async () => {
    // With NAMESPACE_LIST the analyst sees every namespace name, including
    // the PII namespace it cannot read.
    const listed = await restAs('analyst', 'GET', '/v1/namespaces');
    assert.deepEqual(
      listed.body.namespaces.map(([name]) => name).sort(),
      ['bronze', 'gold', 'pii'],
    );
    assert.deepEqual(
      (await lake.rows('SHOW NAMESPACES', {
        token: personas.analyst.token,
        namespace: ['gold'],
      })).map(([name]) => name).sort(),
      ['bronze', 'gold', 'pii'],
    );
    // Without it, the auditor cannot list namespaces at all.
    const auditorListed = await restAs('auditor', 'GET', '/v1/namespaces');
    assert.equal(auditorListed.status, 403);
    // Table listings inside a restricted namespace are denied.
    await expectDenied(await sqlAs('analyst', 'SHOW TABLES IN pii'));
    const piiTables = await restAs('analyst', 'GET',
      '/v1/namespaces/pii/tables');
    assert.equal(piiTables.status, 403);
    assert.equal(piiTables.body.identifiers, undefined);
    // TABLE_LIST on gold shows the contractor every gold table, though it
    // may read only one of them.
    const contractorListed = await restAs('contractor', 'GET',
      '/v1/namespaces/gold/tables');
    assert.deepEqual(
      contractorListed.body.identifiers.map(({ name }) => name).sort(),
      ['daily_kpis', 'margins'],
    );
    assert.deepEqual(
      (await lake.rows('SHOW TABLES IN gold', {
        token: personas.contractor.token,
        namespace: ['gold'],
      })).map(([, name]) => name).sort(),
      ['daily_kpis', 'margins'],
    );
    const [[kpis]] = await lake.rows('SELECT COUNT(*) FROM daily_kpis', {
      token: personas.contractor.token,
      namespace: ['gold'],
    });
    assert.equal(kpis, BigInt(data.kpis.length));
    await expectDenied(await sqlAs('contractor',
      'SELECT COUNT(*) FROM margins'));
  });

  await t.test('make existing and missing restricted tables indistinguishable', {
    todo: 'BUG Polaris (existence oracle): Polaris resolves the entity ' +
      'before authorizing, so a principal without access to `pii` gets 403 ' +
      'for an existing table and 404 for a missing one (REST HEAD/GET and ' +
      'Spark LOAD_TABLE alike)',
  }, async () => {
    const existing = await restAs('analyst', 'HEAD',
      '/v1/namespaces/pii/tables/customers');
    const missing = await restAs('analyst', 'HEAD',
      '/v1/namespaces/pii/tables/no_such_table');
    assert.equal(existing.status, missing.status);
    const existingSql = await sqlAs('analyst', 'SELECT 1 FROM pii.customers');
    const missingSql = await sqlAs('analyst',
      'SELECT 1 FROM pii.no_such_table');
    assert.equal(existingSql.status, missingSql.status);
  });

  await t.test('never let a view grant access to its base tables', async () => {
    const view = { namespace: ['gold'], name: 'customer_contacts' };
    await admin.createView(view, {
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [
          { id: 1, name: 'customer_id', required: false, type: 'long' },
          { id: 2, name: 'email', required: false, type: 'string' },
        ],
      },
      defaultNamespace: ['gold'],
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT k.customer_id, c.email FROM daily_kpis k ' +
          'JOIN pii.customers c ON k.customer_id = c.customer_id',
      }],
    });
    const analyst = await lake.connect({ token: personas.analyst.token });
    assert.deepEqual(await analyst.listViews(['gold']), [view]);
    await analyst.loadView(view);
    // Spark expands the catalog view natively and loads its base tables
    // with the caller's credentials.
    await expectDenied(await sqlAs('analyst',
      'SELECT COUNT(*) FROM gold.customer_contacts'));
    const [[rows]] = await lake.rows(
      'SELECT COUNT(*) FROM gold.customer_contacts',
      { token: personas.auditor.token, namespace: ['gold'] },
    );
    assert.equal(rows, BigInt(data.kpis.length));

    const piiView = { namespace: ['pii'], name: 'emails' };
    await admin.createView(piiView, {
      schema: customerSchema,
      defaultNamespace: ['pii'],
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT * FROM customers',
      }],
    });
    await assert.rejects(
      analyst.loadView(piiView),
      (error) => error.status === 403,
    );
  });

  await t.test('keep storage paths out of denial bodies', async () => {
    assert.ok(denials.length >= 15, `${denials.length} denials`);
    for (const body of denials) {
      const text = JSON.stringify(body);
      assert.ok(!text.includes(lake.warehouse), text);
      assert.doesNotMatch(text, /file:|\/tmp\/|metadata\.json/u);
      assert.ok(!text.includes('ssn_last4'), text);
    }
  });

  await t.test('manage catalog roles and grants as the platform team', async () => {
    const roles = `/catalogs/${lake.catalogName}/catalog-roles`;
    const created = await lake.management('POST', roles, {
      catalogRole: { name: 'gold_readers', properties: { team: 'analytics' } },
    });
    assert.equal(created.status, 201);
    // A grant naming an unknown role applies nothing.
    const ghost = await lake.management('PUT', `${roles}/ghost_role/grants`, {
      grant: { type: 'namespace', namespace: ['pii'],
        privilege: 'TABLE_READ_DATA' },
    });
    assert.equal(ghost.status, 404);
    const applied = await lake.management('PUT',
      `${roles}/gold_readers/grants`, {
        grant: { type: 'namespace', namespace: ['gold'],
          privilege: 'TABLE_READ_DATA' },
      });
    assert.equal(applied.status, 201);
    const listed = await lake.management('GET',
      `${roles}/gold_readers/grants`);
    assert.deepEqual(listed.body.grants, [{
      type: 'namespace',
      namespace: ['gold'],
      privilege: 'TABLE_READ_DATA',
    }]);
    // Analysts cannot create roles or grant themselves PII.
    const escalation = await lake.management('POST', roles, {
      catalogRole: { name: 'analyst_superuser' },
    }, { token: personas.analyst.token });
    assert.equal(escalation.status, 403);
    const selfGrant = await lake.management('PUT',
      `${roles}/gold_readers/grants`, {
        grant: { type: 'namespace', namespace: ['pii'],
          privilege: 'TABLE_READ_DATA' },
      }, { token: personas.analyst.token });
    assert.equal(selfGrant.status, 403);
    lake.assertNoServerErrors();
  });

  await t.test('audit role and grant management decisions', {
    skip: 'UNSUPPORTED Polaris: no API to list authorization audit events ' +
      '(events go to pluggable listeners only)',
  }, async () => {
    const events = await lake.management('GET', '/events');
    assert.equal(events.status, 200);
  });
});
