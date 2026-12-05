// Workflow 13: least-privilege access for a shared lakehouse.
//
// The platform team runs one catalog for several personas. An ingestion bot
// may write raw `bronze` data only. Analysts may read curated `gold` tables
// only. A PII auditor may read the restricted `pii` namespace. A contractor
// may read one approved gold table and nothing else. The policy lives in the
// server's `authorize` callback, so every path a real client can take is
// exercised: Iceberg REST, the TypeScript client, and HTTP SQL. Denials must
// be total (no partial joins), cover metadata tables, change feeds, CTAS, and
// views, avoid leaking names or storage paths, and the management API must
// record who tried to change roles and grants.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  engineerToken,
  money,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const principals = {
  [engineerToken]: { subject: 'platform-admin' },
  'ingest-bot-token': { subject: 'ingest-bot' },
  'analyst-token': { subject: 'analyst' },
  'pii-auditor-token': { subject: 'pii-auditor' },
  'contractor-token': { subject: 'contractor' },
};
const tokens = {
  bot: 'ingest-bot-token',
  analyst: 'analyst-token',
  auditor: 'pii-auditor-token',
  contractor: 'contractor-token',
};
const sameNamespace = (namespace, expected) =>
  namespace?.length === expected.length &&
  namespace.every((part, index) => part === expected[index]);

/** Reads namespace-scoped grants; tables, views, and SQL inherit them. */
const grants = {
  'ingest-bot': { read: [['bronze']], write: [['bronze']] },
  analyst: { read: [['gold']], write: [] },
  'pii-auditor': { read: [['gold'], ['pii']], write: [] },
  contractor: { read: [['gold']], write: [] },
};
const contractorTables = new Set(['daily_kpis']);

function namespaceOf(resource) {
  return resource.namespace ?? resource.identifier?.namespace;
}

function authorize({ principal, action, resource }) {
  if (principal.subject === 'platform-admin') {
    return true;
  }
  const grant = grants[principal.subject];
  if (!grant) {
    return false;
  }
  if (resource.kind === 'catalog') {
    return action === 'read';
  }
  if (resource.kind === 'sql') {
    return action === 'read' || grant.write.length > 0;
  }
  const namespace = namespaceOf(resource);
  const allowed = grant[action].some((granted) =>
    sameNamespace(namespace, granted));
  if (!allowed) {
    return false;
  }
  if (principal.subject === 'contractor' && resource.kind !== 'namespace') {
    return contractorTables.has(resource.identifier.name);
  }
  return true;
}

function authenticate(request) {
  const header = request.headers.get('authorization') ?? '';
  return header.startsWith('Bearer ')
    ? principals[header.slice('Bearer '.length)]
    : undefined;
}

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

test('13 least-privilege RBAC across REST, TypeScript, and SQL', async (t) => {
  const lake = await startLakehouse(t, {
    authenticate,
    authorize,
    authorizationManagement: {
      authorize: ({ request }) => {
        const header = request.headers.get('authorization') ?? '';
        return principals[header.slice('Bearer '.length)]?.subject ===
          'platform-admin';
      },
    },
  });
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
  const sqlAs = (token, query, namespace = ['gold'], mode = 'query') =>
    lake.sqlRequest(query, { token, namespace, mode });
  const expectDenied = async (response, status = 403) => {
    const body = await response.json();
    assert.equal(response.status, status, JSON.stringify(body));
    assert.equal(body.rows, undefined);
    assert.equal(body.columns, undefined);
    denials.push(body);
    return body;
  };

  await t.test('provision the lake as the platform admin', async () => {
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
  });

  await t.test('reject unauthenticated callers with WWW-Authenticate', async () => {
    for (const token of [undefined, 'stolen-token', '']) {
      const headers = token === undefined
        ? {}
        : { authorization: `Bearer ${token}` };
      const rest = await fetch(`${lake.base}/v1/namespaces`, { headers });
      assert.equal(rest.status, 401);
      assert.match(rest.headers.get('www-authenticate') ?? '', /^Bearer/u);
      const sql = await sqlAs(token ?? 'stolen-token', 'SELECT 1');
      assert.equal(sql.status, 401);
      assert.match(sql.headers.get('www-authenticate') ?? '', /^Bearer/u);
      await sql.body?.cancel();
      await rest.body?.cancel();
    }
  });

  await t.test('let the ingest bot write bronze and nothing else', async () => {
    const bot = await lake.connect({ token: tokens.bot });
    await bot.append(id.events, data.customers.map((customer, index) => ({
      event_id: BigInt(index + 1),
      customer_id: customer.customer_id,
      payload: '{"type":"login"}',
    })));
    const inserted = await lake.execute(
      "INSERT INTO events VALUES (9001, 1, '{\"type\":\"logout\"}')",
      { namespace: ['bronze'], token: tokens.bot },
    );
    assert.equal(inserted.kind, 'write');
    await assert.rejects(
      bot.append(id.kpis, [kpiRow(data.kpis[0])]),
      (error) => error.status === 403,
    );
    await assert.rejects(
      bot.createTable({ namespace: ['gold'], name: 'shadow' }, kpiSchema),
      (error) => error.status === 403,
    );
    await expectDenied(await sqlAs(
      tokens.bot,
      'INSERT INTO gold.daily_kpis VALUES (1, 1.00, 1)',
      ['bronze'],
      'execute',
    ));
    assert.equal(await admin.countRows(id.kpis), BigInt(data.kpis.length));
    assert.equal(
      await admin.countRows(id.events),
      BigInt(data.customers.length + 1),
    );
  });

  await t.test('let analysts read gold through every client path', async () => {
    const analyst = await lake.connect({ token: tokens.analyst });
    const rows = await collect(analyst.scan(id.kpis, {
      columns: ['customer_id', 'revenue'],
    }));
    assert.equal(rows.length, data.kpis.length);
    const [[total]] = await lake.rows(
      'SELECT SUM(revenue) FROM daily_kpis',
      { token: tokens.analyst, namespace: ['gold'] },
    );
    assert.equal(total, money(data.kpis.reduce((sum, kpi) =>
      sum + kpi.cents, 0n)));
    await assert.rejects(
      analyst.loadTable(id.customers),
      (error) => error.status === 403,
    );
    // Read access to gold is not write access, even through SQL.
    await expectDenied(await sqlAs(
      tokens.analyst,
      'DELETE FROM daily_kpis WHERE customer_id = 1',
      ['gold'],
      'execute',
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
      await expectDenied(await sqlAs(tokens.analyst, query));
    }
    // The auditor holds both grants and gets the full joined answer.
    const [[matched]] = await lake.rows(
      'SELECT COUNT(*) FROM daily_kpis k ' +
        'JOIN pii.customers c ON k.customer_id = c.customer_id',
      { token: tokens.auditor, namespace: ['gold'] },
    );
    assert.equal(matched, BigInt(data.kpis.length));
  });

  await t.test('guard metadata tables, time travel, and change feeds', async () => {
    const probes = [
      ['SELECT * FROM pii.customers.snapshots', []],
      ['SELECT * FROM pii.customers.files', []],
      ['SELECT * FROM pii.customers.history', []],
      ['SELECT COUNT(*) FROM pii.customers VERSION AS OF $1',
        [piiSnapshots[0]]],
      ['SELECT * FROM TABLE_CHANGES(pii.customers, $1, $2)', piiSnapshots],
      ['SELECT * FROM TABLE_APPENDS(pii.customers, $1, $2)', piiSnapshots],
    ];
    for (const [query, parameters] of probes) {
      await expectDenied(await lake.sqlRequest(query, {
        token: tokens.analyst,
        namespace: ['gold'],
        parameters,
      }));
    }
    // The auditor may time travel through PII history.
    const [[firstHalf]] = await lake.rows(
      'SELECT COUNT(*) FROM pii.customers VERSION AS OF $1',
      {
        token: tokens.auditor,
        namespace: ['gold'],
        parameters: [piiSnapshots[0]],
      },
    );
    assert.equal(firstHalf, 60n);
  });

  await t.test('read metadata tables of a permitted table', async () => {
    for (const query of [
      'SELECT COUNT(*) FROM daily_kpis.snapshots',
      'SELECT COUNT(*) FROM gold.daily_kpis.snapshots',
    ]) {
      const [[count]] = await lake.rows(query, {
        token: tokens.analyst,
        namespace: ['gold'],
      });
      assert.equal(count, 1n);
    }
    const snapshots = await lake.rows(
      'SELECT snapshot_id FROM pii.customers.snapshots ' +
        'ORDER BY committed_at',
      { token: tokens.auditor, namespace: ['gold'] },
    );
    assert.deepEqual(snapshots.map(([snapshot]) => snapshot), piiSnapshots);
  });

  await t.test('stop CTAS and INSERT SELECT from laundering data', async () => {
    const before = await admin.countRows(id.events);
    await expectDenied(await sqlAs(
      tokens.bot,
      'CREATE TABLE bronze.customer_dump AS SELECT * FROM pii.customers',
      ['bronze'],
      'execute',
    ));
    await expectDenied(await sqlAs(
      tokens.bot,
      'INSERT INTO events SELECT customer_id, customer_id, ' +
        'CAST(revenue AS STRING) FROM gold.margins',
      ['bronze'],
      'execute',
    ));
    assert.deepEqual(await admin.listTables(['bronze']), [id.events]);
    assert.equal(await admin.countRows(id.events), before);
  });

  await t.test('keep restricted names out of listings', async () => {
    const listed = await lake.rest('GET', '/v1/namespaces', undefined, {
      token: tokens.analyst,
    });
    assert.deepEqual(listed.body.namespaces, [['gold']]);
    assert.deepEqual(
      await lake.rows('SHOW NAMESPACES', {
        token: tokens.analyst,
        namespace: ['gold'],
      }),
      [['gold']],
    );
    await expectDenied(await sqlAs(tokens.analyst, 'SHOW TABLES IN pii'));
    const piiTables = await lake.rest(
      'GET',
      '/v1/namespaces/pii/tables',
      undefined,
      { token: tokens.analyst },
    );
    assert.equal(piiTables.status, 403);
    assert.equal(piiTables.body.identifiers, undefined);

    // The contractor sees only the one approved gold table.
    const contractorTablesListed = await lake.rest(
      'GET',
      '/v1/namespaces/gold/tables',
      undefined,
      { token: tokens.contractor },
    );
    assert.deepEqual(contractorTablesListed.body.identifiers, [id.kpis]);
    assert.deepEqual(
      await lake.rows('SHOW TABLES IN gold', {
        token: tokens.contractor,
        namespace: ['gold'],
      }),
      [['gold', 'daily_kpis']],
    );
    await expectDenied(await sqlAs(
      tokens.contractor,
      'SELECT COUNT(*) FROM margins',
    ));

    // Existing and missing restricted tables are indistinguishable.
    const existing = await lake.rest(
      'HEAD',
      '/v1/namespaces/pii/tables/customers',
      undefined,
      { token: tokens.analyst },
    );
    const missing = await lake.rest(
      'HEAD',
      '/v1/namespaces/pii/tables/no_such_table',
      undefined,
      { token: tokens.analyst },
    );
    assert.equal(existing.status, missing.status);
    const existingSql = await expectDenied(await sqlAs(
      tokens.analyst,
      'SELECT 1 FROM pii.customers',
    ));
    const missingSql = await expectDenied(await sqlAs(
      tokens.analyst,
      'SELECT 1 FROM pii.no_such_table',
    ));
    assert.deepEqual(existingSql, missingSql);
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
    const analyst = await lake.connect({ token: tokens.analyst });
    assert.deepEqual(await analyst.listViews(['gold']), [view]);
    const loaded = await analyst.loadView(view);
    const [representation] = loaded.metadata.versions[0].representations;
    // A BI tool expands the view and runs it as the caller.
    await expectDenied(await sqlAs(tokens.analyst, representation.sql));
    const [[rows]] = await lake.rows(
      `SELECT COUNT(*) FROM (${representation.sql}) expanded`,
      { token: tokens.auditor, namespace: ['gold'] },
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
    assert.ok(denials.length >= 15);
    for (const body of denials) {
      const text = JSON.stringify(body);
      assert.ok(!text.includes(lake.warehouse), text);
      assert.doesNotMatch(text, /file:|\/tmp\/|metadata\.json/u);
      assert.ok(!text.includes('ssn_last4'), text);
    }
  });

  await t.test('audit role and grant management by the platform team', async () => {
    const base = '/management/v1/catalog/iceberg';
    const role = await lake.rest('POST', `${base}/roles`, {
      'role-id': 'gold_readers',
      properties: { team: 'analytics' },
    });
    assert.equal(role.status, 201);
    const binding = await lake.rest(
      'POST',
      `${base}/roles/gold_readers/bindings`,
      { 'identity-role-id': 'okta-group-analytics' },
    );
    assert.equal(binding.status, 204);
    const goldGrant = {
      subject: { type: 'catalog-role', id: 'gold_readers' },
      resource: { type: 'namespace', namespace: ['gold'] },
      action: 'table.read',
    };
    const piiGrant = {
      subject: { type: 'catalog-role', id: 'ghost_role' },
      resource: { type: 'namespace', namespace: ['pii'] },
      action: 'table.read',
    };
    // A batch naming an unknown role applies nothing.
    const rejected = await lake.rest('POST', `${base}/grants`, {
      writes: [goldGrant, piiGrant],
      deletes: [],
    });
    assert.equal(rejected.status, 404);
    const listGold = () => lake.rest(
      'GET',
      `${base}/grants?resourceType=namespace&namespace=gold`,
    );
    assert.deepEqual((await listGold()).body.grants, []);
    const applied = await lake.rest('POST', `${base}/grants`, {
      writes: [goldGrant],
      deletes: [],
    });
    assert.equal(applied.status, 204);
    const listed = (await listGold()).body.grants;
    assert.equal(listed.length, 1);
    assert.equal(listed[0].subject.id, 'gold_readers');

    // Analysts cannot grant themselves PII or read the audit trail.
    const escalation = await lake.rest('POST', `${base}/roles`, {
      'role-id': 'analyst_superuser',
    }, { token: tokens.analyst });
    assert.equal(escalation.status, 403);
    const peek = await lake.rest(
      'GET',
      '/management/v1/audit-events?catalogId=iceberg',
      undefined,
      { token: tokens.analyst },
    );
    assert.equal(peek.status, 403);

    const denied = await lake.rest(
      'GET',
      '/management/v1/audit-events?catalogId=iceberg' +
        '&principalId=analyst&outcome=denied',
    );
    assert.equal(denied.status, 200);
    const actions = denied.body['authorization-events']
      .map((event) => event.action)
      .sort();
    assert.deepEqual(actions, ['audit.list', 'role.create']);
    for (const event of denied.body['authorization-events']) {
      assert.equal(event.principal.id, 'analyst');
      assert.equal(event.outcome, 'denied');
    }
    const allowed = await lake.rest(
      'GET',
      '/management/v1/audit-events?catalogId=iceberg' +
        '&principalId=platform-admin&outcome=allowed',
    );
    const adminActions = new Set(allowed.body['authorization-events']
      .map((event) => event.action));
    for (const action of ['role.create', 'role.binding.add',
      'grant.apply', 'grant.list']) {
      assert.ok(adminActions.has(action), action);
    }
    lake.assertNoServerErrors();
  });
});
