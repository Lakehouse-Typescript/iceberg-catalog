// Workflow 08: governed, multi-tenant access to a shared lakehouse.
//
// The platform team manages catalog roles, identity-provider bindings, and
// namespace grants through the catalog's management API. A policy engine
// syncs those grants and answers the server's `authorize` callback, with one
// extra rule: namespaces classified as restricted never inherit grants from
// their parent. Marketing and finance analysts, the ETL service account, and
// a privacy steward then use REST, server SQL, and the TypeScript client,
// and every boundary is checked from the caller's side.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  money,
  namespacePath,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const identities = new Map([
  ['tok-admin', { subject: 'platform-admin', group: 'grp-platform' }],
  ['tok-etl', { subject: 'svc-etl', group: 'grp-data-eng' }],
  ['tok-mkt', { subject: 'ana.marketing', group: 'grp-mkt' }],
  ['tok-fin', { subject: 'fred.finance', group: 'grp-fin' }],
  ['tok-steward', { subject: 'pia.steward', group: 'grp-privacy' }],
]);
const management = '/management/v1/catalog/iceberg';
const roleBindings = {
  marketing_analysts: 'grp-mkt',
  finance_analysts: 'grp-fin',
  data_engineers: 'grp-data-eng',
  privacy_stewards: 'grp-privacy',
};
const grantPlan = [
  ['marketing_analysts', ['marketing'], 'table.read'],
  ['finance_analysts', ['finance'], 'table.read'],
  ['data_engineers', ['marketing'], 'table.read'],
  ['data_engineers', ['marketing'], 'table.write'],
  ['data_engineers', ['finance'], 'table.read'],
  ['data_engineers', ['finance'], 'table.write'],
  ['privacy_stewards', ['finance', 'pii'], 'table.read'],
  ['privacy_stewards', ['finance', 'pii'], 'table.write'],
];
const governedNamespaces = [['marketing'], ['finance'], ['finance', 'pii']];

function principalFrom(header) {
  const match = /^Bearer (.+)$/u.exec(header ?? '');
  const identity = match ? identities.get(match[1]) : undefined;
  return identity && {
    subject: identity.subject,
    attributes: { group: identity.group },
  };
}

function resourceNamespace(resource) {
  switch (resource.kind) {
    case 'namespace':
    case 'sql':
      return resource.namespace;
    case 'table':
    case 'view':
    case 'function':
      return resource.identifier.namespace;
    default:
      return [];
  }
}

const startsWith = (namespace, prefix) =>
  prefix.length <= namespace.length &&
  prefix.every((part, index) => namespace[index] === part);

/** A small policy engine fed from the catalog's grant store. */
function createPolicy() {
  const state = { bindings: new Map(), grants: [], restricted: [] };
  const decisions = [];
  const allows = (principal, action, resource) => {
    if (principal.subject === 'platform-admin') {
      return true;
    }
    if (resource.kind === 'catalog') {
      return action === 'read';
    }
    const namespace = resourceNamespace(resource);
    const roles = state.bindings.get(principal.attributes.group) ?? new Set();
    // Restricted namespaces only honor grants made directly on them.
    const restricted = state.restricted.find((candidate) =>
      startsWith(namespace, candidate));
    return state.grants.some((grant) =>
      roles.has(grant.role) &&
      grant.action === `table.${action}` &&
      startsWith(namespace, grant.namespace) &&
      (!restricted || startsWith(grant.namespace, restricted)));
  };
  return {
    state,
    decisions,
    authorize({ principal, action, resource }) {
      const allowed = allows(principal, action, resource);
      decisions.push({
        subject: principal.subject,
        action,
        kind: resource.kind,
        target: resource.kind === 'table'
          ? [...resource.identifier.namespace, resource.identifier.name]
            .join('.')
          : resourceNamespace(resource).join('.'),
        allowed,
      });
      return allowed;
    },
  };
}

test('08 governed multi-tenant access driven by catalog roles and grants', async (t) => {
  const policy = createPolicy();
  const lake = await startLakehouse(t, {
    authenticate: (request) =>
      principalFrom(request.headers.get('authorization')),
    authorize: policy.authorize,
    authorizationManagement: {
      authorize: ({ request }) =>
        principalFrom(request.headers.get('authorization'))?.subject ===
          'platform-admin',
    },
  });
  const as = (token) => lake.connect({ token });
  const admin = await as('tok-admin');
  const random = seededRandom(808);
  const manage = (method, path, body, token = 'tok-admin') =>
    lake.rest(method, `${management}${path}`, body, { token });

  const syncPolicy = async () => {
    const bindings = new Map();
    for (const role of Object.keys(roleBindings)) {
      const listed = await manage('GET', `/roles/${role}/bindings`);
      for (const binding of listed.body.bindings) {
        const group = binding['identity-role-id'];
        bindings.set(group, (bindings.get(group) ?? new Set()).add(role));
      }
    }
    const grants = [];
    const restricted = [];
    for (const namespace of governedNamespaces) {
      const query = namespace.map((part) =>
        `namespace=${encodeURIComponent(part)}`).join('&');
      const listed = await manage(
        'GET', `/grants?resourceType=namespace&${query}`);
      for (const grant of listed.body.grants) {
        grants.push({
          role: grant.subject.id,
          namespace: grant.resource.namespace,
          action: grant.action,
        });
      }
      const properties = await admin.loadNamespace(namespace);
      if (properties.classification === 'restricted') {
        restricted.push(namespace);
      }
    }
    Object.assign(policy.state, { bindings, grants, restricted });
  };

  const campaigns = Array.from({ length: 30 }, (_, index) => ({
    campaign_id: index + 1,
    channel: random.pick(['search', 'social', 'display', 'email']),
    spend: money(BigInt(random.integer(10_000, 900_000))),
  }));

  await t.test('reject callers without valid credentials', async () => {
    const anonymous = await lake.rest('GET', '/v1/namespaces', undefined, {
      token: 'not-a-real-token',
    });
    assert.equal(anonymous.status, 401);
    const missing = await fetch(`${lake.base}/v1/config`);
    assert.equal(missing.status, 401);
    assert.match(missing.headers.get('www-authenticate') ?? '', /^Bearer/u);
    await assert.rejects(lake.connect({ token: 'expired-token' }));
  });

  await t.test('provision namespaces, roles, bindings, and grants', async () => {
    await admin.createNamespace(['marketing'], { owner: 'growth' });
    await admin.createNamespace(['finance'], { owner: 'fp-and-a' });
    await admin.createNamespace(['finance', 'pii'], {
      owner: 'privacy-office',
      classification: 'restricted',
    });
    for (const [role, group] of Object.entries(roleBindings)) {
      const created = await manage('POST', '/roles', {
        'role-id': role,
        properties: { 'managed-by': 'terraform' },
      });
      assert.equal(created.status, 201);
      const bound = await manage('POST', `/roles/${role}/bindings`, {
        'identity-role-id': group,
      });
      assert.equal(bound.status, 204);
    }
    const applied = await manage('POST', '/grants', {
      writes: grantPlan.map(([role, namespace, action]) => ({
        subject: { type: 'catalog-role', id: role },
        resource: { type: 'namespace', namespace },
        action,
      })),
      deletes: [],
    });
    assert.equal(applied.status, 204);
    await syncPolicy();
    assert.equal(policy.state.grants.length, grantPlan.length);
    assert.deepEqual(policy.state.restricted, [['finance', 'pii']]);
  });

  await t.test('let only the platform admin change grants, and audit attempts', async () => {
    const escalation = await manage('POST', '/grants', {
      writes: [{
        subject: { type: 'catalog-role', id: 'marketing_analysts' },
        resource: { type: 'namespace', namespace: ['finance', 'pii'] },
        action: 'table.read',
      }],
      deletes: [],
    }, 'tok-mkt');
    assert.equal(escalation.status, 403);
    const audit = await lake.rest('GET',
      '/management/v1/audit-events?catalogId=iceberg&pageSize=100',
      undefined, { token: 'tok-admin' });
    assert.equal(audit.status, 200);
    const attempt = audit.body['authorization-events'].find((event) =>
      event.principal.id === 'ana.marketing' &&
      event.action === 'grant.apply');
    assert.equal(attempt?.outcome, 'denied');
    assert.deepEqual(attempt.resources, [
      { type: 'namespace', namespace: ['finance', 'pii'] },
    ]);
  });

  await t.test('load domain data with the ETL service account', async () => {
    const etl = await as('tok-etl');
    await etl.createTable({ namespace: ['marketing'], name: 'campaigns' }, {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'campaign_id', required: true, type: 'int' },
        { id: 2, name: 'channel', required: true, type: 'string' },
        { id: 3, name: 'spend', required: true, type: 'decimal(12,2)' },
      ],
    });
    await etl.append({ namespace: ['marketing'], name: 'campaigns' },
      campaigns);
    await lake.execute(
      'CREATE TABLE revenue AS SELECT * FROM VALUES ' +
        "('2026-10', 125000.00), ('2026-11', 131500.50) AS r(month, amount)",
      { namespace: ['finance'], token: 'tok-etl' },
    );
    // Separation of duties: the ETL account cannot touch personal data.
    const denied = await lake.sqlFailure(
      'CREATE TABLE finance.pii.customers (customer_id BIGINT, email STRING)',
      { namespace: ['finance'], mode: 'execute', token: 'tok-etl' },
    );
    assert.equal(denied.status, 403);
  });

  await t.test('let the privacy steward manage restricted data only', async () => {
    const sql = { namespace: ['finance', 'pii'], token: 'tok-steward' };
    await lake.execute(
      'CREATE TABLE customers (customer_id BIGINT, email STRING, ' +
        'country STRING)',
      sql,
    );
    await lake.execute(
      "INSERT INTO customers VALUES (1, 'ana@example.com', 'US'), " +
        "(2, 'bo@example.com', 'DE'), (3, 'cy@example.com', 'US')",
      sql,
    );
    assert.deepEqual(
      await lake.rows(
        'SELECT country, COUNT(*) FROM customers GROUP BY country ' +
          'ORDER BY country',
        sql,
      ),
      [['DE', 1n], ['US', 2n]],
    );
    const revenue = await lake.sqlFailure('SELECT * FROM finance.revenue', sql);
    assert.equal(revenue.status, 403);
  });

  await t.test('scope the marketing analyst to marketing data', async () => {
    const sql = { namespace: ['marketing'], token: 'tok-mkt' };
    const bySpend = await lake.rows(
      'SELECT channel, COUNT(*), SUM(spend) FROM campaigns ' +
        'GROUP BY channel ORDER BY channel',
      sql,
    );
    assert.equal(
      bySpend.reduce((sum, [, count]) => sum + count, 0n),
      BigInt(campaigns.length),
    );
    for (const query of [
      'SELECT * FROM finance.revenue',
      'SELECT c.channel FROM campaigns c JOIN finance.revenue r ON TRUE',
      'SELECT * FROM finance.pii.customers',
      'SELECT * FROM finance.pii.customers.snapshots',
    ]) {
      const denied = await lake.sqlFailure(query, sql);
      assert.equal(denied.status, 403, query);
      assert.equal(denied.error.sqlCode, 'ACCESS_DENIED', query);
    }
    const write = await lake.sqlFailure(
      'INSERT INTO campaigns VALUES (99, $1, 1.00)',
      { ...sql, mode: 'execute', parameters: ['tv'] },
    );
    assert.equal(write.status, 403);

    const analyst = await as('tok-mkt');
    const rows = await collect(analyst.scan(
      { namespace: ['marketing'], name: 'campaigns' }));
    assert.equal(rows.length, campaigns.length);
    await assert.rejects(
      analyst.loadTable({ namespace: ['finance'], name: 'revenue' }),
      (error) => error.status === 403,
    );
    await assert.rejects(
      analyst.append({ namespace: ['marketing'], name: 'campaigns' },
        [{ campaign_id: 100, channel: 'tv', spend: '1.00' }]),
      (error) => error.status === 403,
    );
    const pii = await lake.rest('GET',
      `/v1/namespaces/${namespacePath(['finance', 'pii'])}/tables`,
      undefined, { token: 'tok-mkt' });
    assert.equal(pii.status, 403);
  });

  await t.test('keep restricted data out of the finance analyst view', async () => {
    const sql = { namespace: ['finance'], token: 'tok-fin' };
    assert.deepEqual(
      await lake.rows('SELECT month, amount FROM revenue ORDER BY month',
        sql),
      [['2026-10', '125000.00'], ['2026-11', '131500.50']],
    );
    const inherited = await lake.sqlFailure(
      'SELECT COUNT(*) FROM finance.pii.customers', sql);
    assert.equal(inherited.status, 403);
    const marketing = await lake.sqlFailure(
      'SELECT COUNT(*) FROM marketing.campaigns', sql);
    assert.equal(marketing.status, 403);
  });

  await t.test('revoke access during offboarding and enforce it immediately', async () => {
    const revoked = await manage('POST', '/grants', {
      writes: [],
      deletes: [{
        subject: { type: 'catalog-role', id: 'marketing_analysts' },
        resource: { type: 'namespace', namespace: ['marketing'] },
        action: 'table.read',
      }],
    });
    assert.equal(revoked.status, 204);
    await syncPolicy();
    const denied = await lake.sqlFailure('SELECT COUNT(*) FROM campaigns',
      { namespace: ['marketing'], token: 'tok-mkt' });
    assert.equal(denied.status, 403);
  });

  await t.test('record every denial in the access decision log', async () => {
    const denials = policy.decisions.filter(({ allowed }) => !allowed);
    const deniedTargets = new Set(denials.map(({ subject, action, target }) =>
      `${subject}:${action}:${target}`));
    for (const expected of [
      'ana.marketing:read:finance.revenue',
      'ana.marketing:read:finance.pii.customers',
      'ana.marketing:write:marketing.campaigns',
      'ana.marketing:read:marketing',
      'fred.finance:read:finance.pii',
      'fred.finance:read:marketing',
      'pia.steward:read:finance',
      'svc-etl:write:finance.pii',
    ]) {
      assert.ok(deniedTargets.has(expected), `missing denial ${expected}`);
    }
    assert.ok(!denials.some(({ subject }) => subject === 'platform-admin'));
    lake.assertNoServerErrors();
  });
});
