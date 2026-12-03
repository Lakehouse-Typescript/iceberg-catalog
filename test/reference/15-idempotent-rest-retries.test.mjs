// Reference workflow 15: REST retries through a flaky load balancer, on
// Polaris with the iceberg-typescript client and Spark (Iceberg Java).
//
// The scenario of test/workflows/15: an orchestrator's loader talks to the
// catalog through a load balancer that sometimes resets the connection after
// the catalog already applied a change. Polaris does not advertise or honor
// `Idempotency-Key` (it only parses the header as a UUID), so a keyed retry
// is a brand-new request. The workflow records what each client does when a
// response is lost (reconcile, report an unknown outcome, or fail), checks
// that nothing is applied twice, and that every retry is still
// authenticated and authorized.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import test from 'node:test';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const tableSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'order_id', required: true, type: 'long' },
    { id: 2, name: 'status', required: true, type: 'string' },
  ],
};

/** Deterministic UUIDv7 keys, like an orchestrator deriving one per task. */
function taskKey(sequence) {
  const suffix = sequence.toString(16).padStart(12, '0');
  return `01938c2e-7f00-7${suffix.slice(0, 3)}-8000-${suffix}`;
}

/**
 * A reverse proxy that forwards every request to Polaris but can cut the
 * client connection after Polaris has answered.
 */
async function flakyLoadBalancer(t, upstream, shouldDrop) {
  const log = [];
  const proxy = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) {
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    const headers = { ...request.headers };
    delete headers.host;
    delete headers['content-length'];
    const answer = await fetch(`${upstream}${request.url}`, {
      method: request.method,
      headers,
      ...(body.length > 0 && { body }),
    });
    const payload = Buffer.from(await answer.arrayBuffer());
    const entry = {
      method: request.method,
      path: request.url.split('?')[0],
      key: request.headers['idempotency-key'],
      status: answer.status,
      dropped: false,
    };
    log.push(entry);
    if (shouldDrop(entry)) {
      entry.dropped = true;
      request.socket.destroy();
      return;
    }
    const forwarded = {};
    answer.headers.forEach((value, name) => {
      if (!['content-encoding', 'content-length', 'transfer-encoding']
        .includes(name)) {
        forwarded[name] = value;
      }
    });
    response.writeHead(answer.status, forwarded);
    response.end(payload);
  });
  await new Promise((resolve) => proxy.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => {
    proxy.closeAllConnections();
    proxy.close(resolve);
  }));
  return { base: `http://127.0.0.1:${proxy.address().port}`, log };
}

const mutations = (log) => log.filter(({ method }) =>
  method !== 'GET' && method !== 'HEAD');

function connectThrough(lake, base) {
  return RestCatalog.connect(`${base}/api/catalog`, {
    token: lake.adminToken,
    warehouse: lake.catalogName,
    headers: { 'polaris-realm': lake.state.realm },
    allowLocalFileIO: true,
  });
}

test('15 REST retries through a flaky load balancer on Polaris', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const keyed = (method, path, body, key, options = {}) => lake.rest(
    method,
    path,
    body,
    { ...options, headers: { 'idempotency-key': key } },
  );
  const metadataLog = async (name) =>
    (await catalog.loadTableMetadata({ namespace: ['orders_raw'], name }))
      .metadata['metadata-log'].length;

  await t.test('check whether Polaris advertises idempotency', async () => {
    const config = await lake.rest('GET',
      `/v1/config?warehouse=${lake.catalogName}`);
    assert.equal(config.status, 200);
    assert.equal(config.body['idempotency-key-lifetime'], undefined);
  });

  await t.test('replay namespace and table creation for the same key', {
    skip: 'UNSUPPORTED Polaris: Idempotency-Key responses are not stored ' +
      'or replayed',
  }, () => {});

  await t.test('treat a keyed retry as a brand-new request', async () => {
    const request = {
      namespace: ['orders_raw'],
      properties: { owner: 'checkout-ingest' },
    };
    const first = await keyed('POST', '/v1/namespaces', request, taskKey(1));
    const retry = await keyed('POST', '/v1/namespaces', request, taskKey(1));
    assert.deepEqual([first.status, retry.status], [200, 409]);
    assert.equal(retry.body.error.type, 'AlreadyExistsException');
    const create = { name: 'orders', schema: tableSchema };
    const created = await keyed('POST', '/v1/namespaces/orders_raw/tables',
      create, taskKey(2));
    const again = await keyed('POST', '/v1/namespaces/orders_raw/tables',
      create, taskKey(2));
    assert.deepEqual([created.status, again.status], [200, 409]);
    assert.deepEqual(
      (await catalog.listTables(['orders_raw'])).map(({ name }) => name),
      ['orders'],
    );
  });

  await t.test('reject a reused key for a different request', {
    skip: 'UNSUPPORTED Polaris: keys are not remembered, so reuse for a ' +
      'different request is not detected and UUIDv7 is not required',
  }, () => {});

  await t.test('parse the Idempotency-Key header as a UUID only', async () => {
    const statuses = [];
    for (const [index, key] of ['retry-1',
      '01938c2e-7f00-4000-8000-000000000001', ''].entries()) {
      statuses.push((await keyed('POST', '/v1/namespaces', {
        namespace: [`orders_probe_${index}`],
      }, key)).status);
    }
    // A non-UUID is a 400; a UUIDv4 and an empty header are accepted.
    assert.deepEqual(statuses, [400, 200, 200]);
    assert.equal(await catalog.namespaceExists(['orders_probe_0']), false);
    const listing = await keyed('GET', '/v1/namespaces', undefined,
      'not-a-key');
    assert.equal(listing.status, 200);
  });

  await t.test('collapse concurrent duplicate commits into one execution', {
    skip: 'UNSUPPORTED Polaris: no replay; duplicates surface as 409 ' +
      'conflicts (see the next subtest)',
  }, () => {});

  await t.test('serialize concurrent duplicate commits', async () => {
    const before = await metadataLog('orders');
    const { metadata } = await catalog.loadTableMetadata({
      namespace: ['orders_raw'],
      name: 'orders',
    });
    const commit = {
      requirements: [
        { type: 'assert-table-uuid', uuid: metadata['table-uuid'] },
        { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': null },
      ],
      updates: [{
        action: 'set-properties',
        updates: { 'ingest.watermark': '2026-12-02T00:00:00Z' },
      }],
    };
    const responses = await Promise.all(Array.from({ length: 8 }, () =>
      keyed('POST', '/v1/namespaces/orders_raw/tables/orders', commit,
        taskKey(3))));
    const statuses = responses.map(({ status }) => status);
    // One commit wins; Polaris rejects the concurrent duplicates.
    assert.deepEqual(statuses.filter((status) => status === 200), [200],
      `statuses: ${statuses}`);
    assert.ok(statuses.every((status) => status === 200 || status === 409),
      `statuses: ${statuses}`);
    assert.equal(await metadataLog('orders'), before + 1);
  });

  await t.test('replay deletes, and refuse a retry that flips the purge flag', {
    skip: 'UNSUPPORTED Polaris: no Idempotency-Key replay',
  }, () => {});

  await t.test('apply property updates and removals in one request', {
    todo: 'BUG Polaris: POST /namespaces/{ns}/properties with both ' +
      '`updates` and `removals` always answers 409 CommitConflictException ' +
      '("Concurrent modification") yet persists the updates and drops the ' +
      'removals; either part alone succeeds',
  }, async () => {
    const path = '/v1/namespaces/orders_raw/properties';
    const change = { updates: { tier: 'gold' }, removals: ['owner'] };
    const response = await lake.rest('POST', path, change);
    const properties = await catalog.loadNamespace(['orders_raw']);
    assert.deepEqual(
      { status: response.status, owner: properties.owner,
        tier: properties.tier },
      { status: 200, owner: undefined, tier: 'gold' },
    );
  });

  await t.test('commit a multi-table transaction exactly once', async () => {
    const returns = { namespace: ['orders_raw'], name: 'returns' };
    await catalog.createTable(returns, tableSchema);
    const before = [await metadataLog('orders'), await metadataLog('returns')];
    const transaction = {
      'table-changes': ['orders', 'returns'].map((name) => ({
        identifier: { namespace: ['orders_raw'], name },
        requirements: [],
        updates: [{
          action: 'set-properties',
          updates: { 'ingest.batch': '2026-12-02T01' },
        }],
      })),
    };
    const response = await keyed('POST', '/v1/transactions/commit',
      transaction, taskKey(8));
    assert.equal(response.status, 204);
    assert.deepEqual(
      [await metadataLog('orders'), await metadataLog('returns')],
      before.map((length) => length + 1),
    );
  });

  await t.test('survive dropped responses with the TypeScript client', async () => {
    const drops = new Map([
      ['POST tables', 1],
      ['POST shipments', 1],
      ['DELETE shipments_old', 1],
    ]);
    const balancer = await flakyLoadBalancer(t, lake.base, (entry) => {
      const route = `${entry.method} ${entry.path.split('/').at(-1)}`;
      const remaining = drops.get(route) ?? 0;
      drops.set(route, remaining - 1);
      return remaining > 0;
    });
    const loader = await connectThrough(lake, balancer.base);
    const shipments = { namespace: ['orders_raw'], name: 'shipments' };

    // Without idempotency the client cannot retry a create blindly, so it
    // reports an unknown outcome; the table does exist.
    await assert.rejects(
      loader.createTable(shipments, tableSchema, { formatVersion: 2 }),
      (error) => error.name === 'RestCommitUnknownError',
    );
    assert.equal(await catalog.tableExists(shipments), true);
    // A lost append is reconciled against the table's metadata.
    await loader.append(shipments, [
      { order_id: 1n, status: 'packed' },
      { order_id: 2n, status: 'shipped' },
    ]);
    const { metadata } = await catalog.loadTableMetadata(shipments);
    assert.equal(metadata.snapshots.length, 1);
    assert.equal(await catalog.countRows(shipments), 2n);

    const retired = { namespace: ['orders_raw'], name: 'shipments_old' };
    await catalog.createTable(retired, tableSchema);
    await assert.rejects(
      loader.dropTable(retired),
      (error) => error.name === 'RestCommitUnknownError',
    );
    assert.equal(await catalog.tableExists(retired), false);

    // Each lost mutation was sent once, unkeyed, and never repeated.
    const dropped = mutations(balancer.log).filter((entry) => entry.dropped);
    assert.equal(dropped.length, 3);
    assert.ok(dropped.every((entry) => entry.key === undefined));
    assert.equal(mutations(balancer.log).length, 3);
  });

  await t.test('keep a Spark commit whose response was lost', async () => {
    await lake.execute(
      'CREATE TABLE orders_raw.spark_orders (order_id BIGINT, status STRING)',
      { namespace: ['orders_raw'] },
    );
    let drops = 1;
    const balancer = await flakyLoadBalancer(t, lake.base, (entry) =>
      entry.method === 'POST' && entry.path.endsWith('/tables/spark_orders') &&
      drops-- > 0);
    const response = await lake.sqlRequest(
      "INSERT INTO spark_orders VALUES (7, 'placed'), (8, 'packed')",
      {
        namespace: ['orders_raw'],
        mode: 'execute',
        catalogConf: { uri: `${balancer.base}/api/catalog` },
      },
    );
    const failure = await response.json();
    assert.notEqual(response.status, 200);
    lake.takeServerErrors();
    // The job failed, but the commit landed exactly once with its files.
    assert.deepEqual(
      await lake.rows('SELECT order_id, status FROM spark_orders ORDER BY 1',
        { namespace: ['orders_raw'] }),
      [[7n, 'placed'], [8n, 'packed']],
    );
    const [[snapshots]] = await lake.rows(
      'SELECT COUNT(*) FROM orders_raw.spark_orders.snapshots',
      { namespace: ['orders_raw'] },
    );
    assert.equal(snapshots, 1n);
    assert.equal(mutations(balancer.log).length, 1);
    t.diagnostic(`spark lost-commit error: ${failure.error.icebergType}`);
  });

  await t.test('report a lost Spark commit as an unknown outcome', {
    todo: 'BUG Iceberg Java: HTTPClient turns a reset after the request ' +
      'was sent (NoHttpResponseException) into a generic RESTException, ' +
      'not CommitStateUnknownException, so Spark reports a plain failure ' +
      'for a commit that landed and a naive retry duplicates the batch',
  }, async () => {
    await lake.execute(
      'CREATE TABLE orders_raw.spark_unknown (order_id BIGINT)',
      { namespace: ['orders_raw'] },
    );
    let drops = 1;
    const balancer = await flakyLoadBalancer(t, lake.base, (entry) =>
      entry.method === 'POST' &&
      entry.path.endsWith('/tables/spark_unknown') && drops-- > 0);
    const response = await lake.sqlRequest(
      'INSERT INTO spark_unknown VALUES (1)',
      {
        namespace: ['orders_raw'],
        mode: 'execute',
        catalogConf: { uri: `${balancer.base}/api/catalog` },
      },
    );
    const { error } = await response.json();
    lake.takeServerErrors();
    assert.equal(error.icebergType,
      'org.apache.iceberg.exceptions.CommitStateUnknownException');
  });

  await t.test('authenticate and authorize every retry', async () => {
    const loader = await lake.principal('etl_loader', [
      { type: 'catalog', privilege: 'NAMESPACE_CREATE' },
    ]);
    const analyst = await lake.principal('analyst', [
      { type: 'catalog', privilege: 'NAMESPACE_LIST' },
    ]);
    const request = { namespace: ['orders_curated'] };
    const created = await keyed('POST', '/v1/namespaces', request,
      taskKey(6), { token: loader.token });
    assert.equal(created.status, 200);
    const anonymous = await keyed('POST', '/v1/namespaces', request,
      taskKey(6), { token: 'stolen-or-expired' });
    assert.equal(anonymous.status, 401);
    const denied = await keyed('POST', '/v1/namespaces', request, taskKey(6),
      { token: analyst.token });
    assert.equal(denied.status, 403);

    // Revoking the grant takes effect on the very next request.
    const grants = `/catalogs/${lake.catalogName}/catalog-roles/` +
      `${loader.name}_catalog_role/grants`;
    const grant = { type: 'catalog', privilege: 'NAMESPACE_CREATE' };
    const revoked = await lake.management('POST', grants, { grant });
    assert.ok(revoked.status < 300, JSON.stringify(revoked.body));
    const afterRevocation = await keyed('POST', '/v1/namespaces',
      { namespace: ['orders_curated_v2'] }, taskKey(9),
      { token: loader.token });
    assert.equal(afterRevocation.status, 403);
    const regranted = await lake.management('PUT', grants, { grant });
    assert.equal(regranted.status, 201);
    const restored = await keyed('POST', '/v1/namespaces',
      { namespace: ['orders_curated_v2'] }, taskKey(9),
      { token: loader.token });
    assert.equal(restored.status, 200);
    lake.assertNoServerErrors();
  });
});

test('15b without idempotency the client reconciles a lost commit response', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  let drops = 1;
  const balancer = await flakyLoadBalancer(t, lake.base, (entry) =>
    entry.method === 'POST' && entry.path.endsWith('/tables/orders') &&
    drops-- > 0);
  const loader = await connectThrough(lake, balancer.base);
  await loader.createNamespace(['shop']);
  const orders = { namespace: ['shop'], name: 'orders' };
  await loader.createTable(orders, tableSchema, { formatVersion: 2 });
  await loader.append(orders, [{ order_id: 7n, status: 'placed' }]);

  const commits = mutations(balancer.log).filter(({ path }) =>
    path.endsWith('/tables/orders'));
  assert.equal(commits.length, 1);
  assert.equal(commits[0].key, undefined);
  assert.equal(commits[0].dropped, true);
  const catalog = await lake.connect();
  const { metadata } = await catalog.loadTableMetadata(orders);
  assert.equal(metadata.snapshots.length, 1);
  assert.equal(await catalog.countRows(orders), 1n);
  lake.assertNoServerErrors();
});
