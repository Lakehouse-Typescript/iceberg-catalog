// Workflow 15: safe REST retries with idempotency keys.
//
// An orchestrator drives a REST-native loader through a load balancer that
// sometimes resets connections after the catalog has already applied a
// change. The platform team enables REST idempotency with a shared store,
// so a retry with the same UUIDv7 `Idempotency-Key` receives the original
// response instead of repeating the mutation. The workflow verifies the
// advertised key lifetime, replays creates, commits, and deletes, rejects
// key reuse for a different request (including a flipped purge flag),
// collapses concurrent duplicates into one execution, survives dropped
// responses end to end with the TypeScript client, and proves that every
// replay is still authenticated and authorized.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import test from 'node:test';
import { engineerToken, startLakehouse } from './lakehouse.mjs';

const analystToken = 'workflow-analyst-token';
const tableSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'order_id', required: true, type: 'long' },
    { id: 2, name: 'status', required: true, type: 'string' },
  ],
};

/**
 * An in-memory `CatalogRestIdempotencyStore`: one execution per key and
 * fingerprint, replays of stored responses, rejection of reused keys, and
 * no caching of timeouts, throttling, or server errors.
 */
function memoryIdempotencyStore() {
  const entries = new Map();
  const inFlight = new Map();
  const executions = new Map();
  const stats = { replays: 0, conflicts: 0, lifetimes: new Set() };
  return {
    stats,
    executionsFor: (key) => executions.get(key.toLowerCase()) ?? 0,
    async run(request, execute) {
      stats.lifetimes.add(request.lifetimeMs);
      const id = `${request.scope}\u0000${request.key}`;
      while (inFlight.has(id)) {
        await inFlight.get(id);
      }
      const entry = entries.get(id);
      if (entry && entry.expiresAt > Date.now()) {
        if (entry.fingerprint !== request.fingerprint) {
          stats.conflicts += 1;
          return Response.json({
            error: {
              message: 'Idempotency-Key was used for a different request',
              type: 'UnprocessableEntityException',
              code: 422,
            },
          }, { status: 422 });
        }
        stats.replays += 1;
        return entry.response.clone();
      }
      let release;
      inFlight.set(id, new Promise((resolve) => {
        release = resolve;
      }));
      try {
        executions.set(request.key, (executions.get(request.key) ?? 0) + 1);
        const response = await execute();
        if (response.status < 500 && ![408, 429].includes(response.status)) {
          entries.set(id, {
            fingerprint: request.fingerprint,
            response: response.clone(),
            expiresAt: Date.now() + request.lifetimeMs,
          });
        }
        return response;
      } finally {
        inFlight.delete(id);
        release();
      }
    },
  };
}

/** Deterministic UUIDv7 keys, like an orchestrator deriving one per task. */
function taskKey(sequence) {
  const suffix = sequence.toString(16).padStart(12, '0');
  return `01938c2e-7f00-7${suffix.slice(0, 3)}-8000-${suffix}`;
}

/**
 * A reverse proxy that forwards every request to the catalog but can cut
 * the client connection after the catalog has answered.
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
      path: request.url,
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

const mutations = (log) => log.filter(({ method }) => method !== 'GET');

test('15 idempotent REST retries through a flaky load balancer', async (t) => {
  const store = memoryIdempotencyStore();
  const revoked = new Set();
  const lake = await startLakehouse(t, {
    idempotency: { store, keyLifetime: 'PT1M' },
    authenticate: (request) => ({
      [`Bearer ${engineerToken}`]: { subject: 'etl-loader' },
      [`Bearer ${analystToken}`]: { subject: 'analyst' },
    })[request.headers.get('authorization')],
    authorize: ({ principal, action }) => action === 'read' ||
      (principal.subject === 'etl-loader' && !revoked.has('etl-loader')),
  });
  const catalog = await lake.connect();
  const keyed = (method, path, body, key, options = {}) => lake.rest(
    method,
    path,
    body,
    { ...options, headers: { 'idempotency-key': key } },
  );

  await t.test('advertise the idempotency key lifetime', async () => {
    const config = await lake.rest('GET', '/v1/config');
    assert.equal(config.status, 200);
    assert.equal(config.body['idempotency-key-lifetime'], 'PT1M');
  });

  await t.test('replay namespace and table creation for the same key', async () => {
    const namespaceKey = taskKey(1);
    const request = {
      namespace: ['orders_raw'],
      properties: { owner: 'checkout-ingest' },
    };
    const first = await keyed('POST', '/v1/namespaces', request,
      namespaceKey);
    const retry = await keyed('POST', '/v1/namespaces', request,
      namespaceKey);
    assert.deepEqual([first.status, retry.status], [200, 200]);
    assert.deepEqual(retry.body, first.body);
    assert.equal(store.executionsFor(namespaceKey), 1);

    // The server normalizes key case, so an upper-case retry still replays.
    const shouted = await keyed('POST', '/v1/namespaces', request,
      namespaceKey.toUpperCase());
    assert.equal(shouted.status, 200);
    assert.equal(store.executionsFor(namespaceKey), 1);

    const tableKey = taskKey(2);
    const create = { name: 'orders', schema: tableSchema };
    const created = await keyed('POST', '/v1/namespaces/orders_raw/tables',
      create, tableKey);
    const replayed = await keyed('POST', '/v1/namespaces/orders_raw/tables',
      create, tableKey);
    assert.deepEqual([created.status, replayed.status], [200, 200]);
    assert.equal(
      replayed.body['metadata-location'],
      created.body['metadata-location'],
    );
    assert.equal(
      replayed.body.metadata['table-uuid'],
      created.body.metadata['table-uuid'],
    );
    assert.deepEqual(
      (await catalog.listTables(['orders_raw'])).map(({ name }) => name),
      ['orders'],
    );
    assert.deepEqual([...store.stats.lifetimes], [60_000]);
  });

  await t.test('reject a reused key for a different request', async () => {
    const reused = await keyed('POST', '/v1/namespaces', {
      namespace: ['orders_raw_v2'],
    }, taskKey(1));
    assert.equal(reused.status, 422);
    assert.equal(await catalog.namespaceExists(['orders_raw_v2']), false);

    for (const key of ['retry-1', '01938c2e-7f00-4000-8000-000000000001',
      '01938c2e-7f00-7000-c000-000000000001', '']) {
      const malformed = await keyed('POST', '/v1/namespaces', {
        namespace: ['orders_raw_v3'],
      }, key);
      assert.equal(malformed.status, 400, `key ${JSON.stringify(key)}`);
      assert.match(malformed.body.error.message, /UUIDv7/u);
    }
    assert.equal(await catalog.namespaceExists(['orders_raw_v3']), false);

    // Reads ignore the header entirely.
    const listing = await keyed('GET', '/v1/namespaces', undefined,
      'not-a-key');
    assert.equal(listing.status, 200);
  });

  await t.test('collapse concurrent duplicate commits into one execution', async () => {
    const id = { namespace: ['orders_raw'], name: 'orders' };
    const before = await catalog.loadTableMetadata(id);
    // The table has no snapshot yet (-1 in metadata), so the requirement
    // states that `main` must not exist.
    assert.equal(before.metadata['current-snapshot-id'], -1n);
    const commitKey = taskKey(3);
    const commit = {
      requirements: [
        { type: 'assert-table-uuid', uuid: before.metadata['table-uuid'] },
        { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': null },
      ],
      updates: [{
        action: 'set-properties',
        updates: { 'ingest.watermark': '2026-12-02T00:00:00Z' },
      }],
    };
    const responses = await Promise.all(Array.from({ length: 8 }, () =>
      keyed('POST', '/v1/namespaces/orders_raw/tables/orders', commit,
        commitKey)));
    assert.deepEqual(
      responses.map(({ status }) => status),
      Array.from({ length: 8 }, () => 200),
    );
    assert.equal(
      new Set(responses.map(({ body }) => body['metadata-location'])).size,
      1,
    );
    assert.equal(store.executionsFor(commitKey), 1);
    const after = await catalog.loadTableMetadata(id);
    assert.equal(
      after.metadata['metadata-log'].length,
      before.metadata['metadata-log'].length + 1,
    );
  });

  await t.test('replay deletes, and refuse a retry that flips the purge flag', async () => {
    await catalog.createTable(
      { namespace: ['orders_raw'], name: 'orders_scratch' },
      tableSchema,
    );
    const deleteKey = taskKey(4);
    const path = '/v1/namespaces/orders_raw/tables/orders_scratch';
    const dropped = await keyed('DELETE', `${path}?purgeRequested=false`,
      undefined, deleteKey);
    const replay = await keyed('DELETE', `${path}?purgeRequested=false`,
      undefined, deleteKey);
    assert.deepEqual([dropped.status, replay.status], [204, 204]);
    const flipped = await keyed('DELETE', `${path}?purgeRequested=true`,
      undefined, deleteKey);
    assert.equal(flipped.status, 422);
    assert.equal(store.executionsFor(deleteKey), 1);

    const namespaceKey = taskKey(5);
    await catalog.createNamespace(['orders_tmp']);
    const removed = await keyed('DELETE', '/v1/namespaces/orders_tmp',
      undefined, namespaceKey);
    const again = await keyed('DELETE', '/v1/namespaces/orders_tmp',
      undefined, namespaceKey);
    assert.deepEqual([removed.status, again.status], [204, 204]);
    assert.equal(await catalog.namespaceExists(['orders_tmp']), false);
  });

  await t.test('replay property updates and multi-table transactions', async () => {
    const propertyKey = taskKey(7);
    const change = { updates: { tier: 'gold' }, removals: ['owner'] };
    const path = '/v1/namespaces/orders_raw/properties';
    const first = await keyed('POST', path, change, propertyKey);
    const retry = await keyed('POST', path, change, propertyKey);
    // Without the replay, the retry would report `owner` as missing.
    assert.deepEqual(first.body, {
      updated: ['tier'],
      removed: ['owner'],
      missing: [],
    });
    assert.deepEqual(retry.body, first.body);

    const returns = { namespace: ['orders_raw'], name: 'returns' };
    await catalog.createTable(returns, tableSchema);
    const orders = { namespace: ['orders_raw'], name: 'orders' };
    const logLength = async (id) =>
      (await catalog.loadTableMetadata(id)).metadata['metadata-log'].length;
    const before = [await logLength(orders), await logLength(returns)];
    const transactionKey = taskKey(8);
    const transaction = {
      'table-changes': [orders, returns].map((identifier) => ({
        identifier,
        requirements: [],
        updates: [{
          action: 'set-properties',
          updates: { 'ingest.batch': '2026-12-02T01' },
        }],
      })),
    };
    const statuses = [];
    for (let attempt = 0; attempt < 3; attempt += 1) {
      statuses.push((await keyed('POST', '/v1/transactions/commit',
        transaction, transactionKey)).status);
    }
    assert.deepEqual(statuses, [204, 204, 204]);
    assert.equal(store.executionsFor(transactionKey), 1);
    assert.deepEqual(
      [await logLength(orders), await logLength(returns)],
      before.map((length) => length + 1),
    );
  });

  await t.test('survive dropped responses end to end with the TypeScript client', async () => {
    const drops = new Map([
      ['POST /v1/namespaces/orders_raw/tables', 1],
      ['POST /v1/namespaces/orders_raw/tables/shipments', 1],
      ['DELETE /v1/namespaces/orders_raw/tables/shipments_old', 1],
    ]);
    const balancer = await flakyLoadBalancer(t, lake.base, (entry) => {
      const route = `${entry.method} ${entry.path.split('?')[0]}`;
      const remaining = drops.get(route) ?? 0;
      drops.set(route, remaining - 1);
      return remaining > 0;
    });
    const loader = await lake.connect.call({ base: balancer.base });
    const shipments = { namespace: ['orders_raw'], name: 'shipments' };

    await loader.createTable(shipments, tableSchema, { formatVersion: 2 });
    await loader.append(shipments, [
      { order_id: 1n, status: 'packed' },
      { order_id: 2n, status: 'shipped' },
    ]);
    const { metadata } = await catalog.loadTableMetadata(shipments);
    assert.equal(metadata.snapshots.length, 1);
    assert.equal(await catalog.countRows(shipments), 2n);

    const retired = { namespace: ['orders_raw'], name: 'shipments_old' };
    await catalog.createTable(retired, tableSchema);
    await loader.dropTable(retired);
    assert.equal(await catalog.tableExists(retired), false);

    // Each dropped response was retried once, with the same key.
    const retried = mutations(balancer.log).filter(({ path }) =>
      /tables(\/shipments(_old)?)?(\?|$)/u.test(path));
    const byKey = Map.groupBy(retried, ({ key }) => key);
    const dropped = retried.filter((entry) => entry.dropped);
    assert.equal(dropped.length, 3);
    for (const entry of dropped) {
      assert.ok(entry.key, 'the client keyed the mutation');
      assert.equal(byKey.get(entry.key).length, 2);
      assert.equal(store.executionsFor(entry.key), 1);
    }
  });

  await t.test('authenticate and authorize every replay', async () => {
    const key = taskKey(6);
    const request = { namespace: ['orders_curated'] };
    const created = await keyed('POST', '/v1/namespaces', request, key);
    assert.equal(created.status, 200);

    const anonymous = await keyed('POST', '/v1/namespaces', request, key, {
      token: 'stolen-or-expired',
    });
    assert.equal(anonymous.status, 401);
    const analyst = await keyed('POST', '/v1/namespaces', request, key, {
      token: analystToken,
    });
    assert.equal(analyst.status, 403);
    revoked.add('etl-loader');
    const afterRevocation = await keyed('POST', '/v1/namespaces', request,
      key);
    assert.equal(afterRevocation.status, 403);
    revoked.clear();
    const restored = await keyed('POST', '/v1/namespaces', request, key);
    assert.equal(restored.status, 200);
    assert.deepEqual(restored.body, created.body);
    assert.equal(store.executionsFor(key), 1);
    lake.assertNoServerErrors();
  });
});

test('15b without idempotency the client reconciles a lost commit response', async (t) => {
  const lake = await startLakehouse(t);
  let drops = 1;
  const balancer = await flakyLoadBalancer(t, lake.base, (entry) =>
    entry.method === 'POST' && entry.path.endsWith('/tables/orders') &&
    drops-- > 0);
  const loader = await lake.connect.call({ base: balancer.base });
  const config = await lake.rest('GET', '/v1/config');
  assert.equal(config.body['idempotency-key-lifetime'], undefined);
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
