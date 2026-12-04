import assert from 'node:assert/strict';
import {
  head,
  isTableCommit,
  metadataOf,
  pointer,
  setup,
  startProxy,
  test,
  icebergSink,
  replicaClient,
  startLakehouse,
} from '../scenarios-stack-game-day/harness.mjs';

const change = (identifier, key, value, requirements = []) => ({
  identifier,
  requirements,
  updates: [{ action: 'set-properties', updates: { [key]: value } }],
});

const cas = (snapshot) => ({
  type: 'assert-ref-snapshot-id',
  ref: 'main',
  'snapshot-id': snapshot,
});

test('393 a stale second-table requirement aborts the first table in a two-table commit', async (t) => {
  const s = await setup(t);
  const ledger = await s.create('ledger');
  await s.bind().sink.processBatch([s.append(7)]);
  await s.execute("INSERT INTO ledger VALUES ('operator', 0, 0, 8, 'eu')");
  const stale = await head(s.catalog, ledger);
  await s.execute("INSERT INTO ledger VALUES ('operator', 0, 1, 9, 'eu')");
  const pointers = await Promise.all(
    [s.id, ledger].map((id) => pointer(s.catalog, id)),
  );
  await assert.rejects(
    s.catalog.commitTransaction([
      change(s.id, 'cutover', 'ready', [cas(await head(s.catalog, s.id))]),
      change(ledger, 'cutover', 'ready', [cas(stale)]),
    ]),
    { status: 409 },
  );
  assert.deepEqual(
    await Promise.all([s.id, ledger].map((id) => pointer(s.catalog, id))),
    pointers,
  );
  assert.deepEqual(await s.rows(), [[7n]]);
  assert.deepEqual(await s.rows('amount', 'amount', 'ledger'), [[8n], [9n]]);
});

test('394 two changes for one table cannot bypass a failing second requirement', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(7)]);
  const uuid = (await metadataOf(s.catalog, s.id))['table-uuid'];
  await s.unchanged(() =>
    s.catalog.commitTransaction([
      change(s.id, 'stage', 'first', [{ type: 'assert-table-uuid', uuid }]),
      change(s.id, 'stage', 'second', [
        {
          type: 'assert-table-uuid',
          uuid: '00000000-0000-4000-8000-000000000001',
        },
      ]),
    ]),
  );
  assert.equal(
    (await metadataOf(s.catalog, s.id)).properties?.stage,
    undefined,
  );
  assert.deepEqual(await s.rows(), [[7n]]);
});

test('395 an empty checkpoint commit retries around an unrelated live partition without erasing it', async (t) => {
  const s = await setup(t);
  await s.bind().sink.processBatch([s.append(4)]);
  const proxy = await startProxy(t, s.lake.base);
  const lagged = icebergSink(
    await proxy.connect(),
    s.id,
    s.topic.source(),
    () => undefined,
  );
  const next = s.append(5);
  const gate = proxy.hold((request) => isTableCommit(request, 'events'));
  const inFlight = lagged.sink.processBatch([next]);
  const arrived = await Promise.race([gate.arrived, inFlight]);
  assert.equal(arrived.method, 'POST');
  try {
    await s.bind().sink.processBatch([s.append(6, 1)]);
  } finally {
    assert.equal((await gate.release()).status, 409);
  }
  await inFlight;
  assert.deepEqual(await s.rows('kafka_partition, kafka_offset, amount'), [
    [0, 0n, 4n],
    [1, 0n, 6n],
  ]);
  assert.deepEqual(
    (await s.bind().adapter.checkpoint()).nextOffsets,
    new Map([
      [0, 2n],
      [1, 1n],
    ]),
  );
});

test('396 a queued coordinated write cannot stamp a replacement table after a name swap', async (t) => {
  const s = await setup(t);
  const report = await s.create('report');
  await s.bind().sink.processBatch([s.append(11)]);
  const uuid = (await metadataOf(s.catalog, s.id))['table-uuid'];
  const changes = [
    change(report, 'published', 'true'),
    change(s.id, 'published', 'true', [{ type: 'assert-table-uuid', uuid }]),
  ];
  const retired = { ...s.id, name: 'retired' };
  await s.catalog.renameTable(s.id, retired);
  await s.create();
  await s.unchanged(
    () => s.catalog.commitTransaction(changes),
    { status: 409 },
    report,
  );
  assert.equal(
    (await metadataOf(s.catalog, s.id)).properties?.published,
    undefined,
  );
  assert.deepEqual(await s.rows(), []);
  assert.deepEqual(await s.rows('amount', 'amount', retired.name), [[11n]]);
});

test('397 a literal-dot namespace cannot alias a live nested namespace inside a commit', async (t) => {
  const s = await setup(t);
  const nested = ['ops', 'eu'];
  await s.catalog.createNamespace(['ops']);
  await s.catalog.createNamespace(nested);
  const sales = { namespace: nested, name: 'sales' };
  await s.lake.execute('CREATE TABLE sales (amount BIGINT)', {
    namespace: nested,
  });
  await s.lake.execute('INSERT INTO sales VALUES (22)', { namespace: nested });
  const flat = { ...sales, namespace: ['ops.eu'] };
  const before = await pointer(s.catalog, sales);
  await assert.rejects(() =>
    s.catalog.commitTransaction([
      change(s.id, 'cutover', 'ready'),
      change(flat, 'owner', 'wrong-table'),
    ]),
  );
  assert.equal(
    (await metadataOf(s.catalog, s.id)).properties?.cutover,
    undefined,
  );
  assert.equal(await pointer(s.catalog, sales), before);
  assert.deepEqual(
    await s.lake.rows('SELECT amount FROM ops.eu.sales', s.sql),
    [[22n]],
  );
});

test('398 two SQL writes with the same idempotency key and different bindings are distinct requests', async (t) => {
  const entries = new Map();
  const store = {
    async run({ scope, key, fingerprint }, execute) {
      const index = JSON.stringify([scope, key]);
      const prior = entries.get(index);
      if (prior && prior.fingerprint !== fingerprint) {
        return Response.json(
          { error: { code: 422, message: 'key reused' } },
          { status: 422 },
        );
      }
      if (prior) {
        return (await prior.response).clone();
      }
      const response = execute();
      entries.set(index, { fingerprint, response });
      return (await response).clone();
    },
  };
  const s = await setup(t, await startLakehouse(t, { idempotency: { store } }));
  const client = replicaClient(s.lake.base);
  const send = (amount) =>
    client.rest(
      'POST',
      '/v1/sql',
      {
        query: "INSERT INTO events VALUES ('operator', 0, 0, $1, 'eu')",
        namespace: s.namespace,
        mode: 'execute',
        parameters: [amount],
      },
      { 'idempotency-key': '01940000-0000-7000-8000-000000000001' },
    );
  const first = await send(11);
  assert.equal(first.status, 200, JSON.stringify(first.body));
  const current = await pointer(s.catalog, s.id);
  assert.equal((await send(11)).status, 200);
  assert.equal(await pointer(s.catalog, s.id), current);
  assert.equal((await send(12)).status, 422);
  assert.equal(await pointer(s.catalog, s.id), current);
  assert.deepEqual(await s.rows(), [[11n]]);
});
