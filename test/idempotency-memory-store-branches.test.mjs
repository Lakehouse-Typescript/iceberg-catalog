import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  openSQLiteCatalogIdempotencyStore,
} from '../dist/catalog/idempotency-store.js';

function request(overrides = {}) {
  return {
    key: 'key',
    scope: 'warehouse',
    fingerprint: 'fingerprint',
    lifetimeMs: 60_000,
    ...overrides,
  };
}

test('uses a process-local idempotency store for SQLite memory URLs', async (t) => {
  const databases = [
    ':memory:',
    'file::memory:?cache=shared',
    'file:catalog?mode=memory&cache=shared',
  ];

  for (const database of databases) {
    await t.test(database, async () => {
      const runtime = await openSQLiteCatalogIdempotencyStore(database);
      const pendingRequest = request();
      let markStarted;
      let finishExecution;
      const started = new Promise((resolve) => { markStarted = resolve; });
      const pendingResponse = new Promise((resolve) => {
        finishExecution = resolve;
      });
      const pendingExecution = runtime.store.run(
        pendingRequest,
        async () => {
          markStarted();
          return await pendingResponse;
        },
      );
      await started;

      const pending = await runtime.store.run(
        pendingRequest,
        async () => new Response('duplicate'),
      );
      assert.equal(pending.status, 503);

      finishExecution(new Response('stored', { status: 201 }));
      assert.equal((await pendingExecution).status, 201);
      const replay = await runtime.store.run(
        pendingRequest,
        async () => new Response('must not run'),
      );
      assert.equal(replay.status, 201);
      assert.equal(await replay.text(), 'stored');

      const conflict = await runtime.store.run({
        ...pendingRequest,
        fingerprint: 'different',
      }, async () => new Response('must not run'));
      assert.equal(conflict.status, 422);

      const retryableRequest = request({ key: 'retryable' });
      const failed = await runtime.store.run(retryableRequest, async () =>
        new Response('retry', { status: 503 }));
      assert.equal(failed.status, 503);
      const retried = await runtime.store.run(retryableRequest, async () =>
        new Response('available'));
      assert.equal(retried.status, 200);

      await runtime.close();
    });
  }
});

test('an expired memory claim cannot release its replacement owner', async () => {
  const originalNow = Date.now;
  let now = 1_000;
  Date.now = () => now;
  try {
    const runtime = await openSQLiteCatalogIdempotencyStore(':memory:');
    const item = request({ lifetimeMs: 10 });
    let markStarted;
    let finishExecution;
    const started = new Promise((resolve) => { markStarted = resolve; });
    const pendingResponse = new Promise((resolve) => {
      finishExecution = resolve;
    });
    const originalRequest = runtime.store.run(item, async () => {
      markStarted();
      return await pendingResponse;
    });
    await started;

    now += 11;
    const replacement = await runtime.store.run(item, async () =>
      new Response('replacement'));
    assert.equal(await replacement.text(), 'replacement');

    finishExecution(new Response('old retry', { status: 503 }));
    assert.equal((await originalRequest).status, 503);

    const replay = await runtime.store.run(item, async () =>
      new Response('must not run'));
    assert.equal(await replay.text(), 'replacement');
    await runtime.close();
  } finally {
    Date.now = originalNow;
  }
});

test('rejects SQLite idempotency operations after closing the worker', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-idempotency-close-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const runtime = await openSQLiteCatalogIdempotencyStore(
    join(directory, 'catalog.sqlite'),
  );

  await runtime.close();
  await runtime.close();
  await assert.rejects(
    runtime.store.run(request(), async () => new Response('must not run')),
    (error) => error.icebergCode === 'INVALID_OPERATION',
  );
});

test(
  'fails cleanly when a SQLite idempotency worker cannot open its database',
  async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-idempotency-open-'));
  t.after(() => rm(directory, { recursive: true, force: true }));

  await assert.rejects(
    openSQLiteCatalogIdempotencyStore(
      join(directory, 'missing', 'catalog.sqlite'),
    ),
    (error) => error.icebergCode === 'INTERNAL_ERROR',
  );
  },
);

test('rejects a negative SQLite worker busy timeout', async (t) => {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-idempotency-timeout-'),
  );
  t.after(() => rm(directory, { recursive: true, force: true }));

  await assert.rejects(
    openSQLiteCatalogIdempotencyStore(
      join(directory, 'catalog.sqlite'),
      -1,
    ),
    (error) => {
      assert.equal(error.icebergCode, 'INVALID_ARGUMENT');
      assert.match(
        error.message,
        /Invalid SQLite idempotency worker configuration/u,
      );
      return true;
    },
  );
});

test(
  'maps corrupt SQLite replay data to an invalid metadata error',
  async (t) => {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-idempotency-corrupt-'),
  );
  t.after(() => rm(directory, { recursive: true, force: true }));
  const database = join(directory, 'catalog.sqlite');
  const firstRuntime = await openSQLiteCatalogIdempotencyStore(database);
  const invalidHeaderRequest = request({ key: 'invalid-headers' });
  const invalidBodyRequest = request({ key: 'invalid-body' });

  await firstRuntime.store.run(invalidHeaderRequest, async () =>
    new Response('headers'));
  await firstRuntime.store.run(invalidBodyRequest, async () =>
    new Response('body'));
  await firstRuntime.close();

  const sql = new DatabaseSync(database);
  sql.prepare(
    'UPDATE iceberg_catalog_idempotency SET response_headers = ? ' +
      'WHERE idempotency_key = ?',
  ).run('{', invalidHeaderRequest.key);
  sql.prepare(
    'UPDATE iceberg_catalog_idempotency SET response_headers = ?, ' +
      'response_body = ? WHERE idempotency_key = ?',
  ).run('[]', 'not bytes', invalidBodyRequest.key);
  sql.close();

  const runtime = await openSQLiteCatalogIdempotencyStore(database);
  for (const [item, message] of [
    [invalidHeaderRequest, 'Stored idempotency response headers are invalid'],
    [invalidBodyRequest, 'Stored idempotency response is invalid'],
  ]) {
    await assert.rejects(
      runtime.store.run(item, async () => new Response('must not run')),
      (error) => {
        assert.equal(error.icebergCode, 'INTERNAL_ERROR');
        assert.equal(error.message, message);
        return true;
      },
    );
  }
  await runtime.close();
  },
);

test('unrelated claims reclaim expired responses past long-lived keys', async (t) => {
  let now = 1_000;
  t.mock.method(Date, 'now', () => now);
  const runtime = await openSQLiteCatalogIdempotencyStore(':memory:');
  t.after(() => runtime.close());
  const run = (key, lifetimeMs, text) => runtime.store.run(
    request({ key, lifetimeMs }), async () => new Response(text),
  );
  for (let i = 0; i < 32; i++) {
    await run(String(i), 1_000, 'live');
  }
  await run('short', 10, 'old');
  now += 10;
  for (let i = 0; i < 32; i++) {
    await run('probe', 1_000, 'probe');
  }

  // Rolling back the clock distinguishes eviction from a lazy expiry check.
  now -= 10;
  assert.equal(await (await run('short', 10, 'new')).text(), 'new');
  assert.equal(await (await run('0', 1_000, 'changed')).text(), 'live');
});
