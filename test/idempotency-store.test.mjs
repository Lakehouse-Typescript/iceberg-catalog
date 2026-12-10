import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Pool } from 'pg';
import {
  openPostgreSQLCatalogIdempotencyStore,
} from '../dist/catalog/idempotency-postgres-store.js';
import {
  openSQLiteCatalogIdempotencyStore,
} from '../dist/catalog/idempotency-store.js';

function request(key, scope, fingerprint = 'request-a') {
  return { key, scope, fingerprint, lifetimeMs: 60_000 };
}

function responseText(response) {
  return response.text();
}

test('SQLite idempotency survives restart and releases retryable claims', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-idempotency-'));
  const database = join(directory, 'catalog.sqlite');
  const runtimes = [];
  async function open() {
    const runtime = await openSQLiteCatalogIdempotencyStore(database);
    runtimes.push(runtime);
    return runtime;
  }
  t.after(async () => {
    await Promise.all(runtimes.map((runtime) => runtime.close()));
    await rm(directory, { recursive: true, force: true });
  });

  let runtime = await open();
  const scope = `sqlite-${randomUUID()}`;
  const replayRequest = request(randomUUID(), scope);
  const first = await runtime.store.run(replayRequest, async () =>
    new Response('created', {
      status: 201,
      headers: { 'content-type': 'text/plain', 'x-result': 'stored' },
    }));
  assert.equal(first.status, 201);
  assert.equal(await responseText(first), 'created');

  await runtime.close();
  runtime = await open();
  let executions = 0;
  const replay = await runtime.store.run(replayRequest, async () => {
    executions += 1;
    return new Response('duplicate');
  });
  assert.equal(executions, 0);
  assert.equal(replay.status, 201);
  assert.equal(replay.headers.get('x-result'), 'stored');
  assert.equal(await responseText(replay), 'created');

  const conflict = await runtime.store.run({
    ...replayRequest,
    fingerprint: 'different-request',
  }, async () => new Response('must not execute'));
  assert.equal(conflict.status, 422);

  const retryRequest = request(randomUUID(), scope);
  await assert.rejects(
    runtime.store.run(retryRequest, async () => {
      throw new Error('upstream failed');
    }),
    /upstream failed/u,
  );
  const retry = await runtime.store.run(retryRequest, async () =>
    new Response('retried', { status: 200 }));
  assert.equal(retry.status, 200);
  assert.equal(await responseText(retry), 'retried');

  const retryableRequest = request(randomUUID(), scope);
  let attempts = 0;
  const unavailable = await runtime.store.run(retryableRequest, async () => {
    attempts += 1;
    return new Response('temporary failure', { status: 503 });
  });
  assert.equal(unavailable.status, 503);
  const recovered = await runtime.store.run(retryableRequest, async () => {
    attempts += 1;
    return new Response('available', { status: 200 });
  });
  assert.equal(attempts, 2);
  assert.equal(recovered.status, 200);

  const pendingRequest = request(randomUUID(), scope);
  let markStarted;
  let finishExecution;
  const started = new Promise((resolve) => { markStarted = resolve; });
  const pendingResponse = new Promise((resolve) => {
    finishExecution = resolve;
  });
  const pendingExecution = runtime.store.run(pendingRequest, async () => {
    markStarted();
    return await pendingResponse;
  });
  await started;
  const pending = await runtime.store.run(pendingRequest, async () =>
    new Response('duplicate'));
  assert.equal(pending.status, 503);
  assert.equal(pending.headers.get('retry-after'), '1');
  finishExecution(new Response('completed', { status: 200 }));
  assert.equal((await pendingExecution).status, 200);
});

const postgresUrl = process.env.ICEBERG_TEST_POSTGRES_URL;
test('PostgreSQL idempotency survives restart and protects in-flight claims', {
  skip: postgresUrl ? false : 'ICEBERG_TEST_POSTGRES_URL is not configured',
}, async (t) => {
  const pool = new Pool({ connectionString: postgresUrl });
  const scope = `postgres-${randomUUID()}`;
  t.after(async () => {
    await pool.query(
      'DELETE FROM iceberg_catalog_idempotency WHERE scope = $1',
      [scope],
    );
    await pool.end();
  });

  let runtime = await openPostgreSQLCatalogIdempotencyStore(pool);
  const replayRequest = request(randomUUID(), scope);
  const first = await runtime.store.run(replayRequest, async () =>
    new Response('created', {
      status: 201,
      headers: { 'content-type': 'text/plain', 'x-result': 'stored' },
    }));
  assert.equal(first.status, 201);
  assert.equal(await responseText(first), 'created');

  await runtime.close();
  runtime = await openPostgreSQLCatalogIdempotencyStore(pool);
  let executions = 0;
  const replay = await runtime.store.run(replayRequest, async () => {
    executions += 1;
    return new Response('duplicate');
  });
  assert.equal(executions, 0);
  assert.equal(replay.status, 201);
  assert.equal(replay.headers.get('x-result'), 'stored');
  assert.equal(await responseText(replay), 'created');

  const conflict = await runtime.store.run({
    ...replayRequest,
    fingerprint: 'different-request',
  }, async () => new Response('must not execute'));
  assert.equal(conflict.status, 422);

  const pendingRequest = request(randomUUID(), scope);
  let markStarted;
  let finishExecution;
  const started = new Promise((resolve) => { markStarted = resolve; });
  const pendingResponse = new Promise((resolve) => {
    finishExecution = resolve;
  });
  const pendingExecution = runtime.store.run(pendingRequest, async () => {
    markStarted();
    return await pendingResponse;
  });
  await started;
  const pending = await runtime.store.run(pendingRequest, async () =>
    new Response('duplicate'));
  assert.equal(pending.status, 503);
  assert.equal(pending.headers.get('retry-after'), '1');
  finishExecution(new Response('completed', { status: 200 }));
  assert.equal((await pendingExecution).status, 200);
});
