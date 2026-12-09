import assert from 'node:assert/strict';
import { rm } from 'node:fs/promises';
import test from 'node:test';
import { startBackendServer } from './server/support.mjs';

function request(app, path, options = {}) {
  return new Request(new URL(path, app.base), {
    headers: app.headers,
    ...options,
  });
}

test('fetch adapter suppresses HEAD and no-content response bodies', async (t) => {
  const app = await startBackendServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const head = await app.server.fetch(request(app, '/v1/config', {
    method: 'HEAD',
  }));
  assert.equal(head.status, 404);
  assert.equal(await head.text(), '');

  const created = await app.server.fetch(request(app, '/v1/namespaces', {
    method: 'POST',
    body: JSON.stringify({ namespace: ['fetch-adapter'], properties: {} }),
  }));
  assert.equal(created.status, 200);
  await created.body?.cancel();

  const removed = await app.server.fetch(request(
    app,
    '/v1/namespaces/fetch-adapter',
    { method: 'DELETE' },
  ));
  assert.equal(removed.status, 204);
  assert.equal(await removed.text(), '');
});

test('fetch adapter cancels a streaming request when its signal aborts', async (t) => {
  const app = await startBackendServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  let canceled = false;
  const body = new ReadableStream({
    cancel() {
      canceled = true;
    },
  });
  const controller = new AbortController();
  const pending = app.server.fetch(request(app, '/v1/namespaces', {
    method: 'POST',
    body,
    duplex: 'half',
    signal: controller.signal,
  }));
  controller.abort('client disconnected');
  await assert.rejects(pending, /client disconnected/u);
  assert.equal(canceled, true);
});

test('fetch adapter rejects a request that was already aborted', async (t) => {
  const app = await startBackendServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const controller = new AbortController();
  controller.abort(new Error('request aborted before dispatch'));
  await assert.rejects(
    app.server.fetch(request(app, '/v1/config', {
      signal: controller.signal,
    })),
    /request aborted before dispatch/u,
  );
});

test('closes an oversized request body after its error response', async (t) => {
  const app = await startBackendServer({
    limits: { http: { maxRequestBodyBytes: 1 } },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const response = await app.server.fetch(request(app, '/v1/namespaces', {
    method: 'POST',
    headers: { ...app.headers, 'content-length': '100' },
    body: '{}',
  }));
  assert.equal(response.status, 413);
  assert.equal((await response.json()).error.code, 413);
});

test('fetch adapter reports a request stream that fails while reading', async (t) => {
  const app = await startBackendServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const body = new ReadableStream({
    start(controller) {
      controller.error('request stream failed');
    },
  });
  const response = await app.server.fetch(request(app, '/v1/namespaces', {
    method: 'POST',
    body,
    duplex: 'half',
  }));
  assert.ok(response.status >= 400);
  assert.equal(typeof (await response.json()).error, 'object');
});
