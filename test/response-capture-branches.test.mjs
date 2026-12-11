import assert from 'node:assert/strict';
import test from 'node:test';
import {
  internalIdempotencyCredentialHeader,
} from '../dist/catalog/rest/storage-vending.js';
import {
  createResponseCapture,
  runIdempotentResponse,
  writeResponse,
} from '../dist/catalog/rest/response-capture.js';

test('captures headers, body state, and empty or bodyless responses', async () => {
  const capture = createResponseCapture();
  assert.equal(capture.response.statusCode, 200);
  assert.equal(capture.response.headersSent, false);
  assert.equal(capture.response.destroyed, false);
  assert.equal(capture.response.writableEnded, false);
  assert.equal(capture.response.shouldKeepAlive, true);
  capture.response.shouldKeepAlive = false;
  assert.equal(capture.response.shouldKeepAlive, false);
  capture.response.setHeader('X-Catalog', ['primary', 'tenant-a']);
  capture.response.writeHead(201, {
    'Content-Type': 'text/plain',
    'X-Optional': undefined,
  });
  assert.equal(capture.response.getHeader('x-catalog'), 'primary, tenant-a');
  capture.response.end('created');
  assert.equal(capture.ended, true);
  assert.equal(capture.response.headersSent, true);
  assert.equal(capture.response.writableEnded, true);
  assert.equal(capture.destroyed, false);
  const created = capture.toResponse();
  assert.equal(created.status, 201);
  assert.equal(created.headers.get('content-type'), 'text/plain');
  assert.equal(await created.text(), 'created');

  const empty = createResponseCapture();
  empty.response.end();
  assert.equal(await empty.toResponse().text(), '');
  empty.response.destroy();
  assert.equal(empty.destroyed, true);
  assert.equal(empty.response.destroyed, true);

  for (const status of [204, 205, 304]) {
    const bodyless = createResponseCapture();
    bodyless.response.statusCode = status;
    bodyless.response.end('discarded');
    const response = bodyless.toResponse();
    assert.equal(response.status, status);
    assert.equal(await response.text(), '');
  }
});

test('redacts vended credentials and rejects unsafe credential payloads', async () => {
  const capture = createResponseCapture();
  capture.response.setHeader(internalIdempotencyCredentialHeader, 'true');
  capture.response.end(JSON.stringify({
    'storage-credentials': [{ token: 'secret' }],
    metadata: 'safe',
  }));
  assert.deepEqual(await capture.toResponse().json(), { metadata: 'safe' });
});

test('maps malformed and non-object credential responses to an internal error', () => {
  for (const body of ['not JSON', '[]']) {
    const capture = createResponseCapture();
    capture.response.setHeader(internalIdempotencyCredentialHeader, 'true');
    capture.response.end(body);
    assert.throws(capture.toResponse, { icebergCode: 'INTERNAL_ERROR' });
  }
});

test('stores complete idempotent results and skips replies after cancellation', async () => {
  const request = { key: 'key', fingerprint: 'fingerprint' };
  const responseWrites = [];
  const writer = {
    writeHead(status, headers) {
      responseWrites.push(['head', status, headers]);
    },
    end(body) {
      responseWrites.push(['end', body?.toString()]);
    },
  };
  const idempotency = {
    scope: 'catalog:primary',
    lifetimeMs: 30_000,
    store: {
      async run(value, action) {
        assert.equal(value.scope, 'catalog:primary');
        assert.equal(value.lifetimeMs, 30_000);
        return await action();
      },
    },
  };
  await runIdempotentResponse(
    idempotency,
    request,
    writer,
    new AbortController().signal,
    async (response) => {
      response.writeHead(202, { 'Content-Type': 'text/plain' });
      response.end('accepted');
    },
  );
  assert.equal(responseWrites[0][0], 'head');
  assert.equal(responseWrites[0][1], 202);
  assert.equal(responseWrites[1][1], 'accepted');

  const canceled = new AbortController();
  const beforeCancellation = responseWrites.length;
  const cancelAfterStore = {
    ...idempotency,
    store: {
      async run(_value, action) {
        const stored = await action();
        canceled.abort();
        return stored;
      },
    },
  };
  await runIdempotentResponse(
    cancelAfterStore,
    request,
    writer,
    canceled.signal,
    async (response) => response.end('stored'),
  );
  assert.equal(responseWrites.length, beforeCancellation);

  for (const action of [
    async () => {},
    async (response) => {
      response.destroy();
      response.end('destroyed');
    },
  ]) {
    await assert.rejects(
      runIdempotentResponse(
        idempotency,
        request,
        writer,
        new AbortController().signal,
        action,
      ),
      { icebergCode: 'INTERNAL_ERROR' },
    );
  }
});

test('writes bodies only for statuses that allow response content', async () => {
  const calls = [];
  const writer = {
    writeHead(status, headers) {
      calls.push(['head', status, headers]);
    },
    end(body) {
      calls.push(['end', body?.toString()]);
    },
  };
  await writeResponse(writer, new Response('body', { status: 200 }));
  assert.equal(calls[1][1], 'body');
  for (const status of [204, 205, 304]) {
    await writeResponse(writer, new Response(null, { status }));
    assert.deepEqual(calls.at(-1), ['end', undefined]);
  }
});
