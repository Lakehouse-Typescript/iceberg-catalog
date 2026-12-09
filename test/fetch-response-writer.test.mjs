import assert from 'node:assert/strict';
import { once } from 'node:events';
import test from 'node:test';
import {
  FetchIncomingMessage,
  FetchResponseWriter,
} from
  '../dist/catalog/server/fetch-handler.js';

test('writes streaming responses and filters response headers', async () => {
  const writer = new FetchResponseWriter('GET');
  writer.setHeader('Connection', 'keep-alive');
  writer.setHeader('X-Array', ['first', 'second']);
  assert.equal(writer.getHeader('connection'), undefined);
  assert.match(writer.getHeader('x-array'), /first.*second/u);
  assert.equal(writer.getHeader('x-missing'), undefined);

  const pendingResponse = writer.response;
  const finished = once(writer, 'finish');
  writer.end('stream body');
  const response = await pendingResponse;
  const body = await response.text();
  await finished;
  assert.equal(response.status, 200);
  assert.equal(body, 'stream body');
});

test('honors HEAD and bodyless response statuses', async () => {
  for (const [method, status] of [
    ['HEAD', 200], ['GET', 204], ['GET', 205], ['GET', 304],
  ]) {
    const writer = new FetchResponseWriter(method);
    if (status !== 200) {
      writer.writeHead(status);
    }
    const pendingResponse = writer.response;
    const finished = once(writer, 'finish');
    writer.end('discarded body');
    const response = await pendingResponse;
    await finished;
    assert.equal(response.status, status);
    assert.equal(response.body, null);
  }
});

test('rejects header changes after response commitment', async () => {
  const writer = new FetchResponseWriter('GET');
  writer.writeHead(201, {
    'X-Response': ['first', 'second'],
    'X-Skipped': undefined,
  });
  const response = await writer.response;
  assert.equal(response.status, 201);
  assert.match(response.headers.get('x-response'), /first.*second/u);
  assert.equal(response.headers.has('x-skipped'), false);
  assert.throws(
    () => writer.setHeader('X-Late', 'value'),
    { status: 500 },
  );
  assert.throws(() => writer.writeHead(202), { status: 500 });
  const body = response.text();
  const finished = once(writer, 'finish');
  writer.end();
  await finished;
  assert.equal(await body, '');
});

test('fails before and after response headers are sent', async () => {
  const beforeCommit = new FetchResponseWriter('GET');
  const failedResponse = beforeCommit.response;
  beforeCommit.fail(new Error('request failed'));
  const errorResponse = await failedResponse;
  assert.equal(errorResponse.status, 500);
  assert.equal(typeof (await errorResponse.json()).error, 'object');

  const afterCommit = new FetchResponseWriter('GET');
  afterCommit.writeHead(200);
  const response = await afterCommit.response;
  afterCommit.fail(new Error('stream failed'));
  await assert.rejects(response.text(), /stream failed/u);
});

test('destroys the response when writing an error response fails', async () => {
  const writer = new FetchResponseWriter('GET');
  writer.setHeader = () => {
    throw new Error('header write failed');
  };
  const rejected = assert.rejects(writer.response, /header write failed/u);
  writer.fail(new Error('request failed'));
  await rejected;
});

test('ignores failures after a response is ended or destroyed', async () => {
  const ended = new FetchResponseWriter('GET');
  ended.writeHead(204);
  const finished = once(ended, 'finish');
  ended.end();
  await finished;
  ended.fail(new Error('already ended'));

  const destroyed = new FetchResponseWriter('GET');
  const rejected = assert.rejects(
    destroyed.response, /Fetch response was closed/u,
  );
  destroyed.destroy();
  await rejected;
  destroyed.fail(new Error('already destroyed'));
});

test('rejects invalid response statuses in write and final callbacks', async () => {
  const duringWrite = new FetchResponseWriter('GET');
  duringWrite.statusCode = 0;
  const writeRejected = assert.rejects(duringWrite.response, {
    name: 'RangeError',
  });
  duringWrite.end('body');
  await writeRejected;

  const duringFinal = new FetchResponseWriter('GET');
  duringFinal.statusCode = 0;
  const finalRejected = assert.rejects(duringFinal.response, {
    name: 'RangeError',
  });
  duringFinal.end();
  await finalRejected;
});

test('rejects a response closed before it was committed', async () => {
  const writer = new FetchResponseWriter('GET');
  const rejected = assert.rejects(writer.response, /closed before commit/u);
  writer.destroy(new Error('closed before commit'));
  await rejected;
});

test('ignores reads after a request without a body has ended', async () => {
  const incoming = new FetchIncomingMessage(
    new Request('http://catalog.local/v1/config'),
    undefined,
  );
  assert.equal(incoming.complete, true);
  incoming._read(0);
  const ended = once(incoming, 'end');
  incoming.resume();
  await ended;
});
