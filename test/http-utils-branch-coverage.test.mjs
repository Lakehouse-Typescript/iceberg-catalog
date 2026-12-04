import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { ServerResponse } from 'node:http';
import test from 'node:test';
import { IcebergError } from 'iceberg-typescript';
import {
  HttpError,
  assertLiveResponse,
  isSQLiteBusy,
  readBody,
  readJson,
  sendIcebergError,
} from '../dist/shared/http-utils.js';

class Request extends EventEmitter {
  headers;
  complete = false;
  paused = false;
  resumed = false;

  constructor(headers = {}) {
    super();
    this.headers = headers;
  }

  pause() {
    this.paused = true;
  }

  resume() {
    this.resumed = true;
  }
}

function responseWriter() {
  return {
    statusCode: 0,
    headersSent: false,
    shouldKeepAlive: true,
    headers: {},
    body: '',
    setHeader(name, value) {
      this.headers[name.toLowerCase()] = value;
    },
    writeHead(status, headers = {}) {
      this.statusCode = status;
      Object.assign(this.headers, headers);
    },
    end(body) {
      this.body = body?.toString() ?? '';
    },
  };
}

test('covers streaming request bodies, abort draining, and content headers',
  async () => {
    const request = new Request({ 'content-encoding': ' ' });
    const bodyPromise = readBody(request, 16);
    request.emit('data', 'plain');
    request.emit('data', Buffer.from(' bytes'));
    request.complete = true;
    request.emit('close');
    request.emit('end');
    assert.equal((await bodyPromise).toString(), 'plain bytes');

    const identityRequest = new Request({ 'content-encoding': 'IDENTITY' });
    const identityBody = readBody(identityRequest, 16);
    identityRequest.emit('end');
    assert.equal((await identityBody).byteLength, 0);

    const oversized = new Request();
    const oversizedBody = readBody(oversized, 3);
    oversized.emit('data', 'abc');
    oversized.emit('data', 'd');
    await assert.rejects(oversizedBody, { status: 413 });
    assert.equal(oversized.paused, true);

    const preAborted = new AbortController();
    preAborted.abort('caller canceled');
    const drainingRequest = new Request();
    await assert.rejects(
      readBody(drainingRequest, 16, preAborted.signal),
      { status: 408 },
    );
    assert.equal(drainingRequest.resumed, true);
    drainingRequest.emit('error', new Error('drain finished with error'));

    const controller = new AbortController();
    const abortReason = new Error('caller canceled');
    const abortedRequest = new Request();
    const abortedBody = readBody(abortedRequest, 16, controller.signal);
    controller.abort(abortReason);
    await assert.rejects(abortedBody, (error) => error === abortReason);
    abortedRequest.emit('end');

    const unsupportedJson = new Request({
      'content-type': 'application/vnd.json',
    });
    await assert.rejects(readJson(unsupportedJson, 16), { status: 415 });
    assert.equal(unsupportedJson.paused, true);
  });

test('covers live responses and generic SQLite busy checks', () => {
  const liveResponse = new ServerResponse({ method: 'GET' });
  assert.doesNotThrow(() => assertLiveResponse(liveResponse));
  liveResponse.destroy();

  for (const error of [undefined, null, 5, '5', {}, { errcode: '5' }]) {
    assert.equal(isSQLiteBusy(error), false);
  }
  assert.equal(isSQLiteBusy({ errcode: 7 }), false);
});

test('covers Iceberg error message and HTTP status fallback mappings', () => {
  const mapped = responseWriter();
  sendIcebergError(
    mapped,
    new IcebergError('ACCESS_DENIED', 'specific denial'),
  );
  assert.equal(mapped.statusCode, 403);
  assert.equal(
    JSON.parse(mapped.body).error.message,
    'specific denial',
  );

  const blankMessage = responseWriter();
  sendIcebergError(
    blankMessage,
    new IcebergError('UNSUPPORTED_FEATURE', '   '),
  );
  assert.equal(
    JSON.parse(blankMessage.body).error.message,
    'Requested operation is not supported',
  );

  const customType = responseWriter();
  sendIcebergError(customType, new HttpError(422, 'unprocessable', 'Custom'));
  assert.equal(JSON.parse(customType.body).error.type, 'Custom');

  const statusTypes = new Map([
    [401, 'NotAuthorizedException'],
    [403, 'ForbiddenException'],
    [404, 'NotFoundException'],
    [409, 'CommitFailedException'],
    [406, 'UnsupportedOperationException'],
    [408, 'RequestTimeoutException'],
    [413, 'PayloadTooLargeException'],
    [415, 'UnsupportedMediaTypeException'],
    [421, 'MisdirectedRequestException'],
    [429, 'TooManyRequestsException'],
    [503, 'ServiceUnavailableException'],
    [500, 'InternalServerError'],
  ]);
  for (const [status, type] of statusTypes) {
    const response = responseWriter();
    sendIcebergError(response, new HttpError(status, 'request failed'));
    assert.equal(JSON.parse(response.body).error.type, type);
  }

  const internal = responseWriter();
  sendIcebergError(internal, new Error('details must stay private'));
  assert.equal(
    JSON.parse(internal.body).error.message,
    'Internal server error',
  );
});
