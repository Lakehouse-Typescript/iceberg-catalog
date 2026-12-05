import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import { HttpError } from '../dist/shared/http-utils.js';
import { reportSqlRequestError } from '../dist/catalog/sql/handler.js';
import {
  writeSqlChunk,
  writeSqlJsonResult,
  writeSqlStream,
} from '../dist/catalog/sql/streaming.js';
import { waitForResponseCompletion } from
  '../dist/catalog/server/response-lifecycle.js';

function createResponse(write = () => true) {
  return Object.assign(new EventEmitter(), {
    chunks: [],
    headersSent: false,
    destroyed: false,
    writableEnded: false,
    writableNeedDrain: false,
    writeHead(status, headers) {
      this.status = status;
      this.responseHeaders = headers;
      this.headersSent = true;
    },
    write(chunk) {
      this.chunks.push(String(chunk));
      return write.call(this, chunk);
    },
    end() {
      this.writableEnded = true;
    },
    destroy(error) {
      this.destroyed = true;
      this.destroyError = error;
    },
  });
}

async function* sqlRows(...rows) {
  yield* rows;
}

test('validates SQL rows before sending a successful response', async () => {
  const response = {
    headersSent: false,
    destroyed: false,
    writableEnded: false,
    writeHead() {
      this.headersSent = true;
    },
    write() {
      return true;
    },
    end() {
      this.writableEnded = true;
    },
    destroy() {
      this.destroyed = true;
    },
  };

  await assert.rejects(
    writeSqlJsonResult(
      response,
      [],
      [[{ kind: 'decimal', coefficient: 1n, scale: 100_000_000 }]],
      new AbortController().signal,
    ),
    /outside the supported range/u,
  );
  assert.equal(response.headersSent, false);
});

test('ends a timed-out NDJSON response with an error frame', async () => {
  for (const timeoutSource of ['sql', 'request']) {
    const chunks = [];
    const response = {
      headersSent: true,
      destroyed: false,
      writableEnded: false,
      getHeader(name) {
        return name === 'content-type'
          ? 'application/x-ndjson; charset=utf-8'
          : undefined;
      },
      write(chunk) {
        chunks.push(String(chunk));
        return true;
      },
      end() {
        this.writableEnded = true;
      },
      destroy() {
        this.destroyed = true;
      },
    };
    const requestController = new AbortController();
    const timeoutController = new AbortController();
    const timeout = new HttpError(
      504,
      'SQL request exceeded its time limit',
      'RequestTimeoutException',
    );
    if (timeoutSource === 'sql') {
      timeoutController.abort(timeout);
    } else {
      requestController.abort(timeout);
    }
    const operationSignal = AbortSignal.any([
      requestController.signal,
      timeoutController.signal,
    ]);

    await reportSqlRequestError(
      timeout,
      response,
      requestController.signal,
      timeoutController.signal,
      operationSignal,
      () => {},
    );
    const frame = JSON.parse(chunks.join(''));
    assert.equal(frame.type, 'error');
    assert.equal(frame.error.message, 'SQL request timed out');
    assert.equal(response.writableEnded, true);
    assert.equal(response.destroyed, false);
  }
});

test('destroys an NDJSON response when its timeout frame cannot drain', async () => {
  const response = Object.assign(new EventEmitter(), {
    headersSent: true,
    destroyed: false,
    writableEnded: false,
    writableNeedDrain: true,
    getHeader(name) {
      return name === 'content-type'
        ? 'application/x-ndjson; charset=utf-8'
        : undefined;
    },
    write() {
      return false;
    },
    end() {
      this.writableEnded = true;
    },
    destroy() {
      this.destroyed = true;
    },
  });
  const requestController = new AbortController();
  const timeoutController = new AbortController();
  const timeout = new HttpError(
    504,
    'SQL request exceeded its time limit',
    'RequestTimeoutException',
  );
  timeoutController.abort(timeout);
  // A real response socket keeps the event loop alive while this unref'ed
  // timeout signal fires; keep the mock response alive the same way.
  const keepAlive = setInterval(() => response.emit('socketActivity'), 50);
  try {
    await reportSqlRequestError(
      timeout,
      response,
      requestController.signal,
      timeoutController.signal,
      AbortSignal.any([requestController.signal, timeoutController.signal]),
      () => {},
    );
  } finally {
    clearInterval(keepAlive);
  }
  assert.equal(response.destroyed, true);
});

test('ignores SQL errors after aborts or completed responses', async () => {
  const requestAbort = AbortSignal.abort(new Error('client disconnected'));
  const inactiveResponse = createResponse();
  await reportSqlRequestError(
    new Error('cancelled query'),
    inactiveResponse,
    requestAbort,
    new AbortController().signal,
    requestAbort,
    () => assert.fail('request aborts are not reported'),
  );
  assert.equal(inactiveResponse.headersSent, false);

  const operationAbort = AbortSignal.abort(new Error('query cancelled'));
  const operationResponse = createResponse();
  await reportSqlRequestError(
    new Error('cancelled query'),
    operationResponse,
    new AbortController().signal,
    new AbortController().signal,
    operationAbort,
    () => assert.fail('operation aborts are not reported'),
  );
  assert.equal(operationResponse.headersSent, false);

  for (const responseState of [
    { destroyed: true, writableEnded: false },
    { destroyed: false, writableEnded: true },
  ]) {
    const response = createResponse();
    response.headersSent = true;
    Object.assign(response, responseState);
    await reportSqlRequestError(
      new Error('late SQL error'),
      response,
      new AbortController().signal,
      new AbortController().signal,
      new AbortController().signal,
      () => {},
    );
    assert.equal(response.chunks.length, 0);
  }

  const timeout = new HttpError(504, 'timed out');
  const jsonResponse = createResponse();
  jsonResponse.headersSent = true;
  jsonResponse.getHeader = () => 'application/json';
  await reportSqlRequestError(
    timeout,
    jsonResponse,
    new AbortController().signal,
    AbortSignal.abort(timeout),
    AbortSignal.abort(timeout),
    () => {},
  );
  assert.equal(jsonResponse.destroyed, true);
  assert.equal(jsonResponse.destroyError, timeout);
});

test('streams SQL rows and completes an exhausted result', async () => {
  const response = createResponse();
  const signal = new AbortController().signal;
  await writeSqlStream(
    response,
    { columns: [{ name: 'id' }], rows: sqlRows([1n], [2n]) },
    10,
    signal,
    (work) => work,
  );

  const frames = response.chunks.map((chunk) => JSON.parse(chunk));
  assert.deepEqual(frames, [
    { type: 'columns', columns: [{ name: 'id' }] },
    { type: 'row', values: [{ $type: 'bigint', value: '1' }] },
    { type: 'row', values: [{ $type: 'bigint', value: '2' }] },
    { type: 'complete', rowCount: 2 },
  ]);
  assert.equal(response.status, 200);
  assert.equal(response.writableEnded, true);
});

test('reports row limits and closes a partially consumed iterator', async () => {
  let nextValue = 0;
  let returnCount = 0;
  const rows = {
    [Symbol.asyncIterator]() {
      return {
        async next() {
          nextValue += 1;
          return { value: [nextValue], done: false };
        },
        async return() {
          returnCount += 1;
          return { value: undefined, done: true };
        },
      };
    },
  };
  const response = createResponse();
  await writeSqlStream(
    response,
    { columns: [], rows },
    2,
    new AbortController().signal,
    (work) => work,
  );
  await new Promise((resolve) => setImmediate(resolve));

  const frames = response.chunks.map((chunk) => JSON.parse(chunk));
  assert.equal(frames.at(-1).type, 'error');
  assert.equal(frames.at(-1).error.sqlCode, 'LIMIT_EXCEEDED');
  assert.equal(nextValue, 3);
  assert.equal(returnCount, 1);
  assert.equal(response.writableEnded, true);
});

test('handles drain, close, and timeout states while writing a SQL stream', async () => {
  const blocked = createResponse(() => false);
  blocked.writableNeedDrain = true;
  const drainWrite = writeSqlChunk(
    blocked,
    'frame',
    new AbortController().signal,
  );
  blocked.emit('drain');
  assert.equal(await drainWrite, true);

  assert.equal(
    await writeSqlChunk(
      createResponse(() => false),
      'frame',
      new AbortController().signal,
    ),
    true,
  );
  for (const responseState of [
    { destroyed: true, writableEnded: false },
    { destroyed: false, writableEnded: true },
  ]) {
    const inactive = createResponse(() => {
      assert.fail('inactive responses are not written');
    });
    Object.assign(inactive, responseState);
    assert.equal(
      await writeSqlChunk(inactive, 'frame', new AbortController().signal),
      false,
    );
  }

  const lateAbortController = new AbortController();
  const lateAbortError = new Error('aborted while registering');
  const lateAbortSignal = lateAbortController.signal;
  const addAbortListener = lateAbortSignal.addEventListener.bind(
    lateAbortSignal,
  );
  lateAbortSignal.addEventListener = (type, listener, options) => {
    addAbortListener(type, listener, options);
    if (type === 'abort') {
      lateAbortController.abort(lateAbortError);
    }
  };
  const lateAbortResponse = createResponse();
  await assert.rejects(
    writeSqlStream(
      lateAbortResponse,
      {
        columns: [],
        rows: {
          [Symbol.asyncIterator]() {
            return {
              next() {
                return new Promise(() => {});
              },
              async return() {
                return { value: undefined, done: true };
              },
            };
          },
        },
      },
      10,
      lateAbortSignal,
      (work) => work,
    ),
    lateAbortError,
  );

  const closed = createResponse(() => false);
  closed.writableNeedDrain = true;
  const closeWrite = writeSqlChunk(
    closed,
    'frame',
    new AbortController().signal,
  );
  closed.emit('close');
  assert.equal(await closeWrite, false);
  assert.equal(
    await writeSqlChunk(
      closed,
      'frame',
      AbortSignal.abort(new Error('cancelled')),
    ),
    false,
  );

  const timeoutResponse = createResponse();
  const timeout = new HttpError(504, 'timed out');
  await assert.rejects(
    writeSqlStream(
      timeoutResponse,
      { columns: [], rows: sqlRows() },
      1,
      AbortSignal.abort(timeout),
      (work) => work,
    ),
    timeout,
  );
});

test('covers closed and aborted SQL writes across JSON and NDJSON responses', async () => {
  const closedChunk = createResponse(function () {
    this.writableNeedDrain = true;
    this.destroyed = true;
    return false;
  });
  assert.equal(
    await writeSqlChunk(
      closedChunk,
      'frame',
      new AbortController().signal,
    ),
    false,
  );

  const abortDuringWriteController = new AbortController();
  const abortDuringWrite = createResponse(function () {
    this.writableNeedDrain = true;
    abortDuringWriteController.abort(new Error('cancelled during write'));
    return false;
  });
  assert.equal(
    await writeSqlChunk(
      abortDuringWrite,
      'frame',
      abortDuringWriteController.signal,
    ),
    false,
  );

  const abortController = new AbortController();
  const abortingChunk = createResponse(() => false);
  abortingChunk.writableNeedDrain = true;
  const pendingChunk = writeSqlChunk(
    abortingChunk,
    'frame',
    abortController.signal,
  );
  abortController.abort(new Error('cancelled'));
  assert.equal(await pendingChunk, false);

  const errorChunk = createResponse(() => false);
  errorChunk.writableNeedDrain = true;
  const writeError = new Error('socket failed');
  const pendingError = writeSqlChunk(
    errorChunk,
    'frame',
    new AbortController().signal,
  );
  errorChunk.emit('error', writeError);
  await assert.rejects(pendingError, writeError);

  const emptyJson = createResponse();
  await writeSqlJsonResult(
    emptyJson,
    [],
    [],
    new AbortController().signal,
  );
  assert.deepEqual(JSON.parse(emptyJson.chunks.join('')), {
    columns: [],
    rows: [],
  });

  const smallJson = createResponse();
  await writeSqlJsonResult(
    smallJson,
    [{ name: 'value' }],
    [[1]],
    new AbortController().signal,
  );
  assert.deepEqual(JSON.parse(smallJson.chunks.join('')), {
    columns: [{ name: 'value' }],
    rows: [[1]],
  });

  const invalidColumns = createResponse();
  await assert.rejects(
    writeSqlJsonResult(
      invalidColumns,
      undefined,
      [],
      new AbortController().signal,
    ),
    /columns must serialize to JSON/u,
  );
  assert.equal(invalidColumns.headersSent, false);

  const invalidRows = createResponse();
  await assert.rejects(
    writeSqlJsonResult(
      invalidRows,
      [],
      [undefined],
      new AbortController().signal,
    ),
    /rows must serialize to JSON arrays/u,
  );
  assert.equal(invalidRows.headersSent, false);

  let rowMapCalls = 0;
  const changingRow = [1];
  Object.defineProperty(changingRow, 'map', {
    value() {
      rowMapCalls += 1;
      return rowMapCalls === 1 ? [1] : undefined;
    },
  });
  const rowSerializationFailure = createResponse();
  await assert.rejects(
    writeSqlJsonResult(
      rowSerializationFailure,
      [],
      [changingRow],
      new AbortController().signal,
    ),
    /rows must serialize to JSON arrays/u,
  );
  assert.equal(rowSerializationFailure.destroyed, true);

  const jsonAbortController = new AbortController();
  const jsonAbortError = new Error('client disconnected during JSON');
  const jsonAbortResponse = createResponse(() => false);
  jsonAbortResponse.writableNeedDrain = true;
  const jsonAbort = writeSqlJsonResult(
    jsonAbortResponse,
    [],
    [['x'.repeat(17_000)]],
    jsonAbortController.signal,
  );
  jsonAbortController.abort(jsonAbortError);
  await jsonAbort;
  assert.equal(jsonAbortResponse.destroyed, true);
  assert.equal(jsonAbortResponse.destroyError, jsonAbortError);

  const failedJsonWrite = createResponse(() => {
    throw writeError;
  });
  await assert.rejects(
    writeSqlJsonResult(
      failedJsonWrite,
      [],
      [],
      new AbortController().signal,
    ),
    writeError,
  );
  assert.equal(failedJsonWrite.destroyed, true);
  assert.equal(failedJsonWrite.destroyError, writeError);

  const json = createResponse();
  await writeSqlJsonResult(
    json,
    [{ name: 'value' }],
    [['x'.repeat(17_000)]],
    new AbortController().signal,
  );
  assert.deepEqual(JSON.parse(json.chunks.join('')), {
    columns: [{ name: 'value' }],
    rows: [['x'.repeat(17_000)]],
  });

  const abortedJson = createResponse();
  const abortedJsonSignal = AbortSignal.abort(new Error('cancelled'));
  await assert.rejects(
    writeSqlJsonResult(abortedJson, [], [], abortedJsonSignal),
    /cancelled/u,
  );
  assert.equal(abortedJson.headersSent, false);

  const closedJson = createResponse(function () {
    this.destroyed = true;
    return false;
  });
  await writeSqlJsonResult(
    closedJson,
    [],
    [[1]],
    new AbortController().signal,
  );
  assert.equal(closedJson.writableEnded, false);

  const columnClosed = createResponse(function () {
    this.destroyed = true;
    return false;
  });
  await writeSqlStream(
    columnClosed,
    { columns: [], rows: sqlRows([1]) },
    10,
    new AbortController().signal,
    (work) => work,
  );
  assert.equal(columnClosed.destroyed, true);

  const abortStreamController = new AbortController();
  const abortStreamError = new Error('client disconnected');
  const abortStreamResponse = createResponse(() => false);
  abortStreamResponse.writableNeedDrain = true;
  const abortStream = writeSqlStream(
    abortStreamResponse,
    { columns: [], rows: sqlRows([1]) },
    10,
    abortStreamController.signal,
    (work) => work,
  );
  abortStreamController.abort(abortStreamError);
  await abortStream;
  assert.equal(abortStreamResponse.destroyed, true);
  assert.equal(abortStreamResponse.destroyError, abortStreamError);

  let noReturnNextCalls = 0;
  let trackedWorkCount = 0;
  const noReturnResponse = createResponse();
  await writeSqlStream(
    noReturnResponse,
    {
      columns: [],
      rows: {
        [Symbol.asyncIterator]() {
          return {
            async next() {
              noReturnNextCalls += 1;
              return { value: [1], done: false };
            },
          };
        },
      },
    },
    0,
    new AbortController().signal,
    (work) => {
      trackedWorkCount += 1;
      if (trackedWorkCount === 2) {
        throw new Error('iterator close is not tracked');
      }
      return work;
    },
  );
  assert.equal(noReturnNextCalls, 1);
  assert.equal(trackedWorkCount, 2);

  let rowWrites = 0;
  let rowIteratorClosed = false;
  const rowClosed = createResponse(function () {
    rowWrites += 1;
    if (rowWrites === 2) {
      this.destroyed = true;
      return false;
    }
    return true;
  });
  const rows = {
    [Symbol.asyncIterator]() {
      return {
        async next() {
          return { value: [1], done: false };
        },
        async return() {
          rowIteratorClosed = true;
          return { value: undefined, done: true };
        },
      };
    },
  };
  await writeSqlStream(
    rowClosed,
    { columns: [], rows },
    10,
    new AbortController().signal,
    (work) => work,
  );
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(rowIteratorClosed, true);

  const iteratorError = new Error('row fetch failed');
  let iteratorClosedAfterError = false;
  const failedIteratorResponse = createResponse();
  await assert.rejects(
    writeSqlStream(
      failedIteratorResponse,
      {
        columns: [],
        rows: {
          [Symbol.asyncIterator]() {
            return {
              async next() {
                throw iteratorError;
              },
              async return() {
                iteratorClosedAfterError = true;
                return { value: undefined, done: true };
              },
            };
          },
        },
      },
      10,
      new AbortController().signal,
      (work) => work,
    ),
    iteratorError,
  );
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(iteratorClosedAfterError, true);

  let resolveNextStarted;
  const nextStarted = new Promise((resolve) => {
    resolveNextStarted = resolve;
  });
  let iteratorClosedAfterAbort = false;
  const nextAbortController = new AbortController();
  const nextAbortError = new Error('cancelled while reading');
  const nextAbortResponse = createResponse();
  const nextAbortStream = writeSqlStream(
    nextAbortResponse,
    {
      columns: [],
      rows: {
        [Symbol.asyncIterator]() {
          return {
            next() {
              resolveNextStarted();
              return new Promise(() => {});
            },
            async return() {
              iteratorClosedAfterAbort = true;
              return { value: undefined, done: true };
            },
          };
        },
      },
    },
    10,
    nextAbortController.signal,
    (work) => work,
  );
  await nextStarted;
  nextAbortController.abort(nextAbortError);
  await assert.rejects(nextAbortStream, nextAbortError);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(iteratorClosedAfterAbort, true);

  let completionWrites = 0;
  const completionClosed = createResponse(function () {
    completionWrites += 1;
    if (completionWrites === 2) {
      this.destroyed = true;
      return false;
    }
    return true;
  });
  await writeSqlStream(
    completionClosed,
    { columns: [], rows: sqlRows() },
    10,
    new AbortController().signal,
    (work) => work,
  );
  assert.equal(completionClosed.destroyed, true);

  let limitWrites = 0;
  const limitClosed = createResponse(function () {
    limitWrites += 1;
    if (limitWrites === 2) {
      this.destroyed = true;
      return false;
    }
    return true;
  });
  await writeSqlStream(
    limitClosed,
    { columns: [], rows: sqlRows([1]) },
    0,
    new AbortController().signal,
    (work) => work,
  );
  assert.equal(limitClosed.destroyed, true);

  await waitForResponseCompletion({
    writableFinished: true,
    closed: false,
  });
  await waitForResponseCompletion({
    writableFinished: false,
    closed: true,
  });
  const responseFinishing = createResponse();
  const finishWait = waitForResponseCompletion(responseFinishing);
  responseFinishing.emit('finish');
  await finishWait;
  assert.equal(responseFinishing.listenerCount('close'), 0);

  const responseClosing = createResponse();
  const closeWait = waitForResponseCompletion(responseClosing);
  responseClosing.emit('close');
  await closeWait;
  assert.equal(responseClosing.listenerCount('finish'), 0);
});
