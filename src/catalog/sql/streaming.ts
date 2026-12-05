import type { HttpStreamingResponse } from '../../shared/http-utils.js';
import type { SqlRow, SqlSession } from 'iceberg-sql';
import { encodeSqlValue } from './codec.js';
import { HttpError } from '../../shared/http-utils.js';

type TrackWork = <T>(work: Promise<T>) => Promise<T>;
type SqlStreamResult = Awaited<ReturnType<SqlSession['stream']>>;
const maximumSqlJsonChunkChars = 16 * 1024;

export function writeSqlChunk(
  response: HttpStreamingResponse,
  chunk: string,
  signal: AbortSignal,
): Promise<boolean> {
  if (signal.aborted || response.destroyed || response.writableEnded) {
    return Promise.resolve(false);
  }
  if (response.write(chunk)) {
    return Promise.resolve(true);
  }
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      response.off('drain', onDrain);
      response.off('error', onError);
      response.off('close', onClose);
      signal.removeEventListener('abort', onAbort);
    };
    const onDrain = () => {
      cleanup();
      resolve(true);
    };
    const onError = (error: Error) => {
      cleanup();
      reject(error);
    };
    const onClose = () => {
      cleanup();
      resolve(false);
    };
    const onAbort = () => {
      cleanup();
      resolve(false);
    };
    response.once('drain', onDrain);
    response.once('error', onError);
    response.once('close', onClose);
    signal.addEventListener('abort', onAbort, { once: true });
    if (response.destroyed || response.writableEnded || signal.aborted) {
      onClose();
    } else if (!response.writableNeedDrain) {
      onDrain();
    }
  });
}

export function writeSqlLine(
  response: HttpStreamingResponse,
  payload: unknown,
  signal: AbortSignal,
): Promise<boolean> {
  return writeSqlChunk(response, `${JSON.stringify(payload)}\n`, signal);
}

function destroyAbortedResponse(
  response: HttpStreamingResponse,
  signal: AbortSignal,
): void {
  if (signal.aborted && !response.destroyed && !response.writableEnded) {
    if (signal.reason instanceof HttpError && signal.reason.status === 504) {
      throw signal.reason;
    }
    response.destroy(
      signal.reason instanceof Error ? signal.reason : undefined,
    );
  }
}

export async function writeSqlJsonResult(
  response: HttpStreamingResponse,
  columns: readonly unknown[],
  rows: readonly SqlRow[],
  signal: AbortSignal,
): Promise<void> {
  signal.throwIfAborted();
  try {
    const serializedColumns = JSON.stringify(columns);
    if (serializedColumns === undefined) {
      throw new TypeError('SQL result columns must serialize to JSON');
    }
    for (const row of rows) {
      signal.throwIfAborted();
      if (JSON.stringify(encodeSqlValue(row)) === undefined) {
        throw new TypeError('SQL result rows must serialize to JSON arrays');
      }
    }
    response.writeHead(200, {
      'content-type': 'application/json; charset=utf-8',
    });
    let chunk = `{"columns":${serializedColumns},"rows":[`;
    let hasRows = false;
    for (const row of rows) {
      const serializedRow = JSON.stringify(encodeSqlValue(row));
      if (serializedRow === undefined) {
        throw new TypeError('SQL result rows must serialize to JSON arrays');
      }
      chunk += `${hasRows ? ',' : ''}${serializedRow}`;
      hasRows = true;
      if (chunk.length < maximumSqlJsonChunkChars) {
        continue;
      }
      if (!await writeSqlChunk(response, chunk, signal)) {
        destroyAbortedResponse(response, signal);
        return;
      }
      chunk = '';
    }
    chunk += ']}';
    if (!await writeSqlChunk(response, chunk, signal)) {
      destroyAbortedResponse(response, signal);
      return;
    }
    response.end();
  } catch (error) {
    if (response.headersSent && !response.destroyed) {
      response.destroy(error instanceof Error ? error : undefined);
    }
    throw error;
  }
}

function nextRow(
  iterator: AsyncIterator<SqlRow, unknown, unknown>,
  signal: AbortSignal,
  trackWork: TrackWork,
): Promise<IteratorResult<SqlRow, unknown>> {
  signal.throwIfAborted();
  const pending = trackWork(Promise.resolve().then(() => iterator.next()));
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      cleanup();
      reject(signal.reason);
    };
    const cleanup = () => signal.removeEventListener('abort', onAbort);
    signal.addEventListener('abort', onAbort, { once: true });
    pending.then(
      (nextResult) => {
        cleanup();
        resolve(nextResult);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
    if (signal.aborted) {
      onAbort();
    }
  });
}

interface StreamRowsResult {
  readonly exhausted: boolean;
  readonly reachedLimit: boolean;
  readonly rowCount: number;
}

async function writeStreamRows(
  response: HttpStreamingResponse,
  iterator: AsyncIterator<SqlRow, unknown, unknown>,
  maximumRows: number,
  signal: AbortSignal,
  trackWork: TrackWork,
): Promise<StreamRowsResult> {
  let rowCount = 0;
  while (true) {
    const next = await nextRow(iterator, signal, trackWork);
    if (next.done) {
      return { exhausted: true, reachedLimit: false, rowCount };
    }
    if (rowCount >= maximumRows) {
      return { exhausted: false, reachedLimit: true, rowCount };
    }
    if (!await writeSqlLine(response, {
      type: 'row',
      values: encodeSqlValue(next.value),
    }, signal)) {
      return { exhausted: false, reachedLimit: false, rowCount };
    }
    rowCount += 1;
  }
}

function closeIterator(
  iterator: AsyncIterator<SqlRow, unknown, unknown>,
  trackWork: TrackWork,
): void {
  try {
    const closing = Promise.resolve().then(() => iterator.return?.());
    void trackWork(closing).catch(() => {});
  } catch {
    // Closing a stream must not replace its response error.
  }
}

export async function writeSqlStream(
  response: HttpStreamingResponse,
  streamResult: SqlStreamResult,
  maximumRows: number,
  signal: AbortSignal,
  trackWork: TrackWork,
): Promise<void> {
  response.writeHead(200, {
    'content-type': 'application/x-ndjson; charset=utf-8',
    'cache-control': 'no-store',
  });
  const iterator = streamResult.rows[Symbol.asyncIterator]();
  let exhausted = false;
  try {
    if (!await writeSqlLine(response, {
      type: 'columns',
      columns: streamResult.columns,
    }, signal)) {
      destroyAbortedResponse(response, signal);
      return;
    }
    const rows = await writeStreamRows(
      response,
      iterator,
      maximumRows,
      signal,
      trackWork,
    );
    exhausted = rows.exhausted;
    if (rows.reachedLimit) {
      const written = await writeSqlLine(response, {
        type: 'error',
        error: {
          code: 422,
          sqlCode: 'LIMIT_EXCEEDED',
          message: `Query result exceeded its row limit of ${maximumRows}`,
          type: 'UnprocessableEntityException',
        },
      }, signal);
      if (written && !response.destroyed) {
        response.end();
      } else {
        destroyAbortedResponse(response, signal);
      }
      return;
    }
    if (!rows.exhausted) {
      destroyAbortedResponse(response, signal);
      return;
    }
    if (await writeSqlLine(response, {
      type: 'complete',
      rowCount: rows.rowCount,
    }, signal)) {
      response.end();
    } else {
      destroyAbortedResponse(response, signal);
    }
  } finally {
    if (!exhausted) {
      closeIterator(iterator, trackWork);
    }
  }
}
