import { DatabaseSync } from 'node:sqlite';
import { parentPort, workerData } from 'node:worker_threads';
import { IcebergError } from 'iceberg-typescript';
import { isUnknownArray } from '../shared/value-utils.js';
import type {
  IdempotencyClaimInput,
  IdempotencyClaimResult,
  IdempotencyCompletionInput,
  SQLiteIdempotencyWorkerData,
  SQLiteIdempotencyWorkerMessage,
  SQLiteIdempotencyWorkerRequest,
  StoredIdempotencyResponse,
} from './idempotency-store-protocol.js';

const table = 'iceberg_catalog_idempotency';
const rawWorkerData: unknown = workerData;
if (
  typeof rawWorkerData !== 'object' || rawWorkerData === null ||
  !('filename' in rawWorkerData) ||
  typeof rawWorkerData.filename !== 'string' ||
  !('busyTimeoutMs' in rawWorkerData) ||
  typeof rawWorkerData.busyTimeoutMs !== 'number' ||
  !Number.isSafeInteger(rawWorkerData.busyTimeoutMs) ||
  rawWorkerData.busyTimeoutMs < 0
) {
  throw new IcebergError(
    'INVALID_ARGUMENT',
    'Invalid SQLite idempotency worker configuration',
  );
}
const options: SQLiteIdempotencyWorkerData = {
  filename: rawWorkerData.filename,
  busyTimeoutMs: rawWorkerData.busyTimeoutMs,
};
if (!parentPort) {
  throw new IcebergError(
    'INTERNAL_ERROR',
    'SQLite idempotency worker requires a parent port',
  );
}
const port = parentPort;
let database: DatabaseSync | undefined;

function activeDatabase(): DatabaseSync {
  if (!database) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'SQLite idempotency worker is not open',
    );
  }
  return database;
}

function errorDetails(error: unknown): { name: string; message: string } {
  if (error instanceof Error) {
    return { name: error.name, message: error.message };
  }
  return { name: 'Error', message: String(error) };
}

function reply(id: number, result: unknown, error?: unknown): void {
  const message: SQLiteIdempotencyWorkerMessage = error === undefined
    ? { id, result }
    : { id, error: errorDetails(error) };
  port.postMessage(message);
}

function open(): void {
  database = new DatabaseSync(options.filename);
  database.exec(`PRAGMA busy_timeout = ${options.busyTimeoutMs}`);
  database.exec('PRAGMA journal_mode = WAL');
  database.exec(
    `CREATE TABLE IF NOT EXISTS ${table} (` +
      'scope TEXT NOT NULL, ' +
      'idempotency_key TEXT NOT NULL, ' +
      'fingerprint TEXT NOT NULL, ' +
      'owner TEXT NOT NULL, ' +
      "state TEXT NOT NULL CHECK (state IN ('pending', 'complete')), " +
      'expires_at INTEGER NOT NULL, ' +
      'response_status INTEGER, ' +
      'response_status_text TEXT, ' +
      'response_headers TEXT, ' +
      'response_body BLOB, ' +
      'PRIMARY KEY (scope, idempotency_key)' +
      ') WITHOUT ROWID',
  );
  database.exec(
    `CREATE INDEX IF NOT EXISTS ${table}_expires_at ON ${table} (expires_at)`,
  );
}

function decodeHeaders(
  input: unknown,
): readonly (readonly [string, string])[] | undefined {
  if (!isUnknownArray(input)) {
    return;
  }
  const headers: [string, string][] = [];
  for (const entry of input) {
    if (
      !isUnknownArray(entry) || entry.length !== 2 ||
      typeof entry[0] !== 'string' || typeof entry[1] !== 'string'
    ) {
      return;
    }
    headers.push([entry[0], entry[1]]);
  }
  return headers;
}

function decodeResponse(row: Record<string, unknown>):
  StoredIdempotencyResponse {
  let rawHeaders: unknown;
  try {
    rawHeaders = JSON.parse(String(row.response_headers));
  } catch {
    throw new IcebergError(
      'INVALID_METADATA',
      'Stored idempotency response headers are invalid',
    );
  }
  const headers = decodeHeaders(rawHeaders);
  if (
    !headers ||
    !(row.response_body instanceof Uint8Array)
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Stored idempotency response is invalid',
    );
  }
  return {
    status: Number(row.response_status),
    statusText: String(row.response_status_text ?? ''),
    headers,
    body: new Uint8Array(row.response_body),
  };
}

function claim(input: IdempotencyClaimInput): IdempotencyClaimResult {
  const active = activeDatabase();
  active.exec('BEGIN IMMEDIATE');
  try {
    active.prepare(
      `DELETE FROM ${table} WHERE expires_at <= ?`,
    ).run(input.now);
    const existing = active.prepare(
      `SELECT fingerprint, owner, state, response_status, ` +
        `response_status_text, response_headers, response_body FROM ${table} ` +
        'WHERE scope = ? AND idempotency_key = ?',
    ).get(input.scope, input.key);
    let result: IdempotencyClaimResult;
    if (existing) {
      if (existing.fingerprint !== input.fingerprint) {
        result = { kind: 'conflict' };
      } else if (existing.state === 'complete') {
        result = { kind: 'replay', response: decodeResponse(existing) };
      } else {
        result = { kind: 'pending' };
      }
    } else {
      active.prepare(
        `INSERT INTO ${table} ` +
          '(scope, idempotency_key, fingerprint, owner, state, expires_at) ' +
          "VALUES (?, ?, ?, ?, 'pending', ?)",
      ).run(
        input.scope,
        input.key,
        input.fingerprint,
        input.owner,
        input.expiresAt,
      );
      result = { kind: 'owner' };
    }
    active.exec('COMMIT');
    return result;
  } catch (error) {
    try {
      active.exec('ROLLBACK');
    } catch {
      // Preserve the original store error.
    }
    throw error;
  }
}

function complete(input: IdempotencyCompletionInput): void {
  const result = activeDatabase().prepare(
    `UPDATE ${table} SET state = 'complete', expires_at = ?, ` +
      'response_status = ?, response_status_text = ?, response_headers = ?, ' +
      'response_body = ? WHERE scope = ? AND idempotency_key = ? ' +
      "AND owner = ? AND state = 'pending'",
  ).run(
    input.expiresAt,
    input.response.status,
    input.response.statusText,
    JSON.stringify(input.response.headers),
    input.response.body,
    input.scope,
    input.key,
    input.owner,
  );
  if (Number(result.changes) !== 1) {
    throw new IcebergError(
      'COMMIT_STATE_UNKNOWN',
      'Idempotency claim expired before its response was stored',
    );
  }
}

function release(scope: string, key: string, owner: string): void {
  activeDatabase().prepare(
    `DELETE FROM ${table} WHERE scope = ? AND idempotency_key = ? ` +
      "AND owner = ? AND state = 'pending'",
  ).run(scope, key, owner);
}

function processRequest(request: SQLiteIdempotencyWorkerRequest): void {
  try {
    let result: unknown;
    switch (request.operation) {
      case 'open':
        open();
        result = true;
        break;
      case 'claim':
        result = claim(request.input);
        break;
      case 'complete':
        complete(request.input);
        result = true;
        break;
      case 'release':
        release(request.scope, request.key, request.owner);
        result = true;
        break;
      case 'close':
        activeDatabase().close();
        database = undefined;
        result = true;
        break;
    }
    reply(request.id, result);
  } catch (error) {
    reply(request.id, undefined, error);
  }
}

port.on('message', (request: SQLiteIdempotencyWorkerRequest) => {
  processRequest(request);
});
