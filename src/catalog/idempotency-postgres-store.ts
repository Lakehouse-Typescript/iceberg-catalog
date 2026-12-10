import { IcebergError } from 'iceberg-typescript';
import type { PostgreSQLPool } from 'iceberg-typescript/catalog-sql';
import { isUnknownArray } from '../shared/value-utils.js';
import type {
  IdempotencyClaimInput,
  IdempotencyClaimResult,
  IdempotencyCompletionInput,
  StoredIdempotencyResponse,
} from './idempotency-store-protocol.js';
import {
  createCatalogIdempotencyRuntime,
} from './idempotency-store.js';
import type { IdempotencyStoreBackend } from './idempotency-store.js';

const idempotencyTable = 'iceberg_catalog_idempotency';

function decodeStoredHeaders(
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

function postgresResponse(row: Record<string, unknown>):
  StoredIdempotencyResponse {
  let rawHeaders: unknown;
  try {
    rawHeaders = typeof row.response_headers === 'string'
      ? JSON.parse(row.response_headers)
      : row.response_headers;
  } catch {
    throw new IcebergError(
      'INVALID_METADATA',
      'Stored idempotency response headers are invalid',
    );
  }
  const headers = decodeStoredHeaders(rawHeaders);
  if (!headers || !(row.response_body instanceof Uint8Array)) {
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

async function claimPostgreSQLIdempotency(
  pool: PostgreSQLPool,
  input: IdempotencyClaimInput,
): Promise<IdempotencyClaimResult> {
  const client = await pool.connect();
  let committed = false;
  try {
    await client.query('BEGIN');
    await client.query(
      `DELETE FROM ${idempotencyTable} WHERE expires_at <= $1`,
      [input.now],
    );
    const inserted = await client.query(
      `INSERT INTO ${idempotencyTable} ` +
        '(scope, idempotency_key, fingerprint, owner, state, expires_at) ' +
        "VALUES ($1, $2, $3, $4, 'pending', $5) " +
        'ON CONFLICT (scope, idempotency_key) DO NOTHING ' +
        'RETURNING idempotency_key',
      [input.scope, input.key, input.fingerprint, input.owner, input.expiresAt],
    );
    if (inserted.rows.length) {
      await client.query('COMMIT');
      committed = true;
      return { kind: 'owner' };
    }
    const existing = await client.query(
      `SELECT fingerprint, state, response_status, ` +
        `response_status_text, response_headers, response_body ` +
        `FROM ${idempotencyTable} ` +
        'WHERE scope = $1 AND idempotency_key = $2 FOR UPDATE',
      [input.scope, input.key],
    );
    const row = existing.rows[0];
    await client.query('COMMIT');
    committed = true;
    if (!row) {
      return { kind: 'pending' };
    }
    if (row.fingerprint !== input.fingerprint) {
      return { kind: 'conflict' };
    }
    return row.state === 'complete'
      ? { kind: 'replay', response: postgresResponse(row) }
      : { kind: 'pending' };
  } catch (error) {
    if (!committed) {
      try {
        await client.query('ROLLBACK');
      } catch {
        // Preserve the original store error.
      }
    }
    throw error;
  } finally {
    client.release();
  }
}

async function completePostgreSQLIdempotency(
  pool: PostgreSQLPool,
  input: IdempotencyCompletionInput,
): Promise<void> {
  const result = await pool.query(
    `UPDATE ${idempotencyTable} SET state = 'complete', expires_at = $1, ` +
      'response_status = $2, response_status_text = $3, ' +
      'response_headers = $4::jsonb, response_body = $5 ' +
      'WHERE scope = $6 AND idempotency_key = $7 AND owner = $8 ' +
      "AND state = 'pending'",
    [
      input.expiresAt,
      input.response.status,
      input.response.statusText,
      JSON.stringify(input.response.headers),
      Buffer.from(input.response.body),
      input.scope,
      input.key,
      input.owner,
    ],
  );
  if (result.rowCount !== 1) {
    throw new IcebergError(
      'COMMIT_STATE_UNKNOWN',
      'Idempotency claim expired before its response was stored',
    );
  }
}

export async function openPostgreSQLCatalogIdempotencyStore(
  pool: PostgreSQLPool,
) {
  await pool.query(
    `CREATE TABLE IF NOT EXISTS ${idempotencyTable} (` +
      'scope TEXT NOT NULL, ' +
      'idempotency_key TEXT NOT NULL, ' +
      'fingerprint TEXT NOT NULL, ' +
      'owner TEXT NOT NULL, ' +
      "state TEXT NOT NULL CHECK (state IN ('pending', 'complete')), " +
      'expires_at BIGINT NOT NULL, ' +
      'response_status INTEGER, ' +
      'response_status_text TEXT, ' +
      'response_headers JSONB, ' +
      'response_body BYTEA, ' +
      'PRIMARY KEY (scope, idempotency_key)' +
      ')',
  );
  await pool.query(
    `CREATE INDEX IF NOT EXISTS ${idempotencyTable}_expires_at ` +
      `ON ${idempotencyTable} (expires_at)`,
  );
  const backend: IdempotencyStoreBackend = {
    claim: (input) => claimPostgreSQLIdempotency(pool, input),
    complete: (input) => completePostgreSQLIdempotency(pool, input),
    async release(scope, key, owner) {
      await pool.query(
        `DELETE FROM ${idempotencyTable} WHERE scope = $1 ` +
          'AND idempotency_key = $2 AND owner = $3 ' +
          "AND state = 'pending'",
        [scope, key, owner],
      );
    },
    async close() {},
  };
  return createCatalogIdempotencyRuntime(backend);
}
