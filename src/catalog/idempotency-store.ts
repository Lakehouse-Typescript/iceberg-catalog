import { randomUUID } from 'node:crypto';
import { Worker } from 'node:worker_threads';
import { IcebergError } from 'iceberg-typescript';
import type { CatalogRestIdempotencyStore } from './types.js';
import type {
  IdempotencyClaimInput,
  IdempotencyClaimResult,
  IdempotencyCompletionInput,
  SQLiteIdempotencyWorkerData,
  SQLiteIdempotencyWorkerMessage,
  SQLiteIdempotencyWorkerPayload,
  SQLiteIdempotencyWorkerRequest,
  StoredIdempotencyResponse,
} from './idempotency-store-protocol.js';

export interface IdempotencyStoreBackend {
  claim(input: IdempotencyClaimInput): Promise<IdempotencyClaimResult>;
  complete(input: IdempotencyCompletionInput): Promise<void>;
  release(scope: string, key: string, owner: string): Promise<void>;
  close(): Promise<void>;
}

export interface IdempotencyStoreRuntime {
  readonly store: CatalogRestIdempotencyStore;
  close(): Promise<void>;
}

function responseFromStored(
  stored: StoredIdempotencyResponse,
): Response {
  const bodyAllowed = stored.status !== 204 && stored.status !== 205 &&
    stored.status !== 304;
  const body = bodyAllowed && stored.body.byteLength
    ? new Uint8Array(stored.body)
    : null;
  const headers = new Headers();
  for (const [name, value] of stored.headers) {
    headers.append(name, value);
  }
  return new Response(body, {
    status: stored.status,
    statusText: stored.statusText,
    headers,
  });
}

async function storeResponse(response: Response): Promise<
  StoredIdempotencyResponse
> {
  return {
    status: response.status,
    statusText: response.statusText,
    headers: [...response.headers.entries()],
    body: new Uint8Array(await response.arrayBuffer()),
  };
}

function isRetryableResponse(response: Response): boolean {
  return response.status >= 500 || response.status === 408 ||
    response.status === 429;
}

function idempotencyError(
  status: 422 | 503,
  message: string,
): Response {
  const type = status === 422
    ? 'UnprocessableEntityException'
    : 'ServiceUnavailableException';
  return Response.json({
    error: { message, type, code: status },
  }, {
    status,
    ...(status === 503 && { headers: { 'retry-after': '1' } }),
  });
}

function expiry(now: number, lifetimeMs: number): number {
  return Math.min(Number.MAX_SAFE_INTEGER, now + lifetimeMs);
}

class BackendCatalogIdempotencyStore implements CatalogRestIdempotencyStore {
  readonly #backend: IdempotencyStoreBackend;

  constructor(backend: IdempotencyStoreBackend) {
    this.#backend = backend;
  }

  async run(
    request: {
      readonly key: string;
      readonly scope: string;
      readonly fingerprint: string;
      readonly lifetimeMs: number;
    },
    execute: () => Promise<Response>,
  ): Promise<Response> {
    const owner = randomUUID();
    const now = Date.now();
    const claim = await this.#backend.claim({
      ...request,
      owner,
      now,
      expiresAt: expiry(now, request.lifetimeMs),
    });
    if (claim.kind === 'conflict') {
      return idempotencyError(
        422,
        'Idempotency-Key was used for a different request',
      );
    }
    if (claim.kind === 'replay') {
      return responseFromStored(claim.response);
    }
    if (claim.kind === 'pending') {
      return idempotencyError(
        503,
        'A request with this Idempotency-Key is running; ' +
          'retry with the same request',
      );
    }

    let response: Response;
    try {
      response = await execute();
    } catch (error) {
      await this.#backend.release(request.scope, request.key, owner)
        .catch(() => undefined);
      throw error;
    }
    if (isRetryableResponse(response)) {
      await this.#backend.release(request.scope, request.key, owner);
      return response;
    }

    const stored = await storeResponse(response);
    await this.#backend.complete({
      scope: request.scope,
      key: request.key,
      owner,
      expiresAt: expiry(Date.now(), request.lifetimeMs),
      response: stored,
    });
    return responseFromStored(stored);
  }
}

export function createCatalogIdempotencyRuntime(
  backend: IdempotencyStoreBackend,
): IdempotencyStoreRuntime {
  const store = new BackendCatalogIdempotencyStore(backend);
  return { store, close: () => backend.close() };
}

interface SQLiteWorkerPending {
  resolve(value: unknown): void;
  reject(error: Error): void;
}

class SQLiteIdempotencyWorker implements IdempotencyStoreBackend {
  readonly #worker: Worker;
  readonly #pending = new Map<number, SQLiteWorkerPending>();
  #nextId = 0;
  #failure: Error | undefined;
  #closed = false;

  constructor(filename: string, busyTimeoutMs: number) {
    const workerData: SQLiteIdempotencyWorkerData = {
      filename,
      busyTimeoutMs,
    };
    this.#worker = new Worker(
      new URL('./idempotency-store-worker.js', import.meta.url),
      { workerData },
    );
    this.#worker.on('message', (message: SQLiteIdempotencyWorkerMessage) => {
      const pending = this.#pending.get(message.id);
      if (!pending) {
        return;
      }
      this.#pending.delete(message.id);
      if (message.error) {
        const error = new IcebergError(
          'INTERNAL_ERROR',
          message.error.message,
        );
        error.name = message.error.name;
        pending.reject(error);
      } else {
        pending.resolve(message.result);
      }
      if (this.#pending.size === 0) {
        this.#worker.unref();
      }
    });
    this.#worker.on('error', (error: Error) => this.#fail(error));
    this.#worker.on('exit', (code: number) => {
      if (!this.#closed) {
        this.#fail(new IcebergError(
          'INTERNAL_ERROR',
          `SQLite idempotency worker exited with code ${code}`,
        ));
      }
    });
    this.#worker.unref();
  }

  async open(): Promise<void> {
    await this.#request({ operation: 'open' });
  }

  async claim(input: IdempotencyClaimInput): Promise<IdempotencyClaimResult> {
    return await this.#request<IdempotencyClaimResult>({
      operation: 'claim',
      input,
    });
  }

  async complete(input: IdempotencyCompletionInput): Promise<void> {
    await this.#request({ operation: 'complete', input });
  }

  async release(scope: string, key: string, owner: string): Promise<void> {
    await this.#request({ operation: 'release', scope, key, owner });
  }

  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    try {
      await this.#request({ operation: 'close' });
    } finally {
      this.#closed = true;
      await this.#worker.terminate();
    }
  }

  async terminate(): Promise<void> {
    this.#closed = true;
    this.#fail(new IcebergError(
      'INVALID_OPERATION',
      'SQLite idempotency worker was closed',
    ));
    await this.#worker.terminate();
  }

  #request<Result = unknown>(
    payload: SQLiteIdempotencyWorkerPayload,
  ): Promise<Result> {
    if (this.#failure) {
      return Promise.reject(this.#failure);
    }
    if (this.#closed) {
      return Promise.reject(new IcebergError(
        'INVALID_OPERATION',
        'SQLite idempotency worker is closed',
      ));
    }
    const id = ++this.#nextId;
    const request: SQLiteIdempotencyWorkerRequest = { ...payload, id };
    this.#worker.ref();
    return new Promise<Result>((resolve, reject) => {
      this.#pending.set(id, { resolve, reject });
      try {
        this.#worker.postMessage(request);
      } catch (error) {
        this.#pending.delete(id);
        if (this.#pending.size === 0) {
          this.#worker.unref();
        }
        reject(error);
      }
    });
  }

  #fail(error: Error): void {
    if (this.#failure) {
      return;
    }
    this.#failure = error;
    for (const pending of this.#pending.values()) {
      pending.reject(error);
    }
    this.#pending.clear();
    this.#worker.unref();
  }
}

function createMemoryBackend(): IdempotencyStoreBackend {
  const rows = new Map<string, {
    fingerprint: string;
    owner: string;
    expiresAt: number;
    response?: StoredIdempotencyResponse;
  }>();
  const id = (scope: string, key: string) => `${scope}\0${key}`;
  // Lifetimes vary and completion extends them. Walk the live map rather
  // than assuming insertion order matches expiry, or scanning it per claim.
  let sweep = rows.entries();
  function reclaimExpired(now: number): void {
    for (let checked = 0; checked < 8; checked++) {
      const entry = sweep.next();
      if (entry.done) {
        sweep = rows.entries();
        break;
      }
      const [key, row] = entry.value;
      if (row.expiresAt <= now) {
        rows.delete(key);
      }
    }
  }

  return {
    async claim(input) {
      reclaimExpired(input.now);
      const rowId = id(input.scope, input.key);
      const existing = rows.get(rowId);
      if (existing && existing.expiresAt > input.now) {
        if (existing.fingerprint !== input.fingerprint) {
          return { kind: 'conflict' };
        }
        return existing.response
          ? { kind: 'replay', response: existing.response }
          : { kind: 'pending' };
      }
      rows.set(rowId, {
        fingerprint: input.fingerprint,
        owner: input.owner,
        expiresAt: input.expiresAt,
      });
      return { kind: 'owner' };
    },
    async complete(input) {
      const rowId = id(input.scope, input.key);
      const row = rows.get(rowId);
      if (!row || row.owner !== input.owner || row.response) {
        throw new IcebergError(
          'COMMIT_STATE_UNKNOWN',
          'Idempotency claim expired before its response was stored',
        );
      }
      rows.set(rowId, {
        ...row,
        expiresAt: input.expiresAt,
        response: input.response,
      });
    },
    async release(scope, key, owner) {
      const rowId = id(scope, key);
      if (rows.get(rowId)?.owner === owner) {
        rows.delete(rowId);
      }
    },
    async close() {
      rows.clear();
      sweep = rows.entries();
    },
  };
}

function isEphemeralSQLiteDatabase(database: string): boolean {
  return database === ':memory:' || /^file::memory:/iu.test(database) ||
    /(?:^|[?&])mode=memory(?:&|$)/iu.test(database);
}

export async function openSQLiteCatalogIdempotencyStore(
  database: string,
  busyTimeoutMs = 5_000,
): Promise<IdempotencyStoreRuntime> {
  if (isEphemeralSQLiteDatabase(database)) {
    return createCatalogIdempotencyRuntime(createMemoryBackend());
  }
  const backend = new SQLiteIdempotencyWorker(database, busyTimeoutMs);
  try {
    await backend.open();
  } catch (error) {
    await backend.terminate();
    throw error;
  }
  return createCatalogIdempotencyRuntime(backend);
}
