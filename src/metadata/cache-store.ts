import { Worker } from 'node:worker_threads';
import { IcebergError } from 'iceberg-typescript';
import type { PostgreSQLPool } from 'iceberg-typescript/sql';
import { isRecord, isUnknownArray } from '../shared/value-utils.js';
import type {
  SnapshotValidationCacheEntry,
  SnapshotValidationCache,
  SnapshotValidationDependency,
} from '../catalog/types.js';
import type {
  SQLiteCacheWorkerData,
  SQLiteCacheWorkerMessage,
  SQLiteCacheWorkerPayload,
  SQLiteCacheWorkerRequest,
} from './cache-store-protocol.js';

const cacheTable = 'iceberg_catalog_snapshot_validation_cache';
const sqliteLoadBatchSize = 900;
const cacheTouchIntervalMs = 60_000;

function shouldTouchCacheEntry(
  accessedAt: unknown,
  touchBefore: number,
): boolean {
  const timestamp = typeof accessedAt === 'number' ||
      typeof accessedAt === 'string' || typeof accessedAt === 'bigint'
    ? Number(accessedAt)
    : Number.NaN;
  return Number.isFinite(timestamp) && timestamp <= touchBefore;
}

function decodeDependencies(
  input: unknown,
): readonly SnapshotValidationDependency[] | undefined {
  let decoded = input;
  if (typeof decoded === 'string') {
    try {
      decoded = JSON.parse(decoded);
    } catch {
      return;
    }
  }
  if (!isUnknownArray(decoded)) {
    return;
  }
  const dependencies: SnapshotValidationDependency[] = [];
  for (const dependencyRecord of decoded) {
    if (!isRecord(dependencyRecord)) {
      return;
    }
    const path = dependencyRecord.path;
    const version = dependencyRecord.version;
    const lastModifiedMs = dependencyRecord.lastModifiedMs;
    if (typeof path !== 'string' || typeof version !== 'string' || !version ||
      typeof lastModifiedMs !== 'number' || !Number.isFinite(lastModifiedMs)) {
      return;
    }
    dependencies.push({
      path,
      version,
      lastModifiedMs,
    });
  }
  return dependencies;
}

function chunks<T>(values: readonly T[], maximum: number): T[][] {
  const groups: T[][] = [];
  for (let index = 0; index < values.length; index += maximum) {
    groups.push(values.slice(index, index + maximum));
  }
  return groups;
}

function decodeCacheRows(
  input: unknown,
): readonly (readonly [string, unknown])[] {
  if (!isUnknownArray(input)) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Invalid SQLite cache worker response',
    );
  }
  const rows: (readonly [string, unknown])[] = [];
  for (const row of input) {
    if (
      !isUnknownArray(row) || row.length !== 2 || typeof row[0] !== 'string'
    ) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        'Invalid SQLite cache worker response',
      );
    }
    rows.push([row[0], row[1]]);
  }
  return rows;
}

async function sqliteFilename(
  database: string | URL,
): Promise<string | undefined> {
  if (typeof database === 'string') {
    return database;
  }
  if (database.protocol !== 'file:') {
    return;
  }
  return (await import('node:url')).fileURLToPath(database);
}

interface SQLiteCacheWorkerPending {
  resolve(value: unknown): void;
  reject(error: Error): void;
}

class SQLiteSnapshotCacheWorker {
  readonly #worker: Worker;
  readonly #pending = new Map<number, SQLiteCacheWorkerPending>();
  #nextId = 0;
  #failure: Error | undefined;
  #closed = false;

  constructor(
    filename: string,
    catalogName: string,
    busyTimeoutMs: number,
  ) {
    const workerData: SQLiteCacheWorkerData = {
      filename,
      catalogName,
      table: cacheTable,
      loadBatchSize: sqliteLoadBatchSize,
      touchInterval: cacheTouchIntervalMs,
      busyTimeoutMs,
    };
    this.#worker = new Worker(
      new URL('./cache-store-worker.js', import.meta.url),
      { workerData },
    );
    this.#worker.on('message', (message: SQLiteCacheWorkerMessage) => {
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
          `SQLite cache worker exited with code ${code}`,
        ));
      }
    });
    this.#worker.unref();
  }

  async open(): Promise<void> {
    await this.#request({ operation: 'open' });
  }

  async load(
    catalogName: string,
    keys: readonly string[],
  ): Promise<ReadonlyMap<string, readonly SnapshotValidationDependency[]>> {
    const entries = new Map<
      string,
      readonly SnapshotValidationDependency[]
    >();
    for (const group of chunks(keys, sqliteLoadBatchSize)) {
      const rows = decodeCacheRows(await this.#request({
        operation: 'load',
        catalogName,
        keys: group,
      }));
      for (const [key, rawDependencies] of rows) {
        const dependencies = decodeDependencies(rawDependencies);
        if (dependencies) {
          entries.set(key, dependencies);
        }
      }
    }
    return entries;
  }

  async save(
    catalogName: string,
    entries: readonly SnapshotValidationCacheEntry[],
    maximumEntries: number,
  ): Promise<void> {
    for (const group of chunks(entries, 500)) {
      await this.#request({
        operation: 'save',
        catalogName,
        entries: group,
        maximumEntries,
      });
    }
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
      'SQLite cache worker was closed',
    ));
    await this.#worker.terminate();
  }

  #request(payload: SQLiteCacheWorkerPayload): Promise<unknown> {
    if (this.#failure) {
      return Promise.reject(this.#failure);
    }
    if (this.#closed) {
      return Promise.reject(new IcebergError(
        'INVALID_OPERATION',
        'SQLite cache worker is closed',
      ));
    }
    const id = ++this.#nextId;
    const request: SQLiteCacheWorkerRequest = { ...payload, id };
    this.#worker.ref();
    return new Promise<unknown>((resolve, reject) => {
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

export async function openSQLiteSnapshotValidationCache(
  database: string | URL,
  catalogName: string,
  busyTimeoutMs = 5_000,
): Promise<SnapshotValidationCache | undefined> {
  const filename = await sqliteFilename(database);
  if (
    !filename || filename === ':memory:' ||
    /(?:^|[?&])mode=memory(?:&|$)/u.test(filename) ||
    /^file::memory:/iu.test(filename)
  ) {
    return;
  }

  const worker = new SQLiteSnapshotCacheWorker(
    filename,
    catalogName,
    busyTimeoutMs,
  );
  try {
    await worker.open();
  } catch (error) {
    await worker.terminate();
    throw error;
  }

  return {
    async load(keys) {
      return await worker.load(catalogName, keys);
    },
    async save(entries, maximumEntries) {
      await worker.save(catalogName, entries, maximumEntries);
    },
    close: () => worker.close(),
  };
}

export async function openPostgreSQLSnapshotValidationCache(
  pool: PostgreSQLPool,
  catalogName: string,
): Promise<SnapshotValidationCache> {
  await pool.query(
    `CREATE TABLE IF NOT EXISTS ${cacheTable} (` +
      'catalog_name TEXT NOT NULL, ' +
      'cache_key TEXT NOT NULL, ' +
      'dependencies JSONB NOT NULL, ' +
      'accessed_at BIGINT NOT NULL, ' +
      'PRIMARY KEY (catalog_name, cache_key)' +
    ')',
  );
  await pool.query(
    `CREATE INDEX IF NOT EXISTS ${cacheTable}_lru ` +
      `ON ${cacheTable} (catalog_name, accessed_at)`,
  );

  let writesSincePrune = 512;
  return {
    async load(keys) {
      const entries = new Map<
        string,
        readonly SnapshotValidationDependency[]
      >();
      const now = Date.now();
      const touchBefore = now - cacheTouchIntervalMs;
      for (const group of chunks(keys, 2_000)) {
        const result = await pool.query(
          `SELECT cache_key, dependencies, accessed_at FROM ${cacheTable} ` +
            'WHERE catalog_name = $1 AND cache_key = ANY($2::text[])',
          [catalogName, group],
        );
        const staleKeys: string[] = [];
        for (const row of result.rows) {
          const key = row.cache_key;
          if (typeof key !== 'string') {
            continue;
          }
          if (shouldTouchCacheEntry(row.accessed_at, touchBefore)) {
            staleKeys.push(key);
          }
          const dependencies = decodeDependencies(row.dependencies);
          if (dependencies) {
            entries.set(key, dependencies);
          }
        }
        if (staleKeys.length) {
          await pool.query(
            `UPDATE ${cacheTable} SET accessed_at = $1 ` +
              'WHERE accessed_at <= $2 AND catalog_name = $3 ' +
              'AND cache_key = ANY($4::text[])',
            [now, touchBefore, catalogName, staleKeys],
          ).catch(() => undefined);
        }
      }
      return entries;
    },
    async save(entries, maximumEntries) {
      if (!entries.length) {
        return;
      }
      for (const group of chunks(entries, 500)) {
        const values: unknown[] = [];
        const rows = group.map((entry, index) => {
          const offset = index * 4;
          values.push(
            catalogName,
            entry.key,
            JSON.stringify(entry.dependencies),
            Date.now(),
          );
          return `($${offset + 1}, $${offset + 2}, $${offset + 3}::jsonb, ` +
            `$${offset + 4})`;
        });
        await pool.query(
          `INSERT INTO ${cacheTable} ` +
            '(catalog_name, cache_key, dependencies, accessed_at) VALUES ' +
            rows.join(', ') +
            ' ON CONFLICT (catalog_name, cache_key) DO UPDATE SET ' +
            'dependencies = EXCLUDED.dependencies, ' +
            'accessed_at = EXCLUDED.accessed_at',
          values,
        );
      }
      writesSincePrune += entries.length;
      if (writesSincePrune >= 512) {
        await pool.query(
          `DELETE FROM ${cacheTable} WHERE catalog_name = $1 ` +
            `AND cache_key IN (` +
            `SELECT cache_key FROM ${cacheTable} WHERE catalog_name = $1 ` +
            'ORDER BY accessed_at DESC, cache_key OFFSET $2)',
          [catalogName, Math.max(1, maximumEntries)],
        );
        writesSincePrune = 0;
      }
    },
  };
}
