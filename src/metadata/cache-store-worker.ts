import { DatabaseSync } from 'node:sqlite';
import { parentPort, workerData } from 'node:worker_threads';
import { IcebergError } from 'iceberg-typescript';
import { isRecord } from '../shared/value-utils.js';
import type { SnapshotValidationCacheEntry } from '../catalog/types.js';
import type {
  SQLiteCacheWorkerData,
  SQLiteCacheWorkerMessage,
  SQLiteCacheWorkerRequest,
} from './cache-store-protocol.js';

const rawWorkerData: unknown = workerData;
const options = decodeWorkerData(rawWorkerData);
if (!parentPort) {
  throw new IcebergError(
    'INTERNAL_ERROR',
    'SQLite cache worker requires a parent port',
  );
}
const port = parentPort;

let database: DatabaseSync | undefined;
let writesSincePrune = 512;

function decodeWorkerData(input: unknown): SQLiteCacheWorkerData {
  if (
    !isRecord(input) || typeof input.filename !== 'string' ||
    typeof input.catalogName !== 'string' || typeof input.table !== 'string' ||
    typeof input.loadBatchSize !== 'number' ||
    !Number.isInteger(input.loadBatchSize) || input.loadBatchSize < 1 ||
    typeof input.touchInterval !== 'number' ||
    !Number.isFinite(input.touchInterval) || input.touchInterval < 0 ||
    typeof input.busyTimeoutMs !== 'number' ||
    !Number.isSafeInteger(input.busyTimeoutMs) || input.busyTimeoutMs < 0
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid SQLite cache worker configuration',
    );
  }
  return {
    filename: input.filename,
    catalogName: input.catalogName,
    table: input.table,
    loadBatchSize: input.loadBatchSize,
    touchInterval: input.touchInterval,
    busyTimeoutMs: input.busyTimeoutMs,
  };
}

function groups<Value>(values: readonly Value[], maximum: number): Value[][] {
  const result: Value[][] = [];
  for (let index = 0; index < values.length; index += maximum) {
    result.push(values.slice(index, index + maximum));
  }
  return result;
}

function activeDatabase(): DatabaseSync {
  if (!database) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'SQLite cache worker is not open',
    );
  }
  return database;
}

function errorDetails(error: unknown): { name: string; message: string } {
  if (error instanceof Error) {
    return { name: error.name, message: error.message };
  }
  if (isRecord(error)) {
    return {
      name: typeof error.name === 'string' ? error.name : 'Error',
      message: typeof error.message === 'string'
        ? error.message
        : String(error.message ?? error),
    };
  }
  return { name: 'Error', message: String(error) };
}

function reply(id: number, result: unknown, error?: unknown): void {
  const message: SQLiteCacheWorkerMessage = error === undefined
    ? { id, result }
    : { id, result, error: errorDetails(error) };
  port.postMessage(message);
}

function load(
  keys: readonly string[],
  catalogName: string,
): readonly (readonly [string, unknown])[] {
  const active = activeDatabase();
  const entries: (readonly [string, unknown])[] = [];
  const now = Date.now();
  const touchBefore = now - options.touchInterval;
  for (const group of groups(keys, options.loadBatchSize)) {
    const placeholders = group.map(() => '?').join(', ');
    const rows = active.prepare(
      'SELECT cache_key, dependencies, accessed_at FROM ' + options.table +
        ' WHERE catalog_name = ? AND cache_key IN (' + placeholders + ')',
    ).all(catalogName, ...group);
    const staleKeys: string[] = [];
    for (const row of rows) {
      const key = row.cache_key;
      if (typeof key !== 'string') {
        continue;
      }
      if (Number(row.accessed_at) <= touchBefore) {
        staleKeys.push(key);
      }
      entries.push([key, row.dependencies]);
    }
    for (const staleGroup of groups(staleKeys, options.loadBatchSize)) {
      if (!staleGroup.length) {
        continue;
      }
      const stalePlaceholders = staleGroup.map(() => '?').join(', ');
      try {
        active.prepare(
          'UPDATE ' + options.table + ' SET accessed_at = ? ' +
            'WHERE accessed_at <= ? AND catalog_name = ? ' +
            'AND cache_key IN (' + stalePlaceholders + ')',
        ).run(now, touchBefore, catalogName, ...staleGroup);
      } catch {
        // Cache touch updates are best effort.
      }
    }
  }
  return entries;
}

function save(
  entries: readonly SnapshotValidationCacheEntry[],
  catalogName: string,
  maximumEntries: number,
): void {
  if (!entries.length) {
    return;
  }
  const active = activeDatabase();
  const upsert = active.prepare(
    'INSERT INTO ' + options.table +
      ' (catalog_name, cache_key, dependencies, accessed_at) ' +
      'VALUES (?, ?, ?, ?) ON CONFLICT (catalog_name, cache_key) ' +
      'DO UPDATE SET dependencies = excluded.dependencies, ' +
      'accessed_at = excluded.accessed_at',
  );
  active.exec('BEGIN IMMEDIATE');
  try {
    const now = Date.now();
    for (const entry of entries) {
      upsert.run(
        catalogName,
        entry.key,
        JSON.stringify(entry.dependencies),
        now,
      );
    }
    writesSincePrune += entries.length;
    if (writesSincePrune >= 512) {
      active.prepare(
        'DELETE FROM ' + options.table + ' WHERE catalog_name = ? ' +
          'AND cache_key NOT IN (SELECT cache_key FROM ' + options.table +
          ' WHERE catalog_name = ? ' +
          'ORDER BY accessed_at DESC, cache_key LIMIT ?)',
      ).run(catalogName, catalogName, Math.max(1, maximumEntries));
      writesSincePrune = 0;
    }
    active.exec('COMMIT');
  } catch (error) {
    try {
      active.exec('ROLLBACK');
    } catch {
      // Preserve the original write failure.
    }
    throw error;
  }
}

function open(): void {
  database = new DatabaseSync(options.filename);
  database.exec('PRAGMA busy_timeout = ' + options.busyTimeoutMs);
  database.exec(
    'CREATE TABLE IF NOT EXISTS ' + options.table + ' (' +
      'catalog_name TEXT NOT NULL, cache_key TEXT NOT NULL, ' +
      'dependencies TEXT NOT NULL, accessed_at INTEGER NOT NULL, ' +
      'PRIMARY KEY (catalog_name, cache_key)) WITHOUT ROWID',
  );
  database.exec(
    'CREATE INDEX IF NOT EXISTS ' + options.table + '_lru ON ' + options.table +
      ' (catalog_name, accessed_at)',
  );
}

function processRequest(request: SQLiteCacheWorkerRequest): void {
  let result: unknown;
  switch (request.operation) {
    case 'open':
      open();
      result = true;
      break;
    case 'load':
      result = load(request.keys, request.catalogName);
      break;
    case 'save':
      save(request.entries, request.catalogName, request.maximumEntries);
      result = true;
      break;
    case 'close':
      activeDatabase().close();
      database = undefined;
      result = true;
      break;
  }
  reply(request.id, result);
}

port.on('message', (request: SQLiteCacheWorkerRequest) => {
  try {
    processRequest(request);
  } catch (error) {
    reply(request.id, undefined, error);
  }
});
