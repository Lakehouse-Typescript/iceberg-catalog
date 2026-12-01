import type { PostgreSQLPool } from 'iceberg-typescript/sql';
import type { DatabaseSync } from 'node:sqlite';
import { isRecord, isUnknownArray } from '../shared/value-utils.js';
import type {
  SnapshotValidationCache,
  SnapshotValidationDependency,
} from '../catalog/types.js';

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

function loadSQLiteCacheEntries(
  db: DatabaseSync,
  catalogName: string,
  keys: readonly string[],
): ReadonlyMap<string, readonly SnapshotValidationDependency[]> {
  const entries = new Map<
    string,
    readonly SnapshotValidationDependency[]
  >();
  const now = Date.now();
  const touchBefore = now - cacheTouchIntervalMs;
  for (const group of chunks(keys, sqliteLoadBatchSize)) {
    const placeholders = group.map(() => '?').join(', ');
    const rows = db.prepare(
      `SELECT cache_key, dependencies, accessed_at FROM ${cacheTable} ` +
        `WHERE catalog_name = ? AND cache_key IN (${placeholders})`,
    ).all(catalogName, ...group);
    const staleKeys: string[] = [];
    for (const row of rows) {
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
    for (const staleGroup of chunks(staleKeys, sqliteLoadBatchSize)) {
      const stalePlaceholders = staleGroup.map(() => '?').join(', ');
      try {
        db.prepare(
          `UPDATE ${cacheTable} SET accessed_at = ? ` +
            `WHERE accessed_at <= ? AND catalog_name = ? ` +
            `AND cache_key IN (${stalePlaceholders})`,
        ).run(now, touchBefore, catalogName, ...staleGroup);
      } catch {
        // A failed recency update does not invalidate a verified cache hit.
      }
    }
  }
  return entries;
}

export async function openSQLiteSnapshotValidationCache(
  database: string | URL,
  catalogName: string,
): Promise<SnapshotValidationCache | undefined> {
  const filename = await sqliteFilename(database);
  if (
    !filename || filename === ':memory:' ||
    /(?:^|[?&])mode=memory(?:&|$)/u.test(filename) ||
    /^file::memory:/iu.test(filename)
  ) {
    return;
  }

  const { DatabaseSync } = await import('node:sqlite');
  const db = new DatabaseSync(filename);
  try {
    // Treat cache contention as a miss so validation can continue immediately.
    db.exec('PRAGMA busy_timeout = 0');
    db.exec(
      `CREATE TABLE IF NOT EXISTS ${cacheTable} (` +
        'catalog_name TEXT NOT NULL, ' +
        'cache_key TEXT NOT NULL, ' +
        'dependencies TEXT NOT NULL, ' +
        'accessed_at INTEGER NOT NULL, ' +
        'PRIMARY KEY (catalog_name, cache_key)' +
      ') WITHOUT ROWID',
    );
    db.exec(
      `CREATE INDEX IF NOT EXISTS ${cacheTable}_lru ` +
        `ON ${cacheTable} (catalog_name, accessed_at)`,
    );
  } catch (error) {
    db.close();
    throw error;
  }

  let writesSincePrune = 512;
  return {
    async load(keys) {
      return loadSQLiteCacheEntries(db, catalogName, keys);
    },
    async save(entries, maximumEntries) {
      if (!entries.length) {
        return;
      }
      const upsert = db.prepare(
        `INSERT INTO ${cacheTable} ` +
          '(catalog_name, cache_key, dependencies, accessed_at) ' +
          'VALUES (?, ?, ?, ?) ' +
          'ON CONFLICT (catalog_name, cache_key) DO UPDATE SET ' +
          'dependencies = excluded.dependencies, ' +
          'accessed_at = excluded.accessed_at',
      );
      db.exec('BEGIN IMMEDIATE');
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
          db.prepare(
            `DELETE FROM ${cacheTable} WHERE catalog_name = ? ` +
              'AND cache_key NOT IN (' +
              `SELECT cache_key FROM ${cacheTable} WHERE catalog_name = ? ` +
              'ORDER BY accessed_at DESC, cache_key LIMIT ?)',
          ).run(catalogName, catalogName, Math.max(1, maximumEntries));
          writesSincePrune = 0;
        }
        db.exec('COMMIT');
      } catch (error) {
        try {
          db.exec('ROLLBACK');
        } catch {
          // Preserve the write failure after SQLite ends the transaction.
        }
        throw error;
      }
    },
    close() {
      db.close();
    },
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
