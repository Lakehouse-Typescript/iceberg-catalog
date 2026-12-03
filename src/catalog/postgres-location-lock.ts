import type { AsyncLocalStorage } from 'node:async_hooks';
import { IcebergError } from 'iceberg-typescript';
import type {
  PostgreSQLClient,
  PostgreSQLPool,
} from 'iceberg-typescript/sql';
import type {
  CatalogLocationLock,
  CatalogLocationLockRequest,
  CatalogLocationLockSet,
} from './types.js';
import { awaitWithSignal } from '../shared/async-utils.js';

export async function acquireLocationLock(
  client: PostgreSQLClient,
  namespace: string,
  catalogName: string,
  lock: CatalogLocationLockRequest,
  signal: AbortSignal,
  onError: () => void,
): Promise<void> {
  const lockFunction = lock.mode === 'shared'
    ? 'pg_advisory_lock_shared'
    : 'pg_advisory_lock';
  const query = client.query(
    `SELECT ${lockFunction}(hashtext($1), hashtext($2))`,
    [namespace, JSON.stringify([catalogName, lock.key])],
  );
  const onAbort = () => onError();
  signal.addEventListener('abort', onAbort, { once: true });
  try {
    await awaitWithSignal(query, signal, onError);
  } catch (error) {
    onError();
    throw error;
  } finally {
    signal.removeEventListener('abort', onAbort);
  }
}

export interface PostgreSQLLockScope {
  readonly client: PostgreSQLClient;
  readonly active: boolean;
  query(
    text: string,
    values?: unknown[],
  ): ReturnType<PostgreSQLClient['query']>;
  stopAndDrain(): Promise<void>;
  markDestroy(): void;
}

function createPostgreSQLLockScope(
  client: PostgreSQLClient,
  markDestroy: () => void,
): PostgreSQLLockScope {
  let acceptingQueries = true;
  const pendingQueries = new Set<Promise<unknown>>();
  const query: PostgreSQLLockScope['query'] = (text, values) => {
    if (!acceptingQueries) {
      return Promise.reject(new IcebergError(
        'INVALID_OPERATION',
        'PostgreSQL lock scope is no longer active',
      ));
    }
    const work = client.query(text, values);
    pendingQueries.add(work);
    void work.then(
      () => pendingQueries.delete(work),
      () => pendingQueries.delete(work),
    );
    return work;
  };
  return {
    client,
    get active() {
      return acceptingQueries;
    },
    query,
    async stopAndDrain() {
      acceptingQueries = false;
      while (pendingQueries.size) {
        await Promise.allSettled(pendingQueries);
      }
    },
    markDestroy,
  };
}

export function wrapPostgreSQLLocationLock(
  postgresLock: CatalogLocationLock,
  suppliedLock: CatalogLocationLock | undefined,
): CatalogLocationLock {
  if (!suppliedLock) {
    return postgresLock;
  }
  return async (signal, action, lockKey, mode) =>
    await suppliedLock(
      signal,
      () => postgresLock(signal, action, lockKey, mode),
      lockKey,
      mode,
    );
}

export function scopedPostgreSQLPool(
  pool: PostgreSQLPool,
  scope: AsyncLocalStorage<PostgreSQLLockScope>,
): PostgreSQLPool {
  return {
    query(text, values) {
      const lockScope = scope.getStore();
      return lockScope?.active
        ? lockScope.query(text, values)
        : pool.query(text, values);
    },
    async connect() {
      const lockScope = scope.getStore();
      if (!lockScope?.active) {
        return await pool.connect();
      }
      return {
        query: (text, values) => lockScope.query(text, values),
        release: (destroy = false) => {
          if (destroy) {
            lockScope.markDestroy();
          }
        },
      };
    },
  };
}

export function postgreSQLLocationLock(
  pool: PostgreSQLPool,
  scope: AsyncLocalStorage<PostgreSQLLockScope>,
  catalogName: string,
): CatalogLocationLock {
  const lockSet = postgreSQLLocationLockSet(pool, scope, catalogName);
  return async (signal, action, lockKey, mode = 'exclusive') =>
    await lockSet(signal, action, [{
      key: lockKey ?? 'catalog',
      mode,
    }]);
}

export function postgreSQLLocationLockSet(
  pool: PostgreSQLPool,
  scope: AsyncLocalStorage<PostgreSQLLockScope>,
  catalogName: string,
): CatalogLocationLockSet {
  const namespace = 'iceberg-catalog-table-locations';
  return async (signal, action, requestedLocks) => {
    signal.throwIfAborted();
    const locks = new Map<string, CatalogLocationLockRequest['mode']>();
    for (const lock of requestedLocks) {
      const previous = locks.get(lock.key);
      locks.set(
        lock.key,
        previous === 'exclusive' || lock.mode === 'exclusive'
          ? 'exclusive'
          : 'shared',
      );
    }
    if (locks.size === 0) {
      locks.set('catalog', 'exclusive');
    }
    const orderedLocks = [...locks].map(([key, mode]) => ({ key, mode }))
      .sort((left, right) => {
        if (left.key < right.key) {
          return -1;
        }
        return left.key > right.key ? 1 : 0;
      });
    signal.throwIfAborted();
    const client = await awaitWithSignal(
      pool.connect(),
      signal,
      (lateClient) => lateClient.release(),
    );
    let destroy = false;
    const acquired: typeof orderedLocks = [];
    let lockScope: PostgreSQLLockScope | undefined;
    try {
      for (const lock of orderedLocks) {
        signal.throwIfAborted();
        await acquireLocationLock(
          client,
          namespace,
          catalogName,
          lock,
          signal,
          () => {
            destroy = true;
          },
        );
        acquired.push(lock);
      }
      signal.throwIfAborted();
      lockScope = createPostgreSQLLockScope(client, () => {
        destroy = true;
      });
      return await scope.run(lockScope, action);
    } finally {
      await lockScope?.stopAndDrain();
      if (!destroy) {
        for (const lock of acquired.reverse()) {
          const unlockFunction = lock.mode === 'shared'
            ? 'pg_advisory_unlock_shared'
            : 'pg_advisory_unlock';
          try {
            await client.query(
              `SELECT ${unlockFunction}(hashtext($1), hashtext($2))`,
              [namespace, JSON.stringify([catalogName, lock.key])],
            );
          } catch {
            destroy = true;
          }
        }
      }
      client.release(destroy);
    }
  };
}

export function wrapPostgreSQLLocationLockSet(
  postgresLockSet: CatalogLocationLockSet,
  suppliedLock: CatalogLocationLock | undefined,
  suppliedLockSet: CatalogLocationLockSet | undefined,
): CatalogLocationLockSet {
  if (suppliedLockSet) {
    return async (signal, action, locks) =>
      await suppliedLockSet(
        signal,
        () => postgresLockSet(signal, action, locks),
        locks,
      );
  }
  if (!suppliedLock) {
    return postgresLockSet;
  }
  return async <T>(
    signal: AbortSignal,
    action: () => Promise<T>,
    locks: readonly CatalogLocationLockRequest[],
  ): Promise<T> => {
    if (!locks.length) {
      return await suppliedLock(
        signal,
        () => postgresLockSet(signal, action, locks),
        'catalog',
        'exclusive',
      );
    }
    const acquireSuppliedLocks = async (index: number): Promise<T> => {
      const lock = locks[index];
      if (!lock) {
        return await postgresLockSet(signal, action, locks);
      }
      return await suppliedLock(
        signal,
        () => acquireSuppliedLocks(index + 1),
        lock.key,
        lock.mode,
      );
    };
    return await acquireSuppliedLocks(0);
  };
}

