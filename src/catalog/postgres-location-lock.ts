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
  IcebergServerOptions,
} from './types.js';
import { awaitWithSignal } from '../shared/async-utils.js';

const maximumLocationLocksPerQuery = 64;

export async function acquireLocationLock(
  client: PostgreSQLClient,
  namespace: string,
  catalogName: string,
  lock: CatalogLocationLockRequest,
  signal: AbortSignal,
  onError: () => void,
): Promise<void> {
  await acquireLocationLocks(
    client,
    namespace,
    catalogName,
    [lock],
    signal,
    onError,
  );
}

function locationLockStatement(
  namespace: string,
  catalogName: string,
  locks: readonly CatalogLocationLockRequest[],
  action: 'acquire' | 'release',
): { text: string; values: string[] } {
  const values: string[] = [];
  const ctes: string[] = [];
  const lastLockName = action === 'acquire' ? 'new' : 'legacy';
  for (const [index, lock] of locks.entries()) {
    const mode = lock.mode === 'shared' ? '_shared' : '';
    const functionName = action === 'acquire'
      ? `pg_advisory_lock${mode}`
      : `pg_advisory_unlock${mode}`;
    const legacyNamespaceParameter = values.length + 1;
    const legacyKeyParameter = values.length + 2;
    const currentKeyParameter = values.length + 3;
    values.push(
      namespace,
      JSON.stringify([catalogName, lock.key]),
      JSON.stringify([namespace, catalogName, lock.key]),
    );
    const previousLockName = action === 'acquire' ? 'new' : 'legacy';
    const previous = index === 0
      ? ''
      : ` FROM location_lock_${index - 1}_${previousLockName}`;
    const legacyLockName = `location_lock_${index}_legacy`;
    const currentLockName = `location_lock_${index}_new`;
    const legacyLock =
      `${legacyLockName} AS MATERIALIZED (` +
      `SELECT ${functionName}(` +
      `hashtext($${legacyNamespaceParameter}), ` +
      `hashtext($${legacyKeyParameter})) AS acquired`;
    const currentLock =
      `${currentLockName} AS MATERIALIZED (` +
      `SELECT ${functionName}(` +
      `hashtextextended($${currentKeyParameter}, 0::bigint)) AS acquired`;
    if (action === 'acquire') {
      ctes.push(`${legacyLock}${previous})`);
      ctes.push(`${currentLock} FROM ${legacyLockName})`);
    } else {
      ctes.push(`${currentLock}${previous})`);
      ctes.push(`${legacyLock} FROM ${currentLockName})`);
    }
  }
  return {
    text: `WITH ${ctes.join(', ')} SELECT acquired FROM ` +
      `location_lock_${locks.length - 1}_${lastLockName}`,
    values,
  };
}

async function acquireLocationLocks(
  client: PostgreSQLClient,
  namespace: string,
  catalogName: string,
  locks: readonly CatalogLocationLockRequest[],
  signal: AbortSignal,
  onError: () => void,
): Promise<void> {
  const statement = locationLockStatement(
    namespace,
    catalogName,
    locks,
    'acquire',
  );
  const query = client.query(statement.text, statement.values);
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

async function releaseLocationLocks(
  client: PostgreSQLClient,
  namespace: string,
  catalogName: string,
  locks: readonly CatalogLocationLockRequest[],
): Promise<void> {
  const statement = locationLockStatement(
    namespace,
    catalogName,
    locks,
    'release',
  );
  await client.query(statement.text, statement.values);
}

export interface PostgreSQLLockScope {
  readonly client: PostgreSQLClient;
  readonly active: boolean;
  query(
    text: string,
    values?: unknown[],
  ): ReturnType<PostgreSQLClient['query']>;
  queryNamed(
    name: string,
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
  const track = <T>(work: Promise<T>): Promise<T> => {
    pendingQueries.add(work);
    void work.then(
      () => pendingQueries.delete(work),
      () => pendingQueries.delete(work),
    );
    return work;
  };
  const query: PostgreSQLLockScope['query'] = (text, values) => {
    if (!acceptingQueries) {
      return Promise.reject(new IcebergError(
        'INVALID_OPERATION',
        'PostgreSQL lock scope is no longer active',
      ));
    }
    return track(client.query(text, values));
  };
  const queryNamed: PostgreSQLLockScope['queryNamed'] = (
    name,
    text,
    values,
  ) => {
    if (!acceptingQueries) {
      return Promise.reject(new IcebergError(
        'INVALID_OPERATION',
        'PostgreSQL lock scope is no longer active',
      ));
    }
    return track(client.queryNamed
      ? client.queryNamed(name, text, values)
      : client.query(text, values));
  };
  return {
    client,
    get active() {
      return acceptingQueries;
    },
    query,
    queryNamed,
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
    queryNamed(name, text, values) {
      const lockScope = scope.getStore();
      if (lockScope?.active) {
        return lockScope.queryNamed(name, text, values);
      }
      return pool.queryNamed
        ? pool.queryNamed(name, text, values)
        : pool.query(text, values);
    },
    async connect() {
      const lockScope = scope.getStore();
      if (!lockScope?.active) {
        return await pool.connect();
      }
      return {
        query: (text, values) => lockScope.query(text, values),
        queryNamed: (name, text, values) =>
          lockScope.queryNamed(name, text, values),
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
      for (
        let offset = 0;
        offset < orderedLocks.length;
        offset += maximumLocationLocksPerQuery
      ) {
        signal.throwIfAborted();
        const batch = orderedLocks.slice(
          offset,
          offset + maximumLocationLocksPerQuery,
        );
        await acquireLocationLocks(
          client,
          namespace,
          catalogName,
          batch,
          signal,
          () => {
            destroy = true;
          },
        );
        acquired.push(...batch);
      }
      signal.throwIfAborted();
      lockScope = createPostgreSQLLockScope(client, () => {
        destroy = true;
      });
      return await scope.run(lockScope, action);
    } finally {
      await lockScope?.stopAndDrain();
      if (!destroy) {
        const locksToRelease = [...acquired].reverse();
        for (
          let offset = 0;
          offset < locksToRelease.length;
          offset += maximumLocationLocksPerQuery
        ) {
          const batch = locksToRelease.slice(
            offset,
            offset + maximumLocationLocksPerQuery,
          );
          try {
            await releaseLocationLocks(
              client,
              namespace,
              catalogName,
              batch,
            );
          } catch {
            destroy = true;
            break;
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

export function createPostgreSQLCatalogLocationLocks(
  pool: PostgreSQLPool,
  scope: AsyncLocalStorage<PostgreSQLLockScope>,
  catalogName: string,
  options: Pick<
    IcebergServerOptions,
    'locking' | 'catalogLocationLock' | 'catalogLocationLockSet'
  >,
): {
  catalogLocationLock: CatalogLocationLock;
  catalogLocationLockSet: CatalogLocationLockSet;
} {
  const postgresLock = postgreSQLLocationLock(pool, scope, catalogName);
  const postgresLockSet = postgreSQLLocationLockSet(
    pool,
    scope,
    catalogName,
  );
  const suppliedLock = options.locking?.catalogLocation ??
    options.catalogLocationLock;
  const suppliedLockSet = options.locking?.catalogLocationSet ??
    options.catalogLocationLockSet;
  return {
    catalogLocationLock: wrapPostgreSQLLocationLock(
      postgresLock,
      suppliedLock,
    ),
    catalogLocationLockSet: wrapPostgreSQLLocationLockSet(
      postgresLockSet,
      suppliedLock,
      suppliedLockSet,
    ),
  };
}

