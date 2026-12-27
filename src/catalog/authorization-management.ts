import * as icebergSql from 'iceberg-typescript/catalog-sql';
import type { PostgreSQLPool } from 'iceberg-typescript/catalog-sql';
import type {
  CatalogAuthorizationAuditStore,
  CatalogAuthorizationManagementOptions,
  CatalogGrantManagementStore,
  CatalogRegistry,
  CatalogRoleStore,
} from './management-types.js';
import { validateAuthorizationManagementStores } from
  './authorization-store-validation.js';
import type {
  IcebergCatalogServer,
} from './types.js';

interface ClosableResource {
  close(): void | Promise<void>;
}

type SQLiteAuthorizationStore =
  CatalogGrantManagementStore & CatalogRoleStore & ClosableResource;
type SQLiteRegistry = CatalogRegistry & ClosableResource;
type SQLiteAuditStore = CatalogAuthorizationAuditStore & ClosableResource;

interface SQLiteFactory<Resource> {
  open(
    database: string | URL,
    options?: { busyTimeoutMs?: number },
  ): Promise<Resource>;
}

interface PostgreSQLFactory<Resource> {
  open(pool: PostgreSQLPool): Promise<Resource>;
}

interface SQLiteFactories {
  authorization: SQLiteFactory<SQLiteAuthorizationStore> | undefined;
  registry: SQLiteFactory<SQLiteRegistry> | undefined;
  audit: SQLiteFactory<SQLiteAuditStore> | undefined;
}

interface PostgreSQLFactories {
  authorization: PostgreSQLFactory<
    CatalogGrantManagementStore & CatalogRoleStore
  > | undefined;
  registry: PostgreSQLFactory<CatalogRegistry> | undefined;
  audit: PostgreSQLFactory<CatalogAuthorizationAuditStore> | undefined;
}

const colocatedGrantStores = new WeakSet<CatalogGrantManagementStore>();

export function catalogGrantStoreIsColocated(
  management: CatalogAuthorizationManagementOptions | false | undefined,
): boolean {
  return Boolean(management && management.grantStore &&
    colocatedGrantStores.has(management.grantStore));
}

export interface OpenedCatalogAuthorizationManagement {
  options: CatalogAuthorizationManagementOptions;
  close(): Promise<void>;
}

export async function openSQLiteCatalogAuthorizationManagement(
  database: string | URL,
  busyTimeoutMs: number | undefined,
  supplied?: CatalogAuthorizationManagementOptions | false,
): Promise<OpenedCatalogAuthorizationManagement | undefined> {
  if (supplied === false) {
    return;
  }
  validateSuppliedStores(supplied);
  const factories = resolveSQLiteFactories(supplied);
  if (!factories) {
    if (!supplied) {
      return;
    }
    throw missingManagementDependency();
  }
  return openSQLiteStores(database, busyTimeoutMs, supplied, factories);
}

export async function openPostgreSQLCatalogAuthorizationManagement(
  pool: PostgreSQLPool,
  supplied?: CatalogAuthorizationManagementOptions | false,
): Promise<OpenedCatalogAuthorizationManagement | undefined> {
  if (supplied === false) {
    return;
  }
  validateSuppliedStores(supplied);
  const factories = resolvePostgreSQLFactories(supplied);
  if (!factories) {
    if (!supplied) {
      return;
    }
    throw missingManagementDependency();
  }
  return openPostgreSQLStores(pool, supplied, factories);
}

function validateSuppliedStores(
  supplied: CatalogAuthorizationManagementOptions | undefined,
): void {
  if (supplied?.catalogRoleStore && !supplied.grantStore) {
    throw new TypeError(
      'A custom catalogRoleStore requires a matching grantStore',
    );
  }
  if (supplied) {
    validateAuthorizationManagementStores(supplied);
  }
}

function resolveSQLiteFactories(
  supplied: CatalogAuthorizationManagementOptions | undefined,
): SQLiteFactories | undefined {
  const factories: SQLiteFactories = {
    authorization: hasAuthorizationStores(supplied)
      ? undefined
      : getSQLiteFactory('SQLiteRestAuthorizationStore'),
    registry: supplied?.registry
      ? undefined
      : getSQLiteFactory('SQLiteCatalogRegistry'),
    audit: supplied?.auditStore
      ? undefined
      : getSQLiteFactory('SQLiteRestAuthorizationAuditStore'),
  };
  return hasMissingSQLiteFactory(supplied, factories) ? undefined : factories;
}

function resolvePostgreSQLFactories(
  supplied: CatalogAuthorizationManagementOptions | undefined,
): PostgreSQLFactories | undefined {
  const factories: PostgreSQLFactories = {
    authorization: hasAuthorizationStores(supplied)
      ? undefined
      : getPostgreSQLFactory(
        'PostgreSQLRestAuthorizationStore',
      ),
    registry: supplied?.registry
      ? undefined
      : getPostgreSQLFactory('PostgreSQLCatalogRegistry'),
    audit: supplied?.auditStore
      ? undefined
      : getPostgreSQLFactory(
        'PostgreSQLRestAuthorizationAuditStore',
      ),
  };
  return hasMissingPostgreSQLFactory(supplied, factories)
    ? undefined
    : factories;
}

function hasAuthorizationStores(
  supplied: CatalogAuthorizationManagementOptions | undefined,
): boolean {
  return Boolean(supplied?.grantStore && supplied.catalogRoleStore);
}

function hasMissingSQLiteFactory(
  supplied: CatalogAuthorizationManagementOptions | undefined,
  factories: SQLiteFactories,
): boolean {
  return (!hasAuthorizationStores(supplied) && !factories.authorization) ||
    (!supplied?.registry && !factories.registry) ||
    (!supplied?.auditStore && !factories.audit);
}

function hasMissingPostgreSQLFactory(
  supplied: CatalogAuthorizationManagementOptions | undefined,
  factories: PostgreSQLFactories,
): boolean {
  return (!hasAuthorizationStores(supplied) && !factories.authorization) ||
    (!supplied?.registry && !factories.registry) ||
    (!supplied?.auditStore && !factories.audit);
}

function getSQLiteFactory<Resource>(
  name: string,
): SQLiteFactory<Resource> | undefined {
  const candidate: unknown = Reflect.get(icebergSql, name);
  return hasSQLiteOpen<Resource>(candidate) ? candidate : undefined;
}

function getPostgreSQLFactory<Resource>(
  name: string,
): PostgreSQLFactory<Resource> | undefined {
  const candidate: unknown = Reflect.get(icebergSql, name);
  return hasPostgreSQLOpen<Resource>(candidate) ? candidate : undefined;
}

function hasSQLiteOpen<Resource>(
  candidate: unknown,
): candidate is SQLiteFactory<Resource> {
  return typeof candidate === 'function' &&
    typeof Reflect.get(candidate, 'open') === 'function';
}

function hasPostgreSQLOpen<Resource>(
  candidate: unknown,
): candidate is PostgreSQLFactory<Resource> {
  return typeof candidate === 'function' &&
    typeof Reflect.get(candidate, 'open') === 'function';
}

async function openSQLiteStores(
  database: string | URL,
  busyTimeoutMs: number | undefined,
  supplied: CatalogAuthorizationManagementOptions | undefined,
  factories: SQLiteFactories,
): Promise<OpenedCatalogAuthorizationManagement> {
  const owned: ClosableResource[] = [];
  try {
    const options = await resolveSQLiteStores(
      database,
      busyTimeoutMs,
      supplied,
      factories,
      owned,
    );
    return {
      options,
      async close() {
        await closeResources(owned);
      },
    };
  } catch (error) {
    try {
      await closeResources(owned);
    } catch (closeError) {
      throw new AggregateError(
        [error, closeError],
        'Catalog authorization management setup failed',
      );
    }
    throw error;
  }
}

async function resolveSQLiteStores(
  database: string | URL,
  busyTimeoutMs: number | undefined,
  supplied: CatalogAuthorizationManagementOptions | undefined,
  factories: SQLiteFactories,
  owned: ClosableResource[],
): Promise<CatalogAuthorizationManagementOptions> {
  const options = busyTimeoutMs === undefined ? {} : { busyTimeoutMs };
  const authorization = hasAuthorizationStores(supplied)
    ? undefined
    : await factories.authorization?.open(database, options);
  if (authorization) {
    owned.push(authorization);
    if (database !== ':memory:') {
      colocatedGrantStores.add(authorization);
    }
  }
  let registry = supplied?.registry;
  if (!registry) {
    const openedRegistry = await factories.registry?.open(database, options);
    registry = openedRegistry;
    if (openedRegistry) {
      owned.push(openedRegistry);
    }
  }
  let auditStore = supplied?.auditStore;
  if (!auditStore) {
    const openedAuditStore = await factories.audit?.open(database, options);
    auditStore = openedAuditStore;
    if (openedAuditStore) {
      owned.push(openedAuditStore);
    }
  }
  return withResolvedStores(supplied, registry, authorization, auditStore);
}

async function openPostgreSQLStores(
  pool: PostgreSQLPool,
  supplied: CatalogAuthorizationManagementOptions | undefined,
  factories: PostgreSQLFactories,
): Promise<OpenedCatalogAuthorizationManagement> {
  const authorization = hasAuthorizationStores(supplied)
    ? undefined
    : await factories.authorization?.open(pool);
  if (authorization) {
    colocatedGrantStores.add(authorization);
  }
  const registry = supplied?.registry ?? await factories.registry?.open(pool);
  const auditStore = supplied?.auditStore ?? await factories.audit?.open(pool);
  return {
    options: withResolvedStores(supplied, registry, authorization, auditStore),
    async close() {},
  };
}

function withResolvedStores(
  supplied: CatalogAuthorizationManagementOptions | undefined,
  registry: CatalogRegistry | undefined,
  authorization:
    | (CatalogGrantManagementStore & CatalogRoleStore)
    | undefined,
  auditStore: CatalogAuthorizationAuditStore | undefined,
): CatalogAuthorizationManagementOptions {
  const grantStore = supplied?.grantStore ?? authorization;
  const catalogRoleStore = supplied?.catalogRoleStore ?? authorization;
  if (!registry || !grantStore || !catalogRoleStore || !auditStore) {
    throw new TypeError('Catalog authorization stores are not configured');
  }
  validateAuthorizationManagementStores({
    registry,
    grantStore,
    catalogRoleStore,
    auditStore,
  }, true);
  return {
    ...supplied,
    enforceResourceGrants: supplied?.enforceResourceGrants ??
      typeof supplied?.grantStore?.isAllowed === 'function',
    registry,
    grantStore,
    catalogRoleStore,
    auditStore,
  };
}

function missingManagementDependency(): TypeError {
  return new TypeError(
    'Catalog authorization management is unavailable in this ' +
      'iceberg-typescript version',
  );
}

export function attachAuthorizationManagementCleanup(
  server: IcebergCatalogServer & AsyncDisposable,
  closeManagement: (() => Promise<void>) | undefined,
): IcebergCatalogServer & AsyncDisposable {
  if (!closeManagement) {
    return server;
  }
  let closePromise: Promise<void> | undefined;
  return {
    ...server,
    close() {
      closePromise ??= (async () => {
        const errors: unknown[] = [];
        try {
          await server.close();
        } catch (error) {
          errors.push(error);
        }
        try {
          await closeManagement();
        } catch (error) {
          errors.push(error);
        }
        if (errors.length === 1) {
          throw errors[0];
        }
        if (errors.length > 1) {
          throw new AggregateError(
            errors,
            'Catalog server shutdown failed',
          );
        }
      })();
      return closePromise;
    },
  };
}

async function closeResources(
  resources: readonly ClosableResource[],
): Promise<void> {
  const errors: unknown[] = [];
  for (const resource of [...resources].reverse()) {
    try {
      await resource.close();
    } catch (error) {
      errors.push(error);
    }
  }
  if (errors.length === 1) {
    throw errors[0];
  }
  if (errors.length > 1) {
    throw new AggregateError(errors, 'Catalog authorization cleanup failed');
  }
}
