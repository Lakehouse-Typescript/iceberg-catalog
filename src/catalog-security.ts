import type { TableIdentifier } from 'iceberg-typescript/sql';
import { HttpError } from './http-utils.js';
import { locationsOverlap } from './locations.js';
import type {
  CatalogLocationLock,
  CatalogTableHandle,
  IcebergCatalogBackend,
} from './types.js';
import type { TableMetadataValidator } from './metadata-guard.js';

function compareKeys(left: readonly string[], right: readonly string[]): number {
  for (let index = 0; index < Math.max(left.length, right.length); index += 1) {
    const a = left[index] ?? '';
    const b = right[index] ?? '';
    if (a !== b) {
      return a < b ? -1 : 1;
    }
  }
  return 0;
}

const catalogLocks = new WeakMap<object, Promise<void>>();

export async function withCatalogLocationLock<T>(
  catalog: object,
  signal: AbortSignal,
  action: () => Promise<T>,
  sharedLock?: CatalogLocationLock,
): Promise<T> {
  const previous = catalogLocks.get(catalog) ?? Promise.resolve();
  let release!: () => void;
  const current = new Promise<void>((resolve) => {
    release = resolve;
  });
  catalogLocks.set(catalog, current);
  await previous;
  try {
    signal.throwIfAborted();
    return await (sharedLock ? sharedLock(signal, action) : action());
  } finally {
    release();
    if (catalogLocks.get(catalog) === current) {
      catalogLocks.delete(catalog);
    }
  }
}

export async function assertNoOverlappingTable(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  location: string,
  signal: AbortSignal,
  validateTable: TableMetadataValidator,
): Promise<void> {
  const pendingNamespaces: string[][] = [[]];
  const seen = new Set<string>();
  while (pendingNamespaces.length) {
    signal.throwIfAborted();
    const parent = pendingNamespaces.shift()!;
    for (const namespace of await catalog.listNamespaces(parent, { signal })) {
      const key = JSON.stringify(namespace);
      if (seen.has(key)) {
        continue;
      }
      seen.add(key);
      if (seen.size > 100_000) {
        throw new HttpError(
          503,
          'Catalog namespace limit exceeded',
          'ServiceUnavailableException',
        );
      }
      pendingNamespaces.push([...namespace]);
      for (const other of await catalog.listTables(namespace, { signal })) {
        if (other.name === identifier.name &&
          compareKeys(other.namespace, identifier.namespace) === 0) {
          continue;
        }
        let table: CatalogTableHandle;
        try {
          table = await catalog.loadTable(other, { signal });
        } catch (error) {
          const code = typeof error === 'object' && error !== null &&
              'icebergCode' in error
            ? error.icebergCode
            : undefined;
          if (code === 'CATALOG_NOT_FOUND') {
            throw new HttpError(404, 'Table not found', 'NoSuchTableException');
          }
          throw error;
        }
        await validateTable(other, table, { signal });
        if (await locationsOverlap(location, table.metadata.location)) {
          throw new HttpError(
            409,
            'Table locations cannot overlap another catalog table',
            'AlreadyExistsException',
          );
        }
      }
    }
  }
}

export async function withUniqueTableLocation<T>(
  catalog: IcebergCatalogBackend,
  identifier: TableIdentifier,
  location: string,
  signal: AbortSignal,
  validateTable: TableMetadataValidator,
  action: () => Promise<T>,
  sharedLock?: CatalogLocationLock,
): Promise<T> {
  return withCatalogLocationLock(catalog, signal, async () => {
    await assertNoOverlappingTable(
      catalog,
      identifier,
      location,
      signal,
      validateTable,
    );
    return await action();
  }, sharedLock);
}
