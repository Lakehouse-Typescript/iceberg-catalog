import { AsyncLocalStorage } from 'node:async_hooks';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from 'iceberg-typescript/catalog-sql';
import { IcebergError } from 'iceberg-typescript';
import type { PostgreSQLPool } from 'iceberg-typescript/catalog-sql';
import * as icebergMaintenance from 'iceberg-typescript/maintenance';
import type {
  CatalogMaintenanceWorkerCatalog,
  CatalogMaintenanceWorkerOptions as IcebergCatalogMaintenanceWorkerOptions,
  CatalogTaskWorkerOptions as IcebergTaskWorkerOptions,
  DeletedTabularPurgeWorkerCatalog,
} from 'iceberg-typescript/maintenance';
import { localFileIO } from 'iceberg-typescript/storage';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import {
  createLocationChecker,
} from './locations.js';
import type { LocationChecker } from './locations.js';

export type CatalogMaintenanceWorkerOptions =
  IcebergCatalogMaintenanceWorkerOptions;

type CatalogMaintenanceRunner<Catalog, Options> = (
  catalog: Catalog,
  options?: Options,
) => Promise<void>;

function isCatalogMaintenanceRunner<Catalog, Options>(
  value: unknown,
): value is CatalogMaintenanceRunner<Catalog, Options> {
  return typeof value === 'function';
}

async function runMaintenanceWorker(
  catalog: CatalogMaintenanceWorkerCatalog & { readonly warehouse: string },
  options: CatalogMaintenanceWorkerOptions | undefined,
): Promise<void> {
  const runWorker: unknown = Reflect.get(
    icebergMaintenance,
    'runCatalogMaintenanceWorker',
  );
  if (
    !isCatalogMaintenanceRunner<
      CatalogMaintenanceWorkerCatalog,
      CatalogMaintenanceWorkerOptions
    >(runWorker)
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Catalog maintenance workers require a newer ' +
        'iceberg-typescript dependency',
    );
  }
  const runDeletedTabularPurgeWorker: unknown = Reflect.get(
    icebergMaintenance,
    'runDeletedTabularPurgeWorker',
  );
  const controller = new AbortController();
  const signal = options?.signal
    ? AbortSignal.any([options.signal, controller.signal])
    : controller.signal;
  const workerOptions = { ...options, signal };
  const runners: (() => Promise<void>)[] = [
    () => runWorker(catalog, workerOptions),
  ];
  if (
    isCatalogMaintenanceRunner<
      DeletedTabularPurgeWorkerCatalog,
      IcebergTaskWorkerOptions
    >(runDeletedTabularPurgeWorker) &&
    hasDeletedTabularPurge(catalog)
  ) {
    runners.push(() =>
      runDeletedTabularPurgeWorker(catalog, workerOptions)
    );
  }
  try {
    const results = await Promise.allSettled(runners.map((runner) =>
      Promise.resolve().then(runner).catch(
        (error: unknown) => {
          controller.abort(error);
          throw error;
        },
      )
    ));
    const failed = results.find((result) => result.status === 'rejected');
    if (failed?.status === 'rejected') {
      throw failed.reason;
    }
  } finally {
    controller.abort();
  }
}

function hasDeletedTabularPurge(
  catalog: CatalogMaintenanceWorkerCatalog,
): catalog is CatalogMaintenanceWorkerCatalog &
  DeletedTabularPurgeWorkerCatalog {
  return 'purgeExpiredDeletedTabulars' in catalog &&
    typeof catalog.purgeExpiredDeletedTabulars === 'function';
}

function isAsyncIterable(
  value: unknown,
): value is AsyncIterable<unknown, unknown, unknown> {
  return typeof value === 'object' && value !== null &&
    Symbol.asyncIterator in value;
}

function isIterable(
  value: unknown,
): value is Iterable<unknown, unknown, unknown> {
  return typeof value === 'object' && value !== null &&
    Symbol.iterator in value;
}

function isObject(value: unknown): value is object {
  return typeof value === 'object' && value !== null;
}

function invokeMethod(
  method: Function,
  receiver: object,
  args: unknown[],
): unknown {
  return Reflect.apply(method, receiver, args);
}

function collectFileLocations(value: unknown): Promise<string[]> {
  return (async () => {
    if (typeof value === 'string') {
      return [value];
    }
    if (isAsyncIterable(value)) {
      const locations: string[] = [];
      for await (const location of value) {
        if (typeof location !== 'string') {
          throw new IcebergError(
            'ACCESS_DENIED',
            'Maintenance could not validate a delete location',
          );
        }
        locations.push(location);
      }
      return locations;
    }
    if (isIterable(value)) {
      const locations: string[] = [];
      for (const location of value) {
        if (typeof location !== 'string') {
          throw new IcebergError(
            'ACCESS_DENIED',
            'Maintenance could not validate a delete location',
          );
        }
        locations.push(location);
      }
      return locations;
    }
    throw new IcebergError(
      'ACCESS_DENIED',
      'Maintenance could not validate delete locations',
    );
  })();
}

export function scopedMaintenanceFileIO(
  fileIO: WritableFileIO,
  scope: AsyncLocalStorage<LocationChecker>,
): WritableFileIO {
  const deleteMethods = new Set([
    'delete',
    'deleteFiles',
    'deletePrefix',
    'deleteFileIfUnchanged',
  ]);
  return new Proxy(fileIO, {
    get(target, property): unknown {
      const method: unknown = Reflect.get(target, property, target);
      if (typeof method !== 'function') {
        return method;
      }
      if (!deleteMethods.has(String(property))) {
        return (...args: unknown[]) => invokeMethod(method, target, args);
      }
      return async (...args: unknown[]) => {
        const checker = scope.getStore();
        let locations: string[];
        if (property === 'deleteFiles') {
          locations = await collectFileLocations(args[0]);
          args[0] = locations;
        } else if (property === 'deleteFileIfUnchanged') {
          const file = args[0];
          const location: unknown = file && typeof file === 'object'
            ? Reflect.get(file, 'path')
            : undefined;
          locations = typeof location === 'string' ? [location] : [];
        } else {
          locations = typeof args[0] === 'string' ? [args[0]] : [];
        }
        if (!locations.length && property !== 'deleteFiles') {
          throw new IcebergError(
            'ACCESS_DENIED',
            'Maintenance could not validate delete locations',
          );
        }
        const locationChecker = checker;
        if (locations.length && !locationChecker) {
          throw new IcebergError(
            'ACCESS_DENIED',
            'Maintenance could not validate delete locations',
          );
        }
        for (const location of locations) {
          if (locationChecker && !await locationChecker(location, true)) {
            throw new IcebergError(
              'ACCESS_DENIED',
              'Maintenance delete is outside the approved location',
            );
          }
        }
        const result: unknown = await invokeMethod(method, target, args);
        return result;
      };
    },
  });
}

export function scopedMaintenanceCatalog<
  C extends { readonly warehouse: string },
>(
  catalog: C,
  scope: AsyncLocalStorage<LocationChecker>,
): C {
  return new Proxy(catalog, {
    get(target, property): unknown {
      const method: unknown = Reflect.get(target, property, target);
      if (
        property === 'purgeExpiredDeletedTabulars' &&
        typeof method === 'function'
      ) {
        // The catalog purge validates every table file against this root.
        const checker = createLocationChecker(catalog.warehouse);
        return (...args: unknown[]) => scope.run(
          checker,
          () => invokeMethod(method, target, args),
        );
      }
      if (property !== 'loadTable' || typeof method !== 'function') {
        return typeof method === 'function'
          ? (...args: unknown[]) => invokeMethod(method, target, args)
          : method;
      }
      return async (...args: unknown[]) => {
        const table: unknown = await invokeMethod(method, target, args);
        if (!isObject(table)) {
          throw new IcebergError(
            'INVALID_METADATA',
            'Maintenance table handle is invalid',
          );
        }
        const metadata: unknown = Reflect.get(table, 'metadata');
        const location: unknown = isObject(metadata)
          ? Reflect.get(metadata, 'location')
          : undefined;
        if (typeof location !== 'string' || !location) {
          throw new IcebergError(
            'INVALID_METADATA',
            'Maintenance table has no storage root',
          );
        }
        const checker = createLocationChecker(location);
        return new Proxy(table, {
          get(tableTarget, tableProperty): unknown {
            const tableMethod: unknown = Reflect.get(
              tableTarget,
              tableProperty,
              tableTarget,
            );
            if (
              [
                'compact',
                'expireSnapshots',
                'removeOrphanFiles',
                'rewriteManifests',
                'rewritePositionDeleteFiles',
                'convertEqualityDeletes',
                'removeDanglingDeletes',
              ].includes(String(tableProperty)) &&
              typeof tableMethod === 'function'
            ) {
              return (...tableArgs: unknown[]) => scope.run(
                checker,
                () => invokeMethod(tableMethod, tableTarget, tableArgs),
              );
            }
            return typeof tableMethod === 'function'
              ? (...tableArgs: unknown[]) =>
                invokeMethod(tableMethod, tableTarget, tableArgs)
              : tableMethod;
          },
        });
      };
    },
  });
}

export interface SQLiteCatalogMaintenanceWorkerOptions {
  database?: string | URL;
  warehouse: string | URL;
  fileIO?: WritableFileIO;
  name?: string;
  busyTimeoutMs?: number;
  strictNamespaces?: boolean;
  worker?: CatalogMaintenanceWorkerOptions;
}

export interface PostgreSQLCatalogMaintenanceWorkerOptions {
  pool: PostgreSQLPool;
  warehouse: string | URL;
  fileIO?: WritableFileIO;
  name?: string;
  strictNamespaces?: boolean;
  initialize?: boolean;
  worker?: CatalogMaintenanceWorkerOptions;
}

export async function runSQLiteCatalogMaintenanceWorker(
  options: SQLiteCatalogMaintenanceWorkerOptions,
): Promise<void> {
  const {
    database = './catalog.sqlite',
    warehouse,
    fileIO = localFileIO,
    name,
    busyTimeoutMs,
    strictNamespaces,
    worker,
  } = options;
  const locationScope = new AsyncLocalStorage<LocationChecker>();
  const catalog = await SQLiteCatalog.open(database, {
    warehouse,
    fileIO: scopedMaintenanceFileIO(fileIO, locationScope),
    ...(name !== undefined && { name }),
    ...(busyTimeoutMs !== undefined && { busyTimeoutMs }),
    ...(strictNamespaces !== undefined && { strictNamespaces }),
  });
  try {
    await runMaintenanceWorker(
      scopedMaintenanceCatalog(catalog, locationScope),
      worker,
    );
  } finally {
    catalog.close();
  }
}

export async function runPostgreSQLCatalogMaintenanceWorker(
  options: PostgreSQLCatalogMaintenanceWorkerOptions,
): Promise<void> {
  const {
    pool,
    warehouse,
    fileIO = localFileIO,
    name,
    strictNamespaces,
    initialize,
    worker,
  } = options;
  const locationScope = new AsyncLocalStorage<LocationChecker>();
  const catalog = await PostgreSQLCatalog.open(pool, {
    warehouse,
    fileIO: scopedMaintenanceFileIO(fileIO, locationScope),
    ...(name !== undefined && { name }),
    ...(strictNamespaces !== undefined && { strictNamespaces }),
    ...(initialize !== undefined && { initialize }),
  });
  await runMaintenanceWorker(
    scopedMaintenanceCatalog(catalog, locationScope),
    worker,
  );
}
