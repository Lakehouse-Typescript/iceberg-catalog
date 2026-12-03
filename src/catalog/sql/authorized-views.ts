import type { CatalogSqlCatalog } from './catalog-types.js';
import type {
  CatalogLocationLock,
  IcebergCatalogBackend,
  ResourceAuthorizer,
} from '../types.js';
import {
  assertNoOverlappingTable,
  cacheCatalogViewStorageLocations,
  withCatalogLocationLock,
} from '../security.js';
import {
  assertLocationWithin,
  assertSafeIdentifier,
  assertTableLocationWithinNamespace,
  loadNamespaceLocation,
  resolveTableLocation,
  tableLocationLockKey,
} from '../locations.js';
import { getIcebergErrorCode, HttpError } from '../../shared/http-utils.js';

function alreadyExists(): HttpError {
  return new HttpError(
    409,
    'A catalog object already uses this identifier',
    'AlreadyExistsException',
    'CATALOG_ALREADY_EXISTS',
  );
}

function missingCatalogObject(
  error: unknown,
  signal: AbortSignal,
): boolean {
  if (signal.aborted && Object.is(error, signal.reason)) {
    return false;
  }
  const code = getIcebergErrorCode(error);
  return code === 'CATALOG_NOT_FOUND' || code === 'FILE_NOT_FOUND' ||
    (error instanceof HttpError && error.status === 404);
}

async function assertViewIdentifierAvailable(
  catalog: CatalogSqlCatalog,
  identifier: Parameters<NonNullable<CatalogSqlCatalog['createView']>>[0],
  signal: AbortSignal,
): Promise<void> {
  try {
    await catalog.loadTable(identifier, { signal });
    throw alreadyExists();
  } catch (error) {
    if (!missingCatalogObject(error, signal)) {
      throw error;
    }
  }
  if (!catalog.loadView) {
    return;
  }
  try {
    await catalog.loadView(identifier, { signal });
    throw alreadyExists();
  } catch (error) {
    if (!missingCatalogObject(error, signal)) {
      throw error;
    }
  }
}

async function validateSqlViewStorage(
  backend: IcebergCatalogBackend,
  identifier: Parameters<NonNullable<CatalogSqlCatalog['createView']>>[0],
  view: Awaited<ReturnType<NonNullable<CatalogSqlCatalog['loadView']>>>,
  signal: AbortSignal,
): Promise<void> {
  const namespaceLocation = await loadNamespaceLocation(
    backend,
    backend.warehouse,
    identifier.namespace,
    signal,
  );
  const locations: readonly (readonly [string, string])[] = [
    [view.metadata.location, 'View location'],
    [view.metadataLocation, 'View metadata location'],
  ];
  for (const [location, label] of locations) {
    await assertLocationWithin(
      backend.warehouse,
      location,
      true,
      `${label} must be inside the configured warehouse`,
    );
    await assertLocationWithin(
      namespaceLocation,
      location,
      true,
      `${label} must be inside its namespace location`,
    );
  }
}

export async function loadAuthorizedSqlView(
  catalog: CatalogSqlCatalog,
  backend: IcebergCatalogBackend,
  identifier: Parameters<NonNullable<CatalogSqlCatalog['loadView']>>[0],
  options: Parameters<NonNullable<CatalogSqlCatalog['loadView']>>[1],
  authorize: ResourceAuthorizer,
  defaultSignal: AbortSignal,
) {
  assertSafeIdentifier(identifier);
  await authorize('read', {
    kind: 'namespace',
    namespace: identifier.namespace,
  });
  await authorize('read', { kind: 'view', identifier });
  const loadView = catalog.loadView;
  if (!loadView) {
    throw new HttpError(
      501,
      'View loading is not supported by the SQL catalog',
      'UnsupportedOperationException',
    );
  }
  const view = await loadView.call(catalog, identifier, options);
  await validateSqlViewStorage(
    backend,
    identifier,
    view,
    options?.signal ?? defaultSignal,
  );
  return view;
}

export async function createAuthorizedSqlView(
  catalog: CatalogSqlCatalog,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  catalogLocationLock: CatalogLocationLock | undefined,
  identifier: Parameters<NonNullable<CatalogSqlCatalog['createView']>>[0],
  definition: Parameters<NonNullable<CatalogSqlCatalog['createView']>>[1],
  options: Parameters<NonNullable<CatalogSqlCatalog['createView']>>[2],
  defaultSignal: AbortSignal,
) {
  assertSafeIdentifier(identifier);
  await authorize('write', {
    kind: 'namespace',
    namespace: identifier.namespace,
  });
  await authorize('write', { kind: 'view', identifier });
  const signal = options?.signal ?? defaultSignal;
  const namespaceLocation = await loadNamespaceLocation(
    backend,
    backend.warehouse,
    identifier.namespace,
    signal,
  );
  const location = resolveTableLocation(
    namespaceLocation,
    definition.location ?? `view-${identifier.name}`,
  );
  await assertTableLocationWithinNamespace(
    backend.warehouse,
    namespaceLocation,
    location,
  );
  await assertLocationWithin(
    backend.warehouse,
    location,
    true,
    'View locations must be inside the configured warehouse',
  );
  const lockKey = await tableLocationLockKey(backend.warehouse, location);
  return await withCatalogLocationLock(
    backend,
    signal,
    async () => {
      await assertViewIdentifierAvailable(catalog, identifier, signal);
      await assertNoOverlappingTable(backend, identifier, location, signal);
      const createView = catalog.createView;
      if (!createView) {
        throw new HttpError(
          501,
          'View creation is not supported by the SQL catalog',
          'UnsupportedOperationException',
        );
      }
      const view = await createView.call(
        catalog,
        identifier,
        { ...definition, location },
        options,
      );
      try {
        await validateSqlViewStorage(backend, identifier, view, signal);
        await assertNoOverlappingTable(
          backend,
          identifier,
          view.metadata.location,
          signal,
          { allowSameView: true },
        );
        cacheCatalogViewStorageLocations(backend, identifier, view);
      } catch (error) {
        try {
          await backend.dropView?.(identifier);
        } catch (cleanupError) {
          throw new AggregateError(
            [error, cleanupError],
            'View validation failed and its catalog entry could not be removed',
          );
        }
        throw error;
      }
      return view;
    },
    catalogLocationLock,
    lockKey,
  );
}

