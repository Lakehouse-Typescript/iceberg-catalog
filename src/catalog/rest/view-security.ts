import type { Namespace, TableIdentifier } from
  'iceberg-typescript/catalog-sql';
import { HttpError, getIcebergErrorCode } from '../../shared/http-utils.js';
import {
  assertLocationWithin,
  loadNamespaceLocation,
  tableLocationLockKey,
} from '../locations.js';
import {
  assertNoOverlappingTable,
  cacheCatalogViewStorageLocations,
  validateWithRollback,
  withCatalogLocationLock,
} from '../security.js';
import type {
  CatalogViewBackend,
  IcebergCatalogBackend,
  IcebergServerOptions,
} from '../types.js';
import type { NamespaceRouteContext } from './context.js';
import { noSuchResource } from './route-utils.js';
import { catalogViews } from '../view-capability.js';

type CatalogViewHandle = Awaited<
  ReturnType<CatalogViewBackend['loadView']>
>;

export function requireCatalogViews(
  catalog: IcebergServerOptions['catalog'],
): IcebergCatalogBackend & CatalogViewBackend {
  const views = catalogViews(catalog);
  if (!views) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  return views;
}

export async function loadViewHandle(
  catalog: IcebergCatalogBackend & CatalogViewBackend,
  id: TableIdentifier,
  signal: AbortSignal,
) {
  signal.throwIfAborted();
  try {
    const view = await catalog.loadView(id, { signal });
    cacheCatalogViewStorageLocations(catalog, id, view);
    return view;
  } catch (error) {
    noSuchResource(error, 'NoSuchViewException', 'View');
  }
}

export async function namespaceLocation(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<string> {
  try {
    return await loadNamespaceLocation(
      context.options.catalog,
      context.options.catalog.warehouse,
      namespace,
      context.signal,
    );
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
}

export async function assertViewLocation(
  context: NamespaceRouteContext,
  namespaceRoot: string,
  location: string,
): Promise<void> {
  await assertLocationWithin(
    context.options.catalog.warehouse,
    location,
    true,
    'View locations must be inside the configured warehouse',
  );
  await assertLocationWithin(
    namespaceRoot,
    location,
    true,
    'View locations must be inside their namespace location',
  );
}

export async function assertViewLocations(
  context: NamespaceRouteContext,
  namespaceRoot: string,
  view: Awaited<ReturnType<CatalogViewBackend['loadView']>>,
): Promise<void> {
  await assertViewLocation(context, namespaceRoot, view.metadata.location);
  await assertLocationWithin(
    context.options.catalog.warehouse,
    view.metadataLocation,
    true,
    'View metadata locations must be inside the configured warehouse',
  );
  await assertLocationWithin(
    namespaceRoot,
    view.metadataLocation,
    true,
    'View metadata locations must be inside their namespace location',
  );
}

export async function assertViewStorageLocations(
  context: NamespaceRouteContext,
  view: Awaited<ReturnType<CatalogViewBackend['loadView']>>,
): Promise<void> {
  await assertLocationWithin(
    context.options.catalog.warehouse,
    view.metadata.location,
    true,
    'View locations must be inside the configured warehouse',
  );
  await assertLocationWithin(
    context.options.catalog.warehouse,
    view.metadataLocation,
    true,
    'View metadata locations must be inside the configured warehouse',
  );
}

export async function validatePublishedView(
  context: NamespaceRouteContext,
  catalog: IcebergCatalogBackend & CatalogViewBackend,
  id: TableIdentifier,
  view: Awaited<ReturnType<CatalogViewBackend['loadView']>>,
  namespaceRoot: string,
): Promise<void> {
  await validateWithRollback(
    async () => {
      await assertViewLocations(context, namespaceRoot, view);
      await assertNoOverlappingTable(
        context.options.catalog,
        id,
        view.metadataLocation,
        context.signal,
        { allowSameView: true },
      );
    },
    async () => {
      await catalog.dropView(id, { signal: context.signal });
    },
    'View validation failed and its catalog entry could not be removed',
  );
}

export async function assertIdentifierVacant(
  context: NamespaceRouteContext,
  catalog: IcebergCatalogBackend & CatalogViewBackend,
  id: TableIdentifier,
): Promise<void> {
  try {
    await catalog.loadTable(id, { signal: context.signal });
    throw alreadyExists('A table already uses this identifier');
  } catch (error) {
    if (getIcebergErrorCode(error) !== 'CATALOG_NOT_FOUND' &&
      getIcebergErrorCode(error) !== 'FILE_NOT_FOUND') {
      throw error;
    }
  }
  try {
    await catalog.loadView(id, { signal: context.signal });
  } catch (error) {
    if (getIcebergErrorCode(error) !== 'CATALOG_NOT_FOUND' &&
      getIcebergErrorCode(error) !== 'FILE_NOT_FOUND') {
      throw error;
    }
    return;
  }
  throw alreadyExists('A view already uses this identifier');
}

function alreadyExists(message: string): HttpError {
  return new HttpError(409, message, 'AlreadyExistsException');
}

export async function withViewLocationLock<T>(
  context: NamespaceRouteContext,
  location: string,
  action: () => Promise<T>,
): Promise<T> {
  const lockKey = await tableLocationLockKey(
    context.options.catalog.warehouse,
    location,
  );
  return await withCatalogLocationLock(
    context.options.catalog,
    context.signal,
    action,
    context.options.catalogLocationLock,
    lockKey,
  );
}

export async function publishView(
  context: NamespaceRouteContext,
  catalog: IcebergCatalogBackend & CatalogViewBackend,
  id: TableIdentifier,
  location: string,
  namespaceRoot: string,
  publish: () => Promise<CatalogViewHandle>,
  additionalLocation?: string,
): Promise<CatalogViewHandle> {
  return await withViewLocationLock(context, location, async () => {
    await assertIdentifierVacant(context, catalog, id);
    await assertNoOverlappingTable(
      context.options.catalog,
      id,
      location,
      context.signal,
    );
    if (additionalLocation !== undefined) {
      await assertNoOverlappingTable(
        context.options.catalog,
        id,
        additionalLocation,
        context.signal,
      );
    }
    context.signal.throwIfAborted();
    const view = await publish();
    await validatePublishedView(context, catalog, id, view, namespaceRoot);
    cacheCatalogViewStorageLocations(context.options.catalog, id, view);
    return view;
  });
}
