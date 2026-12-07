import type { IcebergLocalCatalog } from 'iceberg-sql';
import type { CatalogLocationLock, IcebergCatalogBackend } from '../types.js';
import { awaitWithSignal } from '../../shared/async-utils.js';
import {
  assertNamespaceLocationAvailable,
  withCatalogLocationLock,
} from '../security.js';
import {
  assertLocationWithin,
  namespaceLocationFor,
  namespaceLocationNeedsStoredOverride,
  tableLocationLockKey,
} from '../locations.js';

type CreateNamespace = NonNullable<IcebergLocalCatalog['createNamespace']>;
type CreateNamespaceArguments = Parameters<CreateNamespace>;

export async function createAuthorizedNamespace(
  createNamespace: CreateNamespace,
  catalog: IcebergLocalCatalog,
  backend: IcebergCatalogBackend,
  namespace: CreateNamespaceArguments[0],
  properties: CreateNamespaceArguments[1],
  options: CreateNamespaceArguments[2],
  defaultSignal: AbortSignal,
  catalogLocationLock?: CatalogLocationLock,
): Promise<Awaited<ReturnType<CreateNamespace>>> {
  const signal = options?.signal ?? defaultSignal;
  const namespaceProperties = properties ?? {};
  const isDefaultLocation = namespaceProperties.location === undefined;
  const location = namespaceProperties.location ??
    namespaceLocationFor(backend.warehouse, namespace);
  const createProperties = isDefaultLocation &&
      namespaceLocationNeedsStoredOverride(backend.warehouse, namespace)
    ? { ...namespaceProperties, location }
    : namespaceProperties;
  if (!isDefaultLocation) {
    await assertLocationWithin(
      backend.warehouse,
      location,
      true,
      'Namespace location must be inside the configured warehouse',
    );
  }
  const lockKey = await tableLocationLockKey(backend.warehouse, location);
  return await withCatalogLocationLock(
    backend,
    signal,
    async () => {
      await awaitWithSignal(
        assertNamespaceLocationAvailable(
          backend,
          namespace,
          location,
          isDefaultLocation,
          signal,
        ),
        signal,
      );
      signal.throwIfAborted();
      return await createNamespace.call(
        catalog,
        namespace,
        createProperties,
        options,
      );
    },
    catalogLocationLock,
    lockKey,
    'exclusive',
    { finishStartedAction: true },
  );
}
