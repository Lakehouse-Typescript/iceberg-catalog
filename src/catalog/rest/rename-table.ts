import {
  withCatalogLocationLockRequests,
} from '../security.js';
import { hasResourceAuthorization } from '../access-control.js';
import { catalogGrantStoreIsColocated } from '../authorization-management.js';
import {
  assertTableLocationWithinNamespace,
  canonicalStorageLocation,
  loadNamespaceLocation,
  namespaceLocationFor,
  assertSafeIdentifier,
  tableLocationLockRequests,
} from '../locations.js';
import { compareKeyParts } from '../../shared/key-order.js';
import { HttpError, readJsonObject } from '../../shared/http-utils.js';
import type { CatalogTableLocation } from '../types.js';
import type { NamespaceRouteContext } from './context.js';
import {
  assertAddressableName,
  bodyIdentifier,
  empty,
  loadTableHandle,
  noSuchResource,
  sameIdentifier,
} from './route-utils.js';
import { runIdempotentMutation } from './idempotency.js';

export async function renameTableRoute(
  context: NamespaceRouteContext,
): Promise<boolean> {
  const { path, request, maximumBytes, signal, authorize } = context;
  if (path.length !== 2 || path[0] !== 'tables' || path[1] !== 'rename' ||
    request.method !== 'POST') {
    return false;
  }
  const body = await readJsonObject(
    request,
    maximumBytes,
    'Expected a rename request',
    true,
    signal,
  );
  const source = bodyIdentifier(body.source, 'source');
  const destination = bodyIdentifier(body.destination, 'destination');
  assertSafeIdentifier(source);
  assertSafeIdentifier(destination);
  assertAddressableName(destination.namespace, destination.name);
  if (hasResourceAuthorization(context.options)) {
    await authorize('write', {
      kind: 'namespace',
      namespace: source.namespace,
    });
    await authorizeDestinationNamespace(context, source, destination);
    await authorize('write', { kind: 'table', identifier: source });
    await authorize('write', { kind: 'table', identifier: destination });
  }
  await assertRenameSupported(context, source, destination);
  await runIdempotentMutation(context, (mutationContext) =>
    renameTableWithinMutation(mutationContext, source, destination));
  return true;
}

async function renameTableWithinMutation(
  context: NamespaceRouteContext,
  source: ReturnType<typeof bodyIdentifier>,
  destination: ReturnType<typeof bodyIdentifier>,
): Promise<void> {
  const { options, signal, response } = context;
  const [sourceTableResult, destinationNamespaceLocationResult] =
    await Promise.allSettled([
      loadTableHandle(options.catalog, source, signal),
      loadNamespaceLocation(
        options.catalog,
        options.catalog.warehouse,
        destination.namespace,
        signal,
      ),
    ]);
  if (sourceTableResult.status === 'rejected') {
    throw sourceTableResult.reason;
  }
  if (destinationNamespaceLocationResult.status === 'rejected') {
    noSuchResource(
      destinationNamespaceLocationResult.reason,
      'NoSuchNamespaceException',
      'Namespace',
    );
  }
  const sourceTable = sourceTableResult.value;
  const destinationNamespaceLocation = destinationNamespaceLocationResult.value;
  const [sourceLockRequests, destinationLockRequests] = await Promise.all([
    tableLocationLockRequests(
      options.catalog.warehouse,
      sourceTable.metadata.location,
    ),
    tableLocationLockRequests(
      options.catalog.warehouse,
      destinationNamespaceLocation,
      'shared',
    ),
  ]);
  const lockRequests = [...sourceLockRequests, ...destinationLockRequests];
  await withCatalogLocationLockRequests(
    options.catalog,
    signal,
    () => renameTableAfterLocationLock(
      context,
      source,
      destination,
      sourceTable,
      destinationNamespaceLocation,
    ),
    options.catalogLocationLock,
    options.catalogLocationLockSet,
    lockRequests,
    { finishStartedAction: true },
  );
  empty(response);
}

async function renameTableAfterLocationLock(
  context: NamespaceRouteContext,
  source: ReturnType<typeof bodyIdentifier>,
  destination: ReturnType<typeof bodyIdentifier>,
  sourceTable: Awaited<ReturnType<typeof loadTableHandle>>,
  destinationNamespaceLocation: string,
): Promise<void> {
  const { options, signal, authorize } = context;
  const { table: currentTable, namespaceLocation: currentDestinationLocation } =
    await loadCurrentTableAfterLocationLock(
      options.catalog,
      source,
      destination,
      sourceTable,
      signal,
    );
  if (
    currentTable.metadata['table-uuid'] !==
      sourceTable.metadata['table-uuid'] ||
    canonicalStorageLocation(currentTable.metadata.location) !==
      canonicalStorageLocation(sourceTable.metadata.location)
  ) {
    throw new HttpError(
      409,
      'Table changed before rename',
      'CommitFailedException',
    );
  }
  if (
    canonicalStorageLocation(currentDestinationLocation) !==
      canonicalStorageLocation(destinationNamespaceLocation)
  ) {
    throw new HttpError(
      409,
      'Destination namespace location changed before rename',
      'CommitFailedException',
    );
  }
  const crossNamespace = compareKeyParts(
    source.namespace, destination.namespace,
  ) !== 0;
  const approved = crossNamespace ||
    await options.catalog.hasApprovedTableStorage?.(
      source, currentTable.metadata,
    );
  await assertTableLocationWithinNamespace(
    options.catalog.warehouse,
    approved ? options.catalog.warehouse : currentDestinationLocation,
    currentTable.metadata.location,
  );
  const moveResourceGrants = catalogGrantStoreIsColocated(
    options.authorizationManagement,
  );
  await options.catalog.renameTable(source, destination, {
    signal,
    ...(crossNamespace && {
      expectedMetadataLocation: currentTable.metadataLocation,
    }),
    moveResourceGrants,
  });
  if (!moveResourceGrants) {
    await authorize.renameResourceGrants?.(
      { type: 'table', identifier: source },
      { type: 'table', identifier: destination },
    );
  }
}

async function loadCurrentTableAfterLocationLock(
  catalog: NamespaceRouteContext['options']['catalog'],
  identifier: ReturnType<typeof bodyIdentifier>,
  destination: ReturnType<typeof bodyIdentifier>,
  original: Awaited<ReturnType<typeof loadTableHandle>>,
  signal: AbortSignal,
): Promise<{
  table: Awaited<ReturnType<typeof loadTableHandle>>;
  namespaceLocation: string;
}> {
  const indexed = await indexedTableLocation(
    catalog,
    identifier,
    signal,
  );
  const indexedNamespaceLocation = indexed &&
    compareKeyParts(identifier.namespace, destination.namespace) === 0
    ? namespaceLocationFromIndex(
      indexed, catalog.warehouse, identifier.namespace,
    )
    : undefined;
  const destinationLocation = indexedNamespaceLocation ??
    loadNamespaceLocation(
      catalog, catalog.warehouse, destination.namespace, signal,
    );
  const [table, namespaceLocation] = await Promise.all([
    indexed?.metadataLocation === original.metadataLocation
      ? original : loadTableHandle(catalog, identifier, signal),
    destinationLocation,
  ]);
  return { table, namespaceLocation };
}

async function indexedTableLocation(
  catalog: NamespaceRouteContext['options']['catalog'],
  identifier: ReturnType<typeof bodyIdentifier>,
  signal: AbortSignal,
): Promise<CatalogTableLocation | undefined> {
  const listTableLocations = catalog.listTableLocations;
  if (!listTableLocations) {
    return undefined;
  }
  try {
    const locations = await listTableLocations.call(catalog, {
      identifier,
      signal,
      includeNamespaceLocation: true,
      metadataOnly: true,
    });
    return locations.find((entry) =>
      sameIdentifier(entry.identifier, identifier)
    );
  } catch (error) {
    if (signal.aborted) {
      throw signal.reason ?? error;
    }
    return undefined;
  }
}

function namespaceLocationFromIndex(
  indexed: CatalogTableLocation,
  warehouse: string,
  namespace: readonly string[],
): string | undefined {
  if (!('namespaceLocation' in indexed)) {
    return undefined;
  }
  return indexed.namespaceLocation ??
    namespaceLocationFor(warehouse, namespace);
}

async function assertRenameSupported(
  context: NamespaceRouteContext,
  source: ReturnType<typeof bodyIdentifier>,
  destination: ReturnType<typeof bodyIdentifier>,
): Promise<void> {
  const { options, signal } = context;
  if (compareKeyParts(source.namespace, destination.namespace) === 0 ||
      (options.catalog.allowsCrossNamespaceRegistration &&
        options.catalog.hasApprovedTableStorage)) {
    return;
  }
  try {
    await loadNamespaceLocation(
      options.catalog,
      options.catalog.warehouse,
      destination.namespace,
      signal,
    );
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  throw new HttpError(
    406,
    'Renaming a table across namespaces is not supported',
    'UnsupportedOperationException',
  );
}

async function authorizeDestinationNamespace(
  context: NamespaceRouteContext,
  source: ReturnType<typeof bodyIdentifier>,
  destination: ReturnType<typeof bodyIdentifier>,
): Promise<void> {
  if (compareKeyParts(source.namespace, destination.namespace) !== 0) {
    await context.authorize('write', {
      kind: 'namespace',
      namespace: destination.namespace,
    });
  }
}
