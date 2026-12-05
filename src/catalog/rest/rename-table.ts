import {
  withCatalogLocationLockRequests,
} from '../security.js';
import {
  assertTableLocationWithinNamespace,
  loadNamespaceLocation,
  assertSafeIdentifier,
  tableLocationLockRequests,
} from '../locations.js';
import { compareKeyParts } from '../../shared/key-order.js';
import { HttpError, readJson } from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  bodyIdentifier,
  empty,
  loadTableHandle,
  noSuchResource,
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
  const body = await readJson(request, maximumBytes, true, signal);
  if (!isRecord(body)) {
    throw new HttpError(400, 'Expected a rename request');
  }
  const source = bodyIdentifier(body.source, 'source');
  const destination = bodyIdentifier(body.destination, 'destination');
  assertSafeIdentifier(source);
  assertSafeIdentifier(destination);
  await authorize('write', {
    kind: 'namespace',
    namespace: source.namespace,
  });
  await authorizeDestinationNamespace(context, source, destination);
  await authorize('write', { kind: 'table', identifier: source });
  await authorize('write', { kind: 'table', identifier: destination });
  await assertSameNamespaceRename(context, source, destination);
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
  const lockRequests = [
    ...await tableLocationLockRequests(
      options.catalog.warehouse,
      sourceTable.metadata.location,
    ),
    ...await tableLocationLockRequests(
      options.catalog.warehouse,
      destinationNamespaceLocation,
      'shared',
    ),
  ];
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
  const [currentTableResult, currentDestinationLocationResult] =
    await Promise.allSettled([
      loadCurrentTableAfterLocationLock(
        options.catalog,
        source,
        sourceTable,
        signal,
      ),
      loadNamespaceLocation(
        options.catalog,
        options.catalog.warehouse,
        destination.namespace,
        signal,
      ),
    ]);
  if (currentTableResult.status === 'rejected') {
    throw currentTableResult.reason;
  }
  if (currentDestinationLocationResult.status === 'rejected') {
    noSuchResource(
      currentDestinationLocationResult.reason,
      'NoSuchNamespaceException',
      'Namespace',
    );
  }
  const currentTable = currentTableResult.value;
  const currentDestinationLocation = currentDestinationLocationResult.value;
  if (
    currentTable.metadata['table-uuid'] !==
      sourceTable.metadata['table-uuid'] ||
    currentTable.metadata.location !== sourceTable.metadata.location
  ) {
    throw new HttpError(
      409,
      'Table changed before rename',
      'CommitFailedException',
    );
  }
  if (currentDestinationLocation !== destinationNamespaceLocation) {
    throw new HttpError(
      409,
      'Destination namespace location changed before rename',
      'CommitFailedException',
    );
  }
  await assertTableLocationWithinNamespace(
    options.catalog.warehouse,
    currentDestinationLocation,
    currentTable.metadata.location,
  );
  await options.catalog.renameTable(source, destination, { signal });
  await authorize.renameResourceGrants?.(
    { type: 'table', identifier: source },
    { type: 'table', identifier: destination },
  );
}

async function loadCurrentTableAfterLocationLock(
  catalog: NamespaceRouteContext['options']['catalog'],
  identifier: ReturnType<typeof bodyIdentifier>,
  original: Awaited<ReturnType<typeof loadTableHandle>>,
  signal: AbortSignal,
): Promise<Awaited<ReturnType<typeof loadTableHandle>>> {
  const listTableLocations = catalog.listTableLocations;
  if (!listTableLocations) {
    return await loadTableHandle(catalog, identifier, signal);
  }
  const locations = await listTableLocations.call(catalog, {
    identifier,
    signal,
  });
  const current = locations.find((entry) =>
    entry.identifier.name === identifier.name &&
    entry.identifier.namespace.length === identifier.namespace.length &&
    entry.identifier.namespace.every((part, index) =>
      part === identifier.namespace[index]
    )
  );
  if (
    current?.metadataLocation === original.metadataLocation &&
    current.location === original.metadata.location
  ) {
    return original;
  }
  return await loadTableHandle(catalog, identifier, signal);
}

async function assertSameNamespaceRename(
  context: NamespaceRouteContext,
  source: ReturnType<typeof bodyIdentifier>,
  destination: ReturnType<typeof bodyIdentifier>,
): Promise<void> {
  if (compareKeyParts(source.namespace, destination.namespace) === 0) {
    return;
  }
  const { options, signal } = context;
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
