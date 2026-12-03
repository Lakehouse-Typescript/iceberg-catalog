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
  loadValidatedTable,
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
  await runIdempotentMutation(context, async (mutationContext) => {
    const { options, signal, validateTable, response } = mutationContext;
    const sourceTable = await loadValidatedTable(
      options.catalog,
      source,
      signal,
      validateTable,
    );
    let destinationNamespaceLocation: string;
    try {
      destinationNamespaceLocation = await loadNamespaceLocation(
        options.catalog,
        options.catalog.warehouse,
        destination.namespace,
        signal,
      );
    } catch (error) {
      noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
    }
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
      async () => {
        const currentTable = await loadTableHandle(
          options.catalog,
          source,
          signal,
        );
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
        let currentDestinationLocation: string;
        try {
          currentDestinationLocation = await loadNamespaceLocation(
            options.catalog,
            options.catalog.warehouse,
            destination.namespace,
            signal,
          );
        } catch (error) {
          noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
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
      },
      options.catalogLocationLock,
      options.catalogLocationLockSet,
      lockRequests,
    );
    empty(response);
  });
  return true;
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
