import {
  withCatalogLocationLock,
} from '../security.js';
import {
  isLocationWithin,
  loadNamespaceLocation,
  assertSafeIdentifier,
  tableLocationLockKey,
} from '../locations.js';
import { compareKeyParts } from '../../shared/key-order.js';
import { HttpError, readJson } from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  bodyIdentifier,
  empty,
  loadValidatedTable,
} from './route-utils.js';
import { runIdempotentMutation } from './idempotency.js';

export async function renameTableRoute(
  context: NamespaceRouteContext,
): Promise<boolean> {
  const { path, request, maximumBytes, signal, authorize } = context;
  if (path[0] !== 'tables' || path[1] !== 'rename' ||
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
  await runIdempotentMutation(context, async (mutationContext) => {
    const { options, signal, validateTable, response } = mutationContext;
    const sourceTable = await loadValidatedTable(
      options.catalog,
      source,
      signal,
      validateTable,
    );
    if (compareKeyParts(source.namespace, destination.namespace) !== 0) {
      const destinationLocation = await loadNamespaceLocation(
        options.catalog,
        options.catalog.warehouse,
        destination.namespace,
        signal,
      );
      if (!await isLocationWithin(
        destinationLocation,
        sourceTable.metadata.location,
        true,
      )) {
        throw new HttpError(
          409,
          'Table location is outside the destination namespace',
        );
      }
    }
    const lockKey = options.catalog.listTableLocations
      ? await tableLocationLockKey(
        options.catalog.warehouse,
        sourceTable.metadata.location,
      )
      : undefined;
    await withCatalogLocationLock(options.catalog, signal, async () => {
      await loadValidatedTable(
        options.catalog,
        source,
        signal,
        validateTable,
      );
      await options.catalog.renameTable(source, destination, { signal });
    }, options.catalogLocationLock, lockKey);
    empty(response);
  });
  return true;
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
