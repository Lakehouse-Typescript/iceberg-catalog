import type { Namespace } from 'iceberg-typescript/sql';
import {
  HttpError,
  readJson,
  requiredString,
} from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import {
  assertLocationWithin,
  assertSafeIdentifier,
  resolveTableLocation,
} from '../locations.js';
import {
  assertNoOverlappingTable,
  cacheCatalogViewStorageLocations,
} from '../security.js';
import { catalogViews } from '../view-capability.js';
import type { NamespaceRouteContext } from './context.js';
import { identifier } from './route-utils.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  assertIdentifierVacant,
  assertViewLocation,
  namespaceLocation,
  validatePublishedView,
  withViewLocationLock,
} from './view-security.js';
import { readViewMetadata, sendView } from './view-response.js';

export async function registerView(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<void> {
  const catalog = catalogViews(context.options.catalog);
  if (!catalog) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  await context.authorize('write', { kind: 'namespace', namespace });
  const body = await readJson(
    context.request,
    context.maximumBytes,
    true,
    context.signal,
  );
  if (!isRecord(body)) {
    throw new HttpError(400, 'Expected a view registration request');
  }
  if (body.overwrite === true) {
    throw new HttpError(406, 'View registration overwrite is not supported');
  }
  const id = identifier(namespace, body.name);
  assertSafeIdentifier(id);
  await context.authorize('write', { kind: 'view', identifier: id });
  const requestedMetadataLocation = requiredString(
    body['metadata-location'],
    'metadata-location',
  );
  const metadataLocation = resolveTableLocation(
    context.options.catalog.warehouse,
    requestedMetadataLocation,
  );
  await runIdempotentMutation(context, async (mutationContext) => {
    const namespaceRoot = await namespaceLocation(
      mutationContext,
      namespace,
    );
    await assertLocationWithin(
      mutationContext.options.catalog.warehouse,
      metadataLocation,
      true,
      'View metadata locations must be inside the configured warehouse',
    );
    await assertLocationWithin(
      namespaceRoot,
      metadataLocation,
      true,
      'View metadata locations must be inside their namespace location',
    );
    const metadata = await readViewMetadata(mutationContext, metadataLocation);
    await assertViewLocation(mutationContext, namespaceRoot, metadata.location);
    const registered = await withViewLocationLock(
      mutationContext,
      metadata.location,
      async () => {
        await assertIdentifierVacant(mutationContext, catalog, id);
        await assertNoOverlappingTable(
          mutationContext.options.catalog,
          id,
          metadata.location,
          mutationContext.signal,
        );
        await assertNoOverlappingTable(
          mutationContext.options.catalog,
          id,
          metadataLocation,
          mutationContext.signal,
        );
        mutationContext.signal.throwIfAborted();
        const result = await catalog.registerView(id, metadataLocation, {
          signal: mutationContext.signal,
        });
        await validatePublishedView(
          mutationContext,
          catalog,
          id,
          result,
          namespaceRoot,
        );
        cacheCatalogViewStorageLocations(
          mutationContext.options.catalog,
          id,
          result,
        );
        return result;
      },
    );
    sendView(mutationContext, 200, registered);
  });
}
