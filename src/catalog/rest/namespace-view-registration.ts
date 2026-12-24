import type { Namespace } from 'iceberg-typescript/catalog-sql';
import {
  HttpError,
  readJsonObject,
  requiredString,
} from '../../shared/http-utils.js';
import {
  assertLocationWithin,
  assertSafeIdentifier,
  resolveTableLocation,
} from '../locations.js';
import type { NamespaceRouteContext } from './context.js';
import { assertAddressableName, identifier } from './route-utils.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  assertViewLocation,
  namespaceLocation,
  publishView,
  requireCatalogViews,
} from './view-security.js';
import { readViewMetadata, sendView } from './view-response.js';

export async function registerView(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<void> {
  const catalog = requireCatalogViews(context.options.catalog);
  await context.authorize('write', { kind: 'namespace', namespace });
  const body = await readJsonObject(
    context.request,
    context.maximumBytes,
    'Expected a view registration request',
    true,
    context.signal,
  );
  if (body.overwrite === true) {
    throw new HttpError(406, 'View registration overwrite is not supported');
  }
  const id = identifier(namespace, body.name);
  assertSafeIdentifier(id);
  assertAddressableName(id.namespace, id.name);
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
    const registered = await publishView(
      mutationContext,
      catalog,
      id,
      metadata.location,
      namespaceRoot,
      async () => await catalog.registerView(
        id,
        metadataLocation,
        { signal: mutationContext.signal },
      ),
      metadataLocation,
    );
    sendView(mutationContext, 200, registered);
  });
}
