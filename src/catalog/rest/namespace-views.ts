import type { Namespace, TableIdentifier } from 'iceberg-typescript/sql';
import {
  HttpError,
  readJson,
  requiredString,
  sendJson,
} from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import { canAuthorize } from '../access-control.js';
import {
  assertLocationWithin,
  assertSafeIdentifier,
  resolveTableLocation,
  tableLocationLockKey,
} from '../locations.js';
import {
  assertNoOverlappingTable,
  withCatalogLocationLock,
} from '../security.js';
import { catalogViews } from '../view-capability.js';
import type { NamespaceRouteContext } from './context.js';
import {
  bodyIdentifier,
  decodeSegment,
  empty,
  identifier,
  identifierKey,
  noSuchResource,
} from './route-utils.js';
import { isTableIdentifier, paginated } from './pagination.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  applyViewCommit,
  viewDefinition,
  viewRequirements,
  viewUpdates,
} from './view-commit.js';
import {
  assertIdentifierVacant,
  assertViewLocation,
  assertViewLocations,
  loadViewHandle,
  namespaceLocation,
  sameIdentifier,
  sameNamespace,
  validatePublishedView,
  withViewLocationLock,
} from './view-security.js';
import { readViewMetadata, sendView } from './view-response.js';

export async function namespaceViewsRoute(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<boolean> {
  const { path, request } = context;
  if (!catalogViews(context.options.catalog)) {
    return false;
  }
  if (path.length === 3 && path[2] === 'views') {
    if (request.method === 'GET') {
      await listViews(context, namespace);
      return true;
    }
    if (request.method === 'POST') {
      await createView(context, namespace);
      return true;
    }
  }
  if (path.length === 3 && path[2] === 'register-view' &&
    request.method === 'POST') {
    await registerView(context, namespace);
    return true;
  }
  if (path.length === 4 && path[2] === 'views') {
    const name = path[3];
    if (name === undefined) {
      throw new HttpError(404, 'Route not found', 'NotFoundException');
    }
    const id = identifier(namespace, decodeSegment(name));
    assertSafeIdentifier(id);
    switch (request.method) {
      case 'GET':
      case 'HEAD':
        await loadView(context, id);
        return true;
      case 'POST':
        await commitView(context, id);
        return true;
      case 'DELETE':
        await dropView(context, id);
        return true;
    }
  }
  return false;
}

export async function renameViewRoute(
  context: NamespaceRouteContext,
): Promise<boolean> {
  const { path, request } = context;
  const catalog = catalogViews(context.options.catalog);
  if (
    !catalog || path.length !== 2 || path[0] !== 'views' ||
    path[1] !== 'rename' || request.method !== 'POST'
  ) {
    return false;
  }
  const body = await readJson(
    request,
    context.maximumBytes,
    true,
    context.signal,
  );
  if (!isRecord(body)) {
    throw new HttpError(400, 'Expected a view rename request');
  }
  const source = bodyIdentifier(body.source, 'source');
  const destination = bodyIdentifier(body.destination, 'destination');
  assertSafeIdentifier(source);
  assertSafeIdentifier(destination);
  await context.authorize('write', {
    kind: 'namespace',
    namespace: source.namespace,
  });
  if (!sameNamespace(source.namespace, destination.namespace)) {
    await context.authorize('write', {
      kind: 'namespace',
      namespace: destination.namespace,
    });
  }
  await context.authorize('write', { kind: 'view', identifier: source });
  await context.authorize('write', { kind: 'view', identifier: destination });
  await runIdempotentMutation(context, async (mutationContext) => {
    if (sameIdentifier(source, destination)) {
      empty(mutationContext.response);
      return;
    }
    const view = await loadViewHandle(
      catalog,
      source,
      mutationContext.signal,
    );
    const sourceLocation = await namespaceLocation(
      mutationContext,
      source.namespace,
    );
    await assertViewLocations(mutationContext, sourceLocation, view);
    const destinationLocation = await namespaceLocation(
      mutationContext,
      destination.namespace,
    );
    await assertViewLocations(mutationContext, destinationLocation, view);
    const lockKey = await tableLocationLockKey(
      mutationContext.options.catalog.warehouse,
      view.metadata.location,
    );
    await withCatalogLocationLock(
      mutationContext.options.catalog,
      mutationContext.signal,
      async () => {
        mutationContext.signal.throwIfAborted();
        await catalog.renameView(source, destination);
      },
      mutationContext.options.catalogLocationLock,
      lockKey,
    );
    empty(mutationContext.response);
  });
  return true;
}

async function listViews(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<void> {
  const { options, pageSnapshots, url, signal, authorize, response } = context;
  const catalog = catalogViews(options.catalog);
  if (!catalog) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  await authorize('read', { kind: 'namespace', namespace });
  const listViewsPage = catalog.listViewsPage?.bind(catalog);
  const page = await paginated(
    pageSnapshots,
    url,
    async () => {
      try {
        signal.throwIfAborted();
        return await catalog.listViews(namespace);
      } catch (error) {
        noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
      }
    },
    `views:${JSON.stringify(namespace)}`,
    isTableIdentifier,
    identifierKey,
    {
      isAllowed: (view) => canAuthorize(authorize, {
        kind: 'view',
        identifier: view,
      }),
      onEmpty: () => Promise.resolve(),
    },
    listViewsPage
      ? async (pageRequest) => {
          try {
            signal.throwIfAborted();
            return await listViewsPage(namespace, {
              ...pageRequest,
              signal,
            });
          } catch (error) {
            noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
          }
        }
      : undefined,
  );
  sendJson(response, 200, {
    identifiers: page.values,
    'next-page-token': page.nextPageToken,
  });
}

async function createView(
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
    throw new HttpError(400, 'Expected a view creation request');
  }
  const id = identifier(namespace, body.name);
  assertSafeIdentifier(id);
  await context.authorize('write', { kind: 'view', identifier: id });
  const baseDefinition = viewDefinition(body);
  await runIdempotentMutation(context, async (mutationContext) => {
    const definition = structuredClone(baseDefinition);
    const namespaceRoot = await namespaceLocation(mutationContext, namespace);
    const requestedLocation = definition.location ?? `view-${id.name}`;
    const location = resolveTableLocation(namespaceRoot, requestedLocation);
    await assertViewLocation(mutationContext, namespaceRoot, location);
    definition.location = location;
    const created = await withViewLocationLock(
      mutationContext,
      location,
      async () => {
        await assertIdentifierVacant(mutationContext, catalog, id);
        await assertNoOverlappingTable(
          mutationContext.options.catalog,
          id,
          location,
          mutationContext.signal,
        );
        mutationContext.signal.throwIfAborted();
        const view = await catalog.createView(id, definition);
        await validatePublishedView(
          mutationContext,
          catalog,
          id,
          view,
          namespaceRoot,
        );
        return view;
      },
    );
    sendView(mutationContext, 200, created);
  });
}

async function loadView(
  context: NamespaceRouteContext,
  id: TableIdentifier,
): Promise<void> {
  const catalog = catalogViews(context.options.catalog);
  if (!catalog) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  await context.authorize('read', { kind: 'view', identifier: id });
  const view = await loadViewHandle(catalog, id, context.signal);
  const namespaceRoot = await namespaceLocation(context, id.namespace);
  await assertViewLocations(context, namespaceRoot, view);
  if (context.request.method === 'HEAD') {
    empty(context.response);
    return;
  }
  sendView(context, 200, view);
}

async function commitView(
  context: NamespaceRouteContext,
  id: TableIdentifier,
): Promise<void> {
  const catalog = catalogViews(context.options.catalog);
  if (!catalog) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  await context.authorize('write', { kind: 'view', identifier: id });
  const body = await readJson(
    context.request,
    context.maximumBytes,
    true,
    context.signal,
  );
  if (!isRecord(body)) {
    throw new HttpError(400, 'Expected a view commit request');
  }
  const requirements = viewRequirements(body.requirements);
  const updates = viewUpdates(body.updates);
  await runIdempotentMutation(context, async (mutationContext) => {
    const base = await loadViewHandle(catalog, id, mutationContext.signal);
    const namespaceRoot = await namespaceLocation(
      mutationContext,
      id.namespace,
    );
    await assertViewLocations(mutationContext, namespaceRoot, base);
    await assertNoOverlappingTable(
      mutationContext.options.catalog,
      id,
      base.metadataLocation,
      mutationContext.signal,
      { allowSameView: true },
    );
    const normalizedUpdates = updates.map((update) =>
      update.action === 'set-location'
        ? {
            ...update,
            location: resolveTableLocation(namespaceRoot, update.location),
          }
        : update,
    );
    const metadata = applyViewCommit(
      base.metadata,
      requirements,
      normalizedUpdates,
    );
    if (metadata === base.metadata) {
      sendView(mutationContext, 200, base);
      return;
    }
    await assertViewLocation(mutationContext, namespaceRoot, metadata.location);
    const committed = await withViewLocationLock(
      mutationContext,
      metadata.location,
      async () => {
        await assertNoOverlappingTable(
          mutationContext.options.catalog,
          id,
          metadata.location,
          mutationContext.signal,
          { allowSameView: true },
        );
        mutationContext.signal.throwIfAborted();
        const result = await catalog.commitViewMetadata({
          identifier: id,
          expectedMetadataLocation: base.metadataLocation,
          metadata,
        });
        await assertViewLocations(mutationContext, namespaceRoot, result);
        return result;
      },
    );
    sendView(mutationContext, 200, committed);
  });
}

async function dropView(
  context: NamespaceRouteContext,
  id: TableIdentifier,
): Promise<void> {
  const catalog = catalogViews(context.options.catalog);
  if (!catalog) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  await context.authorize('write', { kind: 'view', identifier: id });
  await runIdempotentMutation(context, async (mutationContext) => {
    mutationContext.signal.throwIfAborted();
    if (!await catalog.dropView(id)) {
      throw new HttpError(404, 'View not found', 'NoSuchViewException');
    }
    empty(mutationContext.response);
  });
}

async function registerView(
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
        const result = await catalog.registerView(id, metadataLocation);
        await validatePublishedView(
          mutationContext,
          catalog,
          id,
          result,
          namespaceRoot,
        );
        return result;
      },
    );
    sendView(mutationContext, 200, registered);
  });
}

