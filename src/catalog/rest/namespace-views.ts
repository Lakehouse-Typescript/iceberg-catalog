import type { Namespace, TableIdentifier } from 'iceberg-typescript/sql';
import {
  HttpError,
  readJson,
  sendJson,
} from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import { canAuthorize } from '../access-control.js';
import {
  assertSafeIdentifier,
  resolveTableLocation,
  tableLocationLockKey,
} from '../locations.js';
import {
  assertNoOverlappingTable,
  cacheCatalogViewStorageLocations,
  forgetCatalogViewStorageLocations,
  moveCatalogViewStorageLocations,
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
import {
  catalogPageContext,
  isTableIdentifier,
  paginated,
} from './pagination.js';
import { runIdempotentMutation } from './idempotency.js';
import { registerView } from './namespace-view-registration.js';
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
  assertViewStorageLocations,
  loadViewHandle,
  namespaceLocation,
  sameIdentifier,
  sameNamespace,
  validatePublishedView,
  withViewLocationLock,
} from './view-security.js';
import { sendView } from './view-response.js';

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
    const view = await loadViewHandle(
      catalog,
      source,
      mutationContext.signal,
    );
    if (sameIdentifier(source, destination)) {
      empty(mutationContext.response);
      return;
    }
    await assertViewStorageLocations(mutationContext, view);
    const destinationNamespaceLocation = await namespaceLocation(
      mutationContext,
      destination.namespace,
    );
    if (!sameNamespace(source.namespace, destination.namespace)) {
      await assertViewLocations(
        mutationContext,
        destinationNamespaceLocation,
        view,
      );
    }
    const lockKey = await tableLocationLockKey(
      mutationContext.options.catalog.warehouse,
      view.metadata.location,
    );
    await withCatalogLocationLock(
      mutationContext.options.catalog,
      mutationContext.signal,
      async () => {
        mutationContext.signal.throwIfAborted();
        await catalog.renameView(source, destination, {
          signal: mutationContext.signal,
        });
        await mutationContext.authorize.renameResourceGrants?.(
          { type: 'view', identifier: source },
          { type: 'view', identifier: destination },
        );
        moveCatalogViewStorageLocations(
          mutationContext.options.catalog,
          source,
          destination,
        );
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
        return await catalog.listViews(namespace, { signal });
      } catch (error) {
        noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
      }
    },
    catalogPageContext(
      options.catalog,
      `views:${JSON.stringify(namespace)}`,
    ),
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
    options.limits?.rest,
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
        const view = await catalog.createView(id, definition, {
          signal: mutationContext.signal,
        });
        await validatePublishedView(
          mutationContext,
          catalog,
          id,
          view,
          namespaceRoot,
        );
        cacheCatalogViewStorageLocations(
          mutationContext.options.catalog,
          id,
          view,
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
  await assertViewStorageLocations(context, view);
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
  await context.authorize('read', { kind: 'view', identifier: id });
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
    await assertViewStorageLocations(mutationContext, base);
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
    if (metadata.location !== base.metadata.location) {
      await assertViewLocation(
        mutationContext,
        namespaceRoot,
        metadata.location,
      );
    }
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
        }, { signal: mutationContext.signal });
        await assertViewStorageLocations(mutationContext, result);
        cacheCatalogViewStorageLocations(
          mutationContext.options.catalog,
          id,
          result,
        );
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
    const { options, signal, response } = mutationContext;
    const softDelete = options.catalog.softDeleteTabular;
    const retentionMs = options.softDelete === false
      ? undefined
      : options.softDelete?.retentionMs;
    if (
      retentionMs !== undefined &&
      (softDelete !== undefined || options.softDelete !== undefined)
    ) {
      if (!softDelete) {
        throw new HttpError(
          406,
          'This catalog backend does not support recoverable view deletion',
          'UnsupportedOperationException',
        );
      }
      const view = await catalog.loadView(id, { signal });
      const expiresAt = Date.now() + retentionMs;
      if (!Number.isSafeInteger(expiresAt)) {
        throw new HttpError(400, 'Invalid deletion expiry');
      }
      signal.throwIfAborted();
      const deleted = await softDelete.call(
        options.catalog,
        id,
        'view',
        expiresAt,
        undefined,
        view.metadata.location,
      );
      if (!deleted) {
        throw new HttpError(404, 'View not found', 'NoSuchViewException');
      }
      await mutationContext.authorize.removeResourceGrants?.({
        type: 'view',
        identifier: id,
      });
      signal.throwIfAborted();
      forgetCatalogViewStorageLocations(options.catalog, id);
      empty(response);
      return;
    }

    signal.throwIfAborted();
    if (!await catalog.dropView(id, { signal })) {
      throw new HttpError(404, 'View not found', 'NoSuchViewException');
    }
    await mutationContext.authorize.removeResourceGrants?.({
      type: 'view',
      identifier: id,
    });
    forgetCatalogViewStorageLocations(
      options.catalog,
      id,
    );
    empty(response);
  });
}

