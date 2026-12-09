import type {
  Namespace,
  NamespacePropertyResult,
} from 'iceberg-typescript/catalog-sql';
import {
  HttpError,
  getIcebergErrorCode,
  readJsonObject,
  requiredString,
  sendJson,
  stringMap,
} from '../../shared/http-utils.js';
import { isUnknownArray } from '../../shared/value-utils.js';
import {
  assertLocationWithin,
  isLocationWithin,
  namespaceLocationFor,
  namespaceLocationNeedsStoredOverride,
  tableLocationLockRequests,
} from '../locations.js';
import {
  assertNamespaceLocationAvailable,
  withCatalogLocationLockRequests,
} from '../security.js';
import { empty, noSuchResource } from './route-utils.js';
import type { NamespaceRouteContext } from './context.js';
import { runIdempotentMutation } from './idempotency.js';

export async function namespaceDetailRoute(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<boolean> {
  if (context.path.length !== 2) {
    return false;
  }
  if (context.request.method === 'GET' || context.request.method === 'HEAD') {
    await getNamespace(context, namespace);
    return true;
  }
  if (context.request.method === 'DELETE') {
    await deleteNamespace(context, namespace);
    return true;
  }
  return false;
}

export async function namespacePropertiesRoute(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<boolean> {
  const { path, request } = context;
  if (path.length !== 3 || path[2] !== 'properties' ||
    request.method !== 'POST') {
    return false;
  }
  await updateNamespaceProperties(context, namespace);
  return true;
}

async function getNamespace(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<void> {
  const { request, response, options, signal, authorize } = context;
  await authorize('read', { kind: 'namespace', namespace });
  let properties: Record<string, string>;
  try {
    properties = await options.catalog.loadNamespace(namespace, { signal });
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  if (request.method === 'HEAD') {
    empty(response);
    return;
  }
  sendJson(response, 200, {
    namespace,
    properties: {
      ...properties,
      location: properties.location ??
        namespaceLocationFor(options.catalog.warehouse, namespace),
    },
  });
}

async function deleteNamespace(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<void> {
  const { authorize } = context;
  await authorize('write', { kind: 'namespace', namespace });
  await runIdempotentMutation(context, async (mutationContext) => {
    const { options, response, signal } = mutationContext;
    let dropped: boolean;
    try {
      dropped = await options.catalog.dropNamespace(namespace, { signal });
    } catch (error) {
      if (getIcebergErrorCode(error) === 'NAMESPACE_NOT_EMPTY') {
        throw new HttpError(
          409,
          'Namespace is not empty',
          'NamespaceNotEmptyException',
          'NAMESPACE_NOT_EMPTY',
        );
      }
      throw error;
    }
    if (!dropped) {
      throw new HttpError(
        404,
        'Namespace not found',
        'NoSuchNamespaceException',
      );
    }
    await mutationContext.authorize.removeResourceGrants?.({
      type: 'namespace',
      namespace,
    });
    empty(response);
  });
}

async function updateNamespaceProperties(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<void> {
  const { request, maximumBytes, signal, authorize } =
    context;
  await authorize('write', { kind: 'namespace', namespace });
  const body = await readJsonObject(
    request,
    maximumBytes,
    'Expected a namespace property request',
    true,
    signal,
  );
  const removals = body.removals;
  if (removals !== undefined && !isUnknownArray(removals)) {
    throw new HttpError(400, 'removals must be an array');
  }
  const updates = stringMap(body.updates);
  const removalKeys = (removals ?? []).map((removal) =>
    requiredString(removal, 'removal'));
  if (removalKeys.some((key) => Object.hasOwn(updates, key))) {
    throw new HttpError(
      422,
      'A property cannot be updated and removed in the same request',
      'UnprocessableEntityException',
    );
  }
  await runIdempotentMutation(context, async (mutationContext) => {
    let propertyUpdateResult: NamespacePropertyResult;
    try {
      propertyUpdateResult = await updateNamespacePropertiesSafely(
        mutationContext,
        namespace,
        updates,
        removalKeys,
      );
    } catch (error) {
      noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
    }
    sendJson(mutationContext.response, 200, propertyUpdateResult);
  });
}

async function updateNamespacePropertiesSafely(
  context: NamespaceRouteContext,
  namespace: Namespace,
  updates: Record<string, string>,
  removals: string[],
): Promise<NamespacePropertyResult> {
  const { options, signal } = context;
  const catalog = options.catalog;
  const change = { updates, removals };
  if (!Object.hasOwn(updates, 'location') &&
    !removals.includes('location')) {
    return await catalog.updateNamespaceProperties(namespace, change, {
      signal,
    });
  }

  const initialProperties = await catalog.loadNamespace(namespace, { signal });
  const initialLocation = initialProperties.location ??
    namespaceLocationFor(catalog.warehouse, namespace);
  const requestedProperties = { ...initialProperties, ...updates };
  for (const removal of removals) {
    delete requestedProperties[removal];
  }
  const requestedLocation = requestedProperties.location ??
    namespaceLocationFor(catalog.warehouse, namespace);
  const [initialLockRequests, requestedLockRequests] = await Promise.all([
    tableLocationLockRequests(catalog.warehouse, initialLocation),
    tableLocationLockRequests(catalog.warehouse, requestedLocation),
  ]);
  const lockRequests = [...initialLockRequests, ...requestedLockRequests];
  return await withCatalogLocationLockRequests(
    catalog,
    signal,
    async () => {
      const currentProperties = await catalog.loadNamespace(namespace, {
        signal,
      });
      const currentLocation = currentProperties.location ??
        namespaceLocationFor(catalog.warehouse, namespace);
      if (currentLocation !== initialLocation) {
        throw new HttpError(409, 'Namespace location changed');
      }
      const nextProperties = { ...currentProperties, ...updates };
      for (const removal of removals) {
        delete nextProperties[removal];
      }
      const nextLocation = nextProperties.location ??
        namespaceLocationFor(catalog.warehouse, namespace);
      if (nextLocation !== requestedLocation) {
        throw new HttpError(409, 'Namespace location changed');
      }
      await assertLocationWithin(catalog.warehouse, nextLocation, true);
      await assertNamespaceLocationAvailable(
        catalog,
        namespace,
        nextLocation,
        nextProperties.location === undefined,
        signal,
      );
      const tableIdentifiers = await catalog.listTables(namespace, { signal });
      for (const identifier of tableIdentifiers) {
        const table = await catalog.loadTable(identifier, { signal });
        if (!await isLocationWithin(
          nextLocation,
          table.metadata.location,
          true,
        )) {
          throw new HttpError(
            409,
            'Namespace location cannot exclude an existing table',
          );
        }
      }
      const listViews = catalog.listViews;
      const loadView = catalog.loadView;
      if (listViews && loadView) {
        for (const identifier of await listViews.call(catalog, namespace, {
          signal,
        })) {
          signal.throwIfAborted();
          const view = await loadView.call(catalog, identifier, { signal });
          if (!await isLocationWithin(
            nextLocation,
            view.metadata.location,
            true,
          ) || !await isLocationWithin(
            nextLocation,
            view.metadataLocation,
            true,
          )) {
            throw new HttpError(
              409,
              'Namespace location cannot exclude an existing view',
            );
          }
        }
      }
      const locationResetNeedsStoredOverride =
        removals.includes('location') &&
        namespaceLocationNeedsStoredOverride(catalog.warehouse, namespace);
      const effectiveChange = locationResetNeedsStoredOverride
        ? {
          updates: { ...updates, location: nextLocation },
          removals: removals.filter((key) => key !== 'location'),
        }
        : change;
      return await catalog.updateNamespaceProperties(
        namespace,
        effectiveChange,
        { signal },
      );
    },
    options.catalogLocationLock,
    options.catalogLocationLockSet,
    lockRequests,
  );
}
