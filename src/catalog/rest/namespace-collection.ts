import { canAuthorize, hasResourceAuthorization } from '../access-control.js';
import {
  assertLocationWithin,
  assertSafeNamespace,
  namespaceLocationFor,
  namespaceLocationNeedsStoredOverride,
  tableLocationLockKey,
} from '../locations.js';
import {
  readJsonObject,
  sendJson,
  stringMap,
} from '../../shared/http-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  assertNamespaceLocationAvailable,
  withCatalogLocationLock,
} from '../security.js';
import {
  catalogPageContext,
  isNamespace,
  paginated,
} from './pagination.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  catalogServerRuntimeConfig,
} from '../server/runtime-config.js';
import {
  assertAddressableName,
  namespaceBody,
  namespaceQuery,
  noSuchResource,
} from './route-utils.js';

export async function namespaceCollectionRoute(
  context: NamespaceRouteContext,
): Promise<boolean> {
  const { path, request } = context;
  if (path.length !== 1 || path[0] !== 'namespaces') {
    return false;
  }
  if (request.method === 'GET') {
    await listNamespaces(context);
    return true;
  }
  if (request.method === 'POST') {
    await createNamespace(context);
    return true;
  }
  return false;
}

async function listNamespaces(context: NamespaceRouteContext): Promise<void> {
  const { options, pageSnapshots, url, signal, authorize, response } = context;
  const parent = namespaceQuery(url.searchParams.get('parent'));
  const authorizeResources = hasResourceAuthorization(options);
  if (parent.length && authorizeResources) {
    await authorize('read', { kind: 'namespace', namespace: parent });
  }
  const listNamespacesPage = options.catalog.listNamespacesPage?.bind(
    options.catalog,
  );
  const page = await paginated(
    pageSnapshots,
    url,
    async () => {
      try {
        return await options.catalog.listNamespaces(parent, { signal });
      } catch (error) {
        if (parent.length) {
          noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
        }
        throw error;
      }
    },
    catalogPageContext(
      options.catalog,
      `namespaces:${JSON.stringify(parent)}`,
    ),
    isNamespace,
    (namespace) => namespace,
    authorizeResources
      ? {
          isAllowed: (namespace) => canAuthorize(authorize, {
            kind: 'namespace',
            namespace,
          }),
          onEmpty: () => parent.length
            ? Promise.resolve()
            : authorize('read', { kind: 'catalog' }),
        }
      : undefined,
    listNamespacesPage
      ? async (pageRequest) => {
          try {
            return await listNamespacesPage(parent, {
              ...pageRequest,
              signal,
            });
          } catch (error) {
            if (parent.length) {
              noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
            }
            throw error;
          }
        }
      : undefined,
    catalogServerRuntimeConfig(options, context.runtimeConfig).rest,
  );
  sendJson(response, 200, {
    namespaces: page.values,
    'next-page-token': page.nextPageToken,
  });
}

async function createNamespace(context: NamespaceRouteContext): Promise<void> {
  const { request, options, maximumBytes, signal, authorize } = context;
  const body = await readJsonObject(
    request,
    maximumBytes,
    'Expected a namespace request object',
    true,
    signal,
  );
  const namespace = namespaceBody(body.namespace);
  assertSafeNamespace(namespace);
  assertAddressableName(namespace);
  if (hasResourceAuthorization(options)) {
    await authorize('write', { kind: 'namespace', namespace });
  }
  const properties = stringMap(body.properties);
  const location = properties.location ?? namespaceLocationFor(
    options.catalog.warehouse,
    namespace,
  );
  const createProperties = properties.location === undefined &&
      namespaceLocationNeedsStoredOverride(
        options.catalog.warehouse,
        namespace,
      )
    ? { ...properties, location }
    : properties;
  if (properties.location !== undefined) {
    await assertLocationWithin(options.catalog.warehouse, location, true);
  }
  await runIdempotentMutation(context, async (mutationContext) => {
    const {
      options: mutationOptions,
      response: mutationResponse,
      signal: mutationSignal,
    } = mutationContext;
    const lockKey = await tableLocationLockKey(
      mutationOptions.catalog.warehouse,
      location,
    );
    await withCatalogLocationLock(
      mutationOptions.catalog,
      mutationSignal,
      async () => {
        await assertNamespaceLocationAvailable(
          mutationOptions.catalog,
          namespace,
          location,
          properties.location === undefined,
          mutationSignal,
        );
        await mutationOptions.catalog.createNamespace(
          namespace,
          createProperties,
          { signal: mutationSignal },
        );
        sendJson(mutationResponse, 200, {
          namespace,
          properties: {
            ...createProperties,
            location: createProperties.location ?? location,
          },
        });
      },
      mutationOptions.catalogLocationLock,
      lockKey,
    );
  });
}
