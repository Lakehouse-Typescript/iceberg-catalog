import type { Namespace } from 'iceberg-typescript/sql';
import type {
  LocalFunctionResponse,
} from 'iceberg-typescript/catalog-metadata';
import { HttpError, sendJson } from '../../shared/http-utils.js';
import { canAuthorize } from '../access-control.js';
import { catalogFunctions } from '../function-capability.js';
import type { NamespaceRouteContext } from './context.js';
import {
  decodeSegment,
  identifier,
  identifierKey,
  noSuchResource,
} from './route-utils.js';
import { assertSafeIdentifier } from '../locations.js';
import {
  catalogPageContext,
  isTableIdentifier,
  paginated,
} from './pagination.js';

export async function namespaceFunctionsRoute(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<boolean> {
  const { path, request, options } = context;
  if (path[2] !== 'functions') {
    return false;
  }
  const functions = catalogFunctions(options.catalog);
  if (!functions) {
    return false;
  }
  if (path.length === 3 && request.method === 'GET') {
    await listNamespaceFunctions(context, namespace, functions);
    return true;
  }
  if (path.length === 4 && request.method === 'GET') {
    const name = path[3];
    if (name === undefined) {
      throw new HttpError(404, 'Route not found', 'NotFoundException');
    }
    await loadNamespaceFunction(
      context,
      namespace,
      decodeSegment(name),
      functions,
    );
    return true;
  }
  return false;
}

async function listNamespaceFunctions(
  context: NamespaceRouteContext,
  namespace: Namespace,
  functions: NonNullable<ReturnType<typeof catalogFunctions>>,
): Promise<void> {
  const { options, pageSnapshots, url, signal, authorize, response } = context;
  await authorize('read', { kind: 'namespace', namespace });
  const listFunctionsPage = functions.listFunctionsPage?.bind(functions);
  const page = await paginated(
    pageSnapshots,
    url,
    async () => {
      signal.throwIfAborted();
      try {
        return await functions.listFunctions(namespace, { signal });
      } catch (error) {
        noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
      }
    },
    catalogPageContext(
      options.catalog,
      `functions:${JSON.stringify(namespace)}`,
    ),
    isTableIdentifier,
    identifierKey,
    {
      isAllowed: (functionId) => canAuthorize(authorize, {
        kind: 'function',
        identifier: functionId,
      }),
      onEmpty: () => Promise.resolve(),
    },
    listFunctionsPage
      ? async (pageRequest) => {
          try {
            signal.throwIfAborted();
            return await listFunctionsPage(namespace, {
              ...pageRequest,
              signal,
            });
          } catch (error) {
            noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
          }
        }
      : undefined,
    context.options.limits?.rest,
  );
  signal.throwIfAborted();
  sendJson(response, 200, {
    identifiers: page.values.map(({ namespace: parts, name }) => [
      ...parts,
      name,
    ]),
    'next-page-token': page.nextPageToken,
  });
}

async function loadNamespaceFunction(
  context: NamespaceRouteContext,
  namespace: Namespace,
  name: string,
  functions: NonNullable<ReturnType<typeof catalogFunctions>>,
): Promise<void> {
  const { authorize, response, signal } = context;
  const functionId = identifier(namespace, name);
  assertSafeIdentifier(functionId);
  await authorize('read', { kind: 'function', identifier: functionId });
  let loaded: LocalFunctionResponse;
  try {
    loaded = await functions.loadFunction(functionId, { signal });
  } catch (error) {
    noSuchResource(error, 'NoSuchFunctionException', 'Function');
  }
  signal.throwIfAborted();
  sendJson(response, 200, {
    metadata: loaded.metadata,
    'metadata-location': loaded.metadataLocation,
  }, true);
}
