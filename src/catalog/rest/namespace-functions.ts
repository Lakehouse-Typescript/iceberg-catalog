import type { Namespace, TableIdentifier } from 'iceberg-typescript/sql';
import type {
  LocalFunctionResponse,
} from 'iceberg-typescript/catalog-metadata';
import { sendJson } from '../../shared/http-utils.js';
import { catalogFunctions } from '../function-capability.js';
import type { NamespaceRouteContext } from './context.js';
import {
  identifierFromPath,
  nextPageTokenProperty,
  noSuchResource,
} from './route-utils.js';
import { namespaceResourcePage } from './namespace-listing.js';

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
    await loadNamespaceFunction(
      context,
      identifierFromPath(namespace, path[3]),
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
  const { signal, authorize, response } = context;
  await authorize('read', { kind: 'namespace', namespace });
  const listFunctionsPage = functions.listFunctionsPage?.bind(functions);
  const page = await namespaceResourcePage({
    context,
    namespace,
    listing: 'functions',
    resourceKind: 'function',
    loadValues: async () => {
      signal.throwIfAborted();
      return await functions.listFunctions(namespace, { signal });
    },
    loadPage: listFunctionsPage
      ? async (pageRequest) => {
          signal.throwIfAborted();
          return await listFunctionsPage(namespace, {
            ...pageRequest,
            signal,
          });
        }
      : undefined,
  });
  signal.throwIfAborted();
  sendJson(response, 200, {
    identifiers: page.values.map(({ namespace: parts, name }) => [
      ...parts,
      name,
    ]),
    ...nextPageTokenProperty(page.nextPageToken),
  });
}

async function loadNamespaceFunction(
  context: NamespaceRouteContext,
  functionId: TableIdentifier,
  functions: NonNullable<ReturnType<typeof catalogFunctions>>,
): Promise<void> {
  const { authorize, response, signal } = context;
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
