import {
  assertSafeNamespace,
} from '../locations.js';
import { HttpError } from '../../shared/http-utils.js';
import type { NamespaceRouteContext } from './context.js';
import { namespaceChildRoutes } from './namespace-child-routes.js';
import {
  namespaceCollectionRoute,
} from './namespace-collection.js';
import {
  namespaceDetailRoute,
  namespacePropertiesRoute,
} from './namespace-detail.js';
import { namespaceSegment } from './route-utils.js';

export async function namespaceRoute(
  context: NamespaceRouteContext,
): Promise<void> {
  const { path, request } = context;
  const method = request.method ?? 'GET';
  if (path.length === 1 && path[0] === 'namespaces' &&
    (method === 'GET' || method === 'POST') &&
    await namespaceCollectionRoute(context)) {
    return;
  }
  const namespace = namespaceFromPath(context);
  if (path.length === 2 &&
    (method === 'GET' || method === 'HEAD' || method === 'DELETE') &&
    await namespaceDetailRoute(context, namespace)) {
    return;
  }
  if (path.length === 3 && path[2] === 'properties' && method === 'POST' &&
    await namespacePropertiesRoute(context, namespace)) {
    return;
  }
  if (await namespaceChildRoutes(context, namespace)) {
    return;
  }
  throw new HttpError(404, 'Route not found', 'NotFoundException');
}

function namespaceFromPath(
  context: NamespaceRouteContext,
): string[] {
  const { path } = context;
  if (path.length < 2 || path[0] !== 'namespaces') {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  const namespacePath = path[1];
  if (namespacePath === undefined) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  const namespace = namespaceSegment(namespacePath);
  assertSafeNamespace(namespace);
  return namespace;
}
