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
  if (await namespaceCollectionRoute(context)) {
    return;
  }
  const namespace = namespaceFromPath(context);
  if (await namespaceDetailRoute(context, namespace)) {
    return;
  }
  if (await namespacePropertiesRoute(context, namespace)) {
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
