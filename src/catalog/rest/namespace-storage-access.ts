import type { Namespace } from 'iceberg-typescript/catalog-sql';
import type { NamespaceRouteContext } from './context.js';
import { identifierFromPath } from './route-utils.js';
import {
  forwardServerRestRequest,
  sendServerRestResponse,
} from './server-rest-bridge.js';

export async function namespaceStorageAccessRoute(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<boolean> {
  const { path, request, options } = context;
  if (request.method !== 'GET') {
    return false;
  }
  const tableLoad = path.length === 4 && path[2] === 'tables';
  const credentialRefresh = path.length === 5 && path[2] === 'tables' &&
    path[4] === 'credentials';
  const shouldForward =
    (tableLoad && (
      options.loadStorageCredentials !== undefined ||
      options.signStorageRequest !== undefined
    )) || (credentialRefresh && options.loadStorageCredentials !== undefined);
  if (!shouldForward) {
    return false;
  }
  const id = identifierFromPath(namespace, path[3]);
  await context.authorize('read', { kind: 'table', identifier: id });
  await sendServerRestResponse(
    context,
    await forwardServerRestRequest(context),
  );
  return true;
}
