import type { Namespace } from 'iceberg-typescript/catalog-sql';
import type { NamespaceRouteContext } from './context.js';
import { HttpError, readBody } from '../../shared/http-utils.js';
import { authorizeReadOrWrite } from '../access-control.js';
import { identifierFromPath } from './route-utils.js';
import {
  forwardServerRestRequest,
  sendServerRestResponse,
} from './server-rest-bridge.js';

export async function namespaceStorageSigningRoute(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<boolean> {
  const { path, request, options } = context;
  if (
    !options.signStorageRequest || request.method !== 'POST' ||
    path.length !== 5 || path[2] !== 'tables' || path[4] !== 'sign'
  ) {
    return false;
  }
  const id = identifierFromPath(namespace, path[3]);
  if (!await authorizeReadOrWrite(context.authorize, id)) {
    throw new HttpError(403, 'Not authorized to sign table requests');
  }
  const body = await readBody(request, context.maximumBytes, context.signal);
  await sendServerRestResponse(
    context,
    await forwardServerRestRequest(context, body),
  );
  return true;
}
