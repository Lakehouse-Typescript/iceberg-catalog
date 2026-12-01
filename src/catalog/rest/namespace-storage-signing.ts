import type { Namespace } from 'iceberg-typescript/sql';
import type { NamespaceRouteContext } from './context.js';
import { assertSafeIdentifier } from '../locations.js';
import { HttpError, readBody } from '../../shared/http-utils.js';
import { authorizeReadOrWrite } from '../access-control.js';
import { decodeSegment, identifier } from './route-utils.js';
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
  const tableName = path[3];
  if (tableName === undefined) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  const id = identifier(namespace, decodeSegment(tableName));
  assertSafeIdentifier(id);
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
