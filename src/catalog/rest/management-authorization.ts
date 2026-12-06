import type { CatalogManagementAction } from '../management-types.js';
import type { CatalogPrincipal } from '../types.js';
import { HttpError } from '../../shared/http-utils.js';
import type { NamespaceRouteContext } from './context.js';
import { createServerFetchRequest } from './server-rest-bridge.js';

type ManagementAuthorizationContext = Pick<
  NamespaceRouteContext,
  'request' | 'options' | 'authorize' | 'signal'
> & { principal: CatalogPrincipal };

export async function authorizeManagementAction(
  context: ManagementAuthorizationContext,
  action: CatalogManagementAction,
  access: 'read' | 'write',
): Promise<void> {
  await context.authorize(access, { kind: 'catalog' });
  const authorize = context.options.authorizationManagement
    ? context.options.authorizationManagement.authorize
    : undefined;
  if (!authorize || !await authorize({
    request: createServerFetchRequest(context),
    principal: context.principal,
    action,
    warehouseId: context.options.catalog.name,
    catalogId: context.options.catalog.name,
  })) {
    throw new HttpError(
      403,
      'This management action is not allowed',
      'ForbiddenException',
    );
  }
}
