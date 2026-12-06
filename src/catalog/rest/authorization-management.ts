import { createIcebergRestManagementHandler } from
  'iceberg-typescript/server';
import type { IcebergRestManagementAuthorizationContext } from
  'iceberg-typescript/server';
import type {
  CatalogPrincipal,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type { CatalogServerRuntimeConfig } from
  '../server/runtime-config.js';
import type { HttpResponseWriter } from '../../shared/http-utils.js';
import { HttpError, readBody } from '../../shared/http-utils.js';
import { httpRequestBodyLimit } from '../request-limits.js';
import { hasSharedBearerAuthorization } from '../auth-policy.js';
import { canAuthorize } from '../access-control.js';
import {
  createServerFetchRequest,
  sendServerRestResponse,
} from './server-rest-bridge.js';
import {
  warehouseManagementActionReference,
} from '../server/warehouse-routing.js';
import {
  catalogServerRuntimeConfig,
} from '../server/runtime-config.js';

const readManagementActions = new Set([
  'project.list',
  'project.read',
  'warehouse.list',
  'warehouse.read',
  'grant.list',
  'role.list',
  'role.read',
  'role.binding.list',
  'audit.list',
]);

interface AuthorizationManagementContext {
  request: import('node:http').IncomingMessage;
  response: HttpResponseWriter;
  url: URL;
  options: IcebergServerOptions;
  runtimeConfig?: CatalogServerRuntimeConfig;
  principal: CatalogPrincipal;
  authorize: ResourceAuthorizer;
  signal: AbortSignal;
  onWarehouseManagementAction?: (reference: string) => void;
}

export async function authorizationManagementRoute(
  context: AuthorizationManagementContext,
): Promise<boolean> {
  const management = context.options.authorizationManagement;
  if (!management || !isAuthorizationRoute(
    context.url.pathname,
    context.request.method ?? 'GET',
  )) {
    return false;
  }
  if (!management.registry || !management.grantStore ||
    !management.catalogRoleStore || !management.auditStore) {
    throw new HttpError(
      503,
      'Catalog authorization management is not configured',
      'ServiceUnavailableException',
    );
  }
  const method = context.request.method ?? 'GET';
  const body = method === 'POST' || method === 'PUT'
    ? await readBody(
      context.request,
      httpRequestBodyLimit(catalogServerRuntimeConfig(
        context.options,
        context.runtimeConfig,
      )),
      context.signal,
    )
    : undefined;
  const request = createServerFetchRequest(context, body);
  const handler = createIcebergRestManagementHandler({
    registry: management.registry,
    grantStore: management.grantStore,
    catalogRoleStore: management.catalogRoleStore,
    auditStore: management.auditStore,
    maxRequestBytes: httpRequestBodyLimit(catalogServerRuntimeConfig(
      context.options,
      context.runtimeConfig,
    )),
    authorize: async (authorization) => {
      if (!await authorizeManagementByCatalogAccess(context, authorization)) {
        return false;
      }
      return management.authorize
        ? await management.authorize({
          ...authorization,
          principal: context.principal,
        })
        : false;
    },
    resolveAuditPrincipal: management.resolveAuditPrincipal ??
      (() => ({ id: context.principal.subject })),
  });
  const result = await handler(toUpstreamManagementRequest(request));
  const changedWarehouse = warehouseManagementActionReference(
    context.request,
  );
  if (result.ok && changedWarehouse) {
    context.onWarehouseManagementAction?.(changedWarehouse);
  }
  await sendServerRestResponse(context, result);
  return true;
}

function isAuthorizationRoute(pathname: string, method: string): boolean {
  const parts = pathname.split('/').filter(Boolean);
  if (parts[0] !== 'management' || parts[1] !== 'v1') {
    return false;
  }
  switch (parts[2]) {
    case 'audit-events':
      return parts.length === 3 && method === 'GET';
    case 'project':
      return isProjectAuthorizationRoute(parts, method);
    case 'warehouse':
      return isWarehouseAuthorizationRoute(parts, method);
    case 'catalog':
      return isCatalogAuthorizationRoute(parts, method);
    default:
      return false;
  }
}

function isProjectAuthorizationRoute(
  parts: readonly string[],
  method: string,
): boolean {
  if (parts.length === 3) {
    return methodIs(method, 'GET', 'POST');
  }
  if (parts.length === 4) {
    return method === 'GET';
  }
  if (parts.length !== 5) {
    return false;
  }
  if (parts[4] === 'rename') {
    return method === 'POST';
  }
  return parts[4] === 'warehouse' && methodIs(method, 'GET', 'POST');
}

function isWarehouseAuthorizationRoute(
  parts: readonly string[],
  method: string,
): boolean {
  if (parts.length === 3) {
    return methodIs(method, 'GET', 'POST');
  }
  if (parts.length === 4) {
    return method === 'GET';
  }
  return parts.length === 5 && isWarehouseAction(parts[4]) &&
    method === 'POST';
}

function isWarehouseAction(value: string | undefined): boolean {
  return value === 'rename' || value === 'activate' || value === 'deactivate';
}

function isCatalogAuthorizationRoute(
  parts: readonly string[],
  method: string,
): boolean {
  if (!parts[3]) {
    return false;
  }
  if (parts[4] === 'audit-events') {
    return parts.length === 5 && method === 'GET';
  }
  if (parts[4] === 'grants') {
    return parts.length === 5 && methodIs(method, 'GET', 'POST');
  }
  if (parts[4] !== 'roles') {
    return false;
  }
  if (parts.length === 5) {
    return methodIs(method, 'GET', 'POST');
  }
  if (parts.length === 6) {
    return methodIs(method, 'GET', 'PUT', 'DELETE');
  }
  if (parts.length === 7) {
    return parts[6] === 'bindings' &&
      methodIs(method, 'GET', 'POST');
  }
  return parts.length === 8 && parts[6] === 'bindings' &&
    method === 'DELETE';
}

function toUpstreamManagementRequest(request: Request): Request {
  const url = new URL(request.url);
  const parts = url.pathname.split('/').filter(Boolean);
  if (
    parts[0] !== 'management' || parts[1] !== 'v1' ||
    parts[2] !== 'catalog' || parts[4] !== 'audit-events'
  ) {
    return request;
  }
  const catalogId = parts[3];
  if (catalogId === undefined) {
    return request;
  }
  url.pathname = '/management/v1/audit-events';
  url.searchParams.set('catalogId', catalogId);
  return new Request(url, {
    method: request.method,
    headers: request.headers,
    signal: request.signal,
  });
}

function methodIs(method: string, ...allowed: string[]): boolean {
  return allowed.includes(method);
}

async function authorizeManagementByCatalogAccess(
  context: AuthorizationManagementContext,
  authorization: IcebergRestManagementAuthorizationContext,
): Promise<boolean> {
  if (
    authorization.catalogId !== undefined &&
    authorization.catalogId !== context.options.catalog.name
  ) {
    return false;
  }
  if (
    !context.options.authorize &&
    !hasSharedBearerAuthorization(context.options.authenticate)
  ) {
    return true;
  }
  const action = readManagementActions.has(authorization.action)
    ? 'read'
    : 'write';
  return await canAuthorize(context.authorize, { kind: 'catalog' }, action);
}
