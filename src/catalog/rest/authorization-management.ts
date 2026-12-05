import * as icebergServer from 'iceberg-typescript/server';
import type {
  CatalogAuthorizationAuditStore,
  CatalogAuthorizationManagementOptions,
  CatalogManagementAuthorizationContext,
  CatalogGrantManagementStore,
  CatalogRegistry,
  CatalogRoleStore,
} from '../management-types.js';
import type {
  CatalogPrincipal,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type { HttpResponseWriter } from '../../shared/http-utils.js';
import { HttpError, readBody } from '../../shared/http-utils.js';
import { hasSharedBearerAuthorization } from '../auth-policy.js';
import {
  createServerFetchRequest,
  sendServerRestResponse,
} from './server-rest-bridge.js';
import {
  warehouseManagementActionReference,
} from '../server/warehouse-routing.js';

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
  principal: CatalogPrincipal;
  authorize: ResourceAuthorizer;
  signal: AbortSignal;
  onWarehouseManagementAction?: (reference: string) => void;
}

interface RestManagementHandlerOptions {
  registry: CatalogRegistry;
  grantStore: CatalogGrantManagementStore;
  catalogRoleStore: CatalogRoleStore;
  auditStore: CatalogAuthorizationAuditStore;
  maxRequestBytes?: number;
  authorize: (
    context: CatalogManagementAuthorizationContext,
  ) => boolean | Promise<boolean>;
  resolveAuditPrincipal?: NonNullable<
    CatalogAuthorizationManagementOptions['resolveAuditPrincipal']
  >;
}

type RestManagementHandlerFactory = (
  options: RestManagementHandlerOptions,
) => (request: Request) => Promise<Response>;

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
      context.options.limits?.http?.maxRequestBodyBytes ??
        4 * 1024 * 1024,
      context.signal,
    )
    : undefined;
  const request = createServerFetchRequest(context, body);
  const createManagementHandler = getManagementHandlerFactory();
  if (!createManagementHandler) {
    throw new HttpError(
      501,
      'Catalog authorization management is unavailable',
      'UnsupportedOperationException',
    );
  }
  const handler = createManagementHandler({
    registry: management.registry,
    grantStore: management.grantStore,
    catalogRoleStore: management.catalogRoleStore,
    auditStore: management.auditStore,
    ...(context.options.limits?.http?.maxRequestBodyBytes !== undefined && {
      maxRequestBytes: context.options.limits.http.maxRequestBodyBytes,
    }),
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

function getManagementHandlerFactory():
  RestManagementHandlerFactory | undefined {
  const factory: unknown = Reflect.get(
    icebergServer,
    'createIcebergRestManagementHandler',
  );
  return isRestManagementHandlerFactory(factory) ? factory : undefined;
}

function isRestManagementHandlerFactory(
  value: unknown,
): value is RestManagementHandlerFactory {
  return typeof value === 'function';
}

async function authorizeManagementByCatalogAccess(
  context: AuthorizationManagementContext,
  authorization: CatalogManagementAuthorizationContext,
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
  try {
    await context.authorize(action, { kind: 'catalog' });
    return true;
  } catch (error) {
    if (error instanceof HttpError && error.status === 403) {
      return false;
    }
    throw error;
  }
}
