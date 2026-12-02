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
import {
  createServerFetchRequest,
  sendServerRestResponse,
} from './server-rest-bridge.js';

const readManagementActions = new Set([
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
        ? await management.authorize(authorization)
        : false;
    },
    resolveAuditPrincipal: management.resolveAuditPrincipal ??
      (() => ({ id: context.principal.subject })),
  });
  await sendServerRestResponse(
    context,
    await handler(request),
  );
  return true;
}

function isAuthorizationRoute(pathname: string, method: string): boolean {
  const parts = pathname.split('/').filter(Boolean);
  if (parts[0] !== 'management' || parts[1] !== 'v1') {
    return false;
  }
  if (parts.length === 3 && parts[2] === 'audit-events') {
    return method === 'GET';
  }
  if (parts[2] === 'project') {
    if (parts.length === 3) {
      return method === 'GET' || method === 'POST';
    }
    if (parts.length === 4) {
      return method === 'GET';
    }
    if (parts.length === 5 && parts[4] === 'rename') {
      return method === 'POST';
    }
    return parts.length === 5 && parts[4] === 'warehouse' &&
      (method === 'GET' || method === 'POST');
  }
  if (parts[2] === 'warehouse') {
    if (parts.length === 3) {
      return method === 'GET' || method === 'POST';
    }
    if (parts.length === 4) {
      return method === 'GET';
    }
    return parts.length === 5 &&
      (parts[4] === 'rename' || parts[4] === 'activate' ||
        parts[4] === 'deactivate') && method === 'POST';
  }
  if (
    parts[2] !== 'catalog' || !parts[3]
  ) {
    return false;
  }
  if (parts[4] === 'grants') {
    return parts.length === 5 && (method === 'GET' || method === 'POST');
  }
  if (parts[4] !== 'roles') {
    return false;
  }
  if (parts.length === 5) {
    return method === 'GET' || method === 'POST';
  }
  if (parts.length === 6) {
    return method === 'GET' || method === 'PUT' || method === 'DELETE';
  }
  if (parts.length === 7) {
    return parts[6] === 'bindings' &&
      (method === 'GET' || method === 'POST');
  }
  return parts.length === 8 && parts[6] === 'bindings' &&
    method === 'DELETE';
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
    authorization.action.startsWith('project.') ||
    authorization.action.startsWith('warehouse.')
  ) {
    return true;
  }
  if (
    authorization.catalogId !== undefined &&
    authorization.catalogId !== context.options.catalog.name
  ) {
    return false;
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
