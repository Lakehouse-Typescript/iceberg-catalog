import type { Namespace } from 'iceberg-typescript/catalog-sql';
import type { NamespaceRouteContext } from './context.js';
import { namespaceRegisterRoute } from './namespace-registration.js';
import { namespaceTableRoute } from './namespace-table.js';
import { namespaceTablesRoute } from './namespace-tables.js';
import { namespaceFunctionsRoute } from './namespace-functions.js';
import { namespaceViewsRoute } from './namespace-views.js';
import { namespaceMetricsRoute } from './namespace-metrics.js';
import { namespaceScanPlanningRoute } from './namespace-scan-planning.js';
import { namespaceStorageAccessRoute } from './namespace-storage-access.js';
import { namespaceStorageSigningRoute } from './namespace-storage-signing.js';

export async function namespaceChildRoutes(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<boolean> {
  const { path, request } = context;
  const method = request.method ?? 'GET';
  switch (path[2]) {
    case 'register':
      if (isRegistrationPath(path, method)) {
        await namespaceRegisterRoute(context, [...namespace]);
        return true;
      }
      return false;
    case 'functions':
      return await namespaceFunctionsRoute(context, [...namespace]);
    case 'views':
    case 'register-view':
      return await namespaceViewsRoute(context, [...namespace]);
    case 'tables':
      return await tableChildRoutes(context, namespace, method);
    default:
      return false;
  }
}

async function tableChildRoutes(
  context: NamespaceRouteContext,
  namespace: Namespace,
  method: string,
): Promise<boolean> {
  const { path } = context;
  if (isTableCollectionPath(path, method)) {
    await namespaceTablesRoute(context, [...namespace]);
    return true;
  }
  if (isTableUnregisterPath(path, method)) {
    await namespaceTableRoute(context, [...namespace]);
    return true;
  }
  if (isStorageAccessPath(context, path, method) &&
    await namespaceStorageAccessRoute(context, [...namespace])) {
    return true;
  }
  if (isStorageSigningPath(context, path, method) &&
    await namespaceStorageSigningRoute(context, [...namespace])) {
    return true;
  }
  if (isScanPlanningPath(context, path) &&
    await namespaceScanPlanningRoute(context, [...namespace])) {
    return true;
  }
  if (isTableMetricsPath(path, method)) {
    await namespaceMetricsRoute(context, [...namespace]);
    return true;
  }
  if (isTableItemPath(path, method)) {
    await namespaceTableRoute(context, [...namespace]);
    return true;
  }
  return false;
}

function isStorageAccessPath(
  context: NamespaceRouteContext,
  path: readonly string[],
  method: string,
): boolean {
  const tableLoad = path.length === 4 && method === 'GET';
  const credentialRefresh = path.length === 5 && path[4] === 'credentials' &&
    method === 'GET';
  const enabled = context.options.loadStorageCredentials !== undefined ||
    (tableLoad && context.options.signStorageRequest !== undefined);
  return enabled && (tableLoad || credentialRefresh);
}

function isStorageSigningPath(
  context: NamespaceRouteContext,
  path: readonly string[],
  method: string,
): boolean {
  return context.options.signStorageRequest !== undefined &&
    path.length === 5 && path[4] === 'sign' && method === 'POST';
}

function isScanPlanningPath(
  context: NamespaceRouteContext,
  path: readonly string[],
): boolean {
  return Boolean(context.options.scanPlanning) &&
    (path[4] === 'plan' || path[4] === 'tasks');
}

function isRegistrationPath(path: readonly string[], method: string): boolean {
  return path.length === 3 && path[2] === 'register' && method === 'POST';
}

function isTableCollectionPath(
  path: readonly string[],
  method: string,
): boolean {
  return path.length === 3 && path[2] === 'tables' &&
    (method === 'GET' || method === 'POST');
}

function isTableMetricsPath(
  path: readonly string[],
  method: string,
): boolean {
  return path.length === 5 && path[2] === 'tables' && path[4] === 'metrics' &&
    method === 'POST';
}

function isTableUnregisterPath(
  path: readonly string[],
  method: string,
): boolean {
  return path.length === 5 && path[2] === 'tables' &&
    path[4] === 'unregister' && method === 'POST';
}

function isTableItemPath(path: readonly string[], method: string): boolean {
  return path.length === 4 && path[2] === 'tables' &&
    (method === 'GET' || method === 'HEAD' || method === 'POST' ||
      method === 'DELETE');
}
