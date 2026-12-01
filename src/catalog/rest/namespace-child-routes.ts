import type { Namespace } from 'iceberg-typescript/sql';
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
  if (isRegistrationPath(path, method)) {
    await namespaceRegisterRoute(context, [...namespace]);
    return true;
  }
  if (await namespaceFunctionsRoute(context, [...namespace])) {
    return true;
  }
  if (await namespaceViewsRoute(context, [...namespace])) {
    return true;
  }
  if (isTableCollectionPath(path, method)) {
    await namespaceTablesRoute(context, [...namespace]);
    return true;
  }
  if (isTableUnregisterPath(path, method)) {
    await namespaceTableRoute(context, [...namespace]);
    return true;
  }
  if (await namespaceStorageAccessRoute(context, [...namespace])) {
    return true;
  }
  if (await namespaceStorageSigningRoute(context, [...namespace])) {
    return true;
  }
  if (await namespaceScanPlanningRoute(context, [...namespace])) {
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
