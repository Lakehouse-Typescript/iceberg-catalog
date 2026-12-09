import type { IncomingMessage } from 'node:http';
import {
  normalizeMaintenancePolicyContent,
  normalizeMaintenancePolicyScope,
  normalizeMaintenancePolicyType,
} from 'iceberg-typescript/catalog-sql';
import type { HttpResponseWriter } from '../../shared/http-utils.js';
import type {
  CatalogPrincipal,
  CatalogMaintenancePolicy,
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyType,
  CatalogTaskQueueStats,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type { CatalogServerRuntimeConfig } from
  '../server/runtime-config.js';
import {
  decodeSegment,
  empty,
  nextPageTokenProperty,
  readManagementPageSize,
} from './route-utils.js';
import {
  HttpError,
  readJsonObject,
  sendJson,
} from '../../shared/http-utils.js';
import { httpRequestBodyLimit } from '../request-limits.js';
import { authorizeManagementAction } from './management-authorization.js';
import {
  catalogServerRuntimeConfig,
} from '../server/runtime-config.js';

interface MaintenanceManagementContext {
  request: IncomingMessage;
  response: HttpResponseWriter;
  url: URL;
  options: IcebergServerOptions;
  runtimeConfig?: CatalogServerRuntimeConfig;
  principal: CatalogPrincipal;
  authorize: ResourceAuthorizer;
  signal: AbortSignal;
}

async function readMaintenancePolicyTarget(
  context: MaintenanceManagementContext,
): Promise<{
  body: Record<string, unknown>;
  type: CatalogMaintenancePolicyType;
  scope: CatalogMaintenancePolicyScope;
}> {
  const body = await readJsonObject(
    context.request,
    httpRequestBodyLimit(catalogServerRuntimeConfig(
      context.options,
      context.runtimeConfig,
    )),
    'Expected a maintenance policy object',
    false,
    context.signal,
  );
  return {
    body,
    type: normalizeMaintenancePolicyType(body.type),
    scope: readPolicyScope(body.scope),
  };
}

export async function maintenanceManagementRoute(
  context: MaintenanceManagementContext,
): Promise<boolean> {
  const url = context.url;
  const path = url.pathname.split('/').filter(Boolean).map(decodeSegment);
  if (
    path[0] !== 'management' || path[1] !== 'v1' ||
    path[2] !== 'warehouse'
  ) {
    return false;
  }
  if (path[3] !== context.options.catalog.name) {
    throw new HttpError(404, 'Warehouse not found', 'NotFoundException');
  }

  const resourcePath = path.slice(4);
  if (
    resourcePath.length === 1 &&
    resourcePath[0] === 'maintenance-policies'
  ) {
    switch (context.request.method) {
      case 'GET':
        await authorizeManagementAction(
          context,
          'maintenance-policy.list',
          'read',
        );
        await listMaintenancePolicies(context, url);
        return true;
      case 'PUT':
        await authorizeManagementAction(
          context,
          'maintenance-policy.put',
          'write',
        );
        await putMaintenancePolicy(context);
        return true;
      case 'DELETE':
        await authorizeManagementAction(
          context,
          'maintenance-policy.delete',
          'write',
        );
        await deleteMaintenancePolicy(context);
        return true;
    }
  }
  if (
    resourcePath.length === 2 &&
    resourcePath[0] === 'maintenance-policies' &&
    resourcePath[1] === 'resolve' &&
    context.request.method === 'POST'
  ) {
    await authorizeManagementAction(
      context,
      'maintenance-policy.resolve',
      'read',
    );
    await resolveMaintenancePolicies(context);
    return true;
  }
  if (
    resourcePath.length === 2 && resourcePath[0] === 'tasks' &&
    resourcePath[1] === 'stats' && context.request.method === 'GET'
  ) {
    await authorizeManagementAction(context, 'task.stats', 'read');
    await maintenanceTaskStats(context);
    return true;
  }
  throw new HttpError(404, 'Management route not found', 'NotFoundException');
}

async function listMaintenancePolicies(
  context: MaintenanceManagementContext,
  url: URL,
): Promise<void> {
  const listPage = context.options.catalog.listMaintenancePoliciesPage;
  if (!listPage) {
    unsupported('Maintenance policy storage');
  }
  const pageSize = readManagementPageSize(url);
  context.signal.throwIfAborted();
  const page = await listPage.call(context.options.catalog, {
    pageToken: url.searchParams.get('pageToken') ?? '',
    pageSize,
    signal: context.signal,
  });
  sendManagementJson(context, {
    policies: page.values.map(policyJson),
    ...nextPageTokenProperty(page.nextPageToken),
  });
}

async function putMaintenancePolicy(
  context: MaintenanceManagementContext,
): Promise<void> {
  const { body, type, scope } = await readMaintenancePolicyTarget(context);
  const content = normalizeMaintenancePolicyContent(type, body.content);
  const putPolicy = context.options.catalog.putMaintenancePolicy;
  if (!putPolicy) {
    unsupported('Maintenance policy storage');
  }
  context.signal.throwIfAborted();
  const policy = await putPolicy.call(
    context.options.catalog,
    type,
    scope,
    content,
    { signal: context.signal },
  );
  sendManagementJson(context, policyJson(policy));
}

async function deleteMaintenancePolicy(
  context: MaintenanceManagementContext,
): Promise<void> {
  const { type, scope } = await readMaintenancePolicyTarget(context);
  const deletePolicy = context.options.catalog.deleteMaintenancePolicy;
  if (!deletePolicy) {
    unsupported('Maintenance policy storage');
  }
  context.signal.throwIfAborted();
  if (!await deletePolicy.call(
    context.options.catalog,
    type,
    scope,
    { signal: context.signal },
  )) {
    throw new HttpError(
      404,
      'Maintenance policy not found',
      'NotFoundException',
    );
  }
  context.response.setHeader('cache-control', 'no-store');
  empty(context.response);
}

async function resolveMaintenancePolicies(
  context: MaintenanceManagementContext,
): Promise<void> {
  const body = await readJsonObject(
    context.request,
    httpRequestBodyLimit(catalogServerRuntimeConfig(
      context.options,
      context.runtimeConfig,
    )),
    'Expected a policy resolution object',
    false,
    context.signal,
  );
  const scope = readPolicyScope(body.scope);
  const resolvePolicies =
    context.options.catalog.getApplicableMaintenancePolicies;
  if (!resolvePolicies) {
    unsupported('Maintenance policy resolution');
  }
  context.signal.throwIfAborted();
  const policies = await resolvePolicies.call(
    context.options.catalog,
    scope,
    { signal: context.signal },
  );
  sendManagementJson(context, { policies });
}

async function maintenanceTaskStats(
  context: MaintenanceManagementContext,
): Promise<void> {
  const getStats = context.options.catalog.getTaskQueueStats;
  if (!getStats) {
    unsupported('Task queue statistics');
  }
  context.signal.throwIfAborted();
  sendManagementJson(context, taskQueueStatsJson(await getStats.call(
    context.options.catalog,
    { signal: context.signal },
  )));
}

function readPolicyScope(value: unknown): CatalogMaintenancePolicyScope {
  const scope = normalizeMaintenancePolicyScope(value);
  if (
    (scope.type === 'namespace' && scope.namespace.length === 0) ||
    (scope.type === 'table' && scope.identifier.namespace.length === 0)
  ) {
    throw new HttpError(400, 'Invalid maintenance policy scope');
  }
  return scope;
}

function policyJson(policy: CatalogMaintenancePolicy): Record<string, unknown> {
  return {
    'policy-id': policy.id,
    type: policy.type,
    scope: policy.scope,
    content: policy.content,
    'updated-at': new Date(policy.updatedAt).toISOString(),
  };
}

function sendManagementJson(
  context: MaintenanceManagementContext,
  payload: unknown,
): void {
  context.response.setHeader('cache-control', 'no-store');
  sendJson(context.response, 200, payload);
}

function taskQueueStatsJson(
  stats: CatalogTaskQueueStats,
): Record<string, unknown> {
  return {
    'catalog-name': stats.catalogName,
    'sampled-at': new Date(stats.sampledAt).toISOString(),
    queued: stats.queued,
    ready: stats.ready,
    running: stats.running,
    succeeded: stats.succeeded,
    failed: stats.failed,
    cancelled: stats.cancelled,
    ...(stats.oldestReadyAt !== undefined && {
      'oldest-ready-at': new Date(stats.oldestReadyAt).toISOString(),
    }),
    'by-type': stats.byType.map((value) => ({
      type: value.type,
      queued: value.queued,
      ready: value.ready,
      running: value.running,
      succeeded: value.succeeded,
      failed: value.failed,
      cancelled: value.cancelled,
      ...(value.oldestReadyAt !== undefined && {
        'oldest-ready-at': new Date(value.oldestReadyAt).toISOString(),
      }),
    })),
  };
}

function unsupported(feature: string): never {
  throw new HttpError(
    406,
    `${feature} is not available for this catalog backend`,
    'UnsupportedOperationException',
  );
}
