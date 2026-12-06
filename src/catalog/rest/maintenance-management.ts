import type { IncomingMessage } from 'node:http';
import type { HttpResponseWriter } from '../../shared/http-utils.js';
import type {
  CatalogPrincipal,
  CatalogMaintenancePolicy,
  CatalogMaintenancePolicyContent,
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyType,
  CatalogTaskQueueStats,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type { CatalogServerRuntimeConfig } from
  '../server/runtime-config.js';
import { decodeSegment, empty } from './route-utils.js';
import {
  HttpError,
  readJsonObject,
  sendJson,
} from '../../shared/http-utils.js';
import { isRecord, isStringArray } from '../../shared/value-utils.js';
import { httpRequestBodyLimit } from '../request-limits.js';
import { authorizeManagementAction } from './management-authorization.js';
import {
  catalogServerRuntimeConfig,
} from '../server/runtime-config.js';
import {
  nextPageTokenProperty,
  readManagementPageSize,
} from './route-utils.js';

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
    type: policyType(body.type),
    scope: policyScope(body.scope),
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
  const content = policyContent(body.content);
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
  const scope = policyScope(body.scope);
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

function policyType(value: unknown): CatalogMaintenancePolicyType {
  if (
    value === 'system.snapshot-expiry' ||
    value === 'system.orphan-file-removal' ||
    value === 'system.data-compaction' ||
    value === 'system.manifest-rewrite' ||
    value === 'system.position-delete-rewrite' ||
    value === 'system.equality-delete-conversion' ||
    value === 'system.dangling-delete-removal'
  ) {
    return value;
  }
  throw new HttpError(400, 'Invalid maintenance policy type');
}

function policyScope(value: unknown): CatalogMaintenancePolicyScope {
  if (!isRecord(value) || typeof value.type !== 'string') {
    throw new HttpError(400, 'Invalid maintenance policy scope');
  }
  if (value.type === 'warehouse') {
    return { type: 'warehouse' };
  }
  if (value.type === 'namespace' && isStringArray(value.namespace) &&
    value.namespace.length > 0 && value.namespace.every(Boolean)) {
    return { type: 'namespace', namespace: value.namespace };
  }
  if (value.type === 'table' && isRecord(value.identifier) &&
    isStringArray(value.identifier.namespace) &&
    value.identifier.namespace.length > 0 &&
    value.identifier.namespace.every(Boolean) &&
    typeof value.identifier.name === 'string' &&
    value.identifier.name.length > 0) {
    return {
      type: 'table',
      identifier: {
        namespace: value.identifier.namespace,
        name: value.identifier.name,
      },
    };
  }
  throw new HttpError(400, 'Invalid maintenance policy scope');
}

function policyContent(value: unknown): CatalogMaintenancePolicyContent {
  if (
    !isRecord(value) || value.version !== '1' ||
    typeof value.enabled !== 'boolean' || !isRecord(value.config)
  ) {
    throw new HttpError(400, 'Invalid maintenance policy content');
  }
  const config: Record<string, string | number | boolean> = {};
  for (const [key, entry] of Object.entries(value.config)) {
    if (
      typeof entry !== 'string' && typeof entry !== 'number' &&
      typeof entry !== 'boolean'
    ) {
      throw new HttpError(400, `Invalid maintenance policy value: ${key}`);
    }
    config[key] = entry;
  }
  return { version: '1', enabled: value.enabled, config };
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
