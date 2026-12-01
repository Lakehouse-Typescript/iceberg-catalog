import { createServer } from 'node:http';
import {
  IcebergError,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import { localFileIO } from 'iceberg-typescript/storage';
import { createIcebergRestHandler } from 'iceberg-typescript/server';
import type {
  IcebergRestAuthorizationContext,
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
} from 'iceberg-typescript/server';
import { createTableMetadataValidator } from '../../metadata/guard.js';
import type {
  CatalogAction,
  IcebergCatalogBackend,
  IcebergCatalogServer,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type {
  IcebergMultiWarehouseServerOptions,
} from '../multi-warehouse-types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { HttpError } from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import { authorizeReadOrWrite } from '../access-control.js';
import { validateServerOptions } from './config.js';
import { createServerLifecycle } from './lifecycle.js';
import {
  createRequestContext,
  createRequestHandler,
} from './request-handler.js';
import {
  isValidWarehouseRouteId,
  routeIdForRequest,
} from './warehouse-routing.js';
import {
  createServerRuntimeState,
  trackHandler,
} from './state.js';
import type { ServerRuntimeState } from './state.js';

export type { ResourceAuthorizer } from '../types.js';

const requiredRestCatalogMethods = [
  'listNamespaces',
  'createNamespace',
  'loadNamespace',
  'updateNamespaceProperties',
  'dropNamespace',
  'listTables',
  'tableOrViewExists',
  'loadTable',
  'createTable',
  'prepareTableMetadata',
  'commitTableMetadata',
  'commitTableMetadataTransaction',
  'renameTable',
  'dropTable',
  'registerTable',
];

const optionalRestCatalogMethods = new Set([
  'unregisterTable',
  'listViews',
  'loadView',
  'createView',
  'registerView',
  'commitViewMetadata',
  'renameView',
  'dropView',
  'listFunctions',
  'loadFunction',
]);

function supportsRestCatalog(
  catalog: IcebergCatalogBackend,
): catalog is IcebergCatalogBackend & IcebergRestServerCatalog {
  return requiredRestCatalogMethods.every((method) =>
    typeof Reflect.get(catalog, method) === 'function');
}

function validatedRestCatalog(
  catalog: IcebergCatalogBackend,
  validateTable: TableMetadataValidator,
): IcebergRestServerCatalog {
  if (!supportsRestCatalog(catalog)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'This catalog backend does not support the requested REST features',
    );
  }
  const target = catalog;
  return new Proxy(target, {
    get(source, property): unknown {
      if (property === 'loadTable') {
        return async (
          identifier: Parameters<
            IcebergRestServerCatalog['loadTable']
          >[0],
          loadOptions?: Parameters<
            IcebergRestServerCatalog['loadTable']
          >[1],
        ) => {
          const table = await source.loadTable(identifier, loadOptions);
          try {
            await validateTable(
              identifier,
              table,
              { signal: loadOptions?.signal },
            );
          } catch (error) {
            if (error instanceof HttpError && error.status === 413) {
              throw new IcebergError(
                'DATA_SIZE_LIMIT',
                error.message,
                { cause: error },
              );
            }
            throw error;
          }
          return table;
        };
      }
      const value: unknown = Reflect.get(source, property, source);
      if (typeof value !== 'function') {
        if (
          typeof property === 'string' &&
          optionalRestCatalogMethods.has(property)
        ) {
          return () => {
            throw new IcebergError(
              'UNSUPPORTED_FEATURE',
              `The catalog does not implement REST method ${property}`,
            );
          };
        }
        return value;
      }
      const bound: unknown = value.bind(source);
      return bound;
    },
  });
}

function delegatedCatalogAction(action: string): CatalogAction {
  return action === 'table.data.write' || action === 'table.scan.cancel'
    ? 'write'
    : 'read';
}

async function delegatedAuthorization(
  authorize: ResourceAuthorizer,
  context: IcebergRestAuthorizationContext,
): Promise<boolean> {
  const identifier = context.identifier;
  if (!identifier) {
    return false;
  }
  if (context.action === 'table.sign') {
    return await authorizeReadOrWrite(authorize, identifier);
  }
  try {
    await authorize(delegatedCatalogAction(context.action), {
      kind: 'table',
      identifier,
    });
    return true;
  } catch (error) {
    if (error instanceof HttpError && error.status === 403) {
      return false;
    }
    throw error;
  }
}

function isTableLoadRequest(request: Request): boolean {
  if (request.method !== 'GET') {
    return false;
  }
  const segments = new URL(request.url).pathname.split('/').filter(Boolean);
  return segments.length >= 4 && segments.at(-4) === 'namespaces' &&
    segments.at(-2) === 'tables';
}

async function enrichTableLocation(
  request: Request,
  response: Response,
): Promise<Response> {
  if (response.status !== 200 || !isTableLoadRequest(request)) {
    return response;
  }
  let payload: unknown;
  try {
    payload = parseIcebergJson(await response.clone().text());
  } catch {
    return response;
  }
  if (!isRecord(payload) || !isRecord(payload.metadata) ||
    typeof payload.metadata.location !== 'string') {
    return response;
  }
  const config = isRecord(payload.config) ? payload.config : {};
  const headers = new Headers(response.headers);
  headers.delete('content-length');
  return new Response(stringifyIcebergJson({
    ...payload,
    config: { ...config, 'table-location': payload.metadata.location },
  }), {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

interface PreparedCatalogRuntime {
  options: IcebergServerOptions;
  state: ServerRuntimeState;
  handler: ReturnType<typeof createRequestHandler>;
  requestTimeoutMs: number;
  shutdownTimeoutMs: number;
}

function prepareCatalogRuntime(
  options: IcebergServerOptions,
  state: ServerRuntimeState,
  warehouseRoute?: { readonly id: string; readonly defaultId: string },
): PreparedCatalogRuntime {
  validateServerOptions(options);
  const requestTimeoutMs = options.requestTimeoutMs ?? 120_000;
  const shutdownTimeoutMs = options.shutdownTimeoutMs ?? 30_000;
  const validateTable = createTableMetadataValidator(
    options.catalog.warehouse,
    options.fileIO ?? localFileIO,
    options.maxValidatedSnapshots,
    options.snapshotValidationCache,
    options.catalog,
  );
  const scanPlanning = options.scanPlanning || undefined;
  const signStorageRequest = options.signStorageRequest;
  const restFeaturesEnabled = scanPlanning !== undefined ||
    options.loadStorageCredentials !== undefined ||
    signStorageRequest !== undefined ||
    options.loadTableEnrichment !== undefined;
  const restCatalog = restFeaturesEnabled
    ? validatedRestCatalog(options.catalog, validateTable)
    : undefined;
  const serverRestHandler = restCatalog
    ? async (request: Request, authorize: ResourceAuthorizer) => {
        const restOptions: IcebergRestServerOptions = {
          ...(options.prefix && { prefix: options.prefix }),
          ...(options.loadStorageCredentials && {
            loadStorageCredentials: options.loadStorageCredentials,
          }),
          ...(signStorageRequest && {
            signStorageRequest: (context) =>
              signStorageRequest({
                ...context,
                tableLocation: context.metadata.location,
              }),
          }),
          ...(scanPlanning?.store && {
            scanPlanStore: scanPlanning.store,
          }),
          ...(scanPlanning?.batchSize !== undefined && {
            scanPlanBatchSize: scanPlanning.batchSize,
          }),
          ...(scanPlanning?.lifetimeMs !== undefined && {
            scanPlanLifetimeMs: scanPlanning.lifetimeMs,
          }),
          ...(scanPlanning && {
            properties: {
              'rest-scan-planning.start-snapshot-inclusive': String(
                scanPlanning.startSnapshotInclusive ?? true,
              ),
            },
          }),
        };
        Reflect.set(restOptions, 'allowUnauthenticated', true);
        if (options.loadTableEnrichment) {
          Reflect.set(
            restOptions,
            'loadTableEnrichment',
            options.loadTableEnrichment,
          );
        }
        const restAuthorizer = (context: IcebergRestAuthorizationContext) =>
          delegatedAuthorization(authorize, context);
        Reflect.set(restOptions, 'authorize', restAuthorizer);
        const handler = createIcebergRestHandler(restCatalog, restOptions);
        return await enrichTableLocation(request, await handler(request));
      }
    : undefined;
  const requestContext = createRequestContext(
    options,
    state,
    requestTimeoutMs,
    validateTable,
    serverRestHandler,
    warehouseRoute,
  );
  return {
    options,
    state,
    handler: createRequestHandler(requestContext),
    requestTimeoutMs,
    shutdownTimeoutMs,
  };
}

export function createIcebergServer(
  options: IcebergServerOptions,
): IcebergCatalogServer {
  const state = createServerRuntimeState();
  const runtime = prepareCatalogRuntime(options, state);
  const httpServer = createServer((request, response) => {
    trackHandler(state, runtime.handler(request, response));
  });
  const lifecycle = createServerLifecycle(
    httpServer,
    state,
    runtime.options,
    runtime.shutdownTimeoutMs,
  );
  return {
    ...lifecycle,
    getMetrics() {
      return {
        requests: state.requestCount,
        failedRequests: state.failedRequestCount,
        activeRequests: state.activeRequests.size,
        activeSqlRequests: state.activeSqlRequests,
      };
    },
  };
}

async function closeWarehouseResources(
  runtimes: readonly PreparedCatalogRuntime[],
): Promise<void> {
  const errors: unknown[] = [];
  const closedResources = new Set<object>();
  for (const runtime of runtimes) {
    const { options } = runtime;
    if (options.closeCatalog && !closedResources.has(options.catalog)) {
      closedResources.add(options.catalog);
      try {
        await options.catalog.close?.();
      } catch (error) {
        errors.push(error);
      }
    }
    const cache = options.snapshotValidationCache;
    if (cache && !closedResources.has(cache)) {
      closedResources.add(cache);
      try {
        await cache.close?.();
      } catch (error) {
        errors.push(error);
      }
    }
  }
  if (errors.length === 1) {
    throw errors[0];
  }
  if (errors.length > 1) {
    throw new AggregateError(errors, 'Warehouse server shutdown failed');
  }
}

export function createIcebergMultiWarehouseServer(
  options: IcebergMultiWarehouseServerOptions,
): IcebergCatalogServer {
  if (!options || typeof options !== 'object' ||
    !options.warehouses || typeof options.warehouses !== 'object') {
    throw new TypeError('warehouses must be a non-empty object');
  }
  const entries = Object.entries(options.warehouses);
  if (entries.length === 0) {
    throw new TypeError('at least one warehouse must be configured');
  }
  const defaultWarehouse = options.defaultWarehouse ?? entries[0]?.[0];
  if (!defaultWarehouse) {
    throw new TypeError(
      'defaultWarehouse must identify a configured warehouse',
    );
  }
  const warehouseNames = new Map<string, string>();
  const runtimes: PreparedCatalogRuntime[] = [];
  const runtimeById = new Map<string, PreparedCatalogRuntime>();
  for (const [id, serverOptions] of entries) {
    if (!isValidWarehouseRouteId(id)) {
      throw new TypeError(`Invalid warehouse route ID: ${id}`);
    }
    if (typeof serverOptions.catalog.name !== 'string' ||
      !serverOptions.catalog.name.trim()) {
      throw new TypeError(`Warehouse ${id} must have a catalog name`);
    }
    if (warehouseNames.has(serverOptions.catalog.name)) {
      throw new TypeError('Warehouse catalog names must be unique');
    }
    const routeOptions: IcebergServerOptions = {
      ...serverOptions,
      prefix: id,
    };
    const state = createServerRuntimeState();
    const runtime = prepareCatalogRuntime(routeOptions, state, {
      id,
      defaultId: defaultWarehouse,
    });
    runtimes.push(runtime);
    runtimeById.set(id, runtime);
    warehouseNames.set(serverOptions.catalog.name, id);
  }
  if (!runtimeById.has(defaultWarehouse)) {
    throw new TypeError(
      'defaultWarehouse must identify a configured warehouse',
    );
  }
  const defaultRuntime = runtimeById.get(defaultWarehouse);
  if (!defaultRuntime) {
    throw new TypeError(
      'defaultWarehouse must identify a configured warehouse',
    );
  }
  const states = runtimes.map((runtime) => runtime.state);
  const server = createServer((request, response) => {
    const routeId = routeIdForRequest(
      request,
      defaultWarehouse,
      warehouseNames,
    );
    const runtime = runtimeById.get(routeId) ?? defaultRuntime;
    trackHandler(runtime.state, runtime.handler(request, response));
  });
  const lifecycleOptions: IcebergServerOptions = {
    ...defaultRuntime.options,
    closeCatalog: false,
  };
  delete lifecycleOptions.snapshotValidationCache;
  const shutdownTimeoutMs = Math.max(
    ...runtimes.map((runtime) => runtime.shutdownTimeoutMs),
  );
  const lifecycle = createServerLifecycle(
    server,
    defaultRuntime.state,
    lifecycleOptions,
    shutdownTimeoutMs,
    states.filter((state) => state !== defaultRuntime.state),
    () => closeWarehouseResources(runtimes),
  );
  return {
    ...lifecycle,
    getMetrics() {
      return {
        requests: states.reduce(
          (total, state) => total + state.requestCount,
          0,
        ),
        failedRequests: states.reduce(
          (total, state) => total + state.failedRequestCount,
          0,
        ),
        activeRequests: states.reduce(
          (total, state) => total + state.activeRequests.size,
          0,
        ),
        activeSqlRequests: states.reduce(
          (total, state) => total + state.activeSqlRequests,
          0,
        ),
      };
    },
  };
}
