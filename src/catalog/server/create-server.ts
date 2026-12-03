import { createServer } from 'node:http';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  createIcebergRestHandler,
  type IcebergRestAuthorizationContext,
  type IcebergRestServerOptions,
} from 'iceberg-typescript/server';
import { createTableMetadataValidator } from '../../metadata/guard.js';
import type {
  IcebergCatalogServer,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type {
  IcebergMultiWarehouseServerOptions,
} from '../multi-warehouse-types.js';
import { awaitWithSignal } from '../../shared/async-utils.js';
import { validateServerOptions } from './config.js';
import {
  delegatedAuthorization,
  enrichTableLocation,
  validatedRestCatalog,
} from './delegated-rest.js';
import {
  createServerLifecycle,
} from './lifecycle.js';
import {
  closeWarehouseResources,
  validateWarehouseRoots,
} from './multi-warehouse-lifecycle.js';
import type { PreparedCatalogRuntime } from './multi-warehouse-lifecycle.js';
import { createRequestContext } from './request-context.js';
import { createRequestHandler } from './request-handler.js';
import {
  isValidWarehouseRouteId,
  routeIdForRequest,
  warehouseReferenceForRequest,
} from './warehouse-routing.js';
import { loadDynamicRuntime } from './dynamic-warehouse-runtime.js';
import {
  createSqlAdmissionCoordinator,
  createServerRuntimeState,
  trackHandler,
} from './state.js';
import type { ServerRuntimeState } from './state.js';

export type { ResourceAuthorizer } from '../types.js';

function prepareCatalogRuntime(
  suppliedOptions: IcebergServerOptions,
  state: ServerRuntimeState,
  warehouseRoute?: {
    readonly id: string;
    readonly defaultId: string;
    readonly registryManaged?: boolean;
  },
  healthCatalogs: readonly IcebergServerOptions['catalog'][] = [
    suppliedOptions.catalog,
  ],
): PreparedCatalogRuntime {
  validateServerOptions(suppliedOptions);
  const options = suppliedOptions;
  const requestTimeoutMs = options.limits?.http?.requestTimeoutMs ??
    120_000;
  const shutdownTimeoutMs = options.shutdownTimeoutMs ?? 30_000;
  const validateTable = createTableMetadataValidator(
    options.catalog.warehouse,
    options.fileIO ?? localFileIO,
    options.limits?.metadata?.maxValidatedSnapshots,
    options.snapshotValidationCache,
    options.catalog,
  );
  const scanPlanning = options.scanPlanning || undefined;
  const signStorageRequest = options.signStorageRequest;
  const restFeaturesEnabled = scanPlanning !== undefined ||
    options.loadStorageCredentials !== undefined ||
    signStorageRequest !== undefined;
  const restCatalog = restFeaturesEnabled
    ? validatedRestCatalog(options.delegatedRestCatalog, validateTable)
    : undefined;
  const serverRestHandler = restCatalog
    ? async (request: Request, authorize: ResourceAuthorizer) => {
        const restAuthorizer = (context: IcebergRestAuthorizationContext) =>
          delegatedAuthorization(authorize, context);
        const restOptions: IcebergRestServerOptions = {
          ...(options.prefix && { prefix: options.prefix }),
          maxRequestBytes: options.limits?.http?.maxRequestBodyBytes ??
            4 * 1024 * 1024,
          authorize: restAuthorizer,
          resolvePrincipal: () => ({
            id: authorize.principal?.subject ?? 'anonymous',
          }),
          ...(options.loadStorageCredentials && {
            loadStorageCredentials: options.loadStorageCredentials,
          }),
          ...(options.loadTableEnrichment && {
            loadTableEnrichment: options.loadTableEnrichment,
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
    healthCatalogs,
  );
  return {
    options,
    state,
    handler: createRequestHandler(requestContext),
    context: requestContext,
    requestTimeoutMs,
    shutdownTimeoutMs,
    disposeValidation: () => validateTable.dispose?.(),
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
    [],
    async () => runtime.disposeValidation(),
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

interface PreparedMultiWarehouseRuntimes {
  defaultWarehouse: string;
  defaultRuntime: PreparedCatalogRuntime;
  runtimes: PreparedCatalogRuntime[];
  runtimeById: Map<string, PreparedCatalogRuntime>;
  warehouseNames: Map<string, string>;
}

function prepareMultiWarehouseRuntimes(
  options: IcebergMultiWarehouseServerOptions,
): PreparedMultiWarehouseRuntimes {
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    throw new TypeError(
      'Multi-warehouse options must include a warehouses object',
    );
  }
  const allowedOptions = new Set([
    'warehouses',
    'defaultWarehouse',
    'authenticate',
    'allowedHosts',
    'resolveWarehouse',
  ]);
  const renamedOptions: Readonly<Record<string, string>> = {
    requestTimeoutMs: 'warehouses.<id>.limits.http.requestTimeoutMs',
    maxRequestBytes: 'warehouses.<id>.limits.http.maxRequestBodyBytes',
    maxConcurrentRequests:
      'warehouses.<id>.limits.sql.maxConcurrentRequests',
    maxQueuedRequests: 'warehouses.<id>.limits.sql.maxQueuedRequests',
    maxValidatedSnapshots:
      'warehouses.<id>.limits.metadata.maxValidatedSnapshots',
  };
  for (const name of Object.keys(options)) {
    if (allowedOptions.has(name)) {
      continue;
    }
    const replacement = renamedOptions[name];
    throw new TypeError(
      replacement === undefined
        ? `Unknown multi-warehouse server option "${name}"`
        : `Unknown multi-warehouse server option "${name}"; use ` +
          `"${replacement}"`,
    );
  }
  if (
    !options.warehouses || typeof options.warehouses !== 'object' ||
    Array.isArray(options.warehouses)
  ) {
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
  const defaultOptions = options.warehouses[defaultWarehouse];
  if (!defaultOptions) {
    throw new TypeError(
      'defaultWarehouse must identify a configured warehouse',
    );
  }
  const authenticate = options.authenticate ?? defaultOptions.authenticate;
  const allowedHosts = options.allowedHosts ?? defaultOptions.allowedHosts;
  const warehouseNames = new Map<string, string>();
  const runtimes: PreparedCatalogRuntime[] = [];
  const runtimeById = new Map<string, PreparedCatalogRuntime>();
  const healthCatalogs = entries.map(([, serverOptions]) =>
    serverOptions.catalog);
  const maximumSqlRequests = Math.min(
    ...entries.map(([, serverOptions]) =>
      serverOptions.limits?.sql?.maxConcurrentRequests ?? 8),
  );
  const sqlAdmission = createSqlAdmissionCoordinator(maximumSqlRequests);
  for (const [id, serverOptions] of entries) {
    if (!isValidWarehouseRouteId(id)) {
      throw new TypeError(`Invalid warehouse route ID: ${id}`);
    }
    const catalogName = serverOptions.catalog.name;
    if (typeof catalogName !== 'string' || !catalogName.trim()) {
      throw new TypeError(`Warehouse ${id} must have a catalog name`);
    }
    if (warehouseNames.has(catalogName)) {
      throw new TypeError('Warehouse catalog names must be unique');
    }
    const routeOptions: IcebergServerOptions = {
      ...serverOptions,
      authenticate,
      prefix: id,
    };
    delete routeOptions.allowedHosts;
    if (allowedHosts !== undefined) {
      routeOptions.allowedHosts = allowedHosts;
    }
    const runtime = prepareCatalogRuntime(
      routeOptions,
      createServerRuntimeState(sqlAdmission),
      { id, defaultId: defaultWarehouse },
      healthCatalogs,
    );
    runtimes.push(runtime);
    runtimeById.set(id, runtime);
    warehouseNames.set(catalogName, id);
  }
  const defaultRuntime = runtimeById.get(defaultWarehouse);
  if (!defaultRuntime) {
    throw new TypeError(
      'defaultWarehouse must identify a configured warehouse',
    );
  }
  defaultRuntime.context.requestTimeoutMs = Math.max(
    ...runtimes.map((runtime) => runtime.requestTimeoutMs),
  );
  return {
    defaultWarehouse,
    defaultRuntime,
    runtimes,
    runtimeById,
    warehouseNames,
  };
}

export function createIcebergMultiWarehouseServer(
  options: IcebergMultiWarehouseServerOptions,
): IcebergCatalogServer {
  const {
    defaultWarehouse,
    defaultRuntime,
    runtimes,
    runtimeById,
    warehouseNames,
  } = prepareMultiWarehouseRuntimes(options);
  const states = runtimes.map((runtime) => runtime.state);
  const authenticate = defaultRuntime.options.authenticate;
  const allowedHosts = defaultRuntime.options.allowedHosts;
  const dynamicRuntimes = new Map<string, PreparedCatalogRuntime>();
  const dynamicLoads = new Map<string, Promise<PreparedCatalogRuntime>>();
  defaultRuntime.context.resolveRuntime = async (request, signal) => {
    signal.throwIfAborted();
    const routeId = routeIdForRequest(
      request,
      defaultWarehouse,
      warehouseNames,
    );
    let runtime = runtimeById.get(routeId);
    const reference = warehouseReferenceForRequest(request) ??
      (dynamicRuntimes.has(routeId) ? routeId : undefined);
    const referenceSelectsConfiguredWarehouse = reference !== undefined &&
      (runtimeById.has(reference) || warehouseNames.has(reference));
    if (
      reference !== undefined && options.resolveWarehouse &&
      (dynamicRuntimes.has(routeId) ||
        !referenceSelectsConfiguredWarehouse)
    ) {
      const resolution = await awaitWithSignal(
        Promise.resolve(options.resolveWarehouse(reference, signal)),
        signal,
      );
      signal.throwIfAborted();
      runtime = resolution
        ? await awaitWithSignal(loadDynamicRuntime(
          resolution,
          dynamicRuntimes,
          dynamicLoads,
          runtimeById,
          warehouseNames,
          runtimes,
          defaultRuntime,
          defaultWarehouse,
          authenticate,
          allowedHosts,
          prepareCatalogRuntime,
        ), signal)
        : undefined;
    }
    signal.throwIfAborted();
    return (runtime ?? defaultRuntime).context;
  };
  const server = createServer((request, response) => {
    trackHandler(
      defaultRuntime.state,
      defaultRuntime.handler(request, response),
    );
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
    async () => {
      await Promise.allSettled(dynamicLoads.values());
      await closeWarehouseResources([
        ...runtimes,
        ...dynamicRuntimes.values(),
      ]);
    },
    () => validateWarehouseRoots([
      ...runtimes,
      ...dynamicRuntimes.values(),
    ]),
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
