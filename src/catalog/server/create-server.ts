import { createServer } from 'node:http';
import { IcebergError } from 'iceberg-typescript';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  createIcebergRestTableAccessHandler,
  type IcebergRestAuthorizationContext,
  type IcebergRestTableAccessCatalog,
  type IcebergRestServerOptions,
} from 'iceberg-typescript/server';
import { createTableMetadataValidator } from '../../metadata/guard.js';
import { isUnknownArray } from '../../shared/value-utils.js';
import type {
  IcebergCatalogServer,
  IcebergServerOptions,
} from '../types.js';
import { resourceGrantOperations } from '../access-control.js';
import { httpRequestBodyLimit } from '../request-limits.js';
import {
  resolveCatalogServerRuntimeConfig,
} from './runtime-config.js';
import type { IcebergMultiWarehouseServerOptions } from
  '../multi-warehouse-types.js';
import { validateServerOptions } from './config.js';
import {
  delegatedAuthorization,
  validatedTableAccess,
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
import { createFetchRequestHandler } from './fetch-handler.js';
import { AuthenticationFailureLimiter } from
  './authentication-failure-limiter.js';
import { isValidWarehouseRouteId } from './warehouse-routing.js';
import { createDynamicWarehouseResolver } from
  './dynamic-warehouse-runtime.js';
import {
  createSqlAdmissionCoordinator,
  createServerRuntimeState,
  trackHandler,
} from './state.js';
import type { ServerRuntimeState } from './state.js';
import type { CatalogServerRestHandler } from '../rest/context.js';

export type { ResourceAuthorizer } from '../types.js';

function createCatalogRestHandler(
  options: IcebergServerOptions,
  runtimeConfig: ReturnType<typeof resolveCatalogServerRuntimeConfig>,
  tableAccess: IcebergRestTableAccessCatalog | undefined,
  scanPlanning: IcebergServerOptions['scanPlanning'],
): CatalogServerRestHandler | undefined {
  if (!tableAccess) {
    return undefined;
  }
  const planning = scanPlanning === false ? undefined : scanPlanning;
  const { signStorageRequest, loadStorageCredentials } = options;
  return async (request, authorize, onError) => {
    const restAuthorizer = Object.assign(
      (context: IcebergRestAuthorizationContext) =>
        delegatedAuthorization(authorize, context),
      resourceGrantOperations(authorize),
    );
    const restOptions: IcebergRestServerOptions = {
      ...(options.prefix && { prefix: options.prefix }),
      maxRequestBytes: httpRequestBodyLimit(runtimeConfig),
      authorize: restAuthorizer,
      resolvePrincipal: () => ({
        id: authorize.principal?.subject ?? 'anonymous',
      }),
      ...(loadStorageCredentials && {
        loadStorageCredentials: async (context) => {
          try {
            return await loadStorageCredentials(context);
          } catch {
            context.request.signal.throwIfAborted();
            const failure = new IcebergError(
              'SERVICE_UNAVAILABLE', 'Storage credential vendor failed',
            );
            onError(failure);
            throw failure;
          }
        },
      }),
      loadTableEnrichment: async (context) => {
        const enrichment = await options.loadTableEnrichment?.(context);
        return {
          ...enrichment,
          config: {
            ...enrichment?.config,
            'table-location': context.metadata.location,
          },
        };
      },
      ...(signStorageRequest && {
        signStorageRequest: (context) =>
          signStorageRequest({
            ...context,
            tableLocation: context.metadata.location,
          }),
      }),
      ...(planning?.store && { scanPlanStore: planning.store }),
      ...(planning?.batchSize !== undefined && {
        scanPlanBatchSize: planning.batchSize,
      }),
      ...(planning?.lifetimeMs !== undefined && {
        scanPlanLifetimeMs: planning.lifetimeMs,
      }),
      ...(planning && {
        properties: {
          'rest-scan-planning.start-snapshot-inclusive': String(
            planning.startSnapshotInclusive ?? true,
          ),
        },
      }),
    };
    const handler = createIcebergRestTableAccessHandler(
      tableAccess, restOptions,
    );
    return await handler(request);
  };
}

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
  const runtimeConfig = resolveCatalogServerRuntimeConfig(suppliedOptions);
  const catalogLocationLock = suppliedOptions.locking?.catalogLocation ??
    suppliedOptions.catalogLocationLock;
  const catalogLocationLockSet = suppliedOptions.locking?.catalogLocationSet ??
    suppliedOptions.catalogLocationLockSet;
  const options: IcebergServerOptions = {
    ...suppliedOptions,
    ...(catalogLocationLock && { catalogLocationLock }),
    ...(catalogLocationLockSet && { catalogLocationLockSet }),
  };
  const requestTimeoutMs = runtimeConfig.http.requestTimeoutMs;
  const shutdownTimeoutMs = runtimeConfig.shutdownTimeoutMs;
  const validateTable = createTableMetadataValidator(
    options.catalog.warehouse,
    options.fileIO ?? localFileIO,
    runtimeConfig.metadata.maxValidatedSnapshots,
    options.snapshotValidationCache,
    options.catalog,
  );
  const scanPlanning = options.scanPlanning || undefined;
  const { signStorageRequest, loadStorageCredentials } = options;
  const restFeaturesEnabled = scanPlanning !== undefined ||
    loadStorageCredentials !== undefined ||
    signStorageRequest !== undefined ||
    options.loadTableEnrichment !== undefined;
  const tableAccess = restFeaturesEnabled
    ? validatedTableAccess(options.catalog, validateTable)
    : undefined;
  const serverRestHandler = createCatalogRestHandler(
    options,
    runtimeConfig,
    tableAccess,
    scanPlanning,
  );
  const requestContext = createRequestContext(
    options,
    runtimeConfig,
    state,
    requestTimeoutMs,
    validateTable,
    serverRestHandler,
    warehouseRoute,
    healthCatalogs,
  );
  const authenticationFailures = new AuthenticationFailureLimiter();
  return {
    options,
    state,
    handler: createRequestHandler(requestContext, authenticationFailures),
    fetchHandler: createFetchRequestHandler(
      requestContext,
      authenticationFailures,
    ),
    context: requestContext,
    requestTimeoutMs,
    shutdownTimeoutMs,
    disposeValidation: () => validateTable.dispose?.(),
  };
}
export function createIcebergServer(
  options: IcebergServerOptions,
): IcebergCatalogServer & AsyncDisposable {
  const state = createServerRuntimeState();
  const runtime = prepareCatalogRuntime(options, state);
  const handler = (request: Parameters<typeof runtime.handler>[0],
    response: Parameters<typeof runtime.handler>[1]) => {
    const pending = runtime.handler(request, response);
    trackHandler(state, pending);
    return pending;
  };
  const httpServer = createServer(handler);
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
    [Symbol.asyncDispose]() {
      return this.close();
    },
    handler,
    fetch: runtime.fetchHandler,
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

function validateMultiWarehouseOptions(
  options: IcebergMultiWarehouseServerOptions,
): void {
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
    'allowedWarehouseRoots',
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
  const roots: unknown = options.allowedWarehouseRoots;
  if (
    roots !== undefined &&
    (!isUnknownArray(roots) || !roots.every((root) =>
      (typeof root === 'string' && root.length > 0) || root instanceof URL
    ))
  ) {
    throw new TypeError(
      'allowedWarehouseRoots must contain non-empty locations',
    );
  }
}

function prepareMultiWarehouseRuntimes(
  options: IcebergMultiWarehouseServerOptions,
): PreparedMultiWarehouseRuntimes {
  validateMultiWarehouseOptions(options);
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
      resolveCatalogServerRuntimeConfig(serverOptions)
        .sql.maxConcurrentRequests),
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
  defaultRuntime.context.initialRequestTimeoutMs = Math.max(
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
): IcebergCatalogServer & AsyncDisposable {
  const {
    defaultWarehouse,
    defaultRuntime,
    runtimes,
    runtimeById,
    warehouseNames,
  } = prepareMultiWarehouseRuntimes(options);
  const states = runtimes.map((runtime) => runtime.state);
  const dynamicRuntimes = new Map<string, PreparedCatalogRuntime>();
  const dynamicWarehouseReferences = new Map<string, string>();
  const dynamicLoads = new Map<string, Promise<PreparedCatalogRuntime>>();
  const retiringRuntimes = new Map<string, Promise<void>>();
  const retirementErrors: unknown[] = [];
  const dynamicWarehouseResolver = createDynamicWarehouseResolver({
    options,
    defaultWarehouse,
    defaultRuntime,
    runtimes,
    runtimeById,
    warehouseNames,
    dynamicRuntimes,
    dynamicWarehouseReferences,
    dynamicLoads,
    retiringRuntimes,
    states,
    retirementErrors,
    prepareRuntime: prepareCatalogRuntime,
  });
  defaultRuntime.context.resolveRuntime = dynamicWarehouseResolver;
  defaultRuntime.context.onWarehouseManagementAction =
    dynamicWarehouseResolver.onWarehouseManagementAction;
  const handler = (request: Parameters<typeof defaultRuntime.handler>[0],
    response: Parameters<typeof defaultRuntime.handler>[1]) => {
    const pending = defaultRuntime.handler(request, response);
    trackHandler(defaultRuntime.state, pending);
    return pending;
  };
  const server = createServer(handler);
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
    () => states.filter((state) => state !== defaultRuntime.state),
    async () => {
      while (dynamicLoads.size > 0) {
        await Promise.allSettled(dynamicLoads.values());
      }
      while (retiringRuntimes.size > 0) {
        await Promise.allSettled(retiringRuntimes.values());
      }
      const closeErrors = retirementErrors.splice(0);
      try {
        await closeWarehouseResources([
        ...runtimes,
        ...dynamicRuntimes.values(),
        ]);
      } catch (error) {
        closeErrors.push(error);
      }
      if (closeErrors.length === 1) {
        throw closeErrors[0];
      }
      if (closeErrors.length > 1) {
        throw new AggregateError(closeErrors, 'Warehouse shutdown failed');
      }
    },
    () => validateWarehouseRoots([
      ...runtimes,
      ...dynamicRuntimes.values(),
    ]),
  );
  return {
    ...lifecycle,
    [Symbol.asyncDispose]() {
      return this.close();
    },
    handler,
    fetch: defaultRuntime.fetchHandler,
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
