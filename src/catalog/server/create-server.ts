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
  IcebergWarehouseRuntimeResolution,
} from '../multi-warehouse-types.js';
import { HttpError, sendIcebergError } from '../../shared/http-utils.js';
import { locationsOverlap } from '../locations.js';
import { validateServerOptions } from './config.js';
import {
  delegatedAuthorization,
  enrichTableLocation,
  validatedRestCatalog,
} from './delegated-rest.js';
import { createServerLifecycle } from './lifecycle.js';
import { createRequestContext } from './request-context.js';
import { createRequestHandler } from './request-handler.js';
import {
  isValidWarehouseRouteId,
  routeIdForRequest,
  warehouseReferenceForRequest,
} from './warehouse-routing.js';
import {
  createSqlAdmissionCoordinator,
  createServerRuntimeState,
  trackHandler,
} from './state.js';
import type { ServerRuntimeState } from './state.js';

export type { ResourceAuthorizer } from '../types.js';

interface PreparedCatalogRuntime {
  options: IcebergServerOptions;
  state: ServerRuntimeState;
  handler: ReturnType<typeof createRequestHandler>;
  requestTimeoutMs: number;
  shutdownTimeoutMs: number;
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
      prefix: id,
    };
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
  return {
    defaultWarehouse,
    defaultRuntime,
    runtimes,
    runtimeById,
    warehouseNames,
  };
}

async function validateWarehouseRoots(
  runtimes: readonly PreparedCatalogRuntime[],
): Promise<void> {
  for (let leftIndex = 0; leftIndex < runtimes.length; leftIndex += 1) {
    const left = runtimes[leftIndex];
    if (!left) {
      continue;
    }
    for (
      let rightIndex = leftIndex + 1;
      rightIndex < runtimes.length;
      rightIndex += 1
    ) {
      const right = runtimes[rightIndex];
      if (
        right &&
        await locationsOverlap(
          left.options.catalog.warehouse,
          right.options.catalog.warehouse,
        )
      ) {
        throw new TypeError(
          `Warehouse storage roots for "${left.options.prefix}" and ` +
            `"${right.options.prefix}" overlap`,
        );
      }
    }
  }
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
  const dynamicRuntimes = new Map<string, PreparedCatalogRuntime>();
  const dynamicLoads = new Map<string, Promise<PreparedCatalogRuntime>>();
  const server = createServer((request, response) => {
    const dispatch = async (): Promise<void> => {
      try {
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
          const resolved = await options.resolveWarehouse(reference);
          runtime = resolved
            ? await loadDynamicRuntime(
              resolved,
              dynamicRuntimes,
              dynamicLoads,
              runtimeById,
              warehouseNames,
              runtimes,
              defaultRuntime,
              defaultWarehouse,
            )
            : undefined;
        }
        await (runtime ?? defaultRuntime).handler(request, response);
      } catch (error) {
        sendIcebergError(response, error);
      }
    };
    trackHandler(defaultRuntime.state, dispatch());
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
    () => closeWarehouseResources([
      ...runtimes,
      ...dynamicRuntimes.values(),
    ]),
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

async function loadDynamicRuntime(
  resolution: IcebergWarehouseRuntimeResolution,
  dynamicRuntimes: Map<string, PreparedCatalogRuntime>,
  dynamicLoads: Map<string, Promise<PreparedCatalogRuntime>>,
  runtimeById: Map<string, PreparedCatalogRuntime>,
  warehouseNames: Map<string, string>,
  configuredRuntimes: readonly PreparedCatalogRuntime[],
  defaultRuntime: PreparedCatalogRuntime,
  defaultWarehouse: string,
): Promise<PreparedCatalogRuntime> {
  if (!isValidWarehouseRouteId(resolution.id)) {
    throw new HttpError(
      400,
      'Warehouse registry returned an invalid warehouse ID',
      'BadRequestException',
    );
  }
  if (runtimeById.has(resolution.id) && !dynamicRuntimes.has(resolution.id)) {
    throw new HttpError(
      409,
      'Warehouse ID conflicts with a configured warehouse',
      'ConflictException',
    );
  }
  const existing = dynamicRuntimes.get(resolution.id);
  if (existing) {
    return existing;
  }
  const pending = dynamicLoads.get(resolution.id);
  if (pending) {
    return await pending;
  }
  const loading = (async () => {
    const serverOptions = await resolution.load();
    try {
      for (const configured of configuredRuntimes) {
        if (await locationsOverlap(
          configured.options.catalog.warehouse,
          serverOptions.catalog.warehouse,
        )) {
          throw new HttpError(
            400,
            'Warehouse storage root overlaps a configured warehouse',
            'BadRequestException',
          );
        }
      }
      for (const dynamic of dynamicRuntimes.values()) {
        if (await locationsOverlap(
          dynamic.options.catalog.warehouse,
          serverOptions.catalog.warehouse,
        )) {
          throw new HttpError(
            400,
            'Warehouse storage root overlaps another warehouse',
            'BadRequestException',
          );
        }
      }
      const catalogName = serverOptions.catalog.name;
      const existingCatalogRoute = warehouseNames.get(catalogName);
      if (existingCatalogRoute && existingCatalogRoute !== resolution.id) {
        throw new HttpError(
          409,
          'Warehouse catalog name is already in use',
          'ConflictException',
        );
      }
      const runtime = prepareCatalogRuntime(
        { ...serverOptions, prefix: resolution.id },
        defaultRuntime.state,
        {
          id: resolution.id,
          defaultId: defaultWarehouse,
          registryManaged: true,
        },
        [
          ...configuredRuntimes.map((runtime) => runtime.options.catalog),
          serverOptions.catalog,
        ],
      );
      dynamicRuntimes.set(resolution.id, runtime);
      runtimeById.set(resolution.id, runtime);
      warehouseNames.set(catalogName, resolution.id);
      return runtime;
    } catch (error) {
      try {
        await closeUnpreparedWarehouse(serverOptions);
      } catch (closeError) {
        throw new AggregateError(
          [error, closeError],
          'Dynamic warehouse setup and cleanup failed',
        );
      }
      throw error;
    }
  })();
  dynamicLoads.set(resolution.id, loading);
  try {
    return await loading;
  } finally {
    if (dynamicLoads.get(resolution.id) === loading) {
      dynamicLoads.delete(resolution.id);
    }
  }
}

async function closeUnpreparedWarehouse(
  options: Omit<IcebergServerOptions, 'prefix'>,
): Promise<void> {
  const errors: unknown[] = [];
  if (options.closeCatalog) {
    try {
      await options.catalog.close?.();
    } catch (error) {
      errors.push(error);
    }
  }
  try {
    await options.snapshotValidationCache?.close?.();
  } catch (error) {
    errors.push(error);
  }
  if (errors.length > 0) {
    throw new AggregateError(errors, 'Failed to clean up warehouse setup');
  }
}
