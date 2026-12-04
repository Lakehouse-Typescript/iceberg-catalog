import type { IncomingMessage } from 'node:http';
import { HttpError } from '../../shared/http-utils.js';
import { awaitWithSignal } from '../../shared/async-utils.js';
import { assertNoUrlQueryOrFragment } from '../../metadata/path-guard.js';
import { isLocationWithin, locationsOverlap } from '../locations.js';
import type {
  IcebergMultiWarehouseServerOptions,
  IcebergWarehouseRuntimeResolution,
} from '../multi-warehouse-types.js';
import type { IcebergServerOptions } from '../types.js';
import { closeWarehouseResources } from './multi-warehouse-lifecycle.js';
import type { PreparedCatalogRuntime } from './multi-warehouse-lifecycle.js';
import { closeUnpreparedWarehouse } from './lifecycle.js';
import {
  createServerRuntimeState,
  waitForSqlWork,
  type ServerRuntimeState,
} from './state.js';
import {
  isWarehouseManagementActionRequest,
  isValidWarehouseRouteId,
  routeIdForRequest,
  warehouseReferenceForRequest,
} from './warehouse-routing.js';

type CatalogRuntimePreparer = (
  options: IcebergServerOptions,
  state: ServerRuntimeState,
  warehouseRoute?: {
    readonly id: string;
    readonly defaultId: string;
    readonly registryManaged?: boolean;
  },
  healthCatalogs?: readonly IcebergServerOptions['catalog'][],
) => PreparedCatalogRuntime;

interface DynamicRuntimeLoadOptions {
  readonly resolution: IcebergWarehouseRuntimeResolution;
  readonly dynamicRuntimes: Map<string, PreparedCatalogRuntime>;
  readonly dynamicLoads: Map<string, Promise<PreparedCatalogRuntime>>;
  readonly runtimeById: Map<string, PreparedCatalogRuntime>;
  readonly warehouseNames: Map<string, string>;
  readonly configuredRuntimes: readonly PreparedCatalogRuntime[];
  readonly defaultWarehouse: string;
  readonly authenticate: IcebergServerOptions['authenticate'];
  readonly allowedHosts: IcebergServerOptions['allowedHosts'];
  readonly allowedWarehouseRoots:
    IcebergMultiWarehouseServerOptions['allowedWarehouseRoots'];
  readonly prepareRuntime: CatalogRuntimePreparer;
}

async function assertAllowedWarehouseStorageLocation(
  location: string,
  allowedRoots: readonly (string | URL)[],
): Promise<void> {
  assertNoUrlQueryOrFragment(location);
  for (const root of allowedRoots) {
    assertNoUrlQueryOrFragment(String(root));
    if (await isLocationWithin(String(root), location)) {
      return;
    }
  }
  throw new HttpError(
    403,
    'Warehouse storage location is outside the configured roots',
    'AccessDeniedException',
  );
}

async function assertWarehouseLocationDoesNotOverlap(
  location: string,
  runtimes: Iterable<PreparedCatalogRuntime, unknown, unknown>,
  message: string,
): Promise<void> {
  for (const runtime of runtimes) {
    if (await locationsOverlap(runtime.options.catalog.warehouse, location)) {
      throw new HttpError(400, message, 'BadRequestException');
    }
  }
}

function assertDynamicWarehouseCatalogNameAvailable(
  catalogName: string,
  routeId: string,
  warehouseNames: ReadonlyMap<string, string>,
): void {
  const existingRoute = warehouseNames.get(catalogName);
  if (existingRoute && existingRoute !== routeId) {
    throw new HttpError(
      409,
      'Warehouse catalog name is already in use',
      'ConflictException',
    );
  }
}

export async function loadDynamicRuntime(
  loadOptions: DynamicRuntimeLoadOptions,
): Promise<PreparedCatalogRuntime> {
  const {
    resolution,
    dynamicRuntimes,
    dynamicLoads,
    runtimeById,
    warehouseNames,
    configuredRuntimes,
    defaultWarehouse,
    authenticate,
    allowedHosts,
    allowedWarehouseRoots,
    prepareRuntime,
  } = loadOptions;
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
      await assertAllowedWarehouseStorageLocation(
        serverOptions.catalog.warehouse,
        allowedWarehouseRoots ?? [],
      );
      await assertWarehouseLocationDoesNotOverlap(
        serverOptions.catalog.warehouse,
        configuredRuntimes,
        'Warehouse storage root overlaps a configured warehouse',
      );
      await assertWarehouseLocationDoesNotOverlap(
        serverOptions.catalog.warehouse,
        dynamicRuntimes.values(),
        'Warehouse storage root overlaps another warehouse',
      );
      const catalogName = serverOptions.catalog.name;
      assertDynamicWarehouseCatalogNameAvailable(
        catalogName,
        resolution.id,
        warehouseNames,
      );
      const dynamicOptions: IcebergServerOptions = {
        ...serverOptions,
        authenticate,
        prefix: resolution.id,
      };
      delete dynamicOptions.allowedHosts;
      if (allowedHosts !== undefined) {
        dynamicOptions.allowedHosts = allowedHosts;
      }
      const runtime = prepareRuntime(
        dynamicOptions,
        createServerRuntimeState(),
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

interface DynamicWarehouseResolutionContext {
  readonly options: IcebergMultiWarehouseServerOptions;
  readonly defaultWarehouse: string;
  readonly defaultRuntime: PreparedCatalogRuntime;
  readonly runtimes: readonly PreparedCatalogRuntime[];
  readonly runtimeById: Map<string, PreparedCatalogRuntime>;
  readonly warehouseNames: Map<string, string>;
  readonly dynamicRuntimes: Map<string, PreparedCatalogRuntime>;
  readonly dynamicWarehouseReferences: Map<string, string>;
  readonly dynamicLoads: Map<string, Promise<PreparedCatalogRuntime>>;
  readonly retiringRuntimes: Map<string, Promise<void>>;
  readonly states: ServerRuntimeState[];
  readonly retirementErrors: unknown[];
  readonly prepareRuntime: CatalogRuntimePreparer;
}

async function waitForDynamicRuntimeDrain(
  state: ServerRuntimeState,
): Promise<void> {
  while (true) {
    const activeHandlers = [...state.activeHandlers];
    const activeWork = [...state.activeWork];
    if (activeHandlers.length || activeWork.length) {
      await Promise.allSettled([...activeHandlers, ...activeWork]);
      continue;
    }
    if (state.activeSqlRequests > 0) {
      await waitForSqlWork(state);
      continue;
    }
    return;
  }
}

function retireDynamicRuntime(
  id: string,
  context: DynamicWarehouseResolutionContext,
): void {
  if (context.retiringRuntimes.has(id)) {
    return;
  }
  let runtime = context.dynamicRuntimes.get(id);
  const pendingLoad = context.dynamicLoads.get(id);
  if (!runtime && !pendingLoad) {
    return;
  }
  if (runtime) {
    runtime.state.closingOrClosed = true;
  }
  let finishRetirement = () => {};
  const retirement = new Promise<void>((resolve) => {
    finishRetirement = resolve;
  });
  context.retiringRuntimes.set(id, retirement);
  void (async () => {
    try {
      if (!runtime && pendingLoad) {
        await Promise.allSettled([pendingLoad]);
        runtime = context.dynamicRuntimes.get(id);
      }
      if (runtime) {
        runtime.state.closingOrClosed = true;
        await waitForDynamicRuntimeDrain(runtime.state);
        await closeWarehouseResources([runtime]);
      }
    } catch (error) {
      context.retirementErrors.push(error);
    } finally {
      if (runtime && context.dynamicRuntimes.get(id) === runtime) {
        context.dynamicRuntimes.delete(id);
      }
      if (runtime && context.runtimeById.get(id) === runtime) {
        context.runtimeById.delete(id);
      }
      for (const [name, routeId] of context.warehouseNames) {
        if (routeId === id) {
          context.warehouseNames.delete(name);
        }
      }
      for (const [reference, runtimeId] of context.dynamicWarehouseReferences) {
        if (runtimeId === id) {
          context.dynamicWarehouseReferences.delete(reference);
        }
      }
      if (runtime) {
        const index = context.states.indexOf(runtime.state);
        if (index >= 0) {
          context.states.splice(index, 1);
        }
      }
      if (context.retiringRuntimes.get(id) === retirement) {
        context.retiringRuntimes.delete(id);
      }
      finishRetirement();
    }
  })();
}

function trackDynamicRuntimeState(
  runtime: PreparedCatalogRuntime,
  context: DynamicWarehouseResolutionContext,
): void {
  if (!context.states.includes(runtime.state)) {
    context.states.push(runtime.state);
  }
  if (context.defaultRuntime.state.closingOrClosed) {
    runtime.state.closingOrClosed = true;
  }
}

async function resolveMultiWarehouseRuntime(
  request: IncomingMessage,
  signal: AbortSignal,
  context: DynamicWarehouseResolutionContext,
): Promise<PreparedCatalogRuntime['context']> {
  const { defaultRuntime } = context;
  if (defaultRuntime.state.closingOrClosed) {
    throw new HttpError(
      503,
      'Catalog server is shutting down',
      'ServiceUnavailableException',
    );
  }
  signal.throwIfAborted();
  const warehouseManagementAction =
    isWarehouseManagementActionRequest(request);
  const routeId = routeIdForRequest(
    request,
    context.defaultWarehouse,
    context.warehouseNames,
  );
  const runtimeId = context.warehouseNames.get(routeId) ?? routeId;
  let runtime = warehouseManagementAction
    ? undefined
    : context.runtimeById.get(runtimeId);
  const requestedReference = warehouseReferenceForRequest(request);
  const reference = warehouseManagementAction
    ? undefined
    : requestedReference ??
      (context.dynamicRuntimes.has(routeId) ? routeId : undefined);
  const referencedRuntimeId = reference === undefined
    ? undefined
    : context.dynamicWarehouseReferences.get(reference) ??
      context.warehouseNames.get(reference);
  const dynamicRuntimeId = context.dynamicRuntimes.has(routeId)
    ? routeId
    : referencedRuntimeId;
  const hasCachedDynamicRuntime = dynamicRuntimeId !== undefined &&
    context.dynamicRuntimes.has(dynamicRuntimeId);
  const referenceSelectsConfiguredWarehouse = reference !== undefined &&
    (context.runtimeById.has(reference) ||
      context.warehouseNames.has(reference));
  if (
    reference !== undefined && context.options.resolveWarehouse &&
    (hasCachedDynamicRuntime ||
      !referenceSelectsConfiguredWarehouse)
  ) {
    const resolution = await awaitWithSignal(
      Promise.resolve(context.options.resolveWarehouse(reference, signal)),
      signal,
    );
    signal.throwIfAborted();
    if (resolution) {
      const retiring = context.retiringRuntimes.get(resolution.id);
      if (retiring) {
        await awaitWithSignal(retiring, signal);
      }
      const runtimePromise = loadDynamicRuntime(
        {
          resolution,
          dynamicRuntimes: context.dynamicRuntimes,
          dynamicLoads: context.dynamicLoads,
          runtimeById: context.runtimeById,
          warehouseNames: context.warehouseNames,
          configuredRuntimes: context.runtimes,
          defaultWarehouse: context.defaultWarehouse,
          authenticate: defaultRuntime.options.authenticate,
          allowedHosts: defaultRuntime.options.allowedHosts,
          allowedWarehouseRoots: context.options.allowedWarehouseRoots,
          prepareRuntime: context.prepareRuntime,
        },
      );
      void runtimePromise.then(
        (loadedRuntime) => {
          trackDynamicRuntimeState(loadedRuntime, context);
          context.dynamicWarehouseReferences.set(reference, resolution.id);
        },
        () => {},
      );
      runtime = await awaitWithSignal(runtimePromise, signal);
      const retirement = context.retiringRuntimes.get(resolution.id);
      if (retirement) {
        await awaitWithSignal(retirement, signal);
        throw new HttpError(404, 'Warehouse not found', 'NotFoundException');
      }
      trackDynamicRuntimeState(runtime, context);
      context.dynamicWarehouseReferences.set(reference, resolution.id);
      if (defaultRuntime.state.closingOrClosed) {
        throw new HttpError(
          503,
          'Catalog server is shutting down',
          'ServiceUnavailableException',
        );
      }
    } else if (hasCachedDynamicRuntime && dynamicRuntimeId !== undefined) {
      retireDynamicRuntime(dynamicRuntimeId, context);
      throw new HttpError(404, 'Warehouse not found', 'NotFoundException');
    }
  }
  signal.throwIfAborted();
  const selectedRuntime = runtime ?? defaultRuntime;
  let releaseRuntimeHandler = () => {};
  const runtimeHandler = new Promise<void>((resolve) => {
    releaseRuntimeHandler = resolve;
  });
  selectedRuntime.state.activeHandlers.add(runtimeHandler);
  let released = false;
  return {
    ...selectedRuntime.context,
    releaseRuntimeRequest() {
      if (released) {
        return;
      }
      released = true;
      selectedRuntime.state.activeHandlers.delete(runtimeHandler);
      releaseRuntimeHandler();
    },
  };
}

export function createDynamicWarehouseResolver(
  context: DynamicWarehouseResolutionContext,
): ((
  request: IncomingMessage,
  signal: AbortSignal,
) => Promise<PreparedCatalogRuntime['context']>) & {
  onWarehouseManagementAction(reference: string): void;
} {
  const resolve = (request: IncomingMessage, signal: AbortSignal) =>
    resolveMultiWarehouseRuntime(request, signal, context);
  return Object.assign(resolve, {
    onWarehouseManagementAction(reference: string) {
      const id = context.dynamicRuntimes.has(reference)
        ? reference
        : context.dynamicWarehouseReferences.get(reference) ??
          context.warehouseNames.get(reference);
      if (id) {
        retireDynamicRuntime(id, context);
      }
    },
  });
}
