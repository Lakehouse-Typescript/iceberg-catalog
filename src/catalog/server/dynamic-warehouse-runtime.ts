import { HttpError } from '../../shared/http-utils.js';
import { locationsOverlap } from '../locations.js';
import type { IcebergWarehouseRuntimeResolution } from
  '../multi-warehouse-types.js';
import type { IcebergServerOptions } from '../types.js';
import type { PreparedCatalogRuntime } from './multi-warehouse-lifecycle.js';
import { closeUnpreparedWarehouse } from './lifecycle.js';
import type { ServerRuntimeState } from './state.js';
import { isValidWarehouseRouteId } from './warehouse-routing.js';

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

export async function loadDynamicRuntime(
  resolution: IcebergWarehouseRuntimeResolution,
  dynamicRuntimes: Map<string, PreparedCatalogRuntime>,
  dynamicLoads: Map<string, Promise<PreparedCatalogRuntime>>,
  runtimeById: Map<string, PreparedCatalogRuntime>,
  warehouseNames: Map<string, string>,
  configuredRuntimes: readonly PreparedCatalogRuntime[],
  defaultRuntime: PreparedCatalogRuntime,
  defaultWarehouse: string,
  authenticate: IcebergServerOptions['authenticate'],
  allowedHosts: IcebergServerOptions['allowedHosts'],
  prepareRuntime: CatalogRuntimePreparer,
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
