import { locationsOverlap } from '../locations.js';
import type { IcebergServerOptions } from '../types.js';
import type { createRequestHandler } from './request-handler.js';
import type { createFetchRequestHandler } from './fetch-handler.js';
import type { RequestContext } from './request-context.js';
import type { ServerRuntimeState } from './state.js';

export interface PreparedCatalogRuntime {
  options: IcebergServerOptions;
  state: ServerRuntimeState;
  handler: ReturnType<typeof createRequestHandler>;
  fetchHandler: ReturnType<typeof createFetchRequestHandler>;
  context: RequestContext;
  requestTimeoutMs: number;
  shutdownTimeoutMs: number;
  disposeValidation: () => void;
}

export async function closeWarehouseResources(
  runtimes: readonly PreparedCatalogRuntime[],
): Promise<void> {
  const errors: unknown[] = [];
  const closedResources = new Set<object>();
  for (const runtime of runtimes) {
    runtime.disposeValidation();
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

export async function validateWarehouseRoots(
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
