import type {
  CatalogViewBackend,
  IcebergCatalogBackend,
} from './types.js';

function isCatalogViewBackend(
  catalog: IcebergCatalogBackend,
): catalog is IcebergCatalogBackend & CatalogViewBackend {
  return typeof catalog.listViews === 'function' &&
    typeof catalog.listTableLocations === 'function' &&
    typeof catalog.loadView === 'function' &&
    typeof catalog.createView === 'function' &&
    typeof catalog.registerView === 'function' &&
    typeof catalog.commitViewMetadata === 'function' &&
    typeof catalog.renameView === 'function' &&
    typeof catalog.dropView === 'function';
}

export function catalogViews(
  catalog: IcebergCatalogBackend,
): (IcebergCatalogBackend & CatalogViewBackend) | undefined {
  return isCatalogViewBackend(catalog) ? catalog : undefined;
}
