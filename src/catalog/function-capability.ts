import type {
  CatalogFunctionBackend,
  IcebergCatalogBackend,
} from './types.js';

function supportsCatalogFunctions(
  catalog: IcebergCatalogBackend,
): catalog is IcebergCatalogBackend & CatalogFunctionBackend {
  return typeof catalog.listFunctions === 'function' &&
    typeof catalog.loadFunction === 'function';
}

export function catalogFunctions(
  catalog: IcebergCatalogBackend,
): (IcebergCatalogBackend & CatalogFunctionBackend) | undefined {
  return supportsCatalogFunctions(catalog) ? catalog : undefined;
}
