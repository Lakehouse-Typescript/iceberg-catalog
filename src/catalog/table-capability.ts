import { backendValidatesTableLocationOverlaps } from './backend-validation.js';
import type { IcebergCatalogBackend, IcebergServerOptions } from './types.js';

function supportsTablePublication(catalog: IcebergCatalogBackend) {
  const checksLocations = typeof catalog.listTableLocations === 'function' ||
    backendValidatesTableLocationOverlaps(catalog);
  return checksLocations &&
    (typeof catalog.softDeleteTabular !== 'function' ||
      typeof catalog.listDeletedTabularsPage === 'function');
}

export function catalogTableCapabilities(
  options: Pick<IcebergServerOptions, 'catalog' | 'softDelete'>,
) {
  const { catalog } = options;
  const publishesTables = supportsTablePublication(catalog);
  return {
    createsTables: publishesTables && typeof catalog.createTable === 'function',
    registersTables: publishesTables &&
      typeof catalog.registerTable === 'function' &&
      supportsTableRegistrationHistory(options),
  };
}

export function supportsTableRegistrationHistory(
  { catalog, softDelete }: Pick<IcebergServerOptions, 'catalog' | 'softDelete'>,
) {
  return softDelete !== false &&
    typeof catalog.softDeleteTabular === 'function' &&
    typeof catalog.listDeletedTabularsPage === 'function';
}
