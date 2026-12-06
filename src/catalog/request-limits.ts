import type { CatalogServerRuntimeConfig } from './server/runtime-config.js';

export function httpRequestBodyLimit(
  runtimeConfig: CatalogServerRuntimeConfig,
): number {
  return runtimeConfig.http.maxRequestBodyBytes;
}
