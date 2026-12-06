import type { IcebergServerOptions } from './types.js';

const defaultHttpRequestBodyBytes = 4 * 1024 * 1024;

export function httpRequestBodyLimit(
  options: Pick<IcebergServerOptions, 'limits'>,
): number {
  return options.limits?.http?.maxRequestBodyBytes ??
    defaultHttpRequestBodyBytes;
}
