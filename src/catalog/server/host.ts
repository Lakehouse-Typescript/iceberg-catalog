import type { IncomingMessage } from 'node:http';
import { HttpError } from '../../shared/http-utils.js';
import type { IcebergServerOptions } from '../types.js';

export function normalizeHost(host: string): string | undefined {
  try {
    const hostname = new URL(`http://${host}`).hostname.toLowerCase();
    return hostname.startsWith('[') && hostname.endsWith(']')
      ? hostname.slice(1, -1)
      : hostname.replace(/\.$/u, '');
  } catch {
    return;
  }
}

export function assertAllowedHost(
  request: IncomingMessage,
  options: IcebergServerOptions,
): void {
  const supplied = request.headers.host;
  const hostname = supplied && normalizeHost(supplied);
  const allowed = (options.allowedHosts ?? [
    'localhost',
    '127.0.0.1',
    '::1',
  ]).map(normalizeHost).filter(
    (hostName): hostName is string => hostName !== undefined,
  );
  if (!hostname || !allowed.includes(hostname)) {
    throw new HttpError(
      421,
      'Host is not allowed',
      'MisdirectedRequestException',
    );
  }
}
