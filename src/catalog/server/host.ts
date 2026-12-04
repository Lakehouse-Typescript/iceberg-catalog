import type { IncomingMessage } from 'node:http';
import { isIP } from 'node:net';
import { HttpError } from '../../shared/http-utils.js';
import type { IcebergServerOptions } from '../types.js';

const defaultAllowedHosts: readonly string[] = [
  'localhost',
  '127.0.0.1',
  '[::1]',
];
const normalizedHosts = new Map<string, string | null>();
const allowedHostnamesByOptions = new WeakMap<
  IcebergServerOptions,
  { configured: readonly string[]; hostnames: ReadonlySet<string> }
>();

export function normalizeHost(host: string): string | undefined {
  const cached = normalizedHosts.get(host);
  if (cached !== undefined) {
    normalizedHosts.delete(host);
    normalizedHosts.set(host, cached);
    return cached ?? undefined;
  }
  let hostname: string | undefined;
  if (!host || host !== host.trim() || containsControlCharacter(host) ||
    /[@/\\?#\s]/u.test(host)) {
    return undefined;
  }
  try {
    let candidate: string;
    const ipv6 = /^\[([^\]]+)\](?::(\d+))?$/u.exec(host);
    if (ipv6) {
      if (isIP(ipv6[1] ?? '') !== 6 || !validPort(ipv6[2])) {
        return undefined;
      }
      candidate = host;
    } else {
      const hostPort = /^([^:]+)(?::(\d+))?$/u.exec(host);
      const name = hostPort?.[1];
      if (!name || !validPort(hostPort?.[2]) || name.includes('..')) {
        return undefined;
      }
      candidate = host;
    }
    const parsed = new URL(`http://${candidate}`).hostname.toLowerCase();
    if (isIP(parsed.replace(/^\[|\]$/gu, '')) === 0 &&
      !isValidDnsHostname(parsed)) {
      return undefined;
    }
    hostname = parsed.startsWith('[') && parsed.endsWith(']')
      ? parsed.slice(1, -1)
      : parsed.replace(/\.$/u, '');
  } catch {
    hostname = undefined;
  }
  normalizedHosts.set(host, hostname ?? null);
  if (normalizedHosts.size > 128) {
    const oldestHost = normalizedHosts.keys().next().value;
    if (oldestHost !== undefined) {
      normalizedHosts.delete(oldestHost);
    }
  }
  return hostname;
}

function isValidDnsHostname(hostname: string): boolean {
  const normalized = hostname.endsWith('.')
    ? hostname.slice(0, -1)
    : hostname;
  return normalized.split('.').every(isValidDnsLabel);
}

function isValidDnsLabel(label: string): boolean {
  return label.length <= 63 &&
    /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/u.test(label);
}

function containsControlCharacter(value: string): boolean {
  for (const character of value) {
    const code = character.codePointAt(0);
    if (code !== undefined && (code <= 0x1f || code === 0x7f)) {
      return true;
    }
  }
  return false;
}

function validPort(port: string | undefined): boolean {
  return port === undefined || (
    /^\d{1,5}$/u.test(port) && Number(port) <= 65_535
  );
}

export function assertAllowedHost(
  request: IncomingMessage,
  options: IcebergServerOptions,
): void {
  const supplied = request.headers.host;
  const hostname = supplied && normalizeHost(supplied);
  const configured = options.allowedHosts ?? defaultAllowedHosts;
  let allowed = allowedHostnamesByOptions.get(options);
  if (
    !allowed ||
    allowed.configured.length !== configured.length ||
    configured.some((host, index) => host !== allowed?.configured[index])
  ) {
    allowed = {
      configured: [...configured],
      hostnames: new Set(configured.map(normalizeHost).filter(
        (hostName): hostName is string => hostName !== undefined,
      )),
    };
    allowedHostnamesByOptions.set(options, allowed);
  }
  if (!hostname || !allowed.hostnames.has(hostname)) {
    request.pause();
    throw new HttpError(
      421,
      'Host is not allowed',
      'MisdirectedRequestException',
      undefined,
      true,
    );
  }
}
