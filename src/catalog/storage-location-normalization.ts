import { isAbsolute, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const uriScheme = /^[a-z][a-z\d+.-]*:/iu;
const normalizedLocationCache = new Map<
  string,
  NormalizedStorageLocation | null
>();
const normalizedLocationCacheLimit = 4_096;

export interface RemoteLocation {
  origin: string;
  canonicalOrigin: string;
  storage: string;
  path: string;
  containmentPath: string;
  hasEncodedParentSegment: boolean;
}

export interface NormalizedStorageLocation {
  kind: 'local' | 'remote';
  storage: string;
  path: string;
  containmentPath?: string;
  canonicalLocation: string;
  canonicalOrigin?: string;
  origin?: string;
  indexOrigins?: readonly string[];
  localPaths?: readonly string[];
  hasEncodedParentSegment: boolean;
}

export function normalizeStorageLocation(
  input: string | URL,
): NormalizedStorageLocation | undefined {
  const source = input instanceof URL ? input.href : input;
  const cacheable = input instanceof URL || isAbsolute(source) ||
    uriScheme.test(source);
  if (cacheable && normalizedLocationCache.has(source)) {
    const cached = normalizedLocationCache.get(source);
    normalizedLocationCache.delete(source);
    normalizedLocationCache.set(source, cached ?? null);
    return cached ? cloneNormalizedLocation(cached) : undefined;
  }
  const normalized = normalizeStorageLocationUncached(source);
  if (cacheable) {
    const cached = normalized
      ? freezeNormalizedLocation(normalized)
      : null;
    normalizedLocationCache.set(source, cached);
    while (normalizedLocationCache.size > normalizedLocationCacheLimit) {
      const oldestSource = normalizedLocationCache.keys().next().value;
      if (oldestSource === undefined) {
        break;
      }
      normalizedLocationCache.delete(
        oldestSource,
      );
    }
  }
  return normalized;
}

function normalizeStorageLocationUncached(
  source: string,
): NormalizedStorageLocation | undefined {
  const localPaths = localPathCandidates(source);
  if (localPaths) {
    return normalizeLocalLocation(source, localPaths);
  }
  if (!uriScheme.test(source) || /^file:/iu.test(source)) {
    return;
  }
  if (/^(?:abfss?|wasbs?):\/\//iu.test(source)) {
    return normalizeAzureLocation(source);
  }
  return normalizeRemoteLocation(source);
}

function cloneNormalizedLocation(
  location: NormalizedStorageLocation,
): NormalizedStorageLocation {
  return {
    ...location,
    ...(location.indexOrigins && {
      indexOrigins: [...location.indexOrigins],
    }),
    ...(location.localPaths && { localPaths: [...location.localPaths] }),
  };
}

function freezeNormalizedLocation(
  location: NormalizedStorageLocation,
): NormalizedStorageLocation {
  const frozen = cloneNormalizedLocation(location);
  if (frozen.indexOrigins) {
    Object.freeze(frozen.indexOrigins);
  }
  if (frozen.localPaths) {
    Object.freeze(frozen.localPaths);
  }
  return Object.freeze(frozen);
}

function normalizeLocalLocation(
  source: string,
  localPaths: readonly string[],
): NormalizedStorageLocation | undefined {
  const primary = localPaths[0];
  if (!primary) {
    return;
  }
  return {
    kind: 'local',
    storage: 'file:',
    path: primary,
    canonicalLocation: pathToFileURL(primary).href,
    localPaths,
    hasEncodedParentSegment: /^file:/iu.test(source) &&
      hasEncodedParentSegment(source),
  };
}

function normalizeAzureLocation(
  source: string,
): NormalizedStorageLocation | undefined {
  const match = /^(abfss?|wasbs?):\/\/([^/]+)(\/[^?#]*)?/iu.exec(source);
  const protocol = match?.[1]?.toLowerCase();
  const authority = match?.[2];
  if (!protocol || !authority) {
    return;
  }
  const path = match?.[3] ?? '/';
  const separator = authority.lastIndexOf('@');
  const container = separator > 0 ? authority.slice(0, separator) : undefined;
  const host = separator > 0 ? authority.slice(separator + 1) : undefined;
  if (!container || !host) {
    return;
  }
  const normalizedHost = normalizeAzureHost(host);
  if (!normalizedHost || !isValidAzureContainer(container, normalizedHost)) {
    return;
  }
  const normalizedContainer = container.toLowerCase();
  const canonicalOrigin = `abfss://${normalizedContainer}@${normalizedHost}`;
  const blobHost = normalizedHost.replace('.dfs.', '.blob.');
  const indexOrigins = [normalizedHost, blobHost].flatMap((serviceHost) =>
    ['abfss', 'abfs', 'wasbs', 'wasb'].map((scheme) =>
      `${scheme}://${normalizedContainer}@${serviceHost}`
    )
  );
  return {
    kind: 'remote',
    storage: `azure:${normalizedHost}/${normalizedContainer}`,
    path,
    containmentPath: normalizedRemotePath(path),
    canonicalLocation: canonicalOrigin + path,
    canonicalOrigin,
    origin: `${protocol}://${authority}`,
    indexOrigins,
    hasEncodedParentSegment: hasEncodedParentSegment(path),
  };
}

function normalizeAzureHost(host: string): string | undefined {
  try {
    const parsed = new URL(`https://${host}`);
    if (parsed.port) {
      return;
    }
    return parsed.hostname.toLowerCase().replace('.blob.', '.dfs.');
  } catch {
    return;
  }
}

function isValidAzureContainer(container: string, host: string): boolean {
  const oneLakePattern = new RegExp(
    '^((?:[a-z0-9]+-)?onelake)\\.(?:dfs|blob)\\.' +
      'fabric\\.microsoft\\.com$',
    'u',
  );
  const azureStoragePattern = new RegExp(
    '^[a-z0-9]{3,24}(?:-secondary)?\\.dfs\\.' +
      '(?:privatelink\\.)?core\\.' +
      '(?:windows\\.net|usgovcloudapi\\.net|chinacloudapi\\.cn)$',
    'u',
  );
  const oneLake = oneLakePattern.test(host);
  const azureStorage = azureStoragePattern.test(host);
  const validContainer = oneLake
    ? /^[A-Za-z0-9][A-Za-z0-9_-]*$/u.test(container)
    : /^\$?[a-z0-9][a-z0-9-]*$/iu.test(container);
  return (oneLake || azureStorage) && validContainer;
}

function normalizeRemoteLocation(
  source: string,
): NormalizedStorageLocation | undefined {
  const match = /^([a-z][a-z\d+.-]*):\/\/([^/?#]*)(\/[^?#]*)?/iu.exec(
    source,
  );
  const scheme = match?.[1]?.toLowerCase();
  const authority = match?.[2];
  if (!scheme || !authority) {
    return;
  }
  const path = match?.[3] ?? '/';
  let parsed: URL;
  try {
    parsed = new URL(`${scheme}://${authority}/`);
  } catch {
    return;
  }
  const protocol = normalizeRemoteProtocol(scheme);
  const credentials = remoteCredentials(parsed);
  const canonicalAuthority = `${credentials}${parsed.host.toLowerCase()}`;
  const canonicalOrigin = `${protocol}://${canonicalAuthority}`;
  return {
    kind: 'remote',
    storage: `${protocol}:${canonicalAuthority}`,
    path,
    containmentPath: normalizedRemotePath(path),
    canonicalLocation: canonicalOrigin + path,
    canonicalOrigin,
    origin: `${scheme}://${credentials}${parsed.host.toLowerCase()}`,
    indexOrigins: remoteIndexOrigins(
      protocol,
      canonicalAuthority,
      canonicalOrigin,
    ),
    hasEncodedParentSegment: hasEncodedParentSegment(path),
  };
}

function normalizeRemoteProtocol(scheme: string): string {
  if (/^s3[an]?$/iu.test(scheme)) {
    return 's3';
  }
  if (scheme === 'gcs') {
    return 'gs';
  }
  return scheme;
}

function remoteCredentials(parsed: URL): string {
  if (!parsed.username && !parsed.password) {
    return '';
  }
  const password = parsed.password ? `:${parsed.password}` : '';
  return `${parsed.username}${password}@`;
}

function remoteIndexOrigins(
  protocol: string,
  authority: string,
  canonicalOrigin: string,
): readonly string[] {
  if (protocol === 's3') {
    return ['s3', 's3a', 's3n'].map((alias) => `${alias}://${authority}`);
  }
  if (protocol === 'gs') {
    return ['gs', 'gcs'].map((alias) => `${alias}://${authority}`);
  }
  return [canonicalOrigin];
}

function localPathCandidates(location: string): readonly string[] | undefined {
  if (/^file:\/(?!\/)/iu.test(location)) {
    return legacyFileUrlPaths(location);
  }
  if (/^file:/iu.test(location)) {
    try {
      return [resolve(fileURLToPath(escapeLiteralFileDelimiters(location)))];
    } catch {
      return;
    }
  }
  if (isAbsolute(location)) {
    return [resolve(location)];
  }
}

/**
 * Every path a reader could open for a `file:` location: the literal text and
 * each successive percent-decoding of it (only ASCII escapes, which are the
 * ones that can spell `.`, `/`, or `\`). Hadoop-style `file:/` data paths keep
 * partition values encoded (`tenant=..%2Fx`), and readers differ in how many
 * times they decode, so a containment check must hold for all of them.
 */
export function fileLocationReadings(location: string): readonly string[] {
  if (!/^file:/iu.test(location)) {
    return [];
  }
  const text = location.startsWith('file://')
    ? location.slice(location.indexOf('/', 'file://'.length))
    : location.slice('file:'.length);
  // A literal `.` or `..` is resolved by the filesystem, through symlinks,
  // so it cannot be checked by reading the text.
  if (!isAbsolute(text) || text.split('/').some((part) =>
    part === '.' || part === '..')) {
    return [];
  }
  const readings = [resolve(text)];
  let current = text;
  for (let pass = 0; pass < 8; pass += 1) {
    const next = current.replace(/%([0-7][\da-f])/giu, (_match, hex: string) =>
      String.fromCharCode(Number.parseInt(hex, 16)));
    if (next === current) {
      break;
    }
    readings.push(resolve(next));
    current = next;
  }
  return readings;
}

function legacyFileUrlPaths(location: string): readonly string[] {
  const literal = location.slice('file:'.length);
  if (/%25/iu.test(literal)) {
    return [resolve(literal)];
  }
  let decoded: string | undefined;
  try {
    decoded = fileURLToPath(escapeLiteralFileDelimiters(location));
  } catch {
    decoded = undefined;
  }
  if (decoded && resolve(decoded) !== resolve(literal)) {
    return [resolve(literal), resolve(decoded)];
  }
  return [resolve(literal)];
}

export function escapeLiteralFileDelimiters(location: string): string {
  const pathStart = location.startsWith('file://')
    ? location.indexOf('/', 'file://'.length)
    : 'file:'.length;
  if (pathStart < 0) {
    return location;
  }
  return location.slice(0, pathStart) +
    location.slice(pathStart).replace(/[?#]/gu, (value) =>
      value === '?' ? '%3F' : '%23'
    );
}

function hasEncodedParentSegment(path: string): boolean {
  let current = path;
  for (let pass = 0; pass < 8; pass += 1) {
    const result = decodeSegments(current);
    if (result.parentSegment) {
      return true;
    }
    if (!result.decodedAny) {
      return false;
    }
    current = result.path;
  }
  return true;
}

function decodeSegments(path: string): {
  path: string;
  decodedAny: boolean;
  parentSegment: boolean;
} {
  let decodedAny = false;
  const segments = path.split(/[\\/]/u).map((segment) => {
    try {
      const decoded = decodeURIComponent(segment);
      decodedAny ||= decoded !== segment;
      return decoded;
    } catch {
      return segment;
    }
  });
  return {
    path: segments.join('/'),
    decodedAny,
    parentSegment: segments.includes('..'),
  };
}

function normalizedRemotePath(path: string): string {
  let collapsed = path.replace(/\/{2,}/gu, '/');
  if (collapsed.length > 1 && collapsed.endsWith('/')) {
    collapsed = collapsed.slice(0, -1);
  }
  return collapsed === '/' ? '' : collapsed;
}
