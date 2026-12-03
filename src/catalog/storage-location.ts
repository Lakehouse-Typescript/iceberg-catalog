import { realpath } from 'node:fs/promises';
import {
  basename,
  dirname,
  isAbsolute,
  relative,
  resolve,
  sep,
} from 'node:path';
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

interface NormalizedStorageLocation {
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
      const oldest = normalizedLocationCache.keys().next();
      if (oldest.done) {
        break;
      }
      normalizedLocationCache.delete(oldest.value);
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

export async function isStorageLocationWithin(
  root: string | URL,
  location: string | URL,
): Promise<boolean> {
  try {
    const base = normalizeStorageLocation(root);
    const candidate = normalizeStorageLocation(location);
    if (!base || !candidate || !compatibleLocations(base, candidate)) {
      return false;
    }
    if (base.kind === 'remote') {
      return isRemoteLocationWithin(base, candidate);
    }
    return await isLocalLocationWithin(base, candidate);
  } catch {
    return false;
  }
}

function compatibleLocations(
  base: NormalizedStorageLocation | undefined,
  candidate: NormalizedStorageLocation | undefined,
): base is NormalizedStorageLocation {
  return base !== undefined && candidate !== undefined &&
    base.kind === candidate.kind && !base.hasEncodedParentSegment &&
    !candidate.hasEncodedParentSegment;
}

function isRemoteLocationWithin(
  base: NormalizedStorageLocation,
  candidate: NormalizedStorageLocation,
): boolean {
  if (base.storage !== candidate.storage) {
    return false;
  }
  const basePath = base.containmentPath ?? '';
  const candidatePath = candidate.containmentPath ?? '';
  const prefix = basePath === '' ? '/' : `${basePath}/`;
  return candidatePath === basePath || candidatePath.startsWith(prefix);
}

async function isLocalLocationWithin(
  base: NormalizedStorageLocation,
  candidate: NormalizedStorageLocation,
): Promise<boolean> {
  const roots = await Promise.all((base.localPaths ?? [base.path]).map(
    realPathOrResolve,
  ));
  const candidates = await Promise.all(
    (candidate.localPaths ?? [candidate.path]).map(realPathOrResolve),
  );
  return candidates.every((path) => roots.some((rootPath) => {
    const remainder = relative(rootPath, path);
    return remainder === '' || (
      remainder !== '..' && !remainder.startsWith(`..${sep}`) &&
      !isAbsolute(remainder)
    );
  }));
}

export async function storageLocationsOverlap(
  left: string | URL,
  right: string | URL,
): Promise<boolean> {
  const leftLocation = normalizeStorageLocation(left);
  const rightLocation = normalizeStorageLocation(right);
  if (
    leftLocation && rightLocation &&
    hasAmbiguousOverlap(leftLocation, rightLocation)
  ) {
    return leftLocation.kind === 'local' ||
      leftLocation.storage === rightLocation.storage;
  }
  return await isStorageLocationWithin(left, right) ||
    await isStorageLocationWithin(right, left);
}

function hasAmbiguousOverlap(
  left: NormalizedStorageLocation | undefined,
  right: NormalizedStorageLocation | undefined,
): left is NormalizedStorageLocation {
  return left !== undefined && right !== undefined &&
    left.kind === right.kind &&
    (left.hasEncodedParentSegment || right.hasEncodedParentSegment);
}

export function storageLocationLookupKeys(
  location: string | URL,
): readonly string[] {
  const normalized = normalizeStorageLocation(location);
  if (!normalized) {
    return [String(location)];
  }
  if (normalized.kind === 'local') {
    return [...new Set((normalized.localPaths ?? [normalized.path]).map(
      (path) => pathToFileURL(path).href,
    ))];
  }
  return (normalized.indexOrigins ?? [normalized.canonicalOrigin ?? ''])
    .filter(Boolean)
    .map((origin) => origin + normalized.path);
}

export function remoteLocation(location: string): RemoteLocation | undefined {
  const normalized = normalizeStorageLocation(location);
  if (
    normalized?.kind !== 'remote' || normalized.origin === undefined ||
    normalized.canonicalOrigin === undefined ||
    normalized.containmentPath === undefined
  ) {
    return;
  }
  return {
    origin: normalized.origin,
    canonicalOrigin: normalized.canonicalOrigin,
    storage: normalized.storage,
    path: normalized.path,
    containmentPath: normalized.containmentPath,
    hasEncodedParentSegment: normalized.hasEncodedParentSegment,
  };
}

export function localPath(location: string): string | undefined {
  const normalized = normalizeStorageLocation(location);
  return normalized?.kind === 'local'
    ? normalized.localPaths?.[0]
    : undefined;
}

export async function realPathOrResolve(path: string): Promise<string> {
  let candidate = resolve(path);
  const missing: string[] = [];
  while (true) {
    try {
      const existing = await realpath(candidate);
      return resolve(existing, ...missing);
    } catch (error) {
      if (!isMissingPathError(error)) {
        throw error;
      }
      const parent = dirname(candidate);
      if (parent === candidate) {
        throw error;
      }
      missing.unshift(basename(candidate));
      candidate = parent;
    }
  }
}

function isMissingPathError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null || !('code' in error)) {
    return false;
  }
  return error.code === 'ENOENT' || error.code === 'ENOTDIR';
}
