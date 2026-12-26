import { dirname, isAbsolute, relative, resolve, sep } from 'node:path';
import { pathToFileURL } from 'node:url';
import { IcebergError } from 'iceberg-typescript';
import {
  escapeLiteralFileDelimiters,
  isStorageLocationWithin,
  localPath,
  normalizeStorageLocation,
  realPathOrResolve,
  remoteLocation,
  storageLocationsOverlap,
  type RemoteLocation,
} from './storage-location.js';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type {
  CatalogLocationLockRequest,
  IcebergCatalogBackend,
} from './types.js';

const uriScheme = /^[a-z][a-z\d+.-]*:/iu;

function remoteUrl(uri: string): RemoteLocation | undefined {
  return remoteLocation(uri);
}

function canonicalRemoteOrigin(location: RemoteLocation): string {
  return location.canonicalOrigin;
}

function remoteOrigin(location: RemoteLocation): string {
  return location.origin;
}

function remoteUrlPair(
  rootUrl: RemoteLocation | undefined,
  candidateUrl: RemoteLocation | undefined,
): {
  rootUrl: RemoteLocation;
  rootPath: string;
  candidatePath: string;
} | null | undefined {
  if (!rootUrl && !candidateUrl) {
    return;
  }
  if (!rootUrl || !candidateUrl || rootUrl.storage !== candidateUrl.storage) {
    return null;
  }
  if (
    rootUrl.hasEncodedParentSegment || candidateUrl.hasEncodedParentSegment
  ) {
    return null;
  }
  return {
    rootUrl,
    rootPath: rootUrl.containmentPath,
    candidatePath: candidateUrl.containmentPath,
  };
}

function remotePathPair(
  root: string,
  candidate: string,
): ReturnType<typeof remoteUrlPair> {
  return remoteUrlPair(remoteLocation(root), remoteLocation(candidate));
}

function assertUnambiguousRemotePath(path: string): void {
  if (path.split('/').some((part) => /%(?:25)*(?:2f|5c)/iu.test(part))) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Storage location path segments cannot contain encoded separators',
    );
  }
}

export function namespaceLocationFor(
  warehouse: string,
  namespace: readonly string[],
): string {
  const remote = remoteUrl(warehouse);
  if (remote) {
    const parts = namespace.map(encodeURIComponent);
    return [warehouse.replace(/\/+$/u, ''), ...parts].join('/');
  }
  const root = localPath(warehouse) ?? resolve(warehouse);
  const parts = namespace.map(localNamespacePathSegment);
  const path = resolve(root, ...parts);
  // A mapped segment already has a literal folder name such as q~3Fmark.
  // Persist it as the metastore reads it, without escaping the tilde again.
  return parts.some((part, index) => part !== namespace[index])
    ? literalFileLocation(path)
    : pathToFileURL(path).href;
}

export function namespaceLocationNeedsStoredOverride(
  warehouse: string,
  namespace: readonly string[],
): boolean {
  return !remoteUrl(warehouse) &&
    namespace.some((part) => /[?#%~]/u.test(part));
}

function localNamespacePathSegment(part: string): string {
  // The catalog's local metastore emits legacy `file:/` paths. A literal
  // query, fragment, or percent escape in one segment then has two possible
  // path readings, so give these names an unambiguous physical folder name.
  return part.replace(/[?#%~]/gu, (character) =>
    `~${character.charCodeAt(0).toString(16).toUpperCase().padStart(2, '0')}`
  );
}

export async function loadNamespaceLocation(
  catalog: Pick<IcebergCatalogBackend, 'loadNamespace'>,
  warehouse: string,
  namespace: readonly string[],
  signal?: AbortSignal,
): Promise<string> {
  const properties = await catalog.loadNamespace(
    namespace,
    signal === undefined ? undefined : { signal },
  );
  return properties.location ?? namespaceLocationFor(warehouse, namespace);
}

function literalFileLocation(path: string): string {
  const pathname = sep === '\\' ? '/' + path.replaceAll('\\', '/') : path;
  return 'file:' + pathname;
}

export function formatLocalLocation(source: string, path: string): string {
  // The metastore reads Hadoop-style file:/ paths literally. Encoding them
  // again would move a child of "tenant one" into a "tenant%20one" folder.
  return /^file:\/(?!\/)/iu.test(source)
    ? literalFileLocation(path)
    : pathToFileURL(path).href;
}

export function tableLocationFor(
  namespaceLocation: string,
  tableName: string,
): string {
  const part = `table-${tableName}`;
  const remote = remoteUrl(namespaceLocation);
  if (remote) {
    return [
      namespaceLocation.replace(/\/+$/u, ''),
      encodeURIComponent(part),
    ].join('/');
  }
  const root = localPath(namespaceLocation) ?? resolve(namespaceLocation);
  return formatLocalLocation(namespaceLocation, resolve(root, part));
}

export function tableLocationForNamespace(
  warehouse: string,
  namespace: readonly string[],
  namespaceLocation: string,
  tableName: string,
): string {
  const location = canonicalStorageLocation(namespaceLocation) ===
      canonicalStorageLocation(warehouse)
    ? namespaceLocationFor(warehouse, namespace)
    : namespaceLocation;
  return tableLocationFor(location, tableName);
}

export function resolveTableLocation(root: string, path: string): string {
  if (uriScheme.test(path)) {
    if (!/^file:/iu.test(path) || /^file:\/(?!\/)/iu.test(path)) {
      return path;
    }
    return escapeLiteralFileDelimiters(path);
  }
  const remote = remoteLocation(root);
  if (remote) {
    return path.startsWith('/')
      ? `${remoteOrigin(remote)}${path}`
      : `${remoteOrigin(remote)}${remote.path.replace(/\/+$/u, '')}/${path}`;
  }
  const local = localPath(root);
  if (!local) {
    return path;
  }
  return formatLocalLocation(root, resolve(local, path));
}

export type LocationChecker = (
  candidate: string,
  strict?: boolean,
) => Promise<boolean>;

export function createLocationChecker(root: string): LocationChecker {
  return async (candidate, strict = false) => {
    if (!await isStorageLocationWithin(root, candidate)) {
      return false;
    }
    return !strict || !await isStorageLocationWithin(candidate, root);
  };
}

export async function isLocationWithin(
  root: string,
  candidate: string,
  strict = false,
): Promise<boolean> {
  return await createLocationChecker(root)(candidate, strict);
}

export function canonicalStorageLocation(location: string): string {
  const normalized = normalizeStorageLocation(location);
  if (normalized) {
    return normalized.canonicalLocation;
  }
  try {
    return new URL(location).href;
  } catch {
    return location;
  }
}

export function parentStorageLocation(
  location: string,
): string | undefined {
  const remote = remoteLocation(location);
  if (remote) {
    const path = remote.containmentPath;
    const separator = path.lastIndexOf('/');
    const parent = separator <= 0 ? '/' : path.slice(0, separator + 1);
    return `${canonicalRemoteOrigin(remote)}${parent}`;
  }
  const local = localPath(location);
  if (local) {
    return pathToFileURL(resolve(dirname(local)) + sep).href;
  }
  try {
    return new URL('.', location).href;
  } catch {
    return;
  }
}

export async function assertLocationWithin(
  root: string,
  candidate: string,
  strict = false,
  message = 'Referenced location is outside its allowed root',
): Promise<void> {
  if (!await isLocationWithin(root, candidate, strict)) {
    throw new IcebergError('ACCESS_DENIED', message);
  }
}

export async function assertTableLocationWithinNamespace(
  warehouse: string,
  namespaceLocation: string,
  tableLocation: string,
): Promise<void> {
  await assertLocationWithin(
    warehouse,
    tableLocation,
    true,
    'Table locations must be inside the configured warehouse',
  );
  await assertLocationWithin(
    namespaceLocation,
    tableLocation,
    true,
    'Table locations must be inside their namespace location',
  );
}

export async function locationsOverlap(
  left: string,
  right: string,
): Promise<boolean> {
  return await storageLocationsOverlap(left, right);
}

export async function tableLocationLockKey(
  warehouse: string,
  location: string,
): Promise<string | undefined> {
  const remote = remotePathPair(warehouse, location);
  if (remote !== undefined) {
    if (remote) {
      assertUnambiguousRemotePath(remote.candidatePath);
    }
    if (!remote) {
      return;
    }
    if (!remote.candidatePath.startsWith(`${remote.rootPath}/`)) {
      return;
    }
    const first = remote.candidatePath.slice(remote.rootPath.length + 1)
      .split('/')[0];
    if (!first) {
      return;
    }
    return `${canonicalRemoteOrigin(remote.rootUrl)}` +
      `${remote.rootPath}/${first}`;
  }
  const root = localPath(warehouse) ?? resolve(warehouse);
  const candidate = localPath(location);
  if (!candidate) {
    return;
  }
  const [realRoot, realCandidate] = await Promise.all([
    realPathOrResolve(root),
    realPathOrResolve(candidate),
  ]);
  const relativePath = relative(realRoot, realCandidate);
  if (!relativePath || relativePath === '..' ||
    relativePath.startsWith(`..${sep}`) || isAbsolute(relativePath)) {
    return;
  }
  const first = relativePath.split(sep)[0];
  return first ? pathToFileURL(resolve(realRoot, first)).href : undefined;
}

export async function tableLocationLockRequests(
  warehouse: string,
  location: string,
  leafMode: CatalogLocationLockRequest['mode'] = 'exclusive',
): Promise<CatalogLocationLockRequest[]> {
  const remote = remotePathPair(warehouse, location);
  if (remote !== undefined) {
    if (remote) {
      assertUnambiguousRemotePath(remote.candidatePath);
    }
    if (!remote || !remote.candidatePath.startsWith(`${remote.rootPath}/`)) {
      return [];
    }
    const parts = remote.candidatePath.slice(remote.rootPath.length + 1)
      .split('/');
    if (!parts.length || parts.some((part) => !part)) {
      return [];
    }
    const origin = canonicalRemoteOrigin(remote.rootUrl);
    let current = remote.rootPath;
    return parts.map((part, index) => {
      current += `/${part}`;
      return {
        key: `${origin}${current}`,
        mode: index === parts.length - 1 ? leafMode : 'shared',
      };
    });
  }

  const root = localPath(warehouse) ?? resolve(warehouse);
  const candidate = localPath(location);
  if (!candidate) {
    return [];
  }
  const [realRoot, realCandidate] = await Promise.all([
    realPathOrResolve(root),
    realPathOrResolve(candidate),
  ]);
  const relativePath = relative(realRoot, realCandidate);
  if (!relativePath || relativePath === '..' ||
    relativePath.startsWith(`..${sep}`) || isAbsolute(relativePath)) {
    return [];
  }
  const parts = relativePath.split(sep).filter(Boolean);
  let current = realRoot;
  return parts.map((part, index) => {
    current = resolve(current, part);
    return {
      key: pathToFileURL(current).href,
      mode: index === parts.length - 1 ? leafMode : 'shared',
    };
  });
}

export function assertSafeNamespace(
  namespace: readonly string[],
  allowEmpty = false,
): void {
  if (!allowEmpty && namespace.length === 0) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Catalog namespaces must contain at least one path segment',
    );
  }
  for (const part of namespace) {
    if (
      !part.trim() || part === '.' || part === '..' ||
      /[/\\\p{Cc}]/u.test(part)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Catalog identifiers must be safe path segments',
      );
    }
  }
}

export function assertSafeIdentifier(
  identifier: TableIdentifier,
): void {
  assertSafeNamespace(identifier.namespace, true);
  assertSafeNamespace([identifier.name]);
}
