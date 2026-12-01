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
import { IcebergError } from 'iceberg-typescript';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import type { IcebergCatalogBackend } from './types.js';

const uriScheme = /^[a-z][a-z\d+.-]*:/iu;
const fileScheme = /^file:/iu;

interface RemoteLocation {
  protocol: string;
  storageProtocol: string;
  host: string;
  username: string;
  password: string;
  path: string;
}

function remoteUrl(uri: string): URL | undefined {
  if (!uriScheme.test(uri) || fileScheme.test(uri)) {
    return;
  }
  try {
    return new URL(uri);
  } catch {
    return;
  }
}

function remoteLocation(location: string): RemoteLocation | undefined {
  if (!uriScheme.test(location) || fileScheme.test(location)) {
    return;
  }
  const azure = /^(abfss?|wasbs?):\/\/([^/]+)(\/.*)?$/iu.exec(location);
  const generic = /^([a-z][a-z\d+.-]*):\/\/([^/?#]*)(\/[^?#]*)?/iu.exec(
    location,
  );
  const scheme = azure?.[1] ?? generic?.[1];
  const authority = azure?.[2] ?? generic?.[2];
  const rawPath = azure?.[3] ?? generic?.[3] ?? '/';
  if (!scheme || !authority) {
    return;
  }
  try {
    const parsed = new URL(`${scheme}://${authority}/`);
    const path = parsed.protocol === 'http:' || parsed.protocol === 'https:'
      ? new URL(location).pathname
      : rawPath;
    let storageProtocol = parsed.protocol;
    if (/^s3[an]?:$/iu.test(parsed.protocol)) {
      storageProtocol = 's3:';
    } else if (/^(?:abfs|abfss|wasb|wasbs):$/iu.test(parsed.protocol)) {
      storageProtocol = 'abfss:';
    }
    return {
      protocol: parsed.protocol,
      storageProtocol,
      host: parsed.host,
      username: parsed.username,
      password: parsed.password,
      path,
    };
  } catch {
    return;
  }
}

function remoteOrigin(location: RemoteLocation): string {
  const credentials = location.username
    ? `${location.username}${location.password ?
      `:${location.password}` : ''}@`
    : '';
  return `${location.protocol}//${credentials}${location.host}`;
}

function canonicalRemoteOrigin(location: RemoteLocation): string {
  const credentials = location.username
    ? `${location.username}${location.password ?
      `:${location.password}` : ''}@`
    : '';
  return `${location.storageProtocol}//${credentials}${location.host}`;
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
  if (!rootUrl || !candidateUrl ||
    rootUrl.storageProtocol !== candidateUrl.storageProtocol ||
    rootUrl.host !== candidateUrl.host ||
    rootUrl.username !== candidateUrl.username ||
    rootUrl.password !== candidateUrl.password) {
    return null;
  }
  return {
    rootUrl,
    rootPath: rootUrl.path.replace(/\/+$/u, ''),
    candidatePath: candidateUrl.path.replace(/\/+$/u, ''),
  };
}

function remotePathPair(
  root: string,
  candidate: string,
): ReturnType<typeof remoteUrlPair> {
  return remoteUrlPair(remoteLocation(root), remoteLocation(candidate));
}

function localPath(location: string): string | undefined {
  try {
    if (fileScheme.test(location)) {
      if (/^file:\/(?!\/)/iu.test(location)) {
        const path = location.slice('file:'.length);
        return sep === '\\'
          ? path.replace(/^\/(?=[a-z]:\/)/iu, '').replaceAll('/', '\\')
          : path;
      }
      return fileURLToPath(new URL(location));
    }
  } catch {
    return;
  }
  return isAbsolute(location) ? resolve(location) : undefined;
}

async function realPathOrResolve(path: string): Promise<string> {
  let candidate = resolve(path);
  const missing: string[] = [];
  while (true) {
    try {
      const existing = await realpath(candidate);
      return resolve(existing, ...missing);
    } catch (error) {
      const code = typeof error === 'object' && error !== null &&
        'code' in error
        ? error.code
        : undefined;
      if (code !== 'ENOENT' && code !== 'ENOTDIR') {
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
  return pathToFileURL(resolve(root, ...namespace)).href;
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
  return pathToFileURL(resolve(root, part)).href;
}

export function resolveTableLocation(root: string, path: string): string {
  if (uriScheme.test(path)) {
    return path;
  }
  const remote = remoteLocation(root);
  if (remote) {
    const origin = remoteOrigin(remote);
    return path.startsWith('/')
      ? `${origin}${path}`
      : `${origin}${remote.path.replace(/\/+$/u, '')}/${path}`;
  }
  const local = localPath(root);
  if (!local) {
    return path;
  }
  return pathToFileURL(resolve(local, path)).href;
}

export type LocationChecker = (
  candidate: string,
  strict?: boolean,
) => Promise<boolean>;

export function createLocationChecker(root: string): LocationChecker {
  const remoteRoot = remoteLocation(root);
  if (remoteRoot) {
    return async (candidate, strict = false) => {
      const remote = remoteUrlPair(remoteRoot, remoteLocation(candidate));
      if (!remote) {
        return false;
      }
      if (remote.candidatePath === remote.rootPath) {
        return !strict;
      }
      return remote.candidatePath.startsWith(`${remote.rootPath}/`);
    };
  }

  const rootPath = localPath(root);
  if (!rootPath) {
    return async () => false;
  }
  const realRoot = realPathOrResolve(rootPath);
  return async (candidate, strict = false) => {
    const candidatePath = localPath(candidate);
    if (!candidatePath) {
      return false;
    }
    const [resolvedRoot, realCandidate] = await Promise.all([
      realRoot,
      realPathOrResolve(candidatePath),
    ]);
    const pathFromRoot = relative(resolvedRoot, realCandidate);
    if (!pathFromRoot) {
      return !strict;
    }
    return pathFromRoot !== '..' &&
      !pathFromRoot.startsWith(`..${sep}`) &&
      !isAbsolute(pathFromRoot);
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
  const remote = remoteLocation(location);
  if (remote) {
    return `${canonicalRemoteOrigin(remote)}${remote.path}`;
  }
  const local = localPath(location);
  if (local) {
    return pathToFileURL(resolve(local)).href;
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
    const path = remote.path.replace(/\/+$/u, '');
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
  return await isLocationWithin(left, right) ||
    await isLocationWithin(right, left);
}

export async function tableLocationLockKey(
  warehouse: string,
  location: string,
): Promise<string | undefined> {
  const remote = remotePathPair(warehouse, location);
  if (remote !== undefined) {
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
