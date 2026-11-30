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

const uriScheme = /^[a-z][a-z\d+.-]*:/iu;
const fileScheme = /^file:/iu;

function remoteUrl(value: string): URL | undefined {
  if (!uriScheme.test(value) || fileScheme.test(value)) {
    return;
  }
  try {
    return new URL(value);
  } catch {
    return;
  }
}

function localPath(value: string): string | undefined {
  try {
    if (fileScheme.test(value)) {
      return fileURLToPath(new URL(value));
    }
  } catch {
    return;
  }
  return isAbsolute(value) ? resolve(value) : undefined;
}

async function realPathOrResolve(value: string): Promise<string> {
  let candidate = resolve(value);
  const missing: string[] = [];
  while (true) {
    try {
      const existing = await realpath(candidate);
      return resolve(existing, ...missing);
    } catch (error) {
      const code = typeof error === 'object' && error !== null && 'code' in error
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

export function tableLocationFor(
  warehouse: string,
  identifier: TableIdentifier,
): string {
  const parts = [...identifier.namespace, identifier.name];
  const remote = remoteUrl(warehouse);
  if (remote) {
    return [warehouse.replace(/\/+$/u, ''), ...parts.map(encodeURIComponent)]
      .join('/');
  }
  const root = localPath(warehouse) ?? resolve(warehouse);
  return pathToFileURL(resolve(root, ...parts)).href;
}

export function resolveTableLocation(root: string, path: string): string {
  if (uriScheme.test(path)) {
    return path;
  }
  const remote = remoteUrl(root);
  if (remote) {
    return new URL(path, `${root.replace(/\/+$/u, '')}/`).href;
  }
  const local = localPath(root);
  if (!local) {
    return path;
  }
  return pathToFileURL(resolve(local, path)).href;
}

export async function isLocationWithin(
  root: string,
  candidate: string,
  strict = false,
): Promise<boolean> {
  const remoteRoot = remoteUrl(root);
  const remoteCandidate = remoteUrl(candidate);
  if (remoteRoot || remoteCandidate) {
    if (!remoteRoot || !remoteCandidate ||
      remoteRoot.protocol !== remoteCandidate.protocol ||
      remoteRoot.host !== remoteCandidate.host ||
      remoteRoot.username !== remoteCandidate.username ||
      remoteRoot.password !== remoteCandidate.password) {
      return false;
    }
    const rootPath = remoteRoot.pathname.replace(/\/+$/u, '');
    const candidatePath = remoteCandidate.pathname.replace(/\/+$/u, '');
    if (candidatePath === rootPath) {
      return !strict;
    }
    return candidatePath.startsWith(`${rootPath}/`);
  }

  const rootPath = localPath(root);
  const candidatePath = localPath(candidate);
  if (!rootPath || !candidatePath) {
    return false;
  }
  const [realRoot, realCandidate] = await Promise.all([
    realPathOrResolve(rootPath),
    realPathOrResolve(candidatePath),
  ]);
  const pathFromRoot = relative(realRoot, realCandidate);
  if (!pathFromRoot) {
    return !strict;
  }
  return pathFromRoot !== '..' &&
    !pathFromRoot.startsWith(`..${sep}`) &&
    !isAbsolute(pathFromRoot);
}

export async function locationsOverlap(
  left: string,
  right: string,
): Promise<boolean> {
  return await isLocationWithin(left, right) ||
    await isLocationWithin(right, left);
}

export function assertSafeIdentifier(
  identifier: TableIdentifier,
): void {
  for (const part of [...identifier.namespace, identifier.name]) {
    if (
      !part.trim() || part === '.' || part === '..' ||
      /[/\\\0]/u.test(part)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Catalog identifiers must be safe path segments',
      );
    }
  }
}
