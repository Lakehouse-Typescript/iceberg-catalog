import { realpath } from 'node:fs/promises';
import {
  basename,
  dirname,
  isAbsolute,
  relative,
  resolve,
  sep,
} from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  fileLocationReadings,
  normalizeStorageLocation,
} from './storage-location-normalization.js';
import type {
  NormalizedStorageLocation,
  RemoteLocation,
} from './storage-location-normalization.js';

export {
  escapeLiteralFileDelimiters,
  normalizeStorageLocation,
} from './storage-location-normalization.js';
export type { RemoteLocation } from './storage-location-normalization.js';

export async function isStorageLocationWithin(
  root: string | URL,
  location: string | URL,
): Promise<boolean> {
  try {
    const base = normalizeStorageLocation(root);
    const candidate = normalizeStorageLocation(location);
    const readings = base && candidate &&
      encodedLocalCandidate(base, candidate)
      ? fileLocationReadings(String(location))
      : [];
    if (base && candidate && readings.length) {
      // A Hadoop-style data path such as `tenant=..%2F..%2Fx` stays where
      // it is only if every way of reading it stays inside the root.
      return await isLocalLocationWithin(base, {
        ...candidate,
        localPaths: [...candidate.localPaths ?? [candidate.path], ...readings],
      });
    }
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

function encodedLocalCandidate(
  base: NormalizedStorageLocation,
  candidate: NormalizedStorageLocation,
): boolean {
  return base.kind === 'local' && candidate.kind === 'local' &&
    !base.hasEncodedParentSegment && candidate.hasEncodedParentSegment;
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
