import { lstat } from 'node:fs/promises';
import type { BigIntStats } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { localPath as storageLocalPath } from '../catalog/storage-location.js';
import type { FileVersion } from '../catalog/types.js';

function isMissingFile(error: unknown): boolean {
  return error !== null && typeof error === 'object' && 'code' in error &&
    (error.code === 'ENOENT' || error.code === 'ENOTDIR');
}

function localPath(location: string): string {
  if (/^file:\/(?!\/)/iu.test(location)) {
    return storageLocalPath(location) ?? location;
  }
  return /^file:/iu.test(location)
    ? fileURLToPath(new URL(location))
    : location;
}

export async function localFileVersion(
  location: string,
  signal?: AbortSignal,
): Promise<FileVersion | undefined> {
  signal?.throwIfAborted();
  let stats: BigIntStats;
  try {
    stats = await lstat(localPath(location), { bigint: true });
  } catch (error) {
    if (isMissingFile(error)) {
      return;
    }
    throw error;
  }
  signal?.throwIfAborted();
  if (!stats.isFile()) {
    return;
  }
  return {
    version: `${stats.dev}/${stats.ino}/${stats.size}/${stats.mtimeNs}/` +
      stats.ctimeNs,
    lastModifiedMs: Number(stats.mtimeMs),
  };
}
