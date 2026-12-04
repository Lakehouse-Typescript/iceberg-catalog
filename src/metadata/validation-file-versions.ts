import { createHash } from 'node:crypto';
import type { FileIO } from 'iceberg-typescript/storage';
import type { LocationChecker } from '../catalog/locations.js';
import type { SnapshotValidationDependency } from '../catalog/types.js';
import { fileIOWithin } from './path-guard.js';
import {
  canonicalStoragePath,
  parentStoragePath,
} from './validation-paths.js';

const directoryListingConcurrency = 4;

export async function currentFileVersions(
  fileIO: FileIO,
  root: string,
  paths: Iterable<string, unknown, unknown>,
  signal?: AbortSignal,
  withinRoot?: LocationChecker,
  directDirectories: ReadonlySet<string> = new Set(),
  pathsAreCanonical = false,
): Promise<ReadonlyMap<string, SnapshotValidationDependency> | undefined> {
  const expectedFiles = expectedFilesByDirectory(paths, pathsAreCanonical);
  if (!expectedFiles) {
    return;
  }
  if (!expectedFiles.pathCount) {
    return new Map<string, SnapshotValidationDependency>();
  }
  const versions = await readCurrentVersions(
    fileIO,
    root,
    expectedFiles.directories,
    signal,
    withinRoot,
    directDirectories,
  );
  if (!versions || versions.size !== expectedFiles.pathCount) {
    return;
  }
  return versions;
}

interface ExpectedFilesByDirectory {
  readonly directories: Map<string, Set<string>>;
  readonly pathCount: number;
}

function expectedFilesByDirectory(
  paths: Iterable<string, unknown, unknown>,
  pathsAreCanonical: boolean,
): ExpectedFilesByDirectory | undefined {
  const directories = new Map<string, Set<string>>();
  let pathCount = 0;
  for (const candidatePath of paths) {
    const path = pathsAreCanonical
      ? candidatePath
      : canonicalStoragePath(candidatePath);
    const directory = parentStoragePath(path);
    if (!directory) {
      return;
    }
    let files = directories.get(directory);
    if (!files) {
      files = new Set();
      directories.set(directory, files);
    }
    if (!files.has(path)) {
      pathCount += 1;
    }
    files.add(path);
  }
  return { directories, pathCount };
}

async function readCurrentVersions(
  fileIO: FileIO,
  root: string,
  directories: ReadonlyMap<string, ReadonlySet<string>>,
  signal: AbortSignal | undefined,
  withinRoot: LocationChecker | undefined,
  _directDirectories: ReadonlySet<string>,
): Promise<Map<string, SnapshotValidationDependency> | undefined> {
  const scopedIO = fileIOWithin(fileIO, root, undefined, withinRoot);
  const listFiles = scopedIO.listFiles;
  const getFileVersion = scopedIO.getFileVersion;
  const versions = new Map<string, SnapshotValidationDependency>();
  const batch: [string, ReadonlySet<string>][] = [];
  const directPaths: string[] = [];
  const pathBatchSize = 64;
  const readDirectBatch = async (): Promise<boolean> => {
    if (!directPaths.length) {
      return true;
    }
    signal?.throwIfAborted();
    const paths = directPaths.splice(0, directPaths.length);
    const outcomes = await Promise.allSettled(paths.map(async (path) => {
      if (getFileVersion) {
        const file = await getFileVersion.call(scopedIO, path, signal);
        if (
          !file || typeof file.version !== 'string' || !file.version ||
          !Number.isFinite(file.lastModifiedMs)
        ) {
          return false;
        }
        versions.set(path, {
          path,
          version: file.version,
          lastModifiedMs: file.lastModifiedMs,
        });
        return true;
      }
      const bytes = await scopedIO.read(path, signal);
      versions.set(path, {
        path,
        version: `content:${createHash('sha256')
          .update(bytes)
          .digest('base64url')}`,
        lastModifiedMs: 0,
      });
      return true;
    }));
    let complete = true;
    for (const outcome of outcomes) {
      if (outcome.status === 'rejected') {
        if (signal?.aborted) {
          throw signal.reason ?? outcome.reason;
        }
        complete = false;
      } else if (!outcome.value) {
        complete = false;
      }
    }
    return complete;
  };
  const readBatch = async (
    listFiles: NonNullable<FileIO['listFiles']>,
  ): Promise<boolean> => {
    if (!batch.length) {
      return true;
    }
    signal?.throwIfAborted();
    const outcomes = await Promise.allSettled(
      batch.map(([directory, expectedPaths]) => readDirectoryVersions(
        listFiles,
        scopedIO,
        directory,
        expectedPaths,
        versions,
        signal,
      )),
    );
    let complete = true;
    for (const outcome of outcomes) {
      if (outcome.status === 'rejected') {
        throw outcome.reason;
      }
      if (!outcome.value) {
        complete = false;
      }
    }
    batch.length = 0;
    return complete;
  };
  for (const [directory, expectedPaths] of directories) {
    if (getFileVersion || !listFiles) {
      for (const path of expectedPaths) {
        directPaths.push(path);
        if (directPaths.length === pathBatchSize && !await readDirectBatch()) {
          return;
        }
      }
    } else {
      batch.push([directory, expectedPaths]);
      if (
        batch.length === directoryListingConcurrency &&
        !await readBatch(listFiles)
      ) {
        return;
      }
    }
  }
  if (!await readDirectBatch()) {
    return;
  }
  if (batch.length) {
    if (!listFiles || !await readBatch(listFiles)) {
      return;
    }
  }
  return versions;
}

async function readDirectoryVersions(
  listFiles: NonNullable<FileIO['listFiles']>,
  scopedIO: FileIO,
  directory: string,
  expectedPaths: ReadonlySet<string>,
  versions: Map<string, SnapshotValidationDependency>,
  signal: AbortSignal | undefined,
): Promise<boolean> {
  signal?.throwIfAborted();
  try {
    for await (const file of listFiles.call(scopedIO, directory, signal)) {
      const path = canonicalStoragePath(file.path);
      if (!expectedPaths.has(path)) {
        continue;
      }
      if (
        typeof file.version !== 'string' || !file.version ||
        !Number.isFinite(file.lastModifiedMs)
      ) {
        return false;
      }
      versions.set(path, {
        path,
        version: file.version,
        lastModifiedMs: file.lastModifiedMs,
      });
    }
  } catch (error) {
    if (signal?.aborted) {
      throw signal.reason ?? error;
    }
    return false;
  }
  return true;
}
