import { createHash } from 'node:crypto';
import type { FileIO } from 'iceberg-typescript/storage';
import type { DeepReadonly } from 'iceberg-typescript';
import {
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import { readManifestList } from 'iceberg-typescript/manifests';
import { retainedSnapshotFiles } from 'iceberg-typescript/maintenance';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import { isRecord, isUnknownArray } from '../shared/value-utils.js';
import {
  assertPathsWithin,
  fileIOWithin,
} from './path-guard.js';
import {
  canonicalStorageLocation,
  resolveTableLocation,
  parentStorageLocation,
} from '../catalog/locations.js';
import type { LocationChecker } from '../catalog/locations.js';
import type { SnapshotValidationDependency } from '../catalog/types.js';

type SnapshotWorkBudget = { maximum: number; count: number };
type RetainedSnapshotFilesWithBudget = (
  io: Parameters<typeof retainedSnapshotFiles>[0],
  metadata: Parameters<typeof retainedSnapshotFiles>[1],
  includeContent: Parameters<typeof retainedSnapshotFiles>[2],
  encryption?: Parameters<typeof retainedSnapshotFiles>[3],
  readManifests?: Parameters<typeof retainedSnapshotFiles>[4],
  workBudget?: SnapshotWorkBudget,
) => ReturnType<typeof retainedSnapshotFiles>;

const retainedSnapshotFilesWithBudget: RetainedSnapshotFilesWithBudget =
  retainedSnapshotFiles;

const directoryListingConcurrency = 4;
export const snapshotValidationBatchSize = 16;

export interface SnapshotValidationRecord {
  readonly snapshotCount: number;
  readonly dependencies?: readonly SnapshotValidationDependency[];
}

export interface MetadataValidationRecord {
  readonly root: string;
  readonly dependencies: readonly SnapshotValidationDependency[];
}

export interface SnapshotValidationBatch {
  readonly key: string;
  readonly snapshots: readonly NonNullable<
    TableMetadata['snapshots']
  >[number][];
}

export function referencedMetadataPaths(
  metadata: DeepReadonly<TableMetadata>,
): Set<string> {
  const paths = new Set<string>();
  for (const metadataLogEntry of metadata['metadata-log'] ?? []) {
    paths.add(metadataLogEntry['metadata-file']);
  }
  for (const files of [metadata.statistics, metadata['partition-statistics']]) {
    if (!isUnknownArray(files)) {
      continue;
    }
    for (const file of files) {
      if (!isRecord(file)) {
        continue;
      }
      const path = file['statistics-path'];
      if (typeof path === 'string') {
        paths.add(path);
      }
    }
  }
  return paths;
}

export function snapshotLayoutKey(
  formatVersion: number,
  tableRoot: string,
): string {
  const fingerprint = stringifyIcebergJson({ tableRoot, formatVersion });
  return createHash('sha256').update(fingerprint).digest('base64url');
}

export function snapshotKey(
  layoutKey: string,
  snapshot: NonNullable<TableMetadata['snapshots']>[number],
): string {
  return createHash('sha256')
    .update(layoutKey)
    .update('\0')
    .update(stringifyIcebergJson(snapshot))
    .digest('base64url');
}

export function snapshotBatchKey(keys: readonly string[]): string {
  return createHash('sha256')
    .update('iceberg-catalog-snapshot-validation-v3\0')
    .update([...keys].sort().join('\0'))
    .digest('base64url');
}

export function createMetadataCacheKey(
  metadataLocation: string,
  root: string,
  serializedMetadata: string,
): string {
  const metadataHash = createHash('sha256')
    .update(serializedMetadata)
    .digest('base64url');
  return `${canonicalStoragePath(metadataLocation)}` +
    `\0${canonicalStoragePath(root)}\0${metadataHash}`;
}

export function createSnapshotBatches(
  metadata: TableMetadata,
  root: string,
): SnapshotValidationBatch[] {
  const layoutKey = snapshotLayoutKey(metadata['format-version'], root);
  const entries = (metadata.snapshots ?? []).map((snapshot) => ({
    snapshot,
    key: snapshotKey(layoutKey, snapshot),
  }));
  const batches: SnapshotValidationBatch[] = [];
  const split = (group: typeof entries, keyOffset: number): void => {
    if (group.length <= snapshotValidationBatchSize) {
      if (group.length) {
        batches.push({
          key: snapshotBatchKey(group.map((entry) => entry.key)),
          snapshots: group.map((entry) => entry.snapshot),
        });
      }
      return;
    }
    const partitions = new Map<string, typeof entries>();
    for (const entry of group) {
      const partitionKey = entry.key[keyOffset] ?? '';
      const partition = partitions.get(partitionKey) ?? [];
      partition.push(entry);
      partitions.set(partitionKey, partition);
    }
    const firstEntry = group[0];
    if (
      partitions.size === 1 && firstEntry &&
      keyOffset >= firstEntry.key.length
    ) {
      const ordered = [...group].sort((left, right) => {
        if (left.key < right.key) {
          return -1;
        }
        return left.key > right.key ? 1 : 0;
      });
      for (let offset = 0; offset < ordered.length;
        offset += snapshotValidationBatchSize) {
        const batch = ordered.slice(
          offset,
          offset + snapshotValidationBatchSize,
        );
        batches.push({
          key: snapshotBatchKey(batch.map((entry) => entry.key)),
          snapshots: batch.map((entry) => entry.snapshot),
        });
      }
      return;
    }
    for (const key of [...partitions.keys()].sort()) {
      const partition = partitions.get(key);
      if (partition) {
        split(partition, keyOffset + 1);
      }
    }
  };
  split(entries, 0);
  return batches;
}

export function canonicalStoragePath(path: string): string {
  return canonicalStorageLocation(path);
}

export function parentStoragePath(path: string): string | undefined {
  return parentStorageLocation(path);
}

export function* snapshotManifestRoots(
  batch: SnapshotValidationBatch,
  root: string,
): Generator<string, void, unknown> {
  for (const snapshot of batch.snapshots) {
    const manifestList = snapshot['manifest-list'];
    const rootManifest = snapshot['root-manifest'];
    if (typeof manifestList === 'string') {
      yield resolveTableLocation(root, manifestList);
    }
    if (typeof rootManifest === 'string') {
      yield resolveTableLocation(root, rootManifest);
    }
    for (const path of snapshot.manifests ?? []) {
      if (typeof path === 'string') {
        yield resolveTableLocation(root, path);
      }
    }
  }
}

export async function validateSnapshot(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: NonNullable<TableMetadata['snapshots']>[number],
  root: string,
  withinRoot: LocationChecker,
  signal?: AbortSignal,
  readManifests = new Set<string>(),
  workBudget?: SnapshotWorkBudget,
): Promise<void> {
  const manifestReferences = await legacyManifestReferences(
    io,
    metadata,
    snapshot,
    root,
    signal,
  );
  const paths = manifestReferences.paths;
  const manifestList = snapshot['manifest-list'];
  if (typeof manifestList === 'string') {
    paths.add(manifestList);
  }
  await assertPathsWithin(root, paths, withinRoot, signal);
  const files = await retainedSnapshotFilesWithBudget(
    manifestReferences.io,
    { ...metadata, snapshots: [snapshot] },
    true,
    undefined,
    readManifests,
    workBudget,
  );
  for (const path of paths) {
    files.delete(path);
  }
  await assertPathsWithin(root, files, withinRoot, signal);
}

interface LegacyManifestReferences {
  io: FileIO;
  paths: Set<string>;
}

async function legacyManifestReferences(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: NonNullable<TableMetadata['snapshots']>[number],
  root: string,
  signal?: AbortSignal,
): Promise<LegacyManifestReferences> {
  const paths = new Set<string>();
  let snapshotIO = io;
  if (
    metadata['format-version'] < 4 &&
    snapshot['root-manifest'] === undefined &&
    snapshot['key-id'] === undefined
  ) {
    snapshotIO = await readLegacyManifestReferences(
      io,
      snapshot,
      root,
      signal,
      paths,
    );
  }
  return { io: snapshotIO, paths };
}

async function readLegacyManifestReferences(
  io: FileIO,
  snapshot: NonNullable<TableMetadata['snapshots']>[number],
  root: string,
  signal: AbortSignal | undefined,
  references: Set<string>,
): Promise<FileIO> {
  const manifestList = snapshot['manifest-list'];
  if (typeof manifestList !== 'string') {
    for (const path of snapshot.manifests ?? []) {
      references.add(path);
    }
    return io;
  }
  const listLocation = resolveTableLocation(root, manifestList);
  const bytes = await io.read(listLocation, signal);
  const listKey = canonicalStoragePath(listLocation);
  for (const manifest of readManifestList(bytes)) {
    references.add(manifest.path);
    for (const path of manifest.columnFilePaths ?? []) {
      references.add(path);
    }
  }
  return {
    ...io,
    read: async (path, requestSignal) => {
      if (canonicalStoragePath(resolveTableLocation(root, path)) === listKey) {
        signal?.throwIfAborted();
        requestSignal?.throwIfAborted();
        return bytes;
      }
      return await io.read(path, requestSignal);
    },
  };
}

export async function currentFileVersions(
  fileIO: FileIO,
  root: string,
  paths: Iterable<string, unknown, unknown>,
  signal?: AbortSignal,
  withinRoot?: LocationChecker,
  directDirectories: ReadonlySet<string> = new Set(),
): Promise<ReadonlyMap<string, SnapshotValidationDependency> | undefined> {
  const expectedFiles = expectedFilesByDirectory(paths);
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
): ExpectedFilesByDirectory | undefined {
  const directories = new Map<string, Set<string>>();
  let pathCount = 0;
  for (const candidatePath of paths) {
    const path = canonicalStoragePath(candidatePath);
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
  const readBatch = async (): Promise<boolean> => {
    if (!batch.length) {
      return true;
    }
    if (!listFiles) {
      return false;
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
      if (batch.length === directoryListingConcurrency &&
        !await readBatch()) {
        return;
      }
    }
  }
  if (!await readDirectBatch()) {
    return;
  }
  if (!await readBatch()) {
    return;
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

