import { createHash } from 'node:crypto';
import { IcebergError, getIcebergErrorCode } from 'iceberg-typescript';
import type { FileIO } from 'iceberg-typescript/storage';
import type { DeepReadonly } from 'iceberg-typescript';
import {
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import { readManifestList } from 'iceberg-typescript/manifests';
import { retainedSnapshotFiles } from 'iceberg-typescript/maintenance';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import { isRecord, isUnknownArray } from '../shared/value-utils.js';
import { assertPathsWithin } from './path-guard.js';
import { resolveTableLocation } from '../catalog/locations.js';
import type { LocationChecker } from '../catalog/locations.js';
import type { SnapshotValidationDependency } from '../catalog/types.js';
import { canonicalStoragePath } from './validation-paths.js';

export { currentFileVersions } from './validation-file-versions.js';
export {
  canonicalStoragePath,
  parentStoragePath,
  snapshotManifestRoots,
} from './validation-paths.js';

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

export const snapshotValidationBatchSize = 16;
export const localValidationCacheFreshnessMs = 300_000;
export const remoteValidationCacheFreshnessMs = 1_000;
export const unwatchedValidationCacheFreshnessMs = 10;

export interface SnapshotValidationRecord {
  readonly root?: string;
  readonly snapshotCount: number;
  readonly dependencies?: readonly SnapshotValidationDependency[];
  /** Monotonic timestamp for the last full file-version check. */
  readonly validatedAt?: number;
}

export interface MetadataValidationRecord {
  readonly root: string;
  readonly dependencies: readonly SnapshotValidationDependency[];
  readonly guardedPaths: readonly string[];
  readonly snapshotKeys: readonly string[];
  readonly validatedAt: number;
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
    .update('iceberg-catalog-snapshot-validation-v6\0')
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
  const pushBatches = (group: typeof entries): void => {
    for (
      let offset = 0;
      offset < group.length;
      offset += snapshotValidationBatchSize
    ) {
      const batch = group.slice(offset, offset + snapshotValidationBatchSize);
      batches.push({
        key: snapshotBatchKey(batch.map((entry) => entry.key)),
        snapshots: batch.map((entry) => entry.snapshot),
      });
    }
  };
  const split = (group: typeof entries, bitOffset: number): void => {
    if (group.length <= snapshotValidationBatchSize) {
      pushBatches(group);
      return;
    }
    const first = group[0];
    if (bitOffset >= 256 || group.every((entry) => entry.key === first?.key)) {
      const ordered = [...group].sort((left, right) => {
        if (left.key < right.key) {
          return -1;
        }
        return left.key > right.key ? 1 : 0;
      });
      pushBatches(ordered);
      return;
    }
    const partitions: [typeof entries, typeof entries] = [[], []];
    for (const entry of group) {
      const character = entry.key[Math.floor(bitOffset / 6)];
      const encoded = character === undefined
        ? 0
        : snapshotKeyAlphabet.indexOf(character);
      const value = encoded < 0 ? 0 : encoded;
      const bit = (value >> (5 - bitOffset % 6)) & 1;
      const partition = bit === 0 ? partitions[0] : partitions[1];
      partition.push(entry);
    }
    split(partitions[0], bitOffset + 1);
    split(partitions[1], bitOffset + 1);
  };
  split(entries, 0);
  return batches;
}

const snapshotKeyAlphabet =
  'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';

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
  let bytes: Uint8Array;
  try {
    bytes = await io.read(listLocation, signal);
  } catch (error) {
    const missingFile = getIcebergErrorCode(error) === 'FILE_NOT_FOUND' ||
      (error !== null && typeof error === 'object' && 'code' in error &&
        (error.code === 'ENOENT' || error.code === 'ENOTDIR'));
    if (!missingFile) {
      throw error;
    }
    throw new IcebergError(
      'INVALID_METADATA',
      'Snapshot references a missing manifest list',
      { cause: error },
    );
  }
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


