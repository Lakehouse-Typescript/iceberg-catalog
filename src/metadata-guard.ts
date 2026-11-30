import { createHash } from 'node:crypto';
import type { FileIO } from 'iceberg-typescript/storage';
import { IcebergTable } from 'iceberg-typescript/table';
import { IcebergError } from 'iceberg-typescript';
import { stringifyIcebergJson } from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { CatalogTableHandle } from './types.js';
import { assertSafeIdentifier, isLocationWithin, resolveTableLocation } from './locations.js';

const maximumValidatedSnapshots = 10_000;
const maximumValidatedMetadataStates = 512;

function denied(): IcebergError<'ACCESS_DENIED'> {
  return new IcebergError(
    'ACCESS_DENIED',
    'Table metadata references a file outside its table location',
  );
}

function fileIOWithin(
  fileIO: FileIO,
  root: string,
): FileIO {
  async function safePath(path: string): Promise<string> {
    const resolved = resolveTableLocation(root, path);
    if (!await isLocationWithin(root, resolved, true)) {
      throw denied();
    }
    return resolved;
  }

  return {
    read: async (path, signal) =>
      fileIO.read(await safePath(path), signal),
    ...(fileIO.readRange && {
      readRange: async (path, offset, length, expectedSize, signal) =>
        fileIO.readRange!.call(
          fileIO,
          await safePath(path),
          offset,
          length,
          expectedSize,
          signal,
        ),
    }),
    ...(fileIO.size && {
      size: async (path, signal) =>
        fileIO.size!.call(fileIO, await safePath(path), signal),
    }),
    ...(fileIO.listFiles && {
      listFiles: async function* (directory, signal) {
        const list = fileIO.listFiles!.call(
          fileIO,
          await safePath(directory),
          signal,
        );
        for await (const file of list) {
          await safePath(file.path);
          yield file;
        }
      },
    }),
  };
}

function referencedMetadataPaths(metadata: TableMetadata): string[] {
  const paths = (metadata['metadata-log'] ?? []).map((entry) =>
    entry['metadata-file']);
  for (const files of [metadata.statistics, metadata['partition-statistics']]) {
    if (!Array.isArray(files)) {
      continue;
    }
    for (const file of files) {
      if (typeof file === 'object' && file !== null &&
        'statistics-path' in file) {
        const path = file['statistics-path'];
        if (typeof path === 'string') {
          paths.push(path);
        }
      }
    }
  }
  return paths;
}

function snapshotLayoutKey(
  metadata: TableMetadata,
  tableRoot: string,
  metadataLocation: string,
): string {
  const fingerprint = stringifyIcebergJson({
    tableRoot,
    metadataLocation,
    formatVersion: metadata['format-version'],
    schema: metadata.schema,
    schemas: metadata.schemas,
    partitionSpec: metadata['partition-spec'],
    partitionSpecs: metadata['partition-specs'],
  });
  return createHash('sha256').update(fingerprint).digest('base64url');
}

function snapshotKey(
  layoutKey: string,
  snapshot: NonNullable<TableMetadata['snapshots']>[number],
): string {
  return createHash('sha256')
    .update(layoutKey)
    .update('\0')
    .update(stringifyIcebergJson(snapshot))
    .digest('base64url');
}

export interface TableMetadataValidator {
  (
    identifier: TableIdentifier,
    table: CatalogTableHandle,
    options?: { signal?: AbortSignal | undefined },
  ): Promise<void>;
}

function touchValidated(cache: Map<string, true>, key: string): boolean {
  if (!cache.has(key)) {
    return false;
  }
  cache.delete(key);
  cache.set(key, true);
  return true;
}

function rememberValidated(
  cache: Map<string, true>,
  key: string,
  maximumEntries: number,
): void {
  cache.delete(key);
  cache.set(key, true);
  while (cache.size > maximumEntries) {
    const oldest = cache.keys().next().value;
    if (oldest === undefined) {
      break;
    }
    cache.delete(oldest);
  }
}

export function createTableMetadataValidator(
  warehouse: string,
  fileIO: FileIO,
): TableMetadataValidator {
  const validated = new Map<string, true>();
  const validatedMetadata = new Map<string, true>();

  return async (identifier, table, options = {}) => {
    assertSafeIdentifier(identifier);
    options.signal?.throwIfAborted();
    const metadata = table.metadata as TableMetadata;
    const root = metadata.location;
    if (
      typeof root !== 'string' ||
      !await isLocationWithin(warehouse, root, true) ||
      !await isLocationWithin(root, table.metadataLocation, true)
    ) {
      throw denied();
    }
    for (const path of referencedMetadataPaths(metadata)) {
      const resolved = resolveTableLocation(root, path);
      if (!await isLocationWithin(root, resolved, true)) {
        throw denied();
      }
    }

    const serializedMetadata = stringifyIcebergJson(metadata);
    const stateKey = createHash('sha256')
      .update(root)
      .update('\0')
      .update(table.metadataLocation)
      .update('\0')
      .update(serializedMetadata)
      .digest('base64url');
    if (touchValidated(validatedMetadata, stateKey)) {
      return;
    }

    const layoutKey = snapshotLayoutKey(
      metadata,
      root,
      table.metadataLocation,
    );
    const snapshots = (metadata.snapshots ?? []).map((snapshot) => ({
      snapshot,
      key: snapshotKey(layoutKey, snapshot),
    }));
    const pendingSnapshots = snapshots.filter(({ key }) =>
      !touchValidated(validated, key));

    if (pendingSnapshots.length) {
      const guardedIO = fileIOWithin(fileIO, root);
      const candidate = IcebergTable.fromMetadataJson(
        serializedMetadata,
        table.metadataLocation,
        guardedIO,
      );
      for (const { snapshot, key } of pendingSnapshots) {
        options.signal?.throwIfAborted();
        const groups = await candidate.planTasks({
          snapshotId: snapshot['snapshot-id'],
          ...(options.signal !== undefined && { signal: options.signal }),
        });
        for (const tasks of groups) {
          for (const task of tasks) {
            const paths = [
              task.file.path,
              ...(task.file.deletionVector
                ? [task.file.deletionVector.location]
                : []),
              ...(task.file.columnFiles ?? []).map((file) => file.location),
              ...task.deletes.flatMap((item) => [
                item.file.path,
                ...(item.file.deletionVector
                  ? [item.file.deletionVector.location]
                  : []),
                ...(item.file.columnFiles ?? []).map((file) => file.location),
              ]),
            ];
            for (const path of paths) {
              options.signal?.throwIfAborted();
              if (!await isLocationWithin(
                root,
                resolveTableLocation(root, path),
                true,
              )) {
                throw denied();
              }
            }
          }
        }
        rememberValidated(validated, key, maximumValidatedSnapshots);
      }
    }
    rememberValidated(
      validatedMetadata,
      stateKey,
      maximumValidatedMetadataStates,
    );
  };
}
