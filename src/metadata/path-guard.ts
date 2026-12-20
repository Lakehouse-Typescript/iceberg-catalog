import type { FileIO, WritableFileIO } from 'iceberg-typescript/storage';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import { IcebergError } from 'iceberg-typescript';
import { pathToFileURL } from 'node:url';
import type {
  CatalogFileIO,
  CatalogTableHandle,
} from '../catalog/types.js';
import {
  assertLocationWithin,
  canonicalStorageLocation,
  createLocationChecker,
  resolveTableLocation,
} from '../catalog/locations.js';
import {
  localPath,
  normalizeStorageLocation,
  realPathOrResolve,
} from '../catalog/storage-location.js';
import type { LocationChecker } from '../catalog/locations.js';

const pathValidationConcurrency = 128;

function denied(): IcebergError<'ACCESS_DENIED'> {
  return new IcebergError(
    'ACCESS_DENIED',
    'Table metadata references a file outside its table location',
  );
}

const writePathProperties: readonly string[] = [
  'write.metadata.path',
  'write.data.path',
  'write.object-storage.path',
  'write.folder-storage.path',
];

export function resolveWritePathProperties(
  tableRoot: string,
  properties: Readonly<Record<string, string>> | undefined,
): Record<string, string> | undefined {
  if (!properties) {
    return;
  }
  const resolved = { ...properties };
  for (const property of writePathProperties) {
    const configured = properties[property];
    if (configured) {
      resolved[property] = resolveTableLocation(tableRoot, configured);
    }
  }
  return resolved;
}

export async function assertWritePathsWithin(
  tableRoot: string,
  properties: Readonly<Record<string, string>> | undefined,
  contains?: LocationChecker,
): Promise<void> {
  assertNoUrlQueryOrFragment(tableRoot);
  const isWithin = contains ?? createLocationChecker(tableRoot);
  for (const property of writePathProperties) {
    const configured = properties?.[property];
    if (configured === undefined) {
      continue;
    }
    if (!configured) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `${property} must be a non-empty path`,
      );
    }
    const resolved = resolveTableLocation(tableRoot, configured);
    assertNoUrlQueryOrFragment(resolved);
    if (!await isWithin(resolved)) {
      throw denied();
    }
  }
}

export async function validateAndResolveWritePathProperties(
  tableRoot: string,
  properties: Readonly<Record<string, string>> | undefined,
): Promise<Record<string, string> | undefined> {
  await assertWritePathsWithin(tableRoot, properties);
  return resolveWritePathProperties(tableRoot, properties);
}

async function assertNamespaceContainsTableLocation(
  warehouse: string,
  tableLocation: string,
  namespaceLocation: string | undefined,
): Promise<void> {
  if (namespaceLocation === undefined) {
    return;
  }
  assertNoUrlQueryOrFragment(namespaceLocation);
  await assertLocationWithin(
    warehouse,
    namespaceLocation,
    false,
    'Namespace location must be inside the configured warehouse',
  );
  await assertLocationWithin(
    namespaceLocation,
    tableLocation,
    true,
    'Table locations must be inside their namespace location',
  );
}

export async function validateTableStorageLocations(
  warehouse: string,
  table: Pick<CatalogTableHandle, 'metadataLocation'> & {
    metadata: Pick<TableMetadata, 'location' | 'properties'>;
  },
  namespaceLocation?: string,
  indexedTableLocation?: string,
): Promise<LocationChecker> {
  const metadata = table.metadata;
  const root = metadata.location;
  if (typeof root !== 'string') {
    throw denied();
  }
  assertNoUrlQueryOrFragment(warehouse);
  assertNoUrlQueryOrFragment(root);
  assertNoUrlQueryOrFragment(table.metadataLocation);
  if (
    indexedTableLocation !== undefined &&
    canonicalStorageLocation(root) !==
      canonicalStorageLocation(indexedTableLocation)
  ) {
    throw denied();
  }
  await assertLocationWithin(warehouse, root, true);
  await assertNamespaceContainsTableLocation(
    warehouse,
    root,
    namespaceLocation,
  );
  const withinRoot = createLocationChecker(root);
  await assertLocationWithin(root, table.metadataLocation, true);
  await assertWritePathsWithin(root, metadata.properties, withinRoot);
  return withinRoot;
}

export async function validateIndexedTableStorageLocation(
  warehouse: string,
  table: { location: string | undefined; metadataLocation: string | undefined },
  namespaceLocation?: string,
): Promise<void> {
  const root = table.location;
  if (
    typeof root !== 'string' || !root ||
    typeof table.metadataLocation !== 'string' || !table.metadataLocation
  ) {
    throw denied();
  }
  assertNoUrlQueryOrFragment(warehouse);
  assertNoUrlQueryOrFragment(root);
  assertNoUrlQueryOrFragment(table.metadataLocation);
  await assertLocationWithin(warehouse, root, true);
  await assertNamespaceContainsTableLocation(
    warehouse,
    root,
    namespaceLocation,
  );
  await assertLocationWithin(root, table.metadataLocation, true);
}

async function scopedPath(
  root: string,
  path: string,
  allowRoot = false,
  withinRoot: LocationChecker = createLocationChecker(root),
): Promise<string> {
  assertNoUrlQueryOrFragment(root);
  const resolved = resolveTableLocation(root, path);
  assertNoUrlQueryOrFragment(resolved);
  if (!await withinRoot(resolved, !allowRoot)) {
    throw denied();
  }
  const local = localPath(resolved);
  if (!local) {
    return resolved;
  }
  const canonical = await realPathOrResolve(local);
  if (!await withinRoot(canonical, !allowRoot)) {
    throw denied();
  }
  return resolved.startsWith('file:')
    ? pathToFileURL(canonical).href
    : canonical;
}

export function assertNoUrlQueryOrFragment(location: string): void {
  if (normalizeStorageLocation(location)?.kind === 'local') {
    return;
  }
  try {
    const url = new URL(location);
    if (url.search || url.hash) {
      throw denied();
    }
  } catch (error) {
    if (error instanceof IcebergError) {
      throw error;
    }
    if (/^[a-z][a-z\d+.-]*:/iu.test(location)) {
      throw denied();
    }
  }
}

export async function assertTableFilesWithin(
  root: string,
  files: readonly string[],
  withinRoot: LocationChecker = createLocationChecker(root),
  signal?: AbortSignal,
): Promise<void> {
  for (
    let offset = 0;
    offset < files.length;
    offset += pathValidationConcurrency
  ) {
    signal?.throwIfAborted();
    const batch = files.slice(offset, offset + pathValidationConcurrency);
    await Promise.all(
      batch.map((path) => scopedPath(root, path, false, withinRoot)),
    );
  }
}

export async function assertPathsWithin(
  root: string,
  paths: Iterable<string, unknown, unknown>,
  withinRoot: LocationChecker,
  signal?: AbortSignal,
): Promise<void> {
  const seen = paths instanceof Set ? undefined : new Set<string>();
  const batch: string[] = [];
  const validateBatch = async () => {
    if (!batch.length) {
      return;
    }
    signal?.throwIfAborted();
    await Promise.all(batch.map((path) =>
      scopedPath(root, path, false, withinRoot),
    ));
    batch.length = 0;
  };
  for (const path of paths) {
    if (seen?.has(path)) {
      continue;
    }
    seen?.add(path);
    batch.push(path);
    if (batch.length === pathValidationConcurrency) {
      await validateBatch();
    }
  }
  await validateBatch();
}

export function fileIOWithin(
  fileIO: CatalogFileIO,
  root: string,
  onRead?: (path: string, bytes?: Uint8Array) => void,
  withinRoot: LocationChecker = createLocationChecker(root),
): CatalogFileIO {
  async function safePath(path: string, allowRoot = false): Promise<string> {
    return await scopedPath(root, path, allowRoot, withinRoot);
  }
  const readRange = fileIO.readRange;
  const size = fileIO.size;
  const listFiles = fileIO.listFiles;
  const getFileVersion = fileIO.getFileVersion;

  return {
    read: async (path, signal) => {
      const resolved = await safePath(path);
      const bytes = await fileIO.read(resolved, signal);
      onRead?.(resolved, bytes);
      return bytes;
    },
    ...(readRange && {
      readRange: async (path, offset, length, expectedSize, signal) => {
        const resolved = await safePath(path);
        const bytes = await readRange.call(
          fileIO,
          resolved,
          offset,
          length,
          expectedSize,
          signal,
        );
        onRead?.(resolved, bytes);
        return bytes;
      },
    }),
    ...(size && {
      size: async (path, signal) => {
        const resolved = await safePath(path);
        const fileSize = await size.call(fileIO, resolved, signal);
        onRead?.(resolved);
        return fileSize;
      },
    }),
    ...(getFileVersion && {
      getFileVersion: async (path, signal) => {
        const resolved = await safePath(path);
        return await getFileVersion.call(fileIO, resolved, signal);
      },
    }),
    ...(listFiles && {
      listFiles: async function* (directory, signal) {
        const list = listFiles.call(
          fileIO,
          await safePath(directory, true),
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

export function scopedTableReadFileIO(
  fileIO: FileIO,
  root: string,
  withinRoot: LocationChecker = createLocationChecker(root),
): FileIO {
  return fileIOWithin(fileIO, root, undefined, withinRoot);
}

export function scopedPurgeFileIO(
  fileIO: WritableFileIO,
  root: string,
  withinRoot: LocationChecker = createLocationChecker(root),
): WritableFileIO {
  const guarded = fileIOWithin(fileIO, root, undefined, withinRoot);
  const safePath = async (path: string, allowRoot = false) =>
    await scopedPath(root, path, allowRoot, withinRoot);
  const createWriter = fileIO.createWriter;
  const deleteFiles = fileIO.deleteFiles;
  const deletePrefix = fileIO.deletePrefix;
  const deleteFileIfUnchanged = fileIO.deleteFileIfUnchanged;
  return {
    ...guarded,
    write: async (location, bytes, signal) =>
      fileIO.write(await safePath(location), bytes, signal),
    delete: async (location) =>
      fileIO.delete(await safePath(location)),
    ...(createWriter && {
      createWriter: async (location, signal) =>
        createWriter.call(
          fileIO,
          await safePath(location),
          signal,
        ),
    }),
    ...(deleteFiles && {
      deleteFiles: async (paths, signal) => {
        async function* scopedPaths() {
          for await (const path of paths) {
            yield await safePath(path);
          }
        }
        return await deleteFiles.call(
          fileIO,
          scopedPaths(),
          signal,
        );
      },
    }),
    ...(deletePrefix && {
      deletePrefix: async (prefix, signal) =>
        deletePrefix.call(
          fileIO,
          await safePath(prefix),
          signal,
        ),
    }),
    ...(deleteFileIfUnchanged && {
      deleteFileIfUnchanged: async (file, signal) =>
        deleteFileIfUnchanged.call(
          fileIO,
          { ...file, path: await safePath(file.path) },
          signal,
        ),
    }),
  };
}

