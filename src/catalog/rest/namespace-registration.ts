import { parseMetadata } from 'iceberg-typescript/metadata';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import { localFileIO } from 'iceberg-typescript/storage';
import { getCachedTableMetadata } from 'iceberg-typescript/table';
import type { CatalogTableHandle } from '../types.js';
import {
  assertNamespaceLocationAvailable,
  withUniqueTableLocation,
} from '../security.js';
import {
  assertLocationWithin,
  assertSafeIdentifier,
  assertTableLocationWithinNamespace,
  canonicalStorageLocation,
  loadNamespaceLocation,
  namespaceLocationFor,
  resolveTableLocation,
} from '../locations.js';
import {
  HttpError,
  getIcebergErrorCode,
  readJsonObject,
  requiredString,
} from '../../shared/http-utils.js';
import {
  clientMetadataValidationFailure,
  identifier,
  noSuchResource,
} from './route-utils.js';
import type { NamespaceRouteContext } from './context.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  commitStateUnknownError,
  sendTableResponseWithStorageCredentials,
} from './storage-vending.js';
import {
  assertNoDeletedTableLocationOverlap,
} from './deleted-table-location-security.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';

const maximumRegistrationMetadataBytes = 64 * 1024 * 1024;

export async function namespaceRegisterRoute(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<void> {
  const {
    request,
    options,
    path,
    maximumBytes,
    authorize,
    signal,
  } = context;
  const catalog = options.catalog;
  const method = request.method ?? 'GET';
  if (path.length !== 3 || path[2] !== 'register' || method !== 'POST') {
    return;
  }
  await authorize('write', { kind: 'namespace', namespace });
  const body = await readJsonObject(
    request,
    maximumBytes,
    'Expected a table registration request',
    true,
    signal,
  );
  if (body.overwrite !== undefined && typeof body.overwrite !== 'boolean') {
    throw new HttpError(400, 'overwrite must be a boolean');
  }
  const overwrite = body.overwrite === true;
  const id = identifier(namespace, body.name);
  assertSafeIdentifier(id);
  await authorize('write', { kind: 'table', identifier: id });
  const requestedLocation = requiredString(
    body['metadata-location'],
    'metadata-location',
  );
  const metadataLocation = resolveTableLocation(
    catalog.warehouse,
    requestedLocation,
  );
  await assertLocationWithin(
    catalog.warehouse,
    metadataLocation,
    true,
    'Metadata locations must be inside the configured warehouse',
  );
  await registerTable(context, namespace, id, metadataLocation, overwrite);
}

async function registerTable(
  context: NamespaceRouteContext,
  namespace: string[],
  id: ReturnType<typeof identifier>,
  metadataLocation: string,
  overwrite: boolean,
): Promise<void> {
  await runIdempotentMutation(context, async (mutationContext) => {
    const mutationCatalog = mutationContext.options.catalog;
    const fileIO = mutationContext.options.fileIO ?? localFileIO;
    const namespaceLocation = await loadRegistrationNamespaceLocation(
      mutationCatalog,
      mutationCatalog.warehouse,
      namespace,
      mutationContext.signal,
    );
    const metadata = await readRegistrationMetadata(
      fileIO,
      metadataLocation,
      mutationContext.signal,
    );
    await assertTableLocationWithinNamespace(
      mutationCatalog.warehouse,
      namespaceLocation,
      metadata.location,
    );
    const table = await withUniqueTableLocation(
      mutationCatalog,
      id,
      metadata.location,
      mutationContext.signal,
      async () => {
        const currentNamespaceLocation =
          await loadRegistrationNamespaceLocation(
          mutationCatalog,
          mutationCatalog.warehouse,
          namespace,
          mutationContext.signal,
          );
        await assertTableLocationWithinNamespace(
          mutationCatalog.warehouse,
          currentNamespaceLocation,
          metadata.location,
        );
        const registrationPreflight = await Promise.allSettled([
          assertNamespaceLocationIsolated(
            mutationCatalog,
            namespace,
            mutationContext.signal,
            currentNamespaceLocation,
          ),
          assertSafeRegisterTableLocation(
            mutationContext,
            metadata.location,
            metadataLocation,
          ),
        ]);
        for (const result of registrationPreflight) {
          if (result.status === 'rejected') {
            throw result.reason;
          }
        }
        const registered = await registerAndValidateTable(
          mutationCatalog,
          id,
          metadataLocation,
          mutationContext.signal,
          mutationContext.validateTable,
          overwrite,
        );
        await releaseExistingTableLocationReservation(
          mutationCatalog,
          id,
          registered.metadata.location,
          mutationContext.onError,
        );
        return registered;
      },
      mutationContext.options.catalogLocationLock,
      false,
      metadata.location,
      mutationContext.options.catalogLocationLockSet,
    );
    await sendRegisteredTableResponse(mutationContext, id, table);
  });
}

async function releaseExistingTableLocationReservation(
  catalog: NamespaceRouteContext['options']['catalog'],
  id: ReturnType<typeof identifier>,
  registeredLocation: string,
  reportError: (error: unknown) => void,
): Promise<void> {
  try {
    const metadata = await catalog.loadStagedTableMetadata?.(id);
    if (
      !metadata || !catalog.releaseTableLocationReservation ||
      canonicalStorageLocation(metadata.location) !==
        canonicalStorageLocation(registeredLocation)
    ) {
      return;
    }
    await catalog.releaseTableLocationReservation.call(
      catalog,
      id,
      metadata.location,
    );
  } catch (error) {
    try {
      reportError(error);
    } catch {}
  }
}

async function loadRegistrationNamespaceLocation(
  catalog: NamespaceRouteContext['options']['catalog'],
  warehouse: string,
  namespace: string[],
  signal: AbortSignal,
): Promise<string> {
  try {
    return await loadNamespaceLocation(
      catalog,
      warehouse,
      namespace,
      signal,
    );
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
}

async function assertSafeRegisterTableLocation(
  context: NamespaceRouteContext,
  location: string,
  metadataLocation: string,
): Promise<void> {
  if (context.options.softDelete === false) {
    throw new HttpError(
      501,
      'Safe table registration requires dropped table location history',
      'UnsupportedOperationException',
    );
  }
  await assertNoDeletedTableLocationOverlap(
    context.options.catalog,
    context.options.fileIO,
    location,
    metadataLocation,
    context.signal,
    true,
  );
}

async function sendRegisteredTableResponse(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
  table: CatalogTableHandle,
): Promise<void> {
  try {
    await sendTableResponseWithStorageCredentials(
      context,
      id,
      table.metadata,
      table.metadataLocation,
    );
  } catch {
    throw commitStateUnknownError();
  }
}

async function assertNamespaceLocationIsolated(
  catalog: NamespaceRouteContext['options']['catalog'],
  namespace: readonly string[],
  signal: AbortSignal,
  location: string,
): Promise<void> {
  const defaultLocation = namespaceLocationFor(catalog.warehouse, namespace);
  const isDefaultLocation = canonicalStorageLocation(location) ===
    canonicalStorageLocation(defaultLocation);
  await assertNamespaceLocationAvailable(
    catalog,
    namespace,
    location,
    isDefaultLocation,
    signal,
  );
}

async function readRegistrationMetadata(
  fileIO: NonNullable<NamespaceRouteContext['options']['fileIO']>,
  metadataLocation: string,
  signal: AbortSignal,
): Promise<TableMetadata> {
  const cached = getCachedTableMetadata(fileIO, metadataLocation);
  if (cached) {
    return cached;
  }
  try {
    let bytes: Uint8Array;
    if (fileIO.readBounded) {
      bytes = await fileIO.readBounded(
        metadataLocation,
        maximumRegistrationMetadataBytes,
        signal,
      );
    } else if (fileIO.size && fileIO.readRange) {
      const metadataSize: unknown = await fileIO.size(
        metadataLocation,
        signal,
      );
      if (metadataSize === undefined) {
        throw new HttpError(
          404,
          'Table metadata file not found',
          'NoSuchTableException',
        );
      }
      if (typeof metadataSize !== 'bigint' || metadataSize < 0n) {
        throw new HttpError(
          503,
          'Unable to read table metadata safely',
          'ServiceUnavailableException',
        );
      }
      if (metadataSize > BigInt(maximumRegistrationMetadataBytes)) {
        throw new HttpError(
          413,
          'Table metadata file is too large',
          'PayloadTooLargeException',
        );
      }
      bytes = await fileIO.readRange(
        metadataLocation,
        0n,
        Number(metadataSize),
        metadataSize,
        signal,
      );
      if (BigInt(bytes.byteLength) !== metadataSize) {
        throw new HttpError(
          503,
          'Unable to read table metadata safely',
          'ServiceUnavailableException',
        );
      }
    } else {
      throw new HttpError(
        503,
        'Configured FileIO must support bounded metadata reads',
        'ServiceUnavailableException',
      );
    }
    if (!(bytes instanceof Uint8Array)) {
      throw new HttpError(
        503,
        'Configured FileIO returned invalid table metadata bytes',
        'ServiceUnavailableException',
      );
    }
    if (bytes.byteLength > maximumRegistrationMetadataBytes) {
      throw new HttpError(
        413,
        'Table metadata file is too large',
        'PayloadTooLargeException',
      );
    }
    return parseMetadata(bytes);
  } catch (error) {
    if (getIcebergErrorCode(error) === 'DATA_SIZE_LIMIT') {
      throw new HttpError(
        413,
        'Table metadata file is too large',
        'PayloadTooLargeException',
      );
    }
    noSuchResource(error, 'NoSuchTableException', 'Table metadata');
  }
}

async function registerAndValidateTable(
  catalog: NamespaceRouteContext['options']['catalog'],
  id: ReturnType<typeof identifier>,
  metadataLocation: string,
  signal: AbortSignal,
  validateTable: NamespaceRouteContext['validateTable'],
  overwrite: boolean,
): Promise<CatalogTableHandle> {
  let registered: CatalogTableHandle;
  try {
    const options = {
      signal,
      overwrite,
      ...(!backendValidatesTableMetadata(catalog) && {
        validate: async (
          metadata: TableMetadata,
          publishedLocation: string,
        ) => {
          try {
            await validateTable(
              id,
              { metadata, metadataLocation: publishedLocation },
              { signal },
            );
          } catch (error) {
            throw clientMetadataValidationFailure(error);
          }
        },
      }),
    };
    registered = await catalog.registerTable(id, metadataLocation, options);
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  return registered;
}
