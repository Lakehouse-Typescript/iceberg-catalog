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
  isLocationWithin,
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
  assertAddressableName,
  identifier,
  noSuchResource,
} from './route-utils.js';
import type {
  NamespaceRouteContext, TableRegistrationContext,
} from './context.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';
import { supportsTableRegistrationHistory } from '../table-capability.js';
import { registerWithReservationRecovery } from
  './registration-location-reservation.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  commitStateUnknownError,
  sendTableResponseWithStorageCredentials,
} from './storage-vending.js';
import {
  assertNoDeletedTableLocationOverlap,
} from './deleted-table-location-security.js';

const maximumRegistrationMetadataBytes = 64 * 1024 * 1024;

export async function namespaceRegisterRoute(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<void> {
  const {
    request,
    path,
    maximumBytes,
    authorize,
    signal,
  } = context;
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
  assertAddressableName(id.namespace, id.name);
  await authorize('write', { kind: 'table', identifier: id });
  const requestedLocation = requiredString(
    body['metadata-location'],
    'metadata-location',
  );
  await runIdempotentMutation(context, async (mutationContext) => {
    const table = await registerAuthorizedTable(
      mutationContext, id, requestedLocation, overwrite,
    );
    await sendRegisteredTableResponse(mutationContext, id, table);
  });
}

export async function registerAuthorizedTable(
  context: TableRegistrationContext,
  id: ReturnType<typeof identifier>,
  requestedLocation: string,
  overwrite = false,
): Promise<CatalogTableHandle> {
  const { signal, options } = context;
  const { catalog, fileIO = localFileIO } = options;
  const { warehouse } = catalog;
  const metadataLocation = resolveTableLocation(warehouse, requestedLocation);
  await assertLocationWithin(warehouse, metadataLocation, true,
    'Metadata locations must be inside the configured warehouse');
  const namespaceLocation = () => loadRegistrationNamespaceLocation(
    catalog, warehouse, id.namespace, signal,
  );
  const initialNamespaceLocation = await namespaceLocation();
  const metadata = await readRegistrationMetadata(
    fileIO, metadataLocation, signal,
  );
  await checkRegistrationLocation(catalog, initialNamespaceLocation, metadata);
  return withUniqueTableLocation(
    catalog, id, metadata.location, signal,
    async () => {
      const currentNamespaceLocation = await namespaceLocation();
      const requiresRecovery = await checkRegistrationLocation(
        catalog, currentNamespaceLocation, metadata,
      );
      const registrationPreflight = await Promise.allSettled([
        assertNamespaceLocationIsolated(
          catalog, id.namespace, signal, currentNamespaceLocation,
        ),
        assertSafeRegisterTableLocation(
          context, metadata.location, metadataLocation,
        ),
      ]);
      for (const result of registrationPreflight) {
        if (result.status === 'rejected') {
          throw result.reason;
        }
      }
      const registered = await registerWithReservationRecovery(
        context, id, metadata, metadataLocation, overwrite, requiresRecovery,
      );
      await releaseExistingTableLocationReservation(
        catalog, id, registered, context.onError,
      );
      return registered;
    },
    options.catalogLocationLock, false, metadata.location,
    options.catalogLocationLockSet,
  );
}

async function checkRegistrationLocation(
  catalog: TableRegistrationContext['options']['catalog'],
  namespaceLocation: string,
  metadata: TableMetadata,
): Promise<boolean> {
  const requiresRecovery = catalog.allowsCrossNamespaceRegistration === true &&
    backendValidatesTableMetadata(catalog) &&
    !await isLocationWithin(namespaceLocation, metadata.location, true);
  await assertTableLocationWithinNamespace(
    catalog.warehouse,
    requiresRecovery ? catalog.warehouse : namespaceLocation,
    metadata.location,
  );
  return requiresRecovery;
}

async function releaseExistingTableLocationReservation(
  catalog: NamespaceRouteContext['options']['catalog'],
  id: ReturnType<typeof identifier>,
  registered: CatalogTableHandle,
  reportError: (error: unknown) => void,
): Promise<void> {
  try {
    const metadata = await catalog.loadStagedTableMetadata?.(id);
    if (
      !metadata || !catalog.releaseTableLocationReservation ||
      metadata['table-uuid'] !== registered.metadata['table-uuid'] ||
      canonicalStorageLocation(metadata.location) !==
        canonicalStorageLocation(registered.metadata.location)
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
  namespace: readonly string[],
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
  context: TableRegistrationContext,
  location: string,
  metadataLocation: string,
): Promise<void> {
  if (!supportsTableRegistrationHistory(context.options)) {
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
