import { parseMetadata } from 'iceberg-typescript/metadata';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import { localFileIO } from 'iceberg-typescript/storage';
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
  readJson,
  requiredString,
  sendJson,
} from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import {
  clientMetadataValidationFailure,
  identifier,
  noSuchResource,
} from './route-utils.js';
import type { NamespaceRouteContext } from './context.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  commitStateUnknownError,
  tableResponseWithStorageCredentials,
} from './storage-vending.js';
import {
  assertNoDeletedTableLocationOverlap,
} from './deleted-table-location-security.js';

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
  const body = await readJson(request, maximumBytes, true, signal);
  if (!isRecord(body)) {
    throw new HttpError(400, 'Expected a table registration request');
  }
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
  await runIdempotentMutation(context, async (mutationContext) => {
    const mutationCatalog = mutationContext.options.catalog;
    const fileIO = mutationContext.options.fileIO ?? localFileIO;
    const namespaceLocation = await loadNamespaceLocation(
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
    try {
      await mutationContext.validateTable(
        id,
        { metadata, metadataLocation },
        { signal: mutationContext.signal },
      );
    } catch (error) {
      throw clientMetadataValidationFailure(error);
    }
    const table = await withUniqueTableLocation(
      mutationCatalog,
      id,
      metadata.location,
      mutationContext.signal,
      async () => {
        const currentNamespaceLocation = await loadNamespaceLocation(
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
        await assertNamespaceLocationIsolated(
          mutationCatalog,
          namespace,
          mutationContext.signal,
        );
        await assertNoDeletedTableLocationOverlap(
          mutationCatalog,
          mutationContext.options.fileIO,
          metadata.location,
          metadataLocation,
          mutationContext.signal,
        );
        return await registerAndValidateTable(
          mutationCatalog,
          id,
          metadataLocation,
          mutationContext.signal,
          mutationContext.validateTable,
          overwrite,
        );
      },
      mutationContext.options.catalogLocationLock,
      false,
      metadata.location,
      mutationContext.options.catalogLocationLockSet,
    );
    await sendRegisteredTableResponse(mutationContext, id, table);
  });
}

async function sendRegisteredTableResponse(
  context: NamespaceRouteContext,
  id: ReturnType<typeof identifier>,
  table: CatalogTableHandle,
): Promise<void> {
  try {
    const responseBody = await tableResponseWithStorageCredentials(
      context,
      id,
      table.metadata,
      table.metadataLocation,
      true,
      true,
      'read-write',
    );
    sendJson(context.response, 200, responseBody.body, true);
  } catch {
    throw commitStateUnknownError();
  }
}

async function assertNamespaceLocationIsolated(
  catalog: NamespaceRouteContext['options']['catalog'],
  namespace: readonly string[],
  signal: AbortSignal,
): Promise<void> {
  let properties: Record<string, string>;
  try {
    properties = await catalog.loadNamespace(namespace, { signal });
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  const defaultLocation = namespaceLocationFor(catalog.warehouse, namespace);
  const location = properties.location ?? defaultLocation;
  const isDefaultLocation = properties.location === undefined ||
    canonicalStorageLocation(properties.location) ===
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
  try {
    const metadataSize = await fileIO.size?.(metadataLocation, signal);
    if (metadataSize !== undefined && metadataSize > 64n * 1024n * 1024n) {
      throw new HttpError(
        413,
        'Table metadata file is too large',
        'PayloadTooLargeException',
      );
    }
    return parseMetadata(await fileIO.read(metadataLocation, signal));
  } catch (error) {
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
    registered = await catalog.registerTable(id, metadataLocation, {
      signal,
      overwrite,
      validate: async (metadata, publishedLocation) => {
        await validateTable(
          id,
          { metadata, metadataLocation: publishedLocation },
          { signal },
        );
      },
    });
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  return registered;
}
