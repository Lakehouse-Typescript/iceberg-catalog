import { parseMetadata } from 'iceberg-typescript/metadata';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { CatalogTableHandle } from '../types.js';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  assertNamespaceLocationAvailable,
  failInvalidPublication,
  withUniqueTableLocation,
} from '../security.js';
import {
  assertLocationWithin,
  assertSafeIdentifier,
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
  identifier,
  noSuchResource,
  tableEtag,
} from './route-utils.js';
import type { NamespaceRouteContext } from './context.js';
import { runIdempotentMutation } from './idempotency.js';
import { tableResponseWithStorageCredentials } from './storage-vending.js';

export async function namespaceRegisterRoute(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<void> {
  const {
    request,
    options,
    url,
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
  if (body.overwrite === true) {
    throw new HttpError(406, 'Table registration overwrite is not supported');
  }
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
    const metadata = await readRegistrationMetadata(
      fileIO,
      metadataLocation,
      mutationContext.signal,
    );
    await mutationContext.validateTable(
      id,
      { metadata, metadataLocation },
      { signal: mutationContext.signal },
    );
    const table = await withUniqueTableLocation(
      mutationCatalog,
      id,
      metadata.location,
      mutationContext.signal,
      async () => {
        await assertNamespaceLocationIsolated(
          mutationCatalog,
          namespace,
          mutationContext.signal,
        );
        return await registerAndValidateTable(
          mutationCatalog,
          id,
          metadataLocation,
          mutationContext.signal,
          mutationContext.validateTable,
        );
      },
      mutationContext.options.catalogLocationLock,
    );
    const responseBody = await tableResponseWithStorageCredentials(
      mutationContext,
      id,
      table.metadata,
      table.metadataLocation,
    );
    mutationContext.response.setHeader(
      'ETag',
      tableEtag(table.metadataLocation, url),
    );
    sendJson(
      mutationContext.response,
      200,
      responseBody,
      true,
    );
  });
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
  if (properties.location !== undefined) {
    await assertNamespaceLocationAvailable(
      catalog,
      namespace,
      properties.location,
      false,
      signal,
    );
  }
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
): Promise<CatalogTableHandle> {
  let registered: CatalogTableHandle;
  try {
    registered = await catalog.registerTable(id, metadataLocation, { signal });
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  try {
    await validateTable(id, registered, { signal });
  } catch (error) {
    return await failInvalidPublication(
      catalog,
      id,
      registered.metadataLocation,
      error,
    );
  }
  return registered;
}
