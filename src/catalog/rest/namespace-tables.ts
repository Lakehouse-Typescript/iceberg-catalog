import type {
  CreateMetadataOptions,
} from 'iceberg-typescript/metadata';
import { createMetadata } from 'iceberg-typescript/metadata';
import type { CatalogTableHandle } from '../types.js';
import { canAuthorize } from '../access-control.js';
import {
  assertWritePathsWithin,
  resolveWritePathProperties,
} from '../../metadata/guard.js';
import {
  assertNamespaceLocationAvailable,
  failInvalidPublication,
  withUniqueTableLocation,
} from '../security.js';
import {
  assertTableLocationWithinNamespace,
  assertSafeIdentifier,
  loadNamespaceLocation,
  namespaceLocationFor,
  resolveTableLocation,
  tableLocationFor,
} from '../locations.js';
import {
  HttpError,
  readJson,
  sendJson,
  stringMap,
} from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import {
  parseCreatePartitionSpec,
  parseCreateSchema,
  parseCreateSortOrder,
} from './commit-request.js';
import type { NamespaceRouteContext } from './context.js';
import {
  identifier,
  identifierKey,
  noSuchResource,
  tableEtag,
} from './route-utils.js';
import { isTableIdentifier, paginated } from './pagination.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  requestedVendedCredentials,
  tableResponseWithStorageCredentials,
} from './storage-vending.js';

export async function namespaceTablesRoute(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<void> {
  if (context.request.method === 'GET') {
    await listNamespaceTables(context, namespace);
    return;
  }
  if (context.request.method === 'POST') {
    await createNamespaceTable(context, namespace);
  }
}

async function listNamespaceTables(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<void> {
  const { options, pageSnapshots, url, signal, authorize, response } = context;
  await authorize('read', { kind: 'namespace', namespace });
  const listTablesPage = options.catalog.listTablesPage?.bind(
    options.catalog,
  );
  const page = await paginated(
    pageSnapshots,
    url,
    async () => {
      try {
        return await options.catalog.listTables(namespace, { signal });
      } catch (error) {
        noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
      }
    },
    `tables:${JSON.stringify(namespace)}`,
    isTableIdentifier,
    identifierKey,
    {
      isAllowed: (table) => canAuthorize(authorize, {
        kind: 'table',
        identifier: table,
      }),
      onEmpty: () => Promise.resolve(),
    },
    listTablesPage
      ? async (pageRequest) => {
          try {
            return await listTablesPage(namespace, {
              ...pageRequest,
              signal,
            });
          } catch (error) {
            noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
          }
        }
      : undefined,
  );
  sendJson(response, 200, {
    identifiers: page.values,
    'next-page-token': page.nextPageToken,
  });
}

interface TableCreationRequest {
  id: ReturnType<typeof identifier>;
  namespaceLocation: string;
  hasCustomNamespaceLocation: boolean;
  schema: ReturnType<typeof parseCreateSchema>;
  options: CreateMetadataOptions & { location?: string | URL };
  location: string;
  hasCustomLocation: boolean;
  stageCreate: boolean;
}

async function createNamespaceTable(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<void> {
  const request = await parseTableCreationRequest(context, namespace);
  await runIdempotentMutation(context, async (mutationContext) => {
    if (request.stageCreate) {
      await createStagedNamespaceTable(mutationContext, request);
      return;
    }
    await createPublishedNamespaceTable(mutationContext, request);
  });
}

async function createStagedNamespaceTable(
  context: NamespaceRouteContext,
  request: TableCreationRequest,
): Promise<void> {
  const { options, signal, response } = context;
  if (
    options.loadStorageCredentials &&
    requestedVendedCredentials(context) &&
    !options.catalog.loadStagedTableMetadata
  ) {
    throw new HttpError(
      406,
      'Staged table credential refresh requires staged metadata lookup',
      'UnsupportedOperationException',
    );
  }
  const reserveTableLocation = options.catalog.reserveTableLocation;
  const releaseTableLocationReservation =
    options.catalog.releaseTableLocationReservation;
  if (!options.catalog.commitTableMetadataTransaction) {
    throw new HttpError(
      406,
      'Staged table creation is not supported by this catalog backend',
      'UnsupportedOperationException',
    );
  }
  const metadata = await withUniqueTableLocation(
    options.catalog,
    request.id,
    request.location,
    signal,
    async (selectedLocation) => {
      await assertNamespaceLocationUnchanged(context, request);
      if (request.hasCustomNamespaceLocation) {
        await assertNamespaceLocationAvailable(
          options.catalog,
          request.id.namespace,
          request.namespaceLocation,
          false,
          signal,
        );
      }
      await assertTableLocationWithinNamespace(
        options.catalog.warehouse,
        request.namespaceLocation,
        selectedLocation,
      );
      if (selectedLocation !== request.location) {
        await assertWritePathsWithin(
          selectedLocation,
          request.options.properties,
        );
      }
      const properties = resolveWritePathProperties(
        selectedLocation,
        request.options.properties,
      );
      const createOptions = {
        ...request.options,
        ...(properties !== undefined && { properties }),
      };
      const metadata = createMetadata(
        selectedLocation,
        request.schema,
        createOptions,
      );
      await reserveTableLocation?.call(options.catalog, request.id, metadata);
      return metadata;
    },
    options.catalogLocationLock,
    !request.hasCustomLocation,
    request.namespaceLocation,
  );
  try {
    sendJson(
      response,
      200,
      await tableResponseWithStorageCredentials(context, request.id, metadata),
      true,
    );
  } catch (error) {
    try {
      await releaseTableLocationReservation?.call(
        options.catalog,
        request.id,
        metadata.location,
      );
    } catch {
      // The reservation expires automatically if release fails.
    }
    throw error;
  }
}

async function createPublishedNamespaceTable(
  context: NamespaceRouteContext,
  request: TableCreationRequest,
): Promise<void> {
  const { options, signal, response, url } = context;
  const table = await withUniqueTableLocation(
    options.catalog,
    request.id,
    request.location,
    signal,
    async (selectedLocation) => {
      await assertNamespaceLocationUnchanged(context, request);
      return await publishCreatedTable(context, request, selectedLocation);
    },
    options.catalogLocationLock,
    !request.hasCustomLocation,
    request.namespaceLocation,
  );
  const responseBody = await tableResponseWithStorageCredentials(
    context,
    request.id,
    table.metadata,
    table.metadataLocation,
  );
  response.setHeader('ETag', tableEtag(table.metadataLocation, url));
  sendJson(response, 200, responseBody, true);
}

async function assertNamespaceLocationUnchanged(
  context: NamespaceRouteContext,
  request: TableCreationRequest,
): Promise<void> {
  const { options, signal } = context;
  let currentLocation: string;
  try {
    currentLocation = await loadNamespaceLocation(
      options.catalog,
      options.catalog.warehouse,
      request.id.namespace,
      signal,
    );
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  if (currentLocation !== request.namespaceLocation) {
    throw new HttpError(
      409,
      'Namespace location changed during table creation',
      'CommitFailedException',
    );
  }
}

async function parseTableCreationRequest(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<TableCreationRequest> {
  const { request, options, maximumBytes, signal, authorize } = context;
  const catalog = options.catalog;
  await authorize('write', { kind: 'namespace', namespace });
  const body = await readJson(request, maximumBytes, true, signal);
  if (!isRecord(body)) {
    throw new HttpError(400, 'Expected a table creation request');
  }
  if (body['stage-create'] !== undefined &&
    typeof body['stage-create'] !== 'boolean') {
    throw new HttpError(400, 'stage-create must be a boolean');
  }
  const schema = parseCreateSchema(body.schema);
  const partitionSpec = parseCreatePartitionSpec(body['partition-spec']);
  const sortOrder = parseCreateSortOrder(body['write-order']);
  const createOptions: TableCreationRequest['options'] = {
    properties: stringMap(
      body.properties == null ? undefined : body.properties,
    ),
    ...(typeof body.location === 'string' && { location: body.location }),
    ...(partitionSpec && { partitionSpec }),
    ...(sortOrder && { sortOrder }),
  };
  const id = identifier(namespace, body.name);
  assertSafeIdentifier(id);
  await authorize('write', { kind: 'table', identifier: id });
  let namespaceProperties: Record<string, string>;
  try {
    namespaceProperties = await catalog.loadNamespace(namespace, { signal });
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  const namespaceLocation = namespaceProperties.location ??
    namespaceLocationFor(catalog.warehouse, namespace);
  if (body.location != null && typeof body.location !== 'string') {
    throw new HttpError(400, 'location must be a string');
  }
  const location = body.location == null
    ? tableLocationFor(namespaceLocation, id.name)
    : resolveTableLocation(catalog.warehouse, body.location);
  await assertTableLocationWithinNamespace(
    catalog.warehouse,
    namespaceLocation,
    location,
  );
  await assertWritePathsWithin(location, createOptions.properties);
  return {
    id,
    namespaceLocation,
    hasCustomNamespaceLocation: namespaceProperties.location !== undefined,
    schema,
    options: createOptions,
    location,
    hasCustomLocation: body.location != null,
    stageCreate: body['stage-create'] === true,
  };
}

async function publishCreatedTable(
  context: NamespaceRouteContext,
  request: TableCreationRequest,
  selectedLocation: string,
) {
  const { options, signal, validateTable } = context;
  const catalog = options.catalog;
  if (request.hasCustomNamespaceLocation) {
    await assertNamespaceLocationAvailable(
      catalog,
      request.id.namespace,
      request.namespaceLocation,
      false,
      signal,
    );
  }
  await assertTableLocationWithinNamespace(
    catalog.warehouse,
    request.namespaceLocation,
    selectedLocation,
  );
  if (selectedLocation !== request.location) {
    await assertWritePathsWithin(selectedLocation, request.options.properties);
  }
  const properties = resolveWritePathProperties(
    selectedLocation,
    request.options.properties,
  );
  const createOptions = {
    ...request.options,
    ...(properties !== undefined && { properties }),
  };
  let created: CatalogTableHandle;
  try {
    created = await catalog.createTable(request.id, request.schema, {
      ...createOptions,
      location: selectedLocation,
      signal,
    });
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  try {
    await validateTable(request.id, created, { signal });
  } catch (error) {
    return await failInvalidPublication(
      catalog,
      request.id,
      created.metadataLocation,
      error,
    );
  }
  return created;
}
