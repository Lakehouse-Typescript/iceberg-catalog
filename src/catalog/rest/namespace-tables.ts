import type {
  CreateMetadataOptions,
} from 'iceberg-typescript/metadata';
import { createMetadata } from 'iceberg-typescript/metadata';
import type { CatalogTableHandle } from '../types.js';
import { canAuthorize, hasResourceAuthorization } from '../access-control.js';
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
  canonicalStorageLocation,
  loadNamespaceLocation,
  namespaceLocationFor,
  resolveTableLocation,
  tableLocationForNamespace,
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
  parseCreateTableSchema,
  parseCreateSortOrder,
  reassignCreatePartitionSpec,
  reassignCreateSortOrder,
} from './commit-request.js';
import type { NamespaceRouteContext } from './context.js';
import {
  identifier,
  identifierKey,
  noSuchResource,
} from './route-utils.js';
import {
  catalogPageContext,
  isTableIdentifier,
  paginated,
} from './pagination.js';
import { runIdempotentMutation } from './idempotency.js';
import {
  commitStateUnknownError,
  tableResponseWithStorageCredentials,
} from './storage-vending.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';
import {
  assertNoDeletedTableLocationOverlap,
} from './deleted-table-location-security.js';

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
  const authorizeResources = hasResourceAuthorization(options);
  if (authorizeResources) {
    await authorize('read', { kind: 'namespace', namespace });
  }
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
    catalogPageContext(
      options.catalog,
      `tables:${JSON.stringify(namespace)}`,
    ),
    isTableIdentifier,
    identifierKey,
    authorizeResources
      ? {
          isAllowed: (table) => canAuthorize(authorize, {
            kind: 'table',
            identifier: table,
          }),
          onEmpty: () => Promise.resolve(),
        }
      : undefined,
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
    options.limits?.rest,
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
  schema: ReturnType<typeof parseCreateTableSchema>['schema'];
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
  const reserveTableLocation = options.catalog.reserveTableLocation;
  const releaseTableLocationReservation =
    options.catalog.releaseTableLocationReservation;
  const loadStagedTableMetadata =
    options.catalog.loadStagedTableMetadata;
  if (!options.catalog.commitTableMetadataTransaction) {
    throw new HttpError(
      406,
      'Staged table creation is not supported by this catalog backend',
      'UnsupportedOperationException',
    );
  }
  if (
    !reserveTableLocation || !releaseTableLocationReservation ||
    !loadStagedTableMetadata
  ) {
    throw new HttpError(
      406,
      'Staged table creation requires reservation lookup and release support',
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
      await assertNoDeletedTableLocationOverlap(
        options.catalog,
        options.fileIO,
        selectedLocation,
        undefined,
        signal,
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
      await releaseStagedTableLocationReservation(
        options.catalog,
        request.id,
      );
      await reserveTableLocation.call(options.catalog, request.id, metadata);
      return metadata;
    },
    options.catalogLocationLock,
    !request.hasCustomLocation,
    request.namespaceLocation,
    options.catalogLocationLockSet,
  );
  try {
    sendJson(
      response,
      200,
      (await tableResponseWithStorageCredentials(
        context,
        request.id,
        metadata,
        undefined,
        true,
        true,
        'read-write',
      )).body,
      true,
    );
  } catch (error) {
    try {
      await releaseTableLocationReservation.call(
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
  const { options, signal, response } = context;
  const table = await withUniqueTableLocation(
    options.catalog,
    request.id,
    request.location,
    signal,
    async (selectedLocation) => {
      return await publishCreatedTable(
        context,
        request,
        selectedLocation,
      );
    },
    options.catalogLocationLock,
    !request.hasCustomLocation,
    request.namespaceLocation,
    options.catalogLocationLockSet,
  );
  try {
    const responseBody = await tableResponseWithStorageCredentials(
      context,
      request.id,
      table.metadata,
      table.metadataLocation,
      true,
      true,
      'read-write',
    );
    sendJson(response, 200, responseBody.body, true);
  } catch {
    throw commitStateUnknownError();
  }
}

async function releaseStagedTableLocationReservation(
  catalog: NamespaceRouteContext['options']['catalog'],
  id: TableCreationRequest['id'],
): Promise<void> {
  const stagedMetadata = await catalog.loadStagedTableMetadata?.(id);
  if (!stagedMetadata) {
    return;
  }
  const release = catalog.releaseTableLocationReservation;
  if (!release) {
    throw new HttpError(
      406,
      'Replacing a staged table requires reservation release support',
      'UnsupportedOperationException',
    );
  }
  await release.call(catalog, id, stagedMetadata.location);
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
  const { schema, fieldIds } = parseCreateTableSchema(body.schema);
  const partitionSpec = reassignCreatePartitionSpec(
    parseCreatePartitionSpec(body['partition-spec']),
    fieldIds,
  );
  const sortOrder = reassignCreateSortOrder(
    parseCreateSortOrder(body['write-order']),
    fieldIds,
  );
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
  const defaultNamespaceLocation = namespaceLocationFor(
    catalog.warehouse,
    namespace,
  );
  const namespaceLocation = namespaceProperties.location ??
    defaultNamespaceLocation;
  if (body.location != null && typeof body.location !== 'string') {
    throw new HttpError(400, 'location must be a string');
  }
  const location = body.location == null
    ? tableLocationForNamespace(
        catalog.warehouse,
        namespace,
        namespaceLocation,
        id.name,
      )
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
    hasCustomNamespaceLocation: namespaceProperties.location !== undefined &&
      canonicalStorageLocation(namespaceProperties.location) !==
        canonicalStorageLocation(defaultNamespaceLocation),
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
  const preflightChecks: (() => Promise<void>)[] = [
    () => assertNamespaceLocationUnchanged(context, request),
  ];
  if (request.hasCustomNamespaceLocation) {
    preflightChecks.push(() => assertNamespaceLocationAvailable(
      catalog,
      request.id.namespace,
      request.namespaceLocation,
      false,
      signal,
    ));
  }
  preflightChecks.push(() => assertTableLocationWithinNamespace(
    catalog.warehouse,
    request.namespaceLocation,
    selectedLocation,
  ));
  preflightChecks.push(() => assertNoDeletedTableLocationOverlap(
    catalog,
    options.fileIO,
    selectedLocation,
    undefined,
    signal,
  ));
  if (selectedLocation !== request.location) {
    preflightChecks.push(() => assertWritePathsWithin(
      selectedLocation,
      request.options.properties,
    ));
  }
  const preflightResults = await Promise.allSettled(
    preflightChecks.map((check) => check()),
  );
  for (const result of preflightResults) {
    if (result.status === 'rejected') {
      throw result.reason;
    }
  }
  const properties = resolveWritePathProperties(
    selectedLocation,
    request.options.properties,
  );
  const createOptions = {
    ...request.options,
    ...(properties !== undefined && { properties }),
  };
  await releaseStagedTableLocationReservation(catalog, request.id);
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
  if (!backendValidatesTableMetadata(catalog)) {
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
  }
  return created;
}
