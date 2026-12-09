import type { DeletedCatalogTabular } from 'iceberg-typescript/catalog-sql';
import type { CatalogPrincipal } from '../types.js';
import type { CatalogServerRuntimeConfig } from
  '../server/runtime-config.js';
import type { NamespaceRouteContext } from './context.js';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  assertLocationWithin,
  isLocationWithin,
  loadNamespaceLocation,
  tableLocationLockRequests,
} from '../locations.js';
import { withCatalogLocationLockRequests } from '../location-security.js';
import {
  deletedTabularStorageLocation,
} from './deleted-table-location-security.js';
import {
  HttpError,
  readJsonObject,
  sendJson,
} from '../../shared/http-utils.js';
import { httpRequestBodyLimit } from '../request-limits.js';
import {
  decodeSegment,
  empty,
  maximumManagementPageSize,
  nextPageTokenProperty,
  readManagementPageSize,
} from './route-utils.js';
import { authorizeManagementAction } from './management-authorization.js';
import {
  catalogServerRuntimeConfig,
} from '../server/runtime-config.js';

const maximumPurgeBatchSize = 1000;
const maximumRestoreLookupPages = 100_000;

type DeletedTabularManagementContext = Pick<
  NamespaceRouteContext,
  'request' | 'response' | 'url' | 'options' | 'authorize' | 'signal'
> & {
  principal: CatalogPrincipal;
  runtimeConfig?: CatalogServerRuntimeConfig;
};

export async function deletedTabularManagementRoute(
  context: DeletedTabularManagementContext,
): Promise<boolean> {
  const path = context.url.pathname.split('/').filter(Boolean).map(
    decodeSegment,
  );
  if (
    path[0] !== 'management' || path[1] !== 'v1' ||
    path[2] !== 'warehouse' || path[4] !== 'deleted-tabulars'
  ) {
    return false;
  }
  if (path[3] !== context.options.catalog.name) {
    throw new HttpError(404, 'Warehouse not found', 'NotFoundException');
  }

  if (path.length === 5 && context.request.method === 'GET') {
    await authorizeManagementAction(context, 'deleted-tabular.list', 'read');
    await listDeletedTabulars(context);
    return true;
  }
  if (
    path.length === 6 && path[5] === 'purge-expired' &&
    context.request.method === 'POST'
  ) {
    await authorizeManagementAction(context, 'deleted-tabular.purge', 'write');
    await purgeExpiredDeletedTabulars(context);
    return true;
  }
  if (
    path.length === 7 && path[6] === 'undrop' &&
    context.request.method === 'POST'
  ) {
    await authorizeManagementAction(context, 'deleted-tabular.undrop', 'write');
    await restoreDeletedTabular(context, path[5] ?? '');
    return true;
  }
  throw new HttpError(404, 'Management route not found', 'NotFoundException');
}

async function listDeletedTabulars(
  context: DeletedTabularManagementContext,
): Promise<void> {
  const listPage = context.options.catalog.listDeletedTabularsPage;
  if (!listPage) {
    throw new HttpError(
      406,
      'Deleted object listing is not available for this backend',
      'UnsupportedOperationException',
    );
  }
  const pageSize = readManagementPageSize(context.url);
  context.signal.throwIfAborted();
  const page = await listPage.call(context.options.catalog, {
    catalogName: context.options.catalog.name,
    pageToken: context.url.searchParams.get('pageToken') ?? '',
    pageSize,
  });
  context.signal.throwIfAborted();
  context.response.setHeader('cache-control', 'no-store');
  sendJson(context.response, 200, {
    'deleted-tabulars': page.values.map((value) =>
      deletedTabularJson(value, context.options.catalog.name)
    ),
    ...nextPageTokenProperty(page.nextPageToken),
  });
}

async function purgeExpiredDeletedTabulars(
  context: DeletedTabularManagementContext,
): Promise<void> {
  const purge = context.options.catalog.purgeExpiredDeletedTabulars;
  if (!purge) {
    throw new HttpError(
      406,
      'Expired deleted object cleanup is not available for this backend',
      'UnsupportedOperationException',
    );
  }
  const body = await readJsonObject(
    context.request,
    httpRequestBodyLimit(catalogServerRuntimeConfig(
      context.options,
      context.runtimeConfig,
    )),
    'Expected a purge request object',
    false,
    context.signal,
  );
  const limit = Number(body.limit ?? 100);
  if (
    !Number.isSafeInteger(limit) || limit < 1 ||
    limit > maximumPurgeBatchSize
  ) {
    throw new HttpError(400, 'limit must be from 1 to 1000');
  }

  context.signal.throwIfAborted();
  const result = await purge.call(context.options.catalog, limit);
  context.signal.throwIfAborted();
  context.response.setHeader('cache-control', 'no-store');
  sendJson(context.response, 200, result);
}

async function restoreDeletedTabular(
  context: DeletedTabularManagementContext,
  deletedId: string,
): Promise<void> {
  const restore = context.options.catalog.restoreDeletedTabular;
  if (!restore) {
    throw new HttpError(
      406,
      'Deleted object restore is not available for this backend',
      'UnsupportedOperationException',
    );
  }
  context.signal.throwIfAborted();
  const deleted = await findDeletedTabular(context, deletedId);
  if (!deleted) {
    throw new HttpError(404, 'Deleted object not found', 'NotFoundException');
  }
  const location = await deletedTabularStorageLocation(
    context.options.fileIO ?? localFileIO,
    context.options.catalog.warehouse,
    deleted,
    context.signal,
  );
  const namespaceLocation = await loadNamespaceLocation(
    context.options.catalog,
    context.options.catalog.warehouse,
    deleted.identifier.namespace,
    context.signal,
  );
  const warehouse = context.options.catalog.warehouse;
  const [namespaceLockRequests, locationLockRequests] = await Promise.all([
    tableLocationLockRequests(warehouse, namespaceLocation),
    tableLocationLockRequests(warehouse, location),
  ]);
  const lockRequests = [...namespaceLockRequests, ...locationLockRequests];
  await withCatalogLocationLockRequests(
    context.options.catalog,
    context.signal,
    async () => {
      const currentNamespaceLocation = await loadNamespaceLocation(
        context.options.catalog,
        warehouse,
        deleted.identifier.namespace,
        context.signal,
      );
      if (currentNamespaceLocation !== namespaceLocation) {
        throw new HttpError(
          409,
          'Namespace location changed during deleted object restore',
          'ConflictException',
        );
      }
      await assertLocationWithin(warehouse, location, true);
      const approved = deleted.type === 'table' &&
        typeof deleted.metadataLocation === 'string' &&
        await context.options.catalog.hasApprovedDeletedTableStorage?.(
          deletedId, location, deleted.metadataLocation,
        );
      const storageRoot = approved ? warehouse : namespaceLocation;
      if (!await isLocationWithin(storageRoot, location, true)) {
        throw new HttpError(
          409,
          'Deleted table location is outside the current namespace location',
          'ConflictException',
        );
      }
      if (
        typeof deleted.metadataLocation === 'string' &&
        !await isLocationWithin(
          storageRoot,
          deleted.metadataLocation,
          true,
        )
      ) {
        throw new HttpError(
          409,
          'Deleted table metadata is outside the current namespace location',
          'ConflictException',
        );
      }
      if (!await restore.call(context.options.catalog, deletedId)) {
        throw new HttpError(
          404,
          'Deleted object not found',
          'NotFoundException',
        );
      }
    },
    context.options.catalogLocationLock,
    context.options.catalogLocationLockSet,
    lockRequests,
  );
  context.signal.throwIfAborted();
  context.response.setHeader('cache-control', 'no-store');
  empty(context.response);
}

async function findDeletedTabular(
  context: DeletedTabularManagementContext,
  deletedId: string,
): Promise<DeletedCatalogTabular | undefined> {
  const listPage = context.options.catalog.listDeletedTabularsPage;
  if (!listPage) {
    throw new HttpError(
      406,
      'Safe deleted object restore requires deleted object lookup',
      'UnsupportedOperationException',
    );
  }
  let pageToken = '';
  const seenTokens = new Set<string>();
  for (
    let pageCount = 0;
    pageCount < maximumRestoreLookupPages;
    pageCount += 1
  ) {
    context.signal.throwIfAborted();
    const page = await listPage.call(context.options.catalog, {
      catalogName: context.options.catalog.name,
      pageToken,
      pageSize: maximumManagementPageSize,
    });
    const deleted = page.values.find((value) => value.id === deletedId);
    if (deleted) {
      return deleted;
    }
    const nextPageToken = page.nextPageToken;
    if (nextPageToken === null) {
      return undefined;
    }
    if (nextPageToken === pageToken || seenTokens.has(nextPageToken)) {
      throw new HttpError(
        503,
        'Deleted object listing did not advance',
        'ServiceUnavailableException',
      );
    }
    seenTokens.add(nextPageToken);
    pageToken = nextPageToken;
  }
  throw new HttpError(
    503,
    'Deleted object lookup limit exceeded',
    'ServiceUnavailableException',
  );
}

function deletedTabularJson(
  value: DeletedCatalogTabular,
  warehouseId: string,
): Record<string, unknown> {
  return {
    'deleted-id': value.id,
    type: value.type,
    namespace: value.identifier.namespace,
    name: value.identifier.name,
    'deleted-at': new Date(value.deletedAt).toISOString(),
    'expiration-date': new Date(value.expiresAt).toISOString(),
    'warehouse-id': warehouseId,
  };
}
