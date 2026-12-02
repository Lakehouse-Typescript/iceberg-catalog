import type { DeletedCatalogTabular } from 'iceberg-typescript/sql';
import type {
  CatalogManagementAction,
} from '../management-types.js';
import type { NamespaceRouteContext } from './context.js';
import {
  HttpError,
  readJson,
  sendJson,
} from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import { decodeSegment, empty } from './route-utils.js';
import { createServerFetchRequest } from './server-rest-bridge.js';

const defaultPageSize = 100;
const maximumPageSize = 1000;
const maximumPurgeBatchSize = 1000;

type DeletedTabularManagementContext = Pick<
  NamespaceRouteContext,
  'request' | 'response' | 'url' | 'options' | 'authorize' | 'signal'
>;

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
  const pageSizeValue = context.url.searchParams.get('pageSize');
  const pageSize = pageSizeValue === null
    ? defaultPageSize
    : Number(pageSizeValue);
  if (
    !Number.isSafeInteger(pageSize) || pageSize < 1 ||
    pageSize > maximumPageSize
  ) {
    throw new HttpError(400, 'pageSize must be from 1 to 1000');
  }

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
    'next-page-token': page.nextPageToken,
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
  const body = await readJson(
    context.request,
    context.options.limits?.http?.maxRequestBodyBytes ?? 4 * 1024 * 1024,
    false,
    context.signal,
  );
  if (!isRecord(body)) {
    throw new HttpError(400, 'Expected a purge request object');
  }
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
  if (!await restore.call(context.options.catalog, deletedId)) {
    throw new HttpError(404, 'Deleted object not found', 'NotFoundException');
  }
  context.signal.throwIfAborted();
  context.response.setHeader('cache-control', 'no-store');
  empty(context.response);
}

async function authorizeManagementAction(
  context: DeletedTabularManagementContext,
  action: CatalogManagementAction,
  access: 'read' | 'write',
): Promise<void> {
  await context.authorize(access, { kind: 'catalog' });
  const management = context.options.authorizationManagement;
  const authorize = management ? management.authorize : undefined;
  if (!authorize) {
    return;
  }
  const allowed = await authorize({
    request: createServerFetchRequest(context),
    action,
    warehouseId: context.options.catalog.name,
    catalogId: context.options.catalog.name,
  });
  if (!allowed) {
    throw new HttpError(
      403,
      'This management action is not allowed',
      'ForbiddenException',
    );
  }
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
