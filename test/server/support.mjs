import assert from 'node:assert/strict';
import { createAuthorizationManagementStoreFixtures } from
  '../authorization-fixtures.mjs';



import { EventEmitter } from 'node:events';



import { access, mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';



import {
  Agent,
  createServer as createHttpServer,
  request as httpRequest,
} from 'node:http';



import { connect } from 'node:net';



import { tmpdir } from 'node:os';



import { join } from 'node:path';



import { Readable } from 'node:stream';



import { TLSSocket } from 'node:tls';



import { fileURLToPath, pathToFileURL } from 'node:url';



import {
  IcebergError,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript';



import * as icebergServer from 'iceberg-typescript/server';



import * as icebergRest from 'iceberg-typescript/rest';



import { parseViewMetadata } from 'iceberg-typescript/catalog-metadata';



import { createMetadata } from 'iceberg-typescript/metadata';



import { localFileIO } from 'iceberg-typescript/storage';



import { tableEtag, tableResponse } from 'iceberg-typescript/server';



import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';



import {
  assertLiveResponse,
  cacheRequestBody,
  getIcebergErrorCode,
  HttpError,
  icebergStatus,
  readBody,
  readJson,
  requiredString,
  sendIcebergError,
  sendJson,
  stringMap,
} from '../../dist/shared/http-utils.js';



import { createPageSnapshotCache } from
  '../../dist/catalog/rest/pagination.js';



import { namespaceCollectionRoute } from
  '../../dist/catalog/rest/namespace-collection.js';



import { namespaceRoute } from '../../dist/catalog/rest/namespace-route.js';



import { namespaceMetricsRoute } from
  '../../dist/catalog/rest/namespace-metrics.js';



import { namespaceScanPlanningRoute } from
  '../../dist/catalog/rest/namespace-scan-planning.js';



import { applyTableCreateCommit } from
  '../../dist/catalog/rest/create-table-commit.js';



import {
  integerArray,
  isEncryptedKey,
  isPartitionSpec,
  isSnapshot,
  isSortOrder,
  longLike,
  parseCreatePartitionSpec,
  parseCreateSchema,
  parseCreateTableSchema,
  parseCreateSortOrder,
  reassignCreatePartitionSpec,
  reassignCreateSortOrder,
  parseInteger,
  parseLong,
  parsePartitionStatisticsFile,
  parseTableStatisticsFile,
} from '../../dist/catalog/rest/commit-metadata.js';



import { namespaceFunctionsRoute } from
  '../../dist/catalog/rest/namespace-functions.js';



import {
  parseCommitRequirements,
  parseTableUpdates,
} from '../../dist/catalog/rest/commit-request.js';



import {
  applyViewCommit,
  viewDefinition,
  viewRequirements,
  viewUpdates,
} from '../../dist/catalog/rest/view-commit.js';



import {
  integer as viewInteger,
  longValue as viewLongValue,
  record as viewRecord,
  stringArray as viewStringArray,
  text as viewText,
} from '../../dist/catalog/rest/view-commit-values.js';



import {
  readViewMetadata,
  sendView,
} from '../../dist/catalog/rest/view-response.js';



import {
  assertIdentifierVacant,
  assertViewLocation,
  assertViewLocations,
  assertViewStorageLocations,
  loadViewHandle,
  namespaceLocation as viewNamespaceLocation,
  validatePublishedView,
} from '../../dist/catalog/rest/view-security.js';
import {
  sameIdentifier,
  sameNamespace,
} from '../../dist/catalog/identifier-utils.js';



import {
  bodyIdentifier,
  decodeSegment,
  empty,
  identifier,
  matchesIfNoneMatch,
  namespaceBody,
  namespaceQuery,
  namespaceSegment,
  noSuchResource,
  pathSegments,
  sendConfig,
  withPrefix,
} from '../../dist/catalog/rest/route-utils.js';



import {
  bearerToken,
  createIcebergMultiWarehouseServer,
  createIcebergServer,
  createSQLiteCatalogServer,
} from '../../dist/index.js';



import { createServerLifecycle } from '../../dist/catalog/server/lifecycle.js';



import {
  assertAllowedHost,
  normalizeHost,
} from '../../dist/catalog/server/host.js';



import {
  startCatalogRequestMetrics,
} from '../../dist/catalog/server/metrics.js';



import {
  acquireSqlRequest,
  createServerRuntimeState,
  releaseSqlRequest,
  waitForSqlWork,
} from '../../dist/catalog/server/state.js';



import {
  logError,
  logRequest,
} from '../../dist/catalog/server/request-logging.js';



import { namespaceStorageAccessRoute } from
  '../../dist/catalog/rest/namespace-storage-access.js';



import { namespaceStorageSigningRoute } from
  '../../dist/catalog/rest/namespace-storage-signing.js';



import { createServerFetchRequest } from
  '../../dist/catalog/rest/server-rest-bridge.js';



import { internalIdempotencyCredentialHeader } from
  '../../dist/catalog/rest/storage-vending.js';



import { namespaceTablesRoute } from
  '../../dist/catalog/rest/namespace-tables.js';



import { renameTableRoute } from '../../dist/catalog/rest/rename-table.js';



import { namespaceTableRoute } from
  '../../dist/catalog/rest/namespace-table.js';



import { namespaceRegisterRoute } from
  '../../dist/catalog/rest/namespace-registration.js';



import {
  namespaceDetailRoute,
  namespacePropertiesRoute,
} from '../../dist/catalog/rest/namespace-detail.js';



import {
  namespaceViewsRoute,
  renameViewRoute,
} from
  '../../dist/catalog/rest/namespace-views.js';



import { maintenanceManagementRoute } from
  '../../dist/catalog/rest/maintenance-management.js';



import { deletedTabularManagementRoute } from
  '../../dist/catalog/rest/deleted-tabular-management.js';



import { authorizationManagementRoute } from
  '../../dist/catalog/rest/authorization-management.js';



import { transactionsRoute } from '../../dist/catalog/rest/transactions.js';



import {
  createIdempotencyContext,
  prepareIdempotencyRequest,
  runIdempotentMutation,
} from '../../dist/catalog/rest/idempotency.js';



import { validateServerOptions } from '../../dist/catalog/server/config.js';



import {
  isValidWarehouseRouteId,
  routeIdForRequest,
  validateWarehouseConfigSelection,
} from '../../dist/catalog/server/warehouse-routing.js';



import { parseSqlPropertyUpdate } from
  '../../dist/catalog/sql/property-update.js';



import { handleSqlRequest } from '../../dist/catalog/sql/handler.js';



export const token = 'catalog-test-token-0123456789abcdef0123456789';
export { createAuthorizationManagementStoreFixtures };




export async function startServer(options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-catalog-test-'));
  const warehouse = join(directory, 'warehouse');
  const server = await createSQLiteCatalogServer({
    database: join(directory, 'catalog.sqlite'),
    warehouse,
    authenticate: bearerToken(token),
    logger: () => {},
    ...options,
  });
  const address = await server.listen(0, '127.0.0.1');
  return {
    directory,
    warehouse,
    server,
    base: `http://127.0.0.1:${address.port}`,
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
  };
}




export async function startBackendServer(options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-backend-test-'));
  const warehouse = join(directory, 'warehouse');
  const catalog = await SQLiteCatalog.open(
    join(directory, 'catalog.sqlite'),
    { warehouse },
  );
  const server = createIcebergServer({
    ...options,
    catalog,
    authenticate: options.authenticate ?? bearerToken(token),
    logger: options.logger ?? (() => {}),
    closeCatalog: true,
  });
  const address = await server.listen(0, '127.0.0.1');
  return {
    directory,
    warehouse,
    catalog,
    server,
    base: `http://127.0.0.1:${address.port}`,
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
  };
}




export async function createNamespace(base, headers, namespace) {
  return fetch(`${base}/v1/namespaces`, {
    method: 'POST',
    headers,
    body: JSON.stringify({ namespace, properties: { owner: 'test' } }),
  });
}




export function functionRouteContext(catalog, path, options = {}) {
  const response = {
    status: undefined,
    headers: undefined,
    body: undefined,
    writeHead(status, headers) {
      this.status = status;
      this.headers = headers;
    },
    end(body) {
      this.body = Buffer.from(body ?? '').toString('utf8');
    },
  };
  const authorization = [];
  const request = requestFrom(
    options.chunks ?? [
      Buffer.from(JSON.stringify(
        options.body === undefined ? {} : options.body,
      )),
    ],
    { 'content-type': 'application/json', ...options.headers },
  );
  request.method = options.method ?? 'GET';
  return {
    authorization,
    response,
    context: {
      request,
      response,
      options: {
        ...options.serverOptions,
        catalog: { name: 'test-catalog', warehouse: '/warehouse', ...catalog },
      },
      pageSnapshots: createPageSnapshotCache(),
      url: new URL(
        options.url ?? 'http://catalog/v1/namespaces/analytics/functions',
      ),
      path,
      maximumBytes: 4096,
      signal: options.signal ?? new AbortController().signal,
      authorize: async (action, resource) => {
        authorization.push([action, resource]);
        if (options.authorize) {
          await options.authorize(action, resource);
        }
      },
      validateTable: async () => {},
      idempotency: undefined,
      idempotencyRequest: undefined,
      serverRestHandler: undefined,
      trackWork: (work) => work,
      onError: () => {},
    },
  };
}




export function requestFrom(chunks, headers = {}) {
  const request = Readable.from(chunks);
  request.headers = headers;
  request.complete = true;
  return request;
}




export function responseCapture() {
  return {
    statusCode: 200,
    headersSent: false,
    shouldKeepAlive: true,
    headers: {},
    body: Buffer.alloc(0),
    setHeader(name, value) {
      this.headers[name.toLowerCase()] = value;
    },
    writeHead(status, headers = {}) {
      this.statusCode = status;
      this.headersSent = true;
      Object.assign(this.headers, headers);
    },
    end(chunk) {
      this.body = Buffer.from(chunk ?? '');
    },
  };
}




export const viewUuid = 'a0000000-0000-4000-8000-000000000001';



export const viewSchema = { 'schema-id': 0, type: 'struct', fields: [] };



export const initialViewVersion = {
  'version-id': 1,
  'schema-id': 0,
  'timestamp-ms': 10n,
  summary: {},
  representations: [
    { type: 'sql', dialect: 'ansi', sql: 'SELECT 1' },
    { type: 'sql', dialect: 'spark', sql: 'SELECT 1' },
  ],
  'default-namespace': ['analytics'],
};




export function viewCommitMetadata(overrides = {}) {
  return parseViewMetadata(stringifyIcebergJson({
    'view-uuid': viewUuid,
    'format-version': 1,
    location: 'file:///warehouse/views/daily',
    schemas: [viewSchema],
    'current-version-id': 1,
    versions: [initialViewVersion],
    'version-log': [{ 'timestamp-ms': 10n, 'version-id': 1 }],
    properties: { owner: 'team' },
    ...overrides,
  }));
}




export function sendHeadersAndWaitForClose(port, headers) {
  return new Promise((resolve, reject) => {
    const socket = connect(port, '127.0.0.1');
    const chunks = [];
    let settled = false;
    const finish = (error) => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      if (error) {
        socket.destroy();
        reject(error);
      } else {
        resolve(Buffer.concat(chunks).toString('utf8'));
      }
    };
    const timer = setTimeout(() => {
      finish(new Error('server left the request connection open'));
    }, 2_000);
    socket.on('data', (chunk) => chunks.push(chunk));
    socket.once('error', (error) => finish(error));
    socket.once('end', () => finish());
    socket.once('connect', () => socket.write(headers));
  });
}


export {
  Agent,
  EventEmitter,
  HttpError,
  IcebergError,
  Readable,
  SQLiteCatalog,
  TLSSocket,
  access,
  acquireSqlRequest,
  applyTableCreateCommit,
  applyViewCommit,
  assert,
  assertAllowedHost,
  assertIdentifierVacant,
  assertLiveResponse,
  assertViewLocation,
  assertViewLocations,
  assertViewStorageLocations,
  authorizationManagementRoute,
  bearerToken,
  bodyIdentifier,
  cacheRequestBody,
  connect,
  createHttpServer,
  createIcebergMultiWarehouseServer,
  createIcebergServer,
  createIdempotencyContext,
  createMetadata,
  createPageSnapshotCache,
  createSQLiteCatalogServer,
  createServerFetchRequest,
  createServerLifecycle,
  createServerRuntimeState,
  decodeSegment,
  deletedTabularManagementRoute,
  empty,
  fileURLToPath,
  getIcebergErrorCode,
  handleSqlRequest,
  httpRequest,
  icebergRest,
  icebergServer,
  icebergStatus,
  identifier,
  integerArray,
  internalIdempotencyCredentialHeader,
  isEncryptedKey,
  isPartitionSpec,
  isSnapshot,
  isSortOrder,
  isValidWarehouseRouteId,
  join,
  loadViewHandle,
  localFileIO,
  logError,
  logRequest,
  longLike,
  maintenanceManagementRoute,
  matchesIfNoneMatch,
  mkdir,
  mkdtemp,
  namespaceBody,
  namespaceCollectionRoute,
  namespaceDetailRoute,
  namespaceFunctionsRoute,
  namespaceMetricsRoute,
  namespacePropertiesRoute,
  namespaceQuery,
  namespaceRegisterRoute,
  namespaceRoute,
  namespaceScanPlanningRoute,
  namespaceSegment,
  namespaceStorageAccessRoute,
  namespaceStorageSigningRoute,
  namespaceTableRoute,
  namespaceTablesRoute,
  namespaceViewsRoute,
  noSuchResource,
  normalizeHost,
  parseCommitRequirements,
  parseCreatePartitionSpec,
  parseCreateSchema,
  parseCreateTableSchema,
  parseCreateSortOrder,
  reassignCreatePartitionSpec,
  reassignCreateSortOrder,
  parseIcebergJson,
  parseInteger,
  parseLong,
  parsePartitionStatisticsFile,
  parseSqlPropertyUpdate,
  parseTableStatisticsFile,
  parseTableUpdates,
  parseViewMetadata,
  pathSegments,
  pathToFileURL,
  prepareIdempotencyRequest,
  readBody,
  readJson,
  readViewMetadata,
  releaseSqlRequest,
  renameTableRoute,
  renameViewRoute,
  requiredString,
  rm,
  routeIdForRequest,
  runIdempotentMutation,
  sameIdentifier,
  sameNamespace,
  sendConfig,
  sendIcebergError,
  sendJson,
  sendView,
  startCatalogRequestMetrics,
  stringMap,
  stringifyIcebergJson,
  tableEtag,
  tableResponse,
  tmpdir,
  transactionsRoute,
  validatePublishedView,
  validateServerOptions,
  validateWarehouseConfigSelection,
  viewDefinition,
  viewInteger,
  viewLongValue,
  viewNamespaceLocation,
  viewRecord,
  viewRequirements,
  viewStringArray,
  viewText,
  viewUpdates,
  waitForSqlWork,
  withPrefix,
  writeFile,
};
