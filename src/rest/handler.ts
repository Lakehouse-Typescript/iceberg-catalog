import type { IncomingMessage, ServerResponse } from 'node:http';
import { randomUUID } from 'node:crypto';
import { applyTableCommit } from 'iceberg-typescript/rest';
import {
  parseMetadata,
} from 'iceberg-typescript/metadata';
import type {
  CreateMetadataOptions,
  TableMetadata,
} from 'iceberg-typescript/metadata';
import type {
  IcebergServerOptions,
} from '../types.js';
import type { CatalogTableHandle } from '../types.js';
import type { ResourceAuthorizer } from '../server.js';
import type { TableMetadataValidator } from '../metadata-guard.js';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  withCatalogLocationLock,
  withUniqueTableLocation,
} from '../catalog-security.js';
import {
  assertSafeIdentifier,
  isLocationWithin,
  resolveTableLocation,
  tableLocationFor,
} from '../locations.js';
import {
  HttpError,
  isRecord,
  readJson,
  requiredString,
  sendIcebergError,
  sendJson,
  stringMap,
} from '../http-utils.js';
import {
  parseCommitRequirements,
  parseCreatePartitionSpec,
  parseCreateSchema,
  parseCreateSortOrder,
  parseTableUpdates,
} from './commit-request.js';

const REST_ENDPOINTS = [
  'GET /v1/{prefix}/namespaces',
  'POST /v1/{prefix}/namespaces',
  'GET /v1/{prefix}/namespaces/{namespace}',
  'HEAD /v1/{prefix}/namespaces/{namespace}',
  'DELETE /v1/{prefix}/namespaces/{namespace}',
  'POST /v1/{prefix}/namespaces/{namespace}/properties',
  'GET /v1/{prefix}/namespaces/{namespace}/tables',
  'POST /v1/{prefix}/namespaces/{namespace}/tables',
  'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  'DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  'POST /v1/{prefix}/namespaces/{namespace}/register',
  'POST /v1/{prefix}/tables/rename',
];
const DEFAULT_NAMESPACE_SEPARATOR = '\x1f';
const maximumPageSnapshots = 64;
const maximumCachedPageEntries = 100_000;
const pageSnapshotLifetimeMs = 5 * 60_000;
const pageSnapshots = new Map<string, {
  context: string;
  ownerId: string;
  values: readonly unknown[];
  expiresAt: number;
}>();
const pageContextIds = new WeakMap<object, string>();

interface PageScope {
  context: string;
  ownerId: string;
}

function scopedPageContext(catalog: object, context: string): PageScope {
  let id = pageContextIds.get(catalog);
  if (!id) {
    id = randomUUID();
    pageContextIds.set(catalog, id);
  }
  return { context, ownerId: id };
}

function cachedPageSnapshot<T>(
  id: string | undefined,
  context: string,
  ownerId: string,
): readonly T[] | undefined {
  if (!id) {
    return;
  }
  const snapshot = pageSnapshots.get(id);
  if (!snapshot) {
    return;
  }
  if (snapshot.expiresAt <= Date.now()) {
    pageSnapshots.delete(id);
    return;
  }
  if (snapshot.context !== context || snapshot.ownerId !== ownerId) {
    return;
  }
  pageSnapshots.delete(id);
  pageSnapshots.set(id, {
    ...snapshot,
    expiresAt: Date.now() + pageSnapshotLifetimeMs,
  });
  return snapshot.values as readonly T[];
}

function rememberPageSnapshot(
  context: string,
  ownerId: string,
  values: readonly unknown[],
): string | undefined {
  const now = Date.now();
  for (const [id, snapshot] of pageSnapshots) {
    if (snapshot.expiresAt <= now) {
      pageSnapshots.delete(id);
    }
  }
  if (values.length > maximumCachedPageEntries) {
    return;
  }
  const id = randomUUID();
  pageSnapshots.set(id, {
    context,
    ownerId,
    values,
    expiresAt: now + pageSnapshotLifetimeMs,
  });
  while (pageSnapshots.size > maximumPageSnapshots) {
    const oldest = pageSnapshots.keys().next().value;
    if (oldest === undefined) {
      break;
    }
    pageSnapshots.delete(oldest);
  }
  return id;
}

function decodeSegment(value: string): string {
  try {
    return decodeURIComponent(value.replaceAll('+', '%20'));
  } catch {
    throw new HttpError(400, 'Invalid URL path encoding');
  }
}

function namespaceSegment(value: string): string[] {
  const encodedSeparator = encodeURIComponent(DEFAULT_NAMESPACE_SEPARATOR);
  return value.split(new RegExp(encodedSeparator, 'iu')).map(decodeSegment);
}

function namespaceQuery(value: string | null): string[] {
  if (!value) {
    return [];
  }
  return value.split(DEFAULT_NAMESPACE_SEPARATOR).map((part) => part);
}

function namespaceBody(value: unknown): string[] {
  if (!Array.isArray(value) || !value.length ||
    !value.every((part) => typeof part === 'string' && part.length > 0)) {
    throw new HttpError(400, 'namespace must be a non-empty string array');
  }
  return value;
}

function tableResponse(
  metadata: CatalogTableHandle['metadata'],
  metadataLocation: string,
) {
  return {
    'metadata-location': metadataLocation,
    metadata,
    config: { 'table-location': metadata.location },
  };
}

function identifierKey(identifier: { namespace: readonly string[]; name: string }) {
  return [...identifier.namespace, identifier.name];
}

function catalogErrorCode(error: unknown): unknown {
  return typeof error === 'object' && error !== null && 'icebergCode' in error
    ? error.icebergCode
    : undefined;
}

function noSuchResource(error: unknown, type: string, label: string): never {
  const code = catalogErrorCode(error);
  if (code === 'CATALOG_NOT_FOUND' || code === 'FILE_NOT_FOUND') {
    throw new HttpError(404, `${label} not found`, type);
  }
  throw error;
}

async function assertTableLocation(warehouse: string, location: string) {
  if (!await isLocationWithin(warehouse, location, true)) {
    throw new HttpError(
      403,
      'Table locations must be inside the configured warehouse',
      'ForbiddenException',
    );
  }
}

function pageSize(value: string | null): number {
  if (value === null) {
    return 100;
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > 1000) {
    throw new HttpError(400, 'page-size must be from 1 to 1000');
  }
  return parsed;
}

function compareKeys(left: readonly string[], right: readonly string[]): number {
  for (let index = 0; index < Math.max(left.length, right.length); index += 1) {
    const a = left[index] ?? '';
    const b = right[index] ?? '';
    if (a !== b) {
      return a < b ? -1 : 1;
    }
  }
  return 0;
}

interface PageCursor {
  key: readonly string[];
  snapshotId?: string;
}

function pageToken(
  context: string,
  key: readonly string[],
  snapshotId?: string,
): string {
  return Buffer.from(JSON.stringify({
    context,
    key,
    ...(snapshotId && { snapshotId }),
  }), 'utf8').toString('base64url');
}

function parsePageToken(token: string, context: string): PageCursor {
  try {
    const parsed: unknown = JSON.parse(Buffer.from(token, 'base64url').toString('utf8'));
    if (!isRecord(parsed) || parsed.context !== context ||
      !Array.isArray(parsed.key) ||
      !parsed.key.every((part) => typeof part === 'string') ||
      (parsed.snapshotId !== undefined &&
        typeof parsed.snapshotId !== 'string')) {
      throw new Error('Invalid page token');
    }
    return {
      key: parsed.key,
      ...(typeof parsed.snapshotId === 'string' && {
        snapshotId: parsed.snapshotId,
      }),
    };
  } catch {
    throw new HttpError(400, 'Invalid page-token');
  }
}

async function paginated<T>(
  url: URL,
  loadValues: () => Promise<readonly T[]>,
  scope: PageScope,
  keyOf: (value: T) => readonly string[],
): Promise<{ values: T[]; nextPageToken: string | null }> {
  const { context, ownerId } = scope;
  const hasPageToken = url.searchParams.has('pageToken') ||
    url.searchParams.has('page-token');
  const hasPageSize = url.searchParams.has('pageSize') ||
    url.searchParams.has('page-size');
  const token = url.searchParams.has('pageToken')
    ? url.searchParams.get('pageToken')
    : url.searchParams.get('page-token');
  if (!hasPageToken && !hasPageSize) {
    return { values: [...await loadValues()], nextPageToken: null };
  }
  const size = pageSize(
    url.searchParams.has('pageSize')
      ? url.searchParams.get('pageSize')
      : url.searchParams.get('page-size'),
  );
  const cursor = token === null || token === ''
    ? undefined
    : parsePageToken(token, context);
  const cached = cachedPageSnapshot<T>(cursor?.snapshotId, context, ownerId);
  const ordered = cached ? [...cached] : [...await loadValues()].sort(
    (left, right) => compareKeys(keyOf(left), keyOf(right)),
  );
  const remaining = cursor === undefined
    ? ordered
    : ordered.filter((value) =>
      compareKeys(keyOf(value), cursor.key) > 0);
  const result = remaining.slice(0, size);
  const last = result.at(-1);
  const hasNextPage = result.length < remaining.length && last !== undefined;
  let snapshotId = cached ? cursor?.snapshotId : undefined;
  if (hasNextPage && !cached) {
    snapshotId = rememberPageSnapshot(context, ownerId, ordered);
  }
  if (!hasNextPage && cursor?.snapshotId !== undefined) {
    pageSnapshots.delete(cursor.snapshotId);
  }
  return {
    values: result,
    nextPageToken: hasNextPage && last !== undefined
      ? pageToken(context, keyOf(last), snapshotId)
      : null,
  };
}

function pathSegments(request: IncomingMessage): {
  url: URL;
  path: string[];
} {
  const url = new URL(request.url ?? '/', 'http://catalog.local');
  const path = url.pathname.split('/').filter(Boolean);
  if (path.shift() !== 'v1') {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  return { url, path };
}

function withPrefix(path: string[], prefix: string | undefined): string[] {
  if (prefix) {
    if (path.shift() !== prefix) {
      throw new HttpError(404, 'Catalog prefix not found', 'NotFoundException');
    }
  }
  return path;
}

function identifier(
  namespace: readonly string[],
  name: unknown,
): { namespace: readonly string[]; name: string } {
  return { namespace, name: requiredString(name, 'name') };
}

function bodyIdentifier(value: unknown, label: string): {
  namespace: string[];
  name: string;
} {
  if (!isRecord(value)) {
    throw new HttpError(400, `${label} must be an object`);
  }
  return {
    namespace: namespaceBody(value.namespace),
    name: requiredString(value.name, `${label}.name`),
  };
}

function empty(response: ServerResponse, status = 204): void {
  response.writeHead(status);
  response.end();
}

function config(
  response: ServerResponse,
  options: IcebergServerOptions,
): void {
  sendJson(response, 200, {
    ...(options.prefix && { overrides: { prefix: options.prefix } }),
    defaults: {
      'namespace-separator': encodeURIComponent(DEFAULT_NAMESPACE_SEPARATOR),
    },
    endpoints: REST_ENDPOINTS,
  });
}

async function namespaceRoute(
  request: IncomingMessage,
  response: ServerResponse,
  options: IcebergServerOptions,
  url: URL,
  path: string[],
  maximumBytes: number,
  signal: AbortSignal,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
): Promise<void> {
  const catalog = options.catalog;
  const method = request.method ?? 'GET';
  if (path.length === 1 && path[0] === 'namespaces') {
    if (method === 'GET') {
      await authorize('read', { kind: 'catalog' });
      const parent = namespaceQuery(url.searchParams.get('parent'));
      const result = await paginated(
        url,
        () => Promise.resolve(catalog.listNamespaces(parent, { signal })),
        scopedPageContext(
          catalog,
          `namespaces:${JSON.stringify(parent)}`,
        ),
        (namespace) => namespace,
      );
      sendJson(response, 200, {
        namespaces: result.values,
        'next-page-token': result.nextPageToken,
      });
      return;
    }
    if (method === 'POST') {
      const body = await readJson(request, maximumBytes, true, signal);
      if (!isRecord(body)) {
        throw new HttpError(400, 'Expected a namespace request object');
      }
      const namespace = namespaceBody(body.namespace);
      assertSafeIdentifier({ namespace: namespace.slice(0, -1), name: namespace.at(-1)! });
      await authorize('write', { kind: 'namespace', namespace });
      const properties = stringMap(body.properties);
      await catalog.createNamespace(namespace, properties, { signal });
      const storedProperties = await catalog.loadNamespace(namespace, { signal });
      sendJson(response, 200, { namespace, properties: storedProperties });
      return;
    }
  }

  if (path.length < 2 || path[0] !== 'namespaces') {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  const namespace = namespaceSegment(path[1]!);
  assertSafeIdentifier({ namespace: namespace.slice(0, -1), name: namespace.at(-1)! });
  if (path.length === 2) {
    if (method === 'GET' || method === 'HEAD') {
      await authorize('read', { kind: 'namespace', namespace });
      let properties: Record<string, string>;
      try {
        properties = await catalog.loadNamespace(namespace, { signal });
      } catch (error) {
        noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
      }
      if (method === 'HEAD') {
        empty(response);
      } else {
        sendJson(response, 200, { namespace, properties });
      }
      return;
    }
    if (method === 'DELETE') {
      await authorize('write', { kind: 'namespace', namespace });
      if (!(await catalog.dropNamespace(namespace, { signal }))) {
        throw new HttpError(404, 'Namespace not found', 'NoSuchNamespaceException');
      }
      empty(response);
      return;
    }
  }

  if (path.length === 3 && path[2] === 'properties' && method === 'POST') {
    await authorize('write', { kind: 'namespace', namespace });
    const body = await readJson(request, maximumBytes, true, signal);
    if (!isRecord(body)) {
      throw new HttpError(400, 'Expected a namespace property request');
    }
    const removals = body.removals;
    if (removals !== undefined && !Array.isArray(removals)) {
      throw new HttpError(400, 'removals must be an array');
    }
    let result;
    try {
      result = await catalog.updateNamespaceProperties(namespace, {
        updates: stringMap(body.updates),
        removals: (removals ?? []).map((value) =>
          requiredString(value, 'removal')),
      }, { signal });
    } catch (error) {
      noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
    }
    sendJson(response, 200, result);
    return;
  }

  if (path.length === 3 && path[2] === 'register' && method === 'POST') {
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
    if (!await isLocationWithin(catalog.warehouse, metadataLocation, true)) {
      throw new HttpError(
        403,
        'Metadata locations must be inside the configured warehouse',
        'ForbiddenException',
      );
    }
    const fileIO = options.fileIO ?? localFileIO;
    let metadata: TableMetadata;
    try {
      const metadataSize = await fileIO.size?.(metadataLocation, signal);
      if (metadataSize !== undefined && metadataSize > 64n * 1024n * 1024n) {
        throw new HttpError(
          413,
          'Table metadata file is too large',
          'PayloadTooLargeException',
        );
      }
      metadata = parseMetadata(await fileIO.read(metadataLocation, signal));
    } catch (error) {
      noSuchResource(error, 'NoSuchTableException', 'Table metadata');
    }
    await validateTable(id, { metadata, metadataLocation }, { signal });
    let table: CatalogTableHandle;
    try {
      table = await withUniqueTableLocation(
        catalog,
        id,
        metadata.location,
        signal,
        validateTable,
        () => catalog.registerTable(id, metadataLocation, { signal }),
        options.catalogLocationLock,
      );
    } catch (error) {
      noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
    }
    await validateTable(id, table, { signal });
    sendJson(response, 200, tableResponse(table.metadata, table.metadataLocation), true);
    return;
  }

  if (path.length === 3 && path[2] === 'tables') {
    if (method === 'GET') {
      await authorize('read', { kind: 'namespace', namespace });
      const result = await paginated(
        url,
        () => Promise.resolve(catalog.listTables(namespace, { signal })),
        scopedPageContext(
          catalog,
          `tables:${JSON.stringify(namespace)}`,
        ),
        identifierKey,
      );
      sendJson(response, 200, {
        identifiers: result.values,
        'next-page-token': result.nextPageToken,
      });
      return;
    }
    if (method === 'POST') {
      await authorize('write', { kind: 'namespace', namespace });
      const body = await readJson(request, maximumBytes, true, signal);
      if (!isRecord(body)) {
        throw new HttpError(400, 'Expected a table creation request');
      }
      if (body['stage-create'] === true) {
        throw new HttpError(406, 'Staged table creation is not supported');
      }
      const schema = parseCreateSchema(body.schema);
      const partitionSpec = parseCreatePartitionSpec(body['partition-spec']);
      const sortOrder = parseCreateSortOrder(body['write-order']);
      const createOptions: CreateMetadataOptions & { location?: string | URL } = {
        properties: stringMap(body.properties),
        ...(typeof body.location === 'string' && {
          location: body.location,
        }),
        ...(partitionSpec && { partitionSpec }),
        ...(sortOrder && { sortOrder }),
      };
      const id = identifier(namespace, body.name);
      assertSafeIdentifier(id);
      await authorize('write', { kind: 'table', identifier: id });
      if (body.location !== undefined && typeof body.location !== 'string') {
        throw new HttpError(400, 'location must be a string');
      }
      const location = resolveTableLocation(
        catalog.warehouse,
        body.location ?? tableLocationFor(catalog.warehouse, id),
      );
      await assertTableLocation(catalog.warehouse, location);
      let table: CatalogTableHandle;
      try {
        table = await withUniqueTableLocation(
          catalog,
          id,
          location,
          signal,
          validateTable,
          () => catalog.createTable(id, schema, {
            ...createOptions,
            location,
            signal,
          }),
          options.catalogLocationLock,
        );
      } catch (error) {
        noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
      }
      await validateTable(id, table, { signal });
      sendJson(response, 200, tableResponse(table.metadata, table.metadataLocation), true);
      return;
    }
  }

  if (path.length === 4 && path[2] === 'tables') {
    const id = identifier(namespace, decodeSegment(path[3]!));
    assertSafeIdentifier(id);
    if (method === 'GET') {
      await authorize('read', { kind: 'table', identifier: id });
      let table: CatalogTableHandle;
      try {
        table = await catalog.loadTable(id, { signal });
      } catch (error) {
        noSuchResource(error, 'NoSuchTableException', 'Table');
      }
      await validateTable(id, table, { signal });
      sendJson(response, 200, tableResponse(table.metadata, table.metadataLocation), true);
      return;
    }
    if (method === 'POST') {
      await authorize('write', { kind: 'table', identifier: id });
      const body = await readJson(request, maximumBytes, true, signal);
      if (!isRecord(body) || !Array.isArray(body.requirements) ||
        !Array.isArray(body.updates)) {
        throw new HttpError(400, 'Commit requires requirements and updates');
      }
      let table: CatalogTableHandle;
      try {
        table = await catalog.loadTable(id, { signal });
      } catch (error) {
        noSuchResource(error, 'NoSuchTableException', 'Table');
      }
      await validateTable(id, table, { signal });
      const base = structuredClone(table.metadata) as TableMetadata;
      if (
        typeof body['expected-metadata-location'] === 'string' &&
        body['expected-metadata-location'] !== table.metadataLocation
      ) {
        throw new HttpError(
          409,
          'Table metadata changed',
          'CommitFailedException',
        );
      }
      const metadata = applyTableCommit(
        base,
        parseCommitRequirements(body.requirements),
        parseTableUpdates(body.updates),
      );
      if (metadata.location !== base.location) {
        throw new HttpError(
          406,
          'Changing table locations is not supported by this catalog',
          'UnsupportedOperationException',
        );
      }
      await validateTable(id, {
        metadata,
        metadataLocation: table.metadataLocation,
      }, { signal });
      const committed = await catalog.commitTableMetadata(
        id,
        table.metadataLocation,
        metadata,
        { signal },
      );
      await validateTable(id, committed, { signal });
      sendJson(response, 200, tableResponse(committed.metadata, committed.metadataLocation), true);
      return;
    }
    if (method === 'DELETE') {
      await authorize('write', { kind: 'table', identifier: id });
      const purge = url.searchParams.get('purgeRequested') === 'true';
      let table: CatalogTableHandle;
      try {
        table = await catalog.loadTable(id, { signal });
      } catch (error) {
        noSuchResource(error, 'NoSuchTableException', 'Table');
      }
      await validateTable(id, table, { signal });
      const dropped = await withCatalogLocationLock(
        catalog,
        signal,
        async () => await catalog.dropTable(id, purge, { signal }),
        options.catalogLocationLock,
      );
      if (!dropped) {
        throw new HttpError(404, 'Table not found', 'NoSuchTableException');
      }
      empty(response);
      return;
    }
  }

  throw new HttpError(404, 'Route not found', 'NotFoundException');
}

export async function handleRestRequest(
  request: IncomingMessage,
  response: ServerResponse,
  options: IcebergServerOptions,
  signal: AbortSignal,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  onError: (error: unknown) => void,
): Promise<boolean> {
  let url: URL | undefined;
  try {
    const parsed = pathSegments(request);
    url = parsed.url;
    const unprefixed = parsed.path;
    if (unprefixed.length === 1 && unprefixed[0] === 'config' &&
      request.method === 'GET') {
      await authorize('read', { kind: 'catalog' });
      config(response, options);
      return true;
    }
    const path = withPrefix(unprefixed, options.prefix);
    const maximumBytes = options.maxRequestBytes ?? 4 * 1024 * 1024;
    if (path[0] === 'sql' && request.method === 'POST') {
      return false;
    }
    if (path[0] === 'tables' && path[1] === 'rename' &&
      request.method === 'POST') {
      await authorize('write', { kind: 'catalog' });
      const body = await readJson(request, maximumBytes, true, signal);
      if (!isRecord(body)) {
        throw new HttpError(400, 'Expected a rename request');
      }
      const source = bodyIdentifier(body.source, 'source');
      const destination = bodyIdentifier(body.destination, 'destination');
      assertSafeIdentifier(source);
      assertSafeIdentifier(destination);
      await authorize('write', { kind: 'table', identifier: source });
      await authorize('write', { kind: 'table', identifier: destination });
      await withCatalogLocationLock(options.catalog, signal, async () => {
        let table: CatalogTableHandle;
        try {
          table = await options.catalog.loadTable(source, { signal });
        } catch (error) {
          noSuchResource(error, 'NoSuchTableException', 'Table');
        }
        await validateTable(source, table, { signal });
        await options.catalog.renameTable(source, destination, { signal });
        const renamed = await options.catalog.loadTable(destination, { signal });
        await validateTable(destination, renamed, { signal });
      }, options.catalogLocationLock);
      empty(response);
      return true;
    }
    if (path[0] === 'namespaces') {
      await namespaceRoute(
        request,
        response,
        options,
        url,
        path,
        maximumBytes,
        signal,
        authorize,
        validateTable,
      );
      return true;
    }
    return false;
  } catch (error) {
    onError(error);
    sendIcebergError(response, error);
    return true;
  }
}
