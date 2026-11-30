import type { IncomingMessage, ServerResponse } from 'node:http';
import {
  getSqlErrorCode,
  icebergLocalCatalog,
  SqlSession,
} from 'iceberg-sql';
import type {
  IcebergLocalCatalog,
  SqlErrorCode,
  SqlRow,
} from 'iceberg-sql';
import { getIcebergErrorCode } from 'iceberg-typescript';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import type {
  CatalogResource,
  CatalogLocationLock,
  IcebergCatalogBackend,
  SqlServiceOptions,
} from '../types.js';
import type { ResourceAuthorizer } from '../server.js';
import type { TableMetadataValidator } from '../metadata-guard.js';
import { withUniqueTableLocation } from '../catalog-security.js';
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
  sendJson,
} from '../http-utils.js';
import { decodeSqlValue, encodeSqlValue } from './codec.js';

const defaultLimits = {
  maxResultRows: 10_000,
  maxScannedRows: 1_000_000,
  maxSqlLength: 16_384,
  maxSqlTokens: 1_024,
  maxWorkingMemoryBytes: 64 * 1024 * 1024,
};

function sqlStatus(error: unknown): number {
  if (error instanceof HttpError) {
    return error.status;
  }
  switch (sqlErrorCode(error)) {
    case 'ACCESS_DENIED':
      return 403;
    case 'TABLE_NOT_FOUND':
    case 'CATALOG_NOT_FOUND':
      return 404;
    case 'LIMIT_EXCEEDED':
      return error instanceof HttpError && error.status === 413 ? 413 : 422;
    case 'INVALID_ARGUMENT':
    case 'INVALID_OPERATION':
    case 'SYNTAX_ERROR':
      return 400;
    case 'UNSUPPORTED_FEATURE':
      return 501;
    default:
      return 500;
  }
}

function sqlErrorMessage(error: unknown): string {
  const status = sqlStatus(error);
  const code = sqlErrorCode(error);
  return error instanceof HttpError
    ? error.message
    : status >= 500
    ? 'Internal server error'
    : code === 'TABLE_NOT_FOUND' || code === 'CATALOG_NOT_FOUND'
    ? 'Table or namespace not found'
    : code === 'INVALID_RESPONSE'
    ? 'Invalid Iceberg table metadata'
    : error instanceof Error
    ? error.message
    : 'SQL request failed';
}

function sendSqlError(response: ServerResponse, error: unknown): void {
  const status = sqlStatus(error);
  const code = sqlErrorCode(error);
  const message = sqlErrorMessage(error);
  sendJson(response, status, { error: { code, message } });
}

function sqlErrorCode(error: unknown): SqlErrorCode {
  const code = getSqlErrorCode(error);
  if (code) {
    return code;
  }
  if (error instanceof HttpError) {
    switch (error.status) {
      case 400:
      case 422:
        return 'INVALID_ARGUMENT';
      case 403:
        return 'ACCESS_DENIED';
      case 404:
        return 'CATALOG_NOT_FOUND';
      case 405:
      case 406:
      case 415:
      case 501:
        return 'UNSUPPORTED_FEATURE';
      case 413:
      case 429:
      case 408:
      case 504:
        return 'LIMIT_EXCEEDED';
    }
  }
  switch (getIcebergErrorCode(error)) {
    case 'ACCESS_DENIED':
      return 'ACCESS_DENIED';
    case 'CATALOG_NOT_FOUND':
      return 'CATALOG_NOT_FOUND';
    case 'INTERNAL_ERROR':
      return 'INTERNAL_ERROR';
    case 'INVALID_ARGUMENT':
      return 'INVALID_ARGUMENT';
    case 'INVALID_METADATA':
    case 'INVALID_RESPONSE':
      return 'INVALID_RESPONSE';
    case 'INVALID_OPERATION':
      return 'INVALID_OPERATION';
    case 'UNSUPPORTED_FEATURE':
      return 'UNSUPPORTED_FEATURE';
    case 'CATALOG_ALREADY_EXISTS':
    case 'COMMIT_BASE_REPLACED':
    case 'COMMIT_CONFLICT':
      return 'INVALID_OPERATION';
  }
  return 'INTERNAL_ERROR';
}

function writeLine(
  response: ServerResponse,
  value: unknown,
  signal: AbortSignal,
): Promise<boolean> {
  if (signal.aborted || response.destroyed || response.writableEnded) {
    return Promise.resolve(false);
  }
  if (response.write(JSON.stringify(value) + '\n')) {
    return Promise.resolve(true);
  }
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      response.off('drain', onDrain);
      response.off('error', onError);
      response.off('close', onClose);
      signal.removeEventListener('abort', onAbort);
    };
    const onDrain = () => {
      cleanup();
      resolve(true);
    };
    const onError = (error: Error) => {
      cleanup();
      reject(error);
    };
    const onClose = () => {
      cleanup();
      resolve(false);
    };
    const onAbort = () => {
      cleanup();
      resolve(false);
    };
    response.once('drain', onDrain);
    response.once('error', onError);
    response.once('close', onClose);
    signal.addEventListener('abort', onAbort, { once: true });
    if (response.destroyed || response.writableEnded || signal.aborted) {
      onClose();
    } else if (!response.writableNeedDrain) {
      onDrain();
    }
  });
}

function nextRow(
  iterator: AsyncIterator<SqlRow, unknown, unknown>,
  signal: AbortSignal,
): Promise<IteratorResult<SqlRow, unknown>> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      cleanup();
      reject(signal.reason ?? new Error('SQL request aborted'));
    };
    const cleanup = () => signal.removeEventListener('abort', onAbort);
    signal.addEventListener('abort', onAbort, { once: true });
    Promise.resolve(iterator.next()).then(
      (result) => {
        cleanup();
        resolve(result);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
    if (signal.aborted) {
      onAbort();
    }
  });
}

function abortable<T>(value: Promise<T>, signal: AbortSignal): Promise<T> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      cleanup();
      reject(signal.reason ?? new Error('SQL request aborted'));
    };
    const cleanup = () => signal.removeEventListener('abort', onAbort);
    signal.addEventListener('abort', onAbort, { once: true });
    value.then(
      (result) => {
        cleanup();
        resolve(result);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
    if (signal.aborted) {
      onAbort();
    }
  });
}

function isTableMetadata(value: unknown): value is TableMetadata {
  return isRecord(value) && typeof value.location === 'string' &&
    typeof value['format-version'] === 'number' &&
    Array.isArray(value.snapshots ?? []);
}

function tableResource(identifier: TableIdentifier): CatalogResource {
  return { kind: 'table', identifier };
}

async function validatePublishedTable(
  identifier: TableIdentifier,
  published: { metadata?: unknown; metadataLocation?: string },
  signal: AbortSignal | undefined,
  validateTable: TableMetadataValidator,
): Promise<void> {
  if (!isTableMetadata(published.metadata) ||
    typeof published.metadataLocation !== 'string') {
    throw new HttpError(
      503,
      'The SQL catalog must expose complete table metadata',
      'ServiceUnavailableException',
    );
  }
  await validateTable(identifier, {
    metadata: published.metadata,
    metadataLocation: published.metadataLocation,
  }, { signal });
}

function authorizedSqlCatalog(
  catalog: IcebergLocalCatalog,
  backend: IcebergCatalogBackend,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
): IcebergLocalCatalog {
  const defaultSignal = new AbortController().signal;
  return {
    async listNamespaces(parent, options) {
      await authorize('read', { kind: 'catalog' });
      return await catalog.listNamespaces(parent, options);
    },
    async listTables(namespace, options) {
      await authorize('read', { kind: 'namespace', namespace });
      return await catalog.listTables(namespace, options);
    },
    async loadTable(identifier, options) {
      assertSafeIdentifier(identifier);
      await authorize('read', tableResource(identifier));
      const table = await catalog.loadTable(identifier, options);
      if (!isTableMetadata(table.metadata) ||
        typeof table.metadataLocation !== 'string') {
        throw new HttpError(
          503,
          'The SQL catalog must expose complete table metadata',
          'ServiceUnavailableException',
        );
      }
      await validateTable(identifier, {
        metadata: table.metadata,
        metadataLocation: table.metadataLocation,
      }, options);
      return table;
    },
    async createNamespace(namespace, properties, options) {
      await authorize('write', { kind: 'namespace', namespace });
      if (!catalog.createNamespace) {
        throw new HttpError(
          501,
          'Namespace creation is not supported by the SQL catalog',
          'UnsupportedOperationException',
        );
      }
      return await catalog.createNamespace(namespace, properties, options);
    },
    async createTable(identifier, schema, definition) {
      assertSafeIdentifier(identifier);
      await authorize('write', tableResource(identifier));
      const location = resolveTableLocation(
        backend.warehouse,
        definition?.location ?? tableLocationFor(backend.warehouse, identifier),
      );
      if (!await isLocationWithin(backend.warehouse, location, true)) {
        throw new HttpError(
          403,
          'Table locations must be inside the configured warehouse',
          'ForbiddenException',
        );
      }
      return await withUniqueTableLocation(
        backend,
        identifier,
        location,
        definition?.signal ?? defaultSignal,
        validateTable,
        async () => {
          const published = await catalog.createTable(identifier, schema, {
            ...definition,
            location,
          });
          await validatePublishedTable(
            identifier,
            published,
            definition?.signal,
            validateTable,
          );
          return published;
        },
        catalogLocationLock,
      );
    },
    ...(catalog.createTransaction && {
      async createTransaction(identifier, schema, work, definition, options) {
        assertSafeIdentifier(identifier);
        await authorize('write', tableResource(identifier));
        const signal = options?.signal ?? defaultSignal;
        const current = await catalog.loadTable(identifier, { signal });
        if (!isTableMetadata(current.metadata) ||
          typeof current.metadataLocation !== 'string') {
          throw new HttpError(
            503,
            'The SQL catalog must expose complete table metadata',
            'ServiceUnavailableException',
          );
        }
        await validateTable(identifier, {
          metadata: current.metadata,
          metadataLocation: current.metadataLocation,
        }, { signal });
        const published = await catalog.createTransaction!(
          identifier,
          schema,
          work,
          definition,
          options,
        );
        await validatePublishedTable(
          identifier,
          published,
          signal,
          validateTable,
        );
        return published;
      },
    }),
  };
}

export async function handleSqlRequest(
  request: IncomingMessage,
  response: ServerResponse,
  catalog: IcebergLocalCatalog,
  settings: SqlServiceOptions,
  signal: AbortSignal,
  authorize: ResourceAuthorizer,
  backend: IcebergCatalogBackend,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  onError: (error: unknown) => void,
): Promise<void> {
  const timeoutController = new AbortController();
  const timeout = settings.timeoutMs === undefined
    ? undefined
    : setTimeout(() => timeoutController.abort(new HttpError(
      504,
      'SQL request exceeded its time limit',
      'RequestTimeoutException',
    )), settings.timeoutMs);
  timeout?.unref();
  const operationSignal = timeout === undefined
    ? signal
    : AbortSignal.any([signal, timeoutController.signal]);
  try {
    const body = await readJson(
      request,
      settings.maxRequestBytes ?? 1024 * 1024,
      false,
      operationSignal,
    );
    if (!isRecord(body)) {
      throw new HttpError(400, 'Expected a JSON object');
    }
    const sql = requiredString(body.query, 'query');
    const mode = body.mode ?? 'query';
    if (mode !== 'query' && mode !== 'execute') {
      throw new HttpError(400, 'mode must be query or execute');
    }
    if (mode === 'execute' && settings.writeEnabled !== true) {
      throw new HttpError(403, 'SQL writes are disabled');
    }
    const rawParameters = body.parameters ?? [];
    if (!Array.isArray(rawParameters)) {
      throw new HttpError(400, 'parameters must be an array');
    }
    const parameters = rawParameters.map(decodeSqlValue) as SqlRow;
    const namespace = body.namespace ?? settings.defaultNamespace ?? ['default'];
    if (
      !Array.isArray(namespace) ||
      !namespace.every((part) => typeof part === 'string')
    ) {
      throw new HttpError(400, 'namespace must be an array of strings');
    }
    const sqlNamespace = namespace as readonly string[];
    if (sqlNamespace.some((part) =>
      !part.trim() || part === '.' || part === '..' || /[/\\\0]/u.test(part)
    )) {
      throw new HttpError(400, 'namespace contains an unsafe path segment');
    }
    const sqlMode = mode as 'query' | 'execute';
    await authorize(sqlMode === 'execute' ? 'write' : 'read', {
      kind: 'sql',
      namespace: sqlNamespace,
      query: sql,
      mode: sqlMode,
    });

    const session = new SqlSession({
      limits: { ...defaultLimits, ...settings.limits },
    });
    session.attachCatalog(
      'iceberg',
      icebergLocalCatalog(authorizedSqlCatalog(
        catalog,
        backend,
        authorize,
        validateTable,
        catalogLocationLock,
      )),
      namespace,
    );

    if (mode === 'execute') {
      const result = await abortable(session.execute(sql, {
        parameters,
        signal: operationSignal,
      }), operationSignal);
      sendJson(response, 200, encodeSqlValue(result));
      return;
    }

    const acceptsNdjson = request.headers.accept
      ?.split(',')
      .some((part) => part.trim().startsWith('application/x-ndjson'));
    if (acceptsNdjson) {
      const result = await abortable(session.stream(sql, {
        parameters,
        signal: operationSignal,
      }), operationSignal);
      response.writeHead(200, {
        'content-type': 'application/x-ndjson; charset=utf-8',
        'cache-control': 'no-store',
      });
      const iterator = result.rows[Symbol.asyncIterator]();
      let exhausted = false;
      let rowCount = 0;
      const maximumRows = settings.limits?.maxResultRows ??
        defaultLimits.maxResultRows;
      try {
        if (!await writeLine(response, {
          type: 'columns',
          columns: result.columns,
        }, operationSignal)) {
          return;
        }
        while (true) {
          const next = await nextRow(iterator, operationSignal);
          if (next.done) {
            exhausted = true;
            break;
          }
          if (rowCount >= maximumRows) {
            await writeLine(response, {
              type: 'error',
              error: {
                code: 'LIMIT_EXCEEDED',
                message: `Query result exceeded its row limit of ${maximumRows}`,
              },
            }, operationSignal);
            if (!response.destroyed) {
              response.end();
            }
            return;
          }
          if (!await writeLine(response, {
            type: 'row',
            values: encodeSqlValue(next.value),
          }, operationSignal)) {
            return;
          }
          rowCount += 1;
        }
        if (await writeLine(response, { type: 'complete', rowCount }, operationSignal)) {
          response.end();
        }
      } finally {
        if (!exhausted) {
          try {
            void Promise.resolve(iterator.return?.()).catch(() => {});
          } catch {
            // A closed response should not keep a SQL stream alive.
          }
        }
      }
      return;
    }

    const result = await abortable(session.query(sql, {
      parameters,
      signal: operationSignal,
    }), operationSignal);
    sendJson(response, 200, {
      columns: result.columns,
      rows: encodeSqlValue(result.rows),
    });
  } catch (error) {
    let requestError = error;
    if (timeoutController.signal.aborted) {
      requestError = timeoutController.signal.reason;
    } else if (operationSignal.aborted) {
      return;
    }
    onError(requestError);
    if (response.headersSent) {
      if (!response.destroyed && !response.writableEnded && !signal.aborted) {
        const written = await writeLine(response, {
          type: 'error',
          error: {
            code: sqlErrorCode(requestError),
            message: sqlErrorMessage(requestError),
          },
        }, signal).catch(() => false);
        if (written && !response.destroyed) {
          response.end();
        }
      }
      return;
    }
    sendSqlError(response, requestError);
  } finally {
    if (timeout !== undefined) {
      clearTimeout(timeout);
    }
  }
}
