import type { IncomingMessage, ServerResponse } from 'node:http';
import {
  icebergLocalCatalog,
  SqlSession,
} from 'iceberg-sql';
import type { IcebergLocalCatalog } from 'iceberg-sql';
import type {
  CatalogLocationLock,
  IcebergCatalogBackend,
  ResourceAuthorizer,
  SqlServiceOptions,
} from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { assertSafeNamespace } from '../locations.js';
import {
  HttpError,
  readJson,
  requiredString,
  sendJson,
} from '../../shared/http-utils.js';
import {
  isRecord,
  isStringArray,
  isUnknownArray,
} from '../../shared/value-utils.js';
import {
  decodeSqlParameters,
  encodeSqlValue,
} from './codec.js';
import { authorizedSqlCatalog } from './authorized-catalog.js';
import { isSqlCatalogTable } from './table-access.js';
import {
  sendSqlError,
  sqlErrorCode,
  sqlErrorMessage,
  sqlErrorType,
  sqlStatus,
} from './errors.js';
import {
  writeSqlJsonResult,
  writeSqlLine,
  writeSqlStream,
} from './streaming.js';
import { awaitWithSignal } from '../../shared/async-utils.js';

const defaultLimits = {
  maxResultRows: 10_000,
  maxScannedRows: 1_000_000,
  maxSqlLength: 16_384,
  maxSqlTokens: 1_024,
  maxWorkingMemoryBytes: 64 * 1024 * 1024,
};

export interface SqlRequestContext {
  catalog: IcebergLocalCatalog;
  settings: SqlServiceOptions;
  signal: AbortSignal;
  authorize: ResourceAuthorizer;
  backend: IcebergCatalogBackend;
  validateTable: TableMetadataValidator;
  catalogLocationLock?: CatalogLocationLock | undefined;
  trackWork?: (<T>(work: Promise<T>) => Promise<T>) | undefined;
  onError: (error: unknown) => void;
}

interface ParsedSqlStatement {
  readonly sql: string;
  readonly mode: 'query' | 'execute';
  readonly parameters: import('iceberg-sql').SqlRow;
  readonly namespace: string[];
}

interface ParsedPropertyValue {
  value: string;
  end: number;
}

interface SqlPropertyUpdate {
  identifier: { namespace: string[]; name: string };
  properties: Record<string, string>;
}

const guardedWritePathProperties = new Set([
  'write.metadata.path',
  'write.data.path',
  'write.object-storage.path',
  'write.folder-storage.path',
]);

function skipSqlWhitespace(source: string, start: number): number {
  let index = start;
  while (/\s/u.test(source[index] ?? '')) {
    index += 1;
  }
  return index;
}

function readSqlValue(
  source: string,
  start: number,
  allowBare: boolean,
  allowDots = false,
): ParsedPropertyValue | undefined {
  const quote = source[start];
  if (quote === "'" || quote === '"' || quote === '`') {
    let value = '';
    for (let index = start + 1; index < source.length; index += 1) {
      const character = source[index];
      if (character === quote) {
        if (source[index + 1] === quote) {
          value += quote;
          index += 1;
          continue;
        }
        return { value, end: index + 1 };
      }
      value += character;
    }
    return;
  }
  if (!allowBare) {
    return;
  }
  const bare = (allowDots
    ? /^[A-Za-z_][A-Za-z0-9_$.-]*/u
    : /^[A-Za-z_][A-Za-z0-9_$-]*/u).exec(source.slice(start));
  return bare?.[0]
    ? { value: bare[0], end: start + bare[0].length }
    : undefined;
}

function parseSqlPropertyPairs(
  source: string,
): Record<string, string> | undefined {
  const properties: Record<string, string> = {};
  let index = 0;
  while (index < source.length) {
    index = skipSqlWhitespace(source, index);
    const key = readSqlValue(source, index, true, true);
    if (!key) {
      return;
    }
    index = skipSqlWhitespace(source, key.end);
    if (source[index] !== '=') {
      return;
    }
    index = skipSqlWhitespace(source, index + 1);
    const value = readSqlValue(source, index, false);
    if (!value) {
      return;
    }
    properties[key.value] = value.value;
    index = skipSqlWhitespace(source, value.end);
    if (index === source.length) {
      return properties;
    }
    if (source[index] !== ',') {
      return;
    }
    index += 1;
  }
  return Object.keys(properties).length ? properties : undefined;
}

function parseSqlIdentifierPath(source: string): string[] | undefined {
  const identifiers: string[] = [];
  let index = 0;
  while (index < source.length) {
    index = skipSqlWhitespace(source, index);
    const identifier = readSqlValue(source, index, true);
    if (!identifier) {
      return;
    }
    identifiers.push(identifier.value);
    index = skipSqlWhitespace(source, identifier.end);
    if (index === source.length) {
      return identifiers;
    }
    if (source[index] !== '.') {
      return;
    }
    index += 1;
  }
  return;
}

function parseSqlPropertyUpdate(
  sql: string,
): SqlPropertyUpdate | undefined {
  const updatePattern = new RegExp(
    '^\\s*ALTER\\s+TABLE\\s+(.+?)\\s+SET\\s+TBLPROPERTIES\\s*' +
      '\\(([\\s\\S]*)\\)\\s*;?\\s*$',
    'iu',
  );
  const statement = updatePattern.exec(sql);
  const tablePath = statement?.[1]
    ? parseSqlIdentifierPath(statement[1])
    : undefined;
  const properties = statement?.[2]
    ? parseSqlPropertyPairs(statement[2])
    : undefined;
  if (!tablePath?.length || !properties || !Object.keys(properties).some(
    (key) => guardedWritePathProperties.has(key),
  )) {
    return;
  }
  const hasCatalogPrefix = tablePath.length >= 3 &&
    tablePath[0]?.toLowerCase() === 'iceberg';
  const namespace = tablePath.length === 1
    ? []
    : tablePath.slice(hasCatalogPrefix ? 1 : 0, -1);
  return {
    identifier: {
      namespace,
      name: tablePath.at(-1) ?? '',
    },
    properties,
  };
}

async function validateSqlPropertyUpdate(
  statement: ParsedSqlStatement,
  context: SqlRequestContext,
  authorize: ResourceAuthorizer,
): Promise<void> {
  if (statement.mode !== 'execute') {
    return;
  }
  const propertyUpdate = parseSqlPropertyUpdate(statement.sql);
  if (!propertyUpdate) {
    return;
  }
  const identifier = propertyUpdate.identifier.namespace.length
    ? propertyUpdate.identifier
    : { ...propertyUpdate.identifier, namespace: [...statement.namespace] };
  await authorize('write', { kind: 'table', identifier });
  const table = await context.catalog.loadTable(identifier, {
    signal: context.signal,
  });
  if (!isSqlCatalogTable(table)) {
    throw new HttpError(
      503,
      'The SQL catalog must expose complete table metadata',
      'ServiceUnavailableException',
    );
  }
  await context.validateTable(identifier, {
    metadata: {
      ...table.metadata,
      properties: {
        ...table.metadata.properties,
        ...propertyUpdate.properties,
      },
    },
    metadataLocation: table.metadataLocation,
  }, { signal: context.signal });
}

async function parseSqlStatement(
  request: IncomingMessage,
  settings: SqlServiceOptions,
  signal: AbortSignal,
): Promise<ParsedSqlStatement> {
  const body = await readJson(
    request,
    settings.maxRequestBytes ?? 1024 * 1024,
    true,
    signal,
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
  if (!isUnknownArray(rawParameters)) {
    throw new HttpError(400, 'parameters must be an array');
  }
  const namespace = body.namespace ?? settings.defaultNamespace ?? ['default'];
  if (!isStringArray(namespace)) {
    throw new HttpError(400, 'namespace must be an array of strings');
  }
  assertSafeNamespace(namespace);
  return {
    sql,
    mode,
    parameters: decodeSqlParameters(rawParameters),
    namespace,
  };
}

function createSession(
  context: SqlRequestContext,
  namespace: readonly string[],
): SqlSession {
  const configuredLimits = context.settings.limits ?? {};
  const session = new SqlSession({
    limits: { ...defaultLimits, ...configuredLimits },
  });
  session.attachCatalog(
    'iceberg',
    icebergLocalCatalog(authorizedSqlCatalog(
      context.catalog,
      context.backend,
      context.authorize,
      context.validateTable,
      context.catalogLocationLock,
    )),
    namespace,
  );
  return session;
}

async function runSqlStatement(
  request: IncomingMessage,
  response: ServerResponse,
  session: SqlSession,
  statement: ParsedSqlStatement,
  settings: SqlServiceOptions,
  signal: AbortSignal,
  trackWork: <T>(work: Promise<T>) => Promise<T>,
): Promise<void> {
  if (statement.mode === 'execute') {
    const executionResult = await awaitWithSignal(trackWork(session.execute(
      statement.sql,
      { parameters: statement.parameters, signal },
    )), signal);
    sendJson(response, 200, encodeSqlValue(executionResult));
    return;
  }
  const acceptsNdjson = request.headers.accept
    ?.split(',')
    .some((part) => part.trim().startsWith('application/x-ndjson'));
  if (acceptsNdjson) {
    const streamResult = await awaitWithSignal(trackWork(session.stream(
      statement.sql,
      { parameters: statement.parameters, signal },
    )), signal);
    await writeSqlStream(
      response,
      streamResult,
      settings.limits?.maxResultRows ?? defaultLimits.maxResultRows,
      signal,
      trackWork,
    );
    return;
  }
  const queryResult = await awaitWithSignal(trackWork(session.query(
    statement.sql,
    { parameters: statement.parameters, signal },
  )), signal);
  await writeSqlJsonResult(
    response,
    queryResult.columns,
    queryResult.rows,
    signal,
  );
}

async function reportSqlRequestError(
  error: unknown,
  response: ServerResponse,
  signal: AbortSignal,
  timeoutSignal: AbortSignal,
  operationSignal: AbortSignal,
  onError: (error: unknown) => void,
): Promise<void> {
  let requestError = error;
  if (timeoutSignal.aborted) {
    requestError = timeoutSignal.reason;
  } else if (signal.aborted) {
    if (signal.reason instanceof HttpError && signal.reason.status === 504) {
      requestError = signal.reason;
    } else {
      return;
    }
  } else if (operationSignal.aborted) {
    return;
  }
  if (sqlStatus(requestError) >= 500) {
    onError(requestError);
  }
  if (timeoutSignal.aborted && response.headersSent &&
    !response.destroyed && !response.writableEnded) {
    response.destroy(
      timeoutSignal.reason instanceof Error
        ? timeoutSignal.reason
        : undefined,
    );
    return;
  }
  if (!response.headersSent) {
    sendSqlError(response, requestError);
    return;
  }
  if (response.destroyed || response.writableEnded) {
    return;
  }
  if (signal.aborted) {
    response.end();
    return;
  }
  const written = await writeSqlLine(response, {
    type: 'error',
    error: {
      code: sqlErrorCode(requestError),
      message: sqlErrorMessage(requestError),
      type: sqlErrorType(requestError),
    },
  }, signal).catch(() => false);
  if (written && !response.destroyed) {
    response.end();
  }
}

export async function handleSqlRequest(
  request: IncomingMessage,
  response: ServerResponse,
  context: SqlRequestContext,
): Promise<void> {
  const { settings, signal, onError } = context;
  const trackWork = context.trackWork ?? ((work) => work);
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
  const authorize: ResourceAuthorizer = (action, resource) =>
    awaitWithSignal(
      context.authorize(action, resource),
      operationSignal,
    );
  try {
    const statement = await parseSqlStatement(
      request,
      settings,
      operationSignal,
    );
    await authorize(statement.mode === 'execute' ? 'write' : 'read', {
      kind: 'sql',
      namespace: statement.namespace,
      query: statement.sql,
      mode: statement.mode,
    });
    await validateSqlPropertyUpdate(statement, context, authorize);
    await runSqlStatement(
      request,
      response,
      createSession({ ...context, authorize }, statement.namespace),
      statement,
      settings,
      operationSignal,
      trackWork,
    );
  } catch (error) {
    await reportSqlRequestError(
      error,
      response,
      signal,
      timeoutController.signal,
      operationSignal,
      onError,
    );
  } finally {
    if (timeout !== undefined) {
      clearTimeout(timeout);
    }
  }
}
