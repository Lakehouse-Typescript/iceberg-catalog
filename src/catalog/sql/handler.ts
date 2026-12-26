import type { IncomingMessage } from 'node:http';
import {
  icebergLocalCatalog,
  SqlSession,
} from 'iceberg-sql';
import type { SqlLimits } from 'iceberg-sql';
import type { HttpStreamingResponse } from '../../shared/http-utils.js';
import type { Namespace } from 'iceberg-typescript/catalog-sql';
import type {
  CatalogFileIO,
  CatalogLocationLock,
  CatalogLocationLockSet,
  IcebergCatalogBackend,
  ResourceAuthorizer,
} from '../types.js';
import type { IcebergServerOptions } from '../server-types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { validateTableUpdate } from '../../metadata/validation.js';
import type { CatalogSqlCatalog } from './catalog-types.js';
import type { SqlReadRestrictionsLoader } from './sql-table-policy.js';
import { assertSafeIdentifier, assertSafeNamespace } from '../locations.js';
import type { CapturedResponseWriter } from '../rest/response-capture.js';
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
import {
  awaitWithSignal,
  linkAbortSignals,
} from '../../shared/async-utils.js';
import { withCatalogLocationLock } from '../location-locks.js';
import { parseSqlPropertyUpdate, sqlInsertLockKey } from './property-update.js';
import { resourceGrantOperations } from '../access-control.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';
import { registerAuthorizedTable } from '../rest/namespace-registration.js';

const defaultLimits = {
  maxResultRows: 10_000,
  maxScannedRows: 1_000_000,
  maxSqlLength: 16_384,
  maxSqlTokens: 4_096,
  maxWorkingMemoryBytes: 64 * 1024 * 1024,
};
const sqlErrorFrameWriteTimeoutMs = 1_000;

interface SqlRequestSettings {
  writeEnabled?: boolean;
  defaultNamespace?: Namespace;
  limits?: SqlLimits;
  maxRequestBytes?: number;
  timeoutMs?: number;
}

export interface SqlRequestContext {
  catalog: CatalogSqlCatalog;
  settings: SqlRequestSettings;
  signal: AbortSignal;
  authorize: ResourceAuthorizer;
  backend: IcebergCatalogBackend;
  fileIO?: CatalogFileIO;
  softDelete?: IcebergServerOptions['softDelete'];
  validateTable: TableMetadataValidator;
  catalogLocationLock?: CatalogLocationLock | undefined;
  catalogLocationLockSet?: CatalogLocationLockSet | undefined;
  loadReadRestrictions?: SqlReadRestrictionsLoader;
  trackWork?: (<T>(work: Promise<T>) => Promise<T>) | undefined;
  onError: (error: unknown) => void;
}

interface ParsedSqlStatement {
  readonly sql: string;
  readonly mode: 'query' | 'execute';
  readonly parameters: import('iceberg-sql').SqlRow;
  readonly namespace: string[];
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
  await authorize('write', identifier.namespace.length
    ? { kind: 'namespace', namespace: identifier.namespace }
    : { kind: 'catalog' });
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
  await validateTableUpdate(context.validateTable, identifier, {
    metadata: {
      ...table.metadata,
      properties: {
        ...table.metadata.properties,
        ...propertyUpdate.properties,
      },
    },
    metadataLocation: table.metadataLocation,
  }, table.metadata, context.signal);
}

async function parseSqlStatement(
  request: IncomingMessage,
  settings: SqlRequestSettings,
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
    throw new HttpError(
      403,
      'SQL writes are disabled',
      undefined,
      'ACCESS_DENIED',
      false,
      'SQL writes are disabled',
    );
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

function sqlCatalogRegistration(
  context: SqlRequestContext,
): CatalogSqlCatalog['registerTable'] {
  if (!backendValidatesTableMetadata(context.catalog)) {
    return;
  }
  const {
    authorize, backend, catalogLocationLock, catalogLocationLockSet,
    fileIO, onError, softDelete, validateTable,
  } = context;
  return async (identifier, metadataLocation, options) => {
    assertSafeIdentifier(identifier);
    await authorize('write', {
      kind: 'namespace', namespace: identifier.namespace,
    });
    await authorize('write', { kind: 'table', identifier });
    const registered = await registerAuthorizedTable({
      authorize,
      validateTable,
      signal: options?.signal ?? context.signal,
      onError,
      options: {
        catalog: backend,
        ...(catalogLocationLock && { catalogLocationLock }),
        ...(catalogLocationLockSet && { catalogLocationLockSet }),
        ...(fileIO && { fileIO }),
        ...(softDelete !== undefined && { softDelete }),
      },
    }, identifier, metadataLocation);
    return {
      metadata: registered.metadata,
      metadataLocation: registered.metadataLocation,
    };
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
      context.catalogLocationLockSet,
      namespace,
      context.loadReadRestrictions,
      context.fileIO,
      context.softDelete,
      sqlCatalogRegistration(context),
    )),
    namespace,
  );
  return session;
}

/**
 * A live HTTP response, or an in-memory capture that the idempotency store
 * saves. Captures only carry SQL mutations, which answer with one JSON body.
 */
export type SqlResponse = HttpStreamingResponse | CapturedResponseWriter;

async function runSqlStatement(
  request: IncomingMessage,
  response: SqlResponse,
  session: SqlSession,
  statement: ParsedSqlStatement,
  settings: SqlRequestSettings,
  signal: AbortSignal,
  trackWork: <T>(work: Promise<T>) => Promise<T>,
): Promise<void> {
  if (statement.mode === 'execute') {
    const executionResult = await trackWork(session.execute(
      statement.sql,
      { parameters: statement.parameters, signal },
    ));
    sendJson(response, 200, encodeSqlValue(executionResult));
    return;
  }
  // Captures have no streaming writer; only mutations are ever captured.
  if (!('write' in response)) {
    throw new HttpError(500, 'Only SQL mutations can be replayed');
  }
  const acceptsNdjson = request.headers.accept?.split(',').some((part) => {
    const [mediaType, ...parameters] = part.split(';');
    if (mediaType?.trim().toLowerCase() !== 'application/x-ndjson') {
      return false;
    }
    const quality = parameters.find((parameter) =>
      /^\s*q\s*=/iu.test(parameter),
    );
    if (quality === undefined) {
      return true;
    }
    const value = quality.slice(quality.indexOf('=') + 1).trim();
    if (!/^(?:0(?:\.\d{0,3})?|1(?:\.0{0,3})?)$/u.test(value)) {
      return false;
    }
    return Number(value) > 0;
  });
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

export async function reportSqlRequestError(
  error: unknown,
  response: SqlResponse,
  signal: AbortSignal,
  timeoutSignal: AbortSignal,
  operationSignal: AbortSignal,
  onError: (error: unknown) => void,
): Promise<void> {
  let requestError = error;
  const commitStateUnknown = sqlErrorCode(error) === 'COMMIT_STATE_UNKNOWN';
  if (timeoutSignal.aborted && !commitStateUnknown) {
    requestError = timeoutSignal.reason;
  } else if (signal.aborted) {
    if (!(signal.reason instanceof HttpError && signal.reason.status === 504)) {
      return;
    }
    if (!commitStateUnknown) {
      requestError = signal.reason;
    }
  } else if (operationSignal.aborted && !commitStateUnknown) {
    return;
  }
  if (sqlStatus(requestError) >= 500) {
    onError(requestError);
  }
  if (!response.headersSent) {
    sendSqlError(response, requestError);
    return;
  }
  if (
    response.destroyed || response.writableEnded || !('write' in response)
  ) {
    return;
  }
  await writeSqlStreamError(response, requestError, signal);
}

async function writeSqlStreamError(
  response: HttpStreamingResponse,
  error: unknown,
  signal: AbortSignal,
): Promise<void> {
  const contentType = response.getHeader('content-type');
  const isNdjson = typeof contentType === 'string' &&
    contentType.split(';', 1)[0]?.trim() === 'application/x-ndjson';
  const status = sqlStatus(error);
  const timedOut = status === 504;
  if (timedOut && !isNdjson) {
    response.destroy(error instanceof Error ? error : undefined);
    return;
  }
  if (signal.aborted && !timedOut) {
    response.end();
    return;
  }
  const writeSignal = timedOut
    ? AbortSignal.timeout(sqlErrorFrameWriteTimeoutMs)
    : signal;
  const written = await writeSqlLine(response, {
    type: 'error',
    error: {
      code: status,
      sqlCode: sqlErrorCode(error),
      message: sqlErrorMessage(error),
      type: sqlErrorType(error),
    },
  }, writeSignal).catch(() => false);
  if (written && !response.destroyed) {
    response.end();
  } else if (!response.destroyed && !response.writableEnded) {
    response.destroy(error instanceof Error ? error : undefined);
  }
}

export async function handleSqlRequest(
  request: IncomingMessage,
  response: SqlResponse,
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
  const linkedSignal = timeout === undefined
    ? undefined
    : linkAbortSignals(signal, timeoutController.signal);
  const operationSignal = linkedSignal?.signal ?? signal;
  const authorize: ResourceAuthorizer = Object.assign(
    (
      action: Parameters<ResourceAuthorizer>[0],
      resource: Parameters<ResourceAuthorizer>[1],
      grantAction?: string,
    ) =>
      awaitWithSignal(
        context.authorize(action, resource, grantAction),
        operationSignal,
      ),
    resourceGrantOperations(context.authorize),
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
    // Queue before planning so the next INSERT sees the preceding snapshot.
    // Never replay a statement after a possible commit, even on a lost reply.
    const key = statement.mode === 'execute'
      ? sqlInsertLockKey(statement.sql, statement.namespace)
      : undefined;
    const run = () => runSqlStatement(
      request,
      response,
      createSession({ ...context, authorize }, statement.namespace),
      statement,
      settings,
      operationSignal,
      trackWork,
    );
    if (key === undefined) {
      await run();
    } else {
      await withCatalogLocationLock(
        context.catalog,
        operationSignal,
        run,
        undefined,
        key,
        'exclusive',
        { finishStartedAction: true },
      );
    }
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
    linkedSignal?.dispose();
  }
}
