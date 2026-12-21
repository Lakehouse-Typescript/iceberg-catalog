import { getSqlErrorCode } from 'iceberg-sql';
import type { SqlErrorCode } from 'iceberg-sql';
import {
  getIcebergErrorCode,
  filesystemErrorStatus,
  HttpError,
  isFilesystemNotFound,
  isSQLiteBusy,
  sendJson,
} from '../../shared/http-utils.js';
import type { HttpResponseWriter } from '../../shared/http-utils.js';

export function sqlStatus(error: unknown): number {
  if (error instanceof HttpError) {
    return error.status;
  }
  const fileStatus = filesystemErrorStatus(error);
  if (fileStatus !== undefined) {
    return fileStatus;
  }
  const icebergCode = getIcebergErrorCode(error);
  if (icebergCode === 'FILE_NOT_FOUND') {
    return 404;
  }
  if (icebergCode === 'THROTTLED') {
    return 503;
  }
  if (icebergCode === 'SERVICE_UNAVAILABLE') {
    return 503;
  }
  if (icebergCode === 'CATALOG_ALREADY_EXISTS' ||
    icebergCode === 'COMMIT_CONFLICT' ||
    icebergCode === 'COMMIT_BASE_REPLACED') {
    return 409;
  }
  switch (sqlErrorCode(error)) {
    case 'ACCESS_DENIED':
      return 403;
    case 'TABLE_NOT_FOUND':
    case 'CATALOG_NOT_FOUND':
    case 'SNAPSHOT_NOT_FOUND':
      return 404;
    case 'LIMIT_EXCEEDED':
      return 422;
    case 'NUMERIC_OUT_OF_RANGE':
      return 422;
    case 'INVALID_ARGUMENT':
    case 'INVALID_OPERATION':
    case 'SYNTAX_ERROR':
    case 'AMBIGUOUS_COLUMN':
    case 'CARDINALITY_VIOLATION':
    case 'COLUMN_NOT_FOUND':
    case 'DIVISION_BY_ZERO':
    case 'INVALID_ARRAY_INDEX':
    case 'MISSING_PARAMETER':
      return 400;
    case 'UNSUPPORTED_FEATURE':
      return 501;
    default:
      return 500;
  }
}

function sqlSyntaxErrorMessage(error: unknown): string {
  const position = error instanceof Error
    ? /\bat line (\d+), column (\d+)\b/u.exec(error.message)
    : undefined;
  return position?.[1] && position[2]
    ? `SQL syntax error at line ${position[1]}, column ${position[2]}`
    : 'SQL syntax error';
}

function sqlLimitName(error: unknown): string | undefined {
  if (
    !error || typeof error !== 'object' || !('limitName' in error) ||
    typeof error.limitName !== 'string' ||
    !/^[A-Za-z][A-Za-z0-9]*$/u.test(error.limitName)
  ) {
    return;
  }
  return error.limitName;
}

function sqlErrorMessageForCode(
  code: SqlErrorCode,
  error: unknown,
  status: number,
): string {
  switch (code) {
    case 'ACCESS_DENIED':
      return 'Access denied';
    case 'TABLE_NOT_FOUND':
    case 'CATALOG_NOT_FOUND':
      return 'Table or namespace not found';
    case 'SNAPSHOT_NOT_FOUND':
      return 'Snapshot not found';
    case 'INVALID_RESPONSE':
      return 'Invalid Iceberg table metadata';
    case 'SYNTAX_ERROR':
      return sqlSyntaxErrorMessage(error);
    case 'INVALID_ARGUMENT':
      return 'Invalid SQL statement or parameter';
    case 'AMBIGUOUS_COLUMN':
    case 'COLUMN_NOT_FOUND':
      return 'SQL column reference is invalid';
    case 'CARDINALITY_VIOLATION':
      return 'SQL expression returned an invalid number of rows';
    case 'DIVISION_BY_ZERO':
      return 'Division by zero';
    case 'INVALID_ARRAY_INDEX':
      return 'SQL array index is invalid';
    case 'MISSING_PARAMETER':
      return 'A required SQL parameter is missing';
    case 'NUMERIC_OUT_OF_RANGE':
      return 'Numeric value is outside the supported range';
    case 'INVALID_OPERATION':
      return 'The SQL operation could not be applied';
    case 'UNSUPPORTED_FEATURE':
      return 'The requested SQL feature is not supported';
    case 'LIMIT_EXCEEDED': {
      if (status === 429) {
        return 'The service is at capacity';
      }
      const limitName = sqlLimitName(error);
      return limitName
        ? `SQL limit ${limitName} was exceeded`
        : 'A configured SQL limit was exceeded';
    }
    default:
      return 'SQL request failed';
  }
}

export function sqlErrorMessage(error: unknown): string {
  if (sqlErrorCode(error) === 'COMMIT_STATE_UNKNOWN') {
    return 'Commit state is unknown. Check the outcome before retrying.';
  }
  const status = sqlStatus(error);
  if (status === 408 || status === 504) {
    return 'SQL request timed out';
  }
  if (status === 501) {
    return 'The requested SQL feature is not supported';
  }
  if (status === 503) {
    return 'Service unavailable';
  }
  if (status === 500 && error instanceof HttpError &&
    error.icebergCode === 'INVALID_METADATA') {
    return 'Stored table metadata is invalid';
  }
  if (status >= 500) {
    return 'Internal server error';
  }
  if (error instanceof HttpError && error.sqlMessage !== undefined) {
    return error.sqlMessage;
  }
  if (
    sqlErrorCode(error) === 'INVALID_OPERATION' &&
    error instanceof Error && (error.name === 'SqlWriteModeError' ||
      error.message === 'Expected one read-only SQL statement')
  ) {
    return 'Use mode "execute" for SQL writes';
  }
  return sqlErrorMessageForCode(sqlErrorCode(error), error, status);
}

function sqlCodeForHttpStatus(status: number): SqlErrorCode | undefined {
  switch (status) {
    case 400:
    case 422:
      return 'INVALID_ARGUMENT';
    case 403:
      return 'ACCESS_DENIED';
    case 404:
      return 'CATALOG_NOT_FOUND';
    case 409:
      return 'INVALID_OPERATION';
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

function sqlCodeForIcebergError(error: unknown): SqlErrorCode | undefined {
  switch (getIcebergErrorCode(error)) {
    case 'ACCESS_DENIED':
      return 'ACCESS_DENIED';
    case 'CATALOG_NOT_FOUND':
      return 'CATALOG_NOT_FOUND';
    case 'COMMIT_STATE_UNKNOWN':
      return 'COMMIT_STATE_UNKNOWN';
    case 'INTERNAL_ERROR':
      return 'INTERNAL_ERROR';
    case 'INVALID_ARGUMENT':
      return 'INVALID_ARGUMENT';
    case 'INVALID_METADATA':
      return 'INVALID_ARGUMENT';
    case 'INVALID_RESPONSE':
      return 'INVALID_RESPONSE';
    case 'INVALID_OPERATION':
      return 'INVALID_OPERATION';
    case 'UNSUPPORTED_FEATURE':
      return 'UNSUPPORTED_FEATURE';
    case 'FILE_NOT_FOUND':
      return 'TABLE_NOT_FOUND';
    case 'THROTTLED':
      return 'LIMIT_EXCEEDED';
    case 'SERVICE_UNAVAILABLE':
      return 'INTERNAL_ERROR';
    case 'CATALOG_ALREADY_EXISTS':
    case 'COMMIT_BASE_REPLACED':
    case 'COMMIT_CONFLICT':
      return 'INVALID_OPERATION';
  }
}

export function sqlErrorCode(error: unknown): SqlErrorCode {
  if (isFilesystemNotFound(error)) {
    return 'TABLE_NOT_FOUND';
  }
  const code = getSqlErrorCode(error);
  if (code) {
    const icebergCode = getIcebergErrorCode(error);
    if (icebergCode === code) {
      return sqlCodeForIcebergError(error) ?? code;
    }
    return code;
  }
  if (error instanceof HttpError) {
    if (error.status === 500 && error.icebergCode === 'INVALID_METADATA') {
      return 'INVALID_RESPONSE';
    }
    const httpCode = sqlCodeForHttpStatus(error.status);
    if (httpCode) {
      return httpCode;
    }
  }
  return sqlCodeForIcebergError(error) ?? 'INTERNAL_ERROR';
}

const sqlExceptionTypes: Partial<Record<SqlErrorCode, string>> = {
  ACCESS_DENIED: 'ForbiddenException',
  AMBIGUOUS_COLUMN: 'BadRequestException',
  CARDINALITY_VIOLATION: 'BadRequestException',
  CATALOG_NOT_FOUND: 'NoSuchCatalogException',
  COLUMN_NOT_FOUND: 'BadRequestException',
  COMMIT_STATE_UNKNOWN: 'CommitStateUnknownException',
  DIVISION_BY_ZERO: 'BadRequestException',
  INVALID_ARGUMENT: 'BadRequestException',
  INVALID_ARRAY_INDEX: 'BadRequestException',
  INVALID_OPERATION: 'IllegalStateException',
  MISSING_PARAMETER: 'BadRequestException',
  NUMERIC_OUT_OF_RANGE: 'UnprocessableEntityException',
  SNAPSHOT_NOT_FOUND: 'NoSuchSnapshotException',
  SYNTAX_ERROR: 'BadRequestException',
  TABLE_NOT_FOUND: 'NoSuchTableException',
  UNSUPPORTED_FEATURE: 'UnsupportedOperationException',
};

export function sqlErrorType(error: unknown): string {
  if (error instanceof HttpError && error.errorType) {
    return error.errorType;
  }
  if (isSQLiteBusy(error)) {
    return 'ServiceUnavailableException';
  }
  switch (getIcebergErrorCode(error)) {
    case 'FILE_NOT_FOUND':
      return 'NoSuchTableException';
    case 'CATALOG_ALREADY_EXISTS':
      return 'AlreadyExistsException';
    case 'THROTTLED':
      return 'TooManyRequestsException';
    case 'SERVICE_UNAVAILABLE':
      return 'ServiceUnavailableException';
  }
  const code = sqlErrorCode(error);
  if (code === 'LIMIT_EXCEEDED') {
    return sqlStatus(error) === 429
      ? 'TooManyRequestsException'
      : 'UnprocessableEntityException';
  }
  return sqlExceptionTypes[code] ?? 'InternalServerError';
}

export function sendSqlError(
  response: HttpResponseWriter,
  error: unknown,
): void {
  const status = sqlStatus(error);
  const sqlCode = sqlErrorCode(error);
  const message = sqlErrorMessage(error);
  if (error instanceof HttpError && error.closeConnection) {
    response.setHeader('Connection', 'close');
    response.shouldKeepAlive = false;
  }
  sendJson(response, status, {
    error: { code: status, sqlCode, message, type: sqlErrorType(error) },
  });
}
