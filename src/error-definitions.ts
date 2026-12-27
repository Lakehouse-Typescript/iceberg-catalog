import type { IcebergErrorCode } from 'iceberg-typescript';

export class HttpError extends Error {
  readonly closeConnection: boolean;

  constructor(
    readonly status: number,
    message: string,
    readonly errorType?: string,
    readonly icebergCode?: IcebergErrorCode,
    closeConnection = false,
    readonly sqlMessage?: string,
  ) {
    super(message);
    this.name = 'HttpError';
    this.closeConnection = closeConnection;
  }
}

/** Match HttpError and optionally narrow its status. */
export function isHttpError<
  Value extends HttpError['status'],
>(
  error: unknown, status: Value, ...others: Value[]
): error is HttpError & { readonly status: Value };
export function isHttpError(
  error: unknown, ...statuses: HttpError['status'][]
): error is HttpError;
export function isHttpError(
  error: unknown, ...statuses: HttpError['status'][]
): error is HttpError {
  return error instanceof HttpError &&
    (statuses.length === 0 || statuses.includes(error.status));
}
