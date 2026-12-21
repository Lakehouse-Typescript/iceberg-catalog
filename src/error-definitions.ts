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
