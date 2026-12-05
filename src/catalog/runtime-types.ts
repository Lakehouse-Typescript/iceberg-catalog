export interface ServerLogEntry {
  readonly level: 'info' | 'warn' | 'error';
  readonly requestId: string;
  readonly method: string;
  readonly path: string;
  readonly status?: number;
  readonly durationMs?: number;
  readonly errorName?: string;
  readonly message?: string;
  readonly stack?: string;
}

export type ServerLogger = (entry: ServerLogEntry) => void;

export type CatalogLocationLock = <T>(
  signal: AbortSignal,
  action: () => Promise<T>,
  lockKey?: string | undefined,
  mode?: 'shared' | 'exclusive',
) => Promise<T>;

export interface CatalogLocationLockRequest {
  readonly key: string;
  readonly mode: 'shared' | 'exclusive';
}

export type CatalogLocationLockSet = <T>(
  signal: AbortSignal,
  action: () => Promise<T>,
  locks: readonly CatalogLocationLockRequest[],
) => Promise<T>;
