import type {
  ServerLogger,
  SnapshotValidationCache,
} from './types.js';

export async function openSnapshotValidationCacheOrWarn(
  existing: SnapshotValidationCache | undefined,
  openCache: () => Promise<SnapshotValidationCache | undefined>,
  logger: ServerLogger | undefined,
  backend: 'SQLite' | 'PostgreSQL',
): Promise<SnapshotValidationCache | undefined> {
  if (existing) {
    return existing;
  }
  try {
    return await openCache();
  } catch {
    logValidationCacheOpenFailure(logger, backend);
    return undefined;
  }
}

export function logValidationCacheOpenFailure(
  logger: ServerLogger | undefined,
  backend: string,
): void {
  const entry: Parameters<ServerLogger>[0] = {
    level: 'warn',
    requestId: 'startup',
    method: 'STARTUP',
    path: '/',
    message: `${backend} snapshot validation cache could not be opened; ` +
      'metadata validation will continue without the persistent cache',
  };
  try {
    if (logger) {
      logger(entry);
    } else {
      process.stderr.write(JSON.stringify(entry) + '\n');
    }
  } catch {
    // Logging failures must not affect startup.
  }
}
