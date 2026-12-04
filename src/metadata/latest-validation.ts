// Validation of a loaded table that tolerates a commit landing in between.
import { getIcebergErrorCode, isFilesystemNotFound } from
  '../shared/http-utils.js';

const staleValidationRetries = 3;

/** True when an error, or an error it wraps, reports a missing file. */
export function isMissingFileError(error: unknown): boolean {
  let current = error;
  for (let depth = 0; depth < 8; depth += 1) {
    if (
      getIcebergErrorCode(current) === 'FILE_NOT_FOUND' ||
      isFilesystemNotFound(current)
    ) {
      return true;
    }
    if (current === null || typeof current !== 'object' ||
      !('cause' in current)) {
      return false;
    }
    current = current.cause;
  }
  return false;
}

/**
 * Validates a loaded table. Snapshot expiry and metadata cleanup delete files
 * that older metadata versions reference, so a request that loaded the table
 * just before such a commit can find those files gone. When validation fails
 * on a missing file and the table has moved to newer metadata, the newer
 * version is validated instead; a table whose current metadata references a
 * missing file still fails.
 */
export async function validateLatestTable<
  Table extends { readonly metadataLocation?: string | undefined },
>(
  table: Table,
  validate: (table: Table) => Promise<void>,
  reload: () => Promise<Table>,
): Promise<Table> {
  let current = table;
  for (let attempt = 0; ; attempt += 1) {
    try {
      await validate(current);
      return current;
    } catch (error) {
      if (attempt >= staleValidationRetries || !isMissingFileError(error)) {
        throw error;
      }
      const latest = await reload();
      if (
        latest.metadataLocation === undefined ||
        latest.metadataLocation === current.metadataLocation
      ) {
        throw error;
      }
      current = latest;
    }
  }
}
