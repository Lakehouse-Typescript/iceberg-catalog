import type { CatalogTableResponseContext } from '../management-types.js';
import { getIcebergErrorCode, HttpError } from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';

export type SqlReadRestrictionsLoader = (
  context: Omit<CatalogTableResponseContext, 'request'> & {
    signal: AbortSignal;
  },
) => Promise<unknown>;

export function emptyReadRestrictions(rule: unknown): boolean {
  if (rule === undefined) {
    return true;
  }
  if (!isRecord(rule)) {
    return false;
  }
  const rowFilter = 'required-row-filter';
  const projections = 'required-column-projections';
  const hasUnknownRule = Object.keys(rule).some(
    (key) => key !== rowFilter && key !== projections,
  );
  if (hasUnknownRule) {
    return false;
  }
  const columns = rule[projections];
  const filter = rule[rowFilter];
  const alwaysTrue = filter === true ||
    (isRecord(filter) && Object.keys(filter).length === 1 &&
      filter.type === 'true');
  return (
    (columns === undefined ||
      (Array.isArray(columns) && columns.length === 0)) &&
    (filter === null || filter === undefined || alwaysTrue)
  );
}

export function isMissingSqlTable(error: unknown): boolean {
  const code = getIcebergErrorCode(error);
  return code === 'CATALOG_NOT_FOUND' || code === 'FILE_NOT_FOUND' ||
    (error instanceof HttpError && error.status === 404);
}
