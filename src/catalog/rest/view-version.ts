import { isDeepStrictEqual } from 'node:util';
import type { ViewVersion } from 'iceberg-typescript/catalog-metadata';

export function sameViewVersion(
  left: ViewVersion,
  right: ViewVersion,
): boolean {
  return left['schema-id'] === right['schema-id'] &&
    left['default-catalog'] === right['default-catalog'] &&
    isDeepStrictEqual(left['default-namespace'], right['default-namespace']) &&
    isDeepStrictEqual(left.summary, right.summary) &&
    isDeepStrictEqual(left.representations, right.representations);
}
