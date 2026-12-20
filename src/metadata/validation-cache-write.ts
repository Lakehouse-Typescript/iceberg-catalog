import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { SnapshotValidationDependency } from '../catalog/types.js';
import type { ValidationContext } from './validation-context.js';
import { canonicalStoragePath } from './validation-support.js';
import { watchValidationDependencies } from './validation-watch.js';

export const maximumCachedMetadataEntries = 10_000;

export async function cacheValidatedMetadata(
  context: ValidationContext,
  metadataCacheKey: string,
  metadata: TableMetadata,
  root: string,
  snapshotKeys: readonly string[],
  previousValidatedAt: number | undefined,
  knownVersions: ReadonlyMap<string, SnapshotValidationDependency>,
  guardedPaths: readonly string[],
): Promise<void> {
  const completeDependencies = [...knownVersions.values()];
  const now = performance.now();
  context.validatedMetadata.set(metadataCacheKey, {
    root: canonicalStoragePath(root),
    placement: {
      location: metadata.location,
      ...(metadata['table-uuid'] !== undefined && {
        'table-uuid': metadata['table-uuid'],
      }),
      ...(metadata.properties !== undefined && {
        properties: { ...metadata.properties },
      }),
    },
    dependencies: completeDependencies,
    guardedPaths,
    snapshotKeys,
    validatedAt: previousValidatedAt === undefined
      ? now
      : Math.min(previousValidatedAt, now),
  });
  const canonicalRoot = canonicalStoragePath(root);
  if (context.validatedMetadata.has(metadataCacheKey)) {
    context.latestMetadataCacheKeys.delete(canonicalRoot);
    context.latestMetadataCacheKeys.set(canonicalRoot, metadataCacheKey);
    while (
      context.latestMetadataCacheKeys.size > maximumCachedMetadataEntries
    ) {
      const oldestRoot = context.latestMetadataCacheKeys.keys().next().value;
      if (oldestRoot === undefined) {
        break;
      }
      context.latestMetadataCacheKeys.delete(oldestRoot);
    }
  }
  await watchValidationDependencies(
    context, completeDependencies, guardedPaths,
  );
}
