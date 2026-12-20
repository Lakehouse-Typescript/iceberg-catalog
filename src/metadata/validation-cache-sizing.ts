import type {
  MetadataValidationRecord,
  SnapshotValidationRecord,
} from './validation-support.js';

function estimatedDependencyBytes(
  dependencies: MetadataValidationRecord['dependencies'] | undefined,
): number {
  let bytes = 64 + (dependencies?.length ?? 0) * 64;
  for (const dependency of dependencies ?? []) {
    bytes += (dependency.path.length + dependency.version.length) * 2;
  }
  return bytes;
}

export function estimatedSnapshotRecordBytes(
  record: SnapshotValidationRecord,
  key: string,
): number {
  return 64 + key.length * 2 + (record.root?.length ?? 0) * 2 +
    record.snapshotCount * 8 +
    64 + (record.dependencies?.length ?? 0) * 8;
}

export function estimatedMetadataRecordBytes(
  record: MetadataValidationRecord,
  key: string,
): number {
  const placementBytes = Object.entries(record.placement?.properties ?? {})
    .reduce(
      (bytes, [name, value]) => bytes + (name.length + value.length) * 2,
      0,
    );
  return 64 + key.length * 2 + record.root.length * 2 + placementBytes +
    estimatedDependencyBytes(record.dependencies) +
    record.guardedPaths.reduce((bytes, path) => bytes + path.length * 2, 0) +
    record.snapshotKeys.reduce((bytes, snapshotKey) =>
      bytes + snapshotKey.length * 2, 0);
}
