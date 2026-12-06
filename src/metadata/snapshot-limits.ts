import { HttpError } from '../shared/http-utils.js';

export function assertMetadataSnapshotLimit(
  maximumSnapshots: number,
  metadata: { readonly snapshots?: readonly unknown[] },
): void {
  if ((metadata.snapshots?.length ?? 0) > maximumSnapshots) {
    throw new HttpError(
      413,
      'Table snapshot count exceeds the validation limit',
      'PayloadTooLargeException',
    );
  }
}
