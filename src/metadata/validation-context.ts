import type { FileIO } from 'iceberg-typescript/storage';
import type { LruMap } from '../shared/lru-map.js';
import type {
  IcebergCatalogBackend,
  SnapshotValidationCache,
} from '../catalog/types.js';
import type {
  MetadataValidationRecord,
  SnapshotValidationRecord,
} from './validation-support.js';

export interface ValidationContext {
  readonly warehouse: string;
  readonly fileIO: FileIO;
  readonly catalog: Pick<IcebergCatalogBackend, 'loadNamespace'> | undefined;
  readonly maximumSnapshots: number;
  readonly batchSize: number;
  readonly persistentCache: SnapshotValidationCache | undefined;
  readonly validated: LruMap<string, SnapshotValidationRecord>;
  readonly validatedMetadata: LruMap<string, MetadataValidationRecord>;
  readonly inFlight: Map<string, InFlightMetadataValidation>;
}

export interface InFlightMetadataValidation {
  readonly controller: AbortController;
  waiters: number;
  settled: boolean;
  promise: Promise<void>;
}
