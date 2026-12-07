import type { FSWatcher } from 'node:fs';
import type { LruMap } from '../shared/lru-map.js';
import type {
  CatalogFileIO,
  IcebergCatalogBackend,
  SnapshotValidationDependency,
  SnapshotValidationCache,
} from '../catalog/types.js';
import type {
  MetadataValidationRecord,
  SnapshotValidationRecord,
} from './validation-support.js';

export interface ValidationContext {
  readonly warehouse: string;
  readonly fileIO: CatalogFileIO;
  readonly catalog:
    | Pick<
      IcebergCatalogBackend,
      'loadNamespace' | 'listTableLocations' | 'listTables' | 'loadTable' |
        'hasApprovedTableStorage'
    >
    | undefined;
  readonly maximumSnapshots: number;
  readonly batchSize: number;
  readonly persistentCache: SnapshotValidationCache | undefined;
  readonly validated: LruMap<string, SnapshotValidationRecord>;
  readonly validatedMetadata: LruMap<string, MetadataValidationRecord>;
  readonly latestMetadataCacheKeys: Map<string, string>;
  readonly validationDependencyPool: Map<
    string,
    SnapshotValidationDependency
  >;
  readonly inFlight: Map<string, InFlightMetadataValidation>;
  readonly watchLocalFiles: boolean;
  readonly fileWatchers: Map<string, FSWatcher>;
  readonly failedWatchDirectories: Set<string>;
  readonly watchedDependencies: Map<string, Set<string>>;
  readonly dirtyDependencies: Set<string>;
  readonly unwatchedDependencies: Set<string>;
}

export interface InFlightMetadataValidation {
  readonly controller: AbortController;
  waiters: number;
  settled: boolean;
  promise: Promise<void>;
}
