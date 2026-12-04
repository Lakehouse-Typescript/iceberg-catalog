import type {
  SnapshotValidationCacheEntry,
} from '../catalog/types.js';

export interface SQLiteCacheWorkerData {
  readonly filename: string;
  readonly catalogName: string;
  readonly table: string;
  readonly loadBatchSize: number;
  readonly touchInterval: number;
  readonly busyTimeoutMs: number;
}

export type SQLiteCacheWorkerPayload =
  | { readonly operation: 'open' }
  | {
    readonly operation: 'load';
    readonly catalogName: string;
    readonly keys: readonly string[];
  }
  | {
    readonly operation: 'save';
    readonly catalogName: string;
    readonly entries: readonly SnapshotValidationCacheEntry[];
    readonly maximumEntries: number;
  }
  | { readonly operation: 'close' };

export type SQLiteCacheWorkerRequest = SQLiteCacheWorkerPayload & {
  readonly id: number;
};

export interface SQLiteCacheWorkerMessage {
  readonly id: number;
  readonly result?: unknown;
  readonly error?: { readonly name: string; readonly message: string };
}
