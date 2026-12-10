export interface StoredIdempotencyResponse {
  readonly status: number;
  readonly statusText: string;
  readonly headers: readonly (readonly [string, string])[];
  readonly body: Uint8Array;
}

export interface IdempotencyClaimInput {
  readonly scope: string;
  readonly key: string;
  readonly fingerprint: string;
  readonly owner: string;
  readonly now: number;
  readonly expiresAt: number;
}

export type IdempotencyClaimResult =
  | { readonly kind: 'owner' }
  | { readonly kind: 'pending' }
  | { readonly kind: 'conflict' }
  | {
    readonly kind: 'replay';
    readonly response: StoredIdempotencyResponse;
  };

export interface IdempotencyCompletionInput {
  readonly scope: string;
  readonly key: string;
  readonly owner: string;
  readonly expiresAt: number;
  readonly response: StoredIdempotencyResponse;
}

export interface SQLiteIdempotencyWorkerData {
  readonly filename: string;
  readonly busyTimeoutMs: number;
}

export type SQLiteIdempotencyWorkerPayload =
  | { readonly operation: 'open' }
  | {
    readonly operation: 'claim';
    readonly input: IdempotencyClaimInput;
  }
  | {
    readonly operation: 'complete';
    readonly input: IdempotencyCompletionInput;
  }
  | {
    readonly operation: 'release';
    readonly scope: string;
    readonly key: string;
    readonly owner: string;
  }
  | { readonly operation: 'close' };

export type SQLiteIdempotencyWorkerRequest =
  SQLiteIdempotencyWorkerPayload & { readonly id: number };

export interface SQLiteIdempotencyWorkerMessage {
  readonly id: number;
  readonly result?: unknown;
  readonly error?: { readonly name: string; readonly message: string };
}
