import type { IcebergCatalogServer } from '../types.js';
import { HttpError } from '../../shared/http-utils.js';
import {
  adjustCatalogSqlActiveRequests,
  adjustCatalogSqlQueuedRequests,
  recordCatalogSqlQueueRejection,
} from './metrics.js';

export type ServerAddress = Awaited<ReturnType<IcebergCatalogServer['listen']>>;

interface SqlAdmissionWaiter {
  signal: AbortSignal;
  onAbort: () => void;
  resolve: () => void;
  reject: (reason: unknown) => void;
}

export interface ServerRuntimeState {
  readonly activeRequests: Set<AbortController>;
  readonly sqlWorkWaiters: Set<() => void>;
  readonly sqlAdmissionQueue: SqlAdmissionWaiter[];
  readonly activeHandlers: Set<Promise<void>>;
  activeSqlRequests: number;
  requestCount: number;
  failedRequestCount: number;
  closingOrClosed: boolean;
  healthProbe: Promise<boolean> | undefined;
  healthProbePending: boolean;
  healthProbeExpiresAt: number;
  closePromise: Promise<void> | undefined;
  listenPromise: Promise<ServerAddress> | undefined;
}

export function createServerRuntimeState(): ServerRuntimeState {
  return {
    activeRequests: new Set(),
    sqlWorkWaiters: new Set(),
    sqlAdmissionQueue: [],
    activeHandlers: new Set(),
    activeSqlRequests: 0,
    requestCount: 0,
    failedRequestCount: 0,
    closingOrClosed: false,
    healthProbe: undefined,
    healthProbePending: false,
    healthProbeExpiresAt: 0,
    closePromise: undefined,
    listenPromise: undefined,
  };
}

export function waitForSqlWork(state: ServerRuntimeState): Promise<void> {
  if (state.activeSqlRequests === 0) {
    return Promise.resolve();
  }
  return new Promise((resolve) => state.sqlWorkWaiters.add(resolve));
}

export function acquireSqlRequest(
  state: ServerRuntimeState,
  maximumActive: number,
  maximumQueued: number,
  signal: AbortSignal,
): Promise<boolean> {
  signal.throwIfAborted();
  if (state.closingOrClosed) {
    throw new HttpError(
      503,
      'Catalog server is shutting down',
      'ServiceUnavailableException',
    );
  }
  if (
    state.activeSqlRequests < maximumActive &&
    state.sqlAdmissionQueue.length === 0
  ) {
    state.activeSqlRequests++;
    adjustCatalogSqlActiveRequests(1);
    return Promise.resolve(true);
  }
  if (state.sqlAdmissionQueue.length >= maximumQueued) {
    recordCatalogSqlQueueRejection();
    return Promise.resolve(false);
  }
  return new Promise<boolean>((resolve, reject) => {
    const waiter: SqlAdmissionWaiter = {
      signal,
      onAbort: () => {},
      resolve: () => resolve(true),
      reject,
    };
    waiter.onAbort = () => {
      const index = state.sqlAdmissionQueue.indexOf(waiter);
      if (index >= 0) {
        state.sqlAdmissionQueue.splice(index, 1);
        adjustCatalogSqlQueuedRequests(-1);
      }
      signal.removeEventListener('abort', waiter.onAbort);
      reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
    };
    state.sqlAdmissionQueue.push(waiter);
    adjustCatalogSqlQueuedRequests(1);
    signal.addEventListener('abort', waiter.onAbort, { once: true });
    if (signal.aborted) {
      waiter.onAbort();
    }
  });
}

export function releaseSqlRequest(state: ServerRuntimeState): void {
  state.activeSqlRequests -= 1;
  adjustCatalogSqlActiveRequests(-1);
  while (state.sqlAdmissionQueue.length) {
    const waiter = state.sqlAdmissionQueue.shift();
    if (!waiter) {
      break;
    }
    adjustCatalogSqlQueuedRequests(-1);
    waiter.signal.removeEventListener('abort', waiter.onAbort);
    if (state.closingOrClosed) {
      waiter.reject(new HttpError(
        503,
        'Catalog server is shutting down',
        'ServiceUnavailableException',
      ));
      continue;
    }
    if (waiter.signal.aborted) {
      waiter.reject(
        waiter.signal.reason ?? new DOMException('Aborted', 'AbortError'),
      );
      continue;
    }
    state.activeSqlRequests++;
    adjustCatalogSqlActiveRequests(1);
    waiter.resolve();
    return;
  }
  if (state.activeSqlRequests === 0) {
    for (const resolve of state.sqlWorkWaiters) {
      resolve();
    }
    state.sqlWorkWaiters.clear();
  }
}

export function trackHandler(
  state: ServerRuntimeState,
  handler: Promise<void>,
): void {
  state.activeHandlers.add(handler);
  void handler.then(
    () => state.activeHandlers.delete(handler),
    () => state.activeHandlers.delete(handler),
  );
}
