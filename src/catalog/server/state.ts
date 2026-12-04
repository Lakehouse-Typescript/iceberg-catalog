import type { IcebergCatalogServer } from '../types.js';
import type { Socket } from 'node:net';
import { HttpError } from '../../shared/http-utils.js';
import {
  adjustCatalogSqlActiveRequests,
  adjustCatalogSqlQueuedRequests,
  recordCatalogSqlQueueRejection,
} from './metrics.js';

export type ServerAddress = Awaited<ReturnType<IcebergCatalogServer['listen']>>;

interface SqlAdmissionWaiter {
  state: ServerRuntimeState;
  maximumActive: number;
  signal: AbortSignal;
  onAbort: () => void;
  resolve: () => void;
  reject: (reason: unknown) => void;
}

export interface SqlAdmissionCoordinator {
  readonly maximumActive: number;
  readonly queue: SqlAdmissionWaiter[];
  activeSqlRequests: number;
}

export interface ServerRuntimeState {
  readonly sockets: Set<Socket>;
  readonly activeRequests: Set<AbortController>;
  readonly sqlWorkWaiters: Set<() => void>;
  readonly sqlAdmissionQueue: SqlAdmissionWaiter[];
  readonly sqlAdmission: SqlAdmissionCoordinator;
  readonly activeHandlers: Set<Promise<void>>;
  readonly activeWork: Set<Promise<unknown>>;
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

export function createSqlAdmissionCoordinator(
  maximumActive = Number.POSITIVE_INFINITY,
): SqlAdmissionCoordinator {
  return {
    maximumActive,
    queue: [],
    activeSqlRequests: 0,
  };
}

export function createServerRuntimeState(
  sqlAdmission = createSqlAdmissionCoordinator(),
): ServerRuntimeState {
  return {
    sockets: new Set(),
    activeRequests: new Set(),
    sqlWorkWaiters: new Set(),
    sqlAdmissionQueue: [],
    sqlAdmission,
    activeHandlers: new Set(),
    activeWork: new Set(),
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

function grantSqlAdmissions(admission: SqlAdmissionCoordinator): void {
  while (admission.activeSqlRequests < admission.maximumActive) {
    const index = admission.queue.findIndex((waiter) =>
      waiter.state.activeSqlRequests < waiter.maximumActive
    );
    if (index < 0) {
      return;
    }
    const [waiter] = admission.queue.splice(index, 1);
    if (!waiter) {
      throw new HttpError(
        500,
        'SQL admission queue changed unexpectedly',
        'InternalServerErrorException',
      );
    }
    const { state } = waiter;
    const localIndex = state.sqlAdmissionQueue.indexOf(waiter);
    if (localIndex >= 0) {
      state.sqlAdmissionQueue.splice(localIndex, 1);
    }
    adjustCatalogSqlQueuedRequests(-1);
    waiter.signal.removeEventListener('abort', waiter.onAbort);
    if (state.closingOrClosed || waiter.signal.aborted) {
      waiter.reject(state.closingOrClosed
        ? new HttpError(
          503,
          'Catalog server is shutting down',
          'ServiceUnavailableException',
        )
        : waiter.signal.reason ??
          new DOMException('Aborted', 'AbortError'));
      continue;
    }
    state.activeSqlRequests++;
    admission.activeSqlRequests++;
    adjustCatalogSqlActiveRequests(1);
    waiter.resolve();
  }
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
    state.sqlAdmission.activeSqlRequests <
      state.sqlAdmission.maximumActive &&
    state.sqlAdmission.queue.length === 0
  ) {
    state.activeSqlRequests++;
    state.sqlAdmission.activeSqlRequests++;
    adjustCatalogSqlActiveRequests(1);
    return Promise.resolve(true);
  }
  if (state.sqlAdmissionQueue.length >= maximumQueued) {
    recordCatalogSqlQueueRejection();
    return Promise.resolve(false);
  }
  return new Promise<boolean>((resolve, reject) => {
    const waiter: SqlAdmissionWaiter = {
      state,
      maximumActive,
      signal,
      onAbort: () => {},
      resolve: () => resolve(true),
      reject,
    };
    waiter.onAbort = () => {
      const index = state.sqlAdmissionQueue.indexOf(waiter);
      if (index >= 0) {
        state.sqlAdmissionQueue.splice(index, 1);
        const sharedIndex = state.sqlAdmission.queue.indexOf(waiter);
        if (sharedIndex >= 0) {
          state.sqlAdmission.queue.splice(sharedIndex, 1);
        }
        adjustCatalogSqlQueuedRequests(-1);
      }
      signal.removeEventListener('abort', waiter.onAbort);
      reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
      grantSqlAdmissions(state.sqlAdmission);
    };
    state.sqlAdmissionQueue.push(waiter);
    state.sqlAdmission.queue.push(waiter);
    adjustCatalogSqlQueuedRequests(1);
    signal.addEventListener('abort', waiter.onAbort, { once: true });
    grantSqlAdmissions(state.sqlAdmission);
  });
}

export function releaseSqlRequest(state: ServerRuntimeState): void {
  state.activeSqlRequests -= 1;
  state.sqlAdmission.activeSqlRequests -= 1;
  adjustCatalogSqlActiveRequests(-1);
  grantSqlAdmissions(state.sqlAdmission);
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

export function trackServerWork<T>(
  state: ServerRuntimeState,
  work: Promise<T>,
): Promise<T> {
  state.activeWork.add(work);
  void work.then(
    () => state.activeWork.delete(work),
    () => state.activeWork.delete(work),
  );
  return work;
}
