import { awaitWithSignal } from '../shared/async-utils.js';
import type {
  CatalogLocationLock,
  CatalogLocationLockRequest,
  CatalogLocationLockSet,
} from './types.js';

interface LocalLocationLockWaiter {
  readonly mode: 'shared' | 'exclusive';
  readonly signal: AbortSignal;
  readonly resolve: (release: () => void) => void;
  readonly reject: (error: unknown) => void;
  onAbort: () => void;
}

interface LocalLocationLockState {
  readers: number;
  writer: boolean;
  readonly queue: LocalLocationLockWaiter[];
}

const catalogLocks = new WeakMap<
  object,
  Map<string, LocalLocationLockState>
>();

function localLockRelease(
  catalog: object,
  key: string,
  locks: Map<string, LocalLocationLockState>,
  state: LocalLocationLockState,
  mode: 'shared' | 'exclusive',
): () => void {
  let released = false;
  return () => {
    if (released) {
      return;
    }
    released = true;
    if (mode === 'shared') {
      state.readers -= 1;
    } else {
      state.writer = false;
    }
    grantLocalLocationLockWaiters(catalog, key, locks, state);
  };
}

function grantLocalLocationLockWaiters(
  catalog: object,
  key: string,
  locks: Map<string, LocalLocationLockState>,
  state: LocalLocationLockState,
): void {
  if (state.writer) {
    return;
  }
  if (state.readers > 0 && state.queue[0]?.mode !== 'shared') {
    return;
  }
  if (state.readers === 0 && state.queue[0]?.mode === 'exclusive') {
    const waiter = state.queue.shift();
    if (waiter) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
      state.writer = true;
      waiter.resolve(localLockRelease(
        catalog,
        key,
        locks,
        state,
        'exclusive',
      ));
    }
  } else {
    while (state.queue[0]?.mode === 'shared') {
      const waiter = state.queue.shift();
      if (!waiter) {
        break;
      }
      waiter.signal.removeEventListener('abort', waiter.onAbort);
      state.readers += 1;
      waiter.resolve(localLockRelease(
        catalog,
        key,
        locks,
        state,
        'shared',
      ));
    }
  }
  if (
    state.readers === 0 && !state.writer && state.queue.length === 0 &&
    locks.get(key) === state
  ) {
    locks.delete(key);
    if (locks.size === 0 && catalogLocks.get(catalog) === locks) {
      catalogLocks.delete(catalog);
    }
  }
}

async function acquireLocalLocationLock(
  catalog: object,
  key: string,
  signal: AbortSignal,
  mode: 'shared' | 'exclusive',
): Promise<() => void> {
  signal.throwIfAborted();
  let locks = catalogLocks.get(catalog);
  if (!locks) {
    locks = new Map();
    catalogLocks.set(catalog, locks);
  }
  let state = locks.get(key);
  if (!state) {
    state = { readers: 0, writer: false, queue: [] };
    locks.set(key, state);
  }
  if (
    state.queue.length === 0 && !state.writer &&
    (mode === 'shared' || state.readers === 0)
  ) {
    if (mode === 'shared') {
      state.readers += 1;
    } else {
      state.writer = true;
    }
    return localLockRelease(catalog, key, locks, state, mode);
  }
  return await new Promise((resolve, reject) => {
    const waiter: LocalLocationLockWaiter = {
      mode,
      signal,
      resolve,
      reject,
      onAbort: () => {},
    };
    waiter.onAbort = () => {
      const index = state?.queue.indexOf(waiter) ?? -1;
      if (index >= 0) {
        state?.queue.splice(index, 1);
      }
      signal.removeEventListener('abort', waiter.onAbort);
      reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
      if (state) {
        grantLocalLocationLockWaiters(catalog, key, locks, state);
      }
    };
    state?.queue.push(waiter);
    signal.addEventListener('abort', waiter.onAbort, { once: true });
    if (signal.aborted) {
      waiter.onAbort();
    }
  });
}

function compareLockKeys(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  return left > right ? 1 : 0;
}

export async function withCatalogLocationLock<T>(
  catalog: object,
  signal: AbortSignal,
  action: () => Promise<T>,
  sharedLock?: CatalogLocationLock,
  lockKey?: string,
  mode: 'shared' | 'exclusive' = 'exclusive',
  options: { finishStartedAction?: boolean } = {},
): Promise<T> {
  if (mode === 'shared' && sharedLock) {
    signal.throwIfAborted();
    if (options.finishStartedAction) {
      return await runStartedAction(
        signal,
        (guardedAction) =>
          sharedLock(signal, guardedAction, lockKey ?? 'catalog', 'shared'),
        action,
      );
    }
    return await awaitWithSignal(
      sharedLock(signal, action, lockKey ?? 'catalog', 'shared'),
      signal,
    );
  }
  let locks = catalogLocks.get(catalog);
  if (!locks) {
    locks = new Map();
    catalogLocks.set(catalog, locks);
  }
  const key = lockKey ?? 'catalog';
  const releaseLocalLock = await acquireLocalLocationLock(
    catalog,
    key,
    signal,
    mode,
  );
  const guardedAction = async (): Promise<T> => {
    signal.throwIfAborted();
    return await action();
  };
  const work = (async () => {
    try {
      if (options.finishStartedAction) {
        return await runStartedAction(
          signal,
          (guardedAction) => sharedLock
            ? sharedLock(signal, guardedAction, key, mode)
            : guardedAction(),
          action,
        );
      }
      return await (sharedLock
        ? sharedLock(signal, guardedAction, key, mode)
        : guardedAction());
    } finally {
      releaseLocalLock();
    }
  })();
  if (!options.finishStartedAction) {
    return await awaitWithSignal(work, signal);
  }
  return await work;
}

async function runStartedAction<T>(
  signal: AbortSignal,
  run: (action: () => Promise<T>) => Promise<T>,
  action: () => Promise<T>,
): Promise<T> {
  let actionStarted = false;
  let resolveActionStarted = () => {};
  const actionStartedPromise = new Promise<void>((resolve) => {
    resolveActionStarted = resolve;
  });
  const guardedAction = async (): Promise<T> => {
    signal.throwIfAborted();
    actionStarted = true;
    resolveActionStarted();
    return await action();
  };
  const work = (async () => await run(guardedAction))();
  const startOrFinish = Promise.race([
    actionStartedPromise.then(() => true),
    work.then(() => false),
  ]);
  if (!actionStarted) {
    await new Promise<void>((resolve, reject) => {
      let settled = false;
      const cleanup = () => signal.removeEventListener('abort', onAbort);
      const onAbort = () => {
        if (settled || actionStarted) {
          return;
        }
        settled = true;
        cleanup();
        reject(signal.reason);
      };
      signal.addEventListener('abort', onAbort, { once: true });
      startOrFinish.then(
        () => {
          if (settled) {
            return;
          }
          settled = true;
          cleanup();
          resolve();
        },
        (error: unknown) => {
          if (settled) {
            return;
          }
          settled = true;
          cleanup();
          reject(error);
        },
      );
      if (signal.aborted) {
        onAbort();
      }
    });
  }
  return await work;
}

export async function withCatalogLocationLocks<T>(
  catalog: object,
  signal: AbortSignal,
  action: () => Promise<T>,
  sharedLock: CatalogLocationLock | undefined,
  lockKeys: readonly (string | undefined)[],
): Promise<T> {
  const keys = [...new Set(lockKeys.filter(
    (key): key is string => key !== undefined,
  ))].sort();
  if (!keys.length) {
    return await withCatalogLocationLock(
      catalog,
      signal,
      action,
      sharedLock,
    );
  }
  const acquire = (index: number): Promise<T> => {
    const key = keys[index];
    if (key === undefined) {
      return action();
    }
    return withCatalogLocationLock(
      catalog,
      signal,
      () => acquire(index + 1),
      sharedLock,
      key,
    );
  };
  return await acquire(0);
}

export async function withCatalogLocationLockRequests<T>(
  catalog: object,
  signal: AbortSignal,
  action: () => Promise<T>,
  sharedLock: CatalogLocationLock | undefined,
  lockSet: CatalogLocationLockSet | undefined,
  lockRequests: readonly CatalogLocationLockRequest[],
  options: { finishStartedAction?: boolean } = {},
): Promise<T> {
  const requests = new Map<string, CatalogLocationLockRequest['mode']>();
  for (const request of lockRequests) {
    const previous = requests.get(request.key);
    requests.set(
      request.key,
      previous === 'exclusive' || request.mode === 'exclusive'
        ? 'exclusive'
        : 'shared',
    );
  }
  const ordered = [...requests].map(([key, mode]) => ({ key, mode }))
    .sort((left, right) => compareLockKeys(left.key, right.key));
  if (lockSet) {
    if (options.finishStartedAction) {
      return await runStartedAction(
        signal,
        (guardedAction) => lockSet(signal, guardedAction, ordered),
        action,
      );
    }
    return await awaitWithSignal(lockSet(signal, action, ordered), signal);
  }
  const acquire = (index: number): Promise<T> => {
    const request = ordered[index];
    if (!request) {
      return action();
    }
    return withCatalogLocationLock(
      catalog,
      signal,
      () => acquire(index + 1),
      sharedLock,
      request.key,
      request.mode,
      options,
    );
  };
  return await acquire(0);
}
