export interface LinkedAbortSignal {
  readonly signal: AbortSignal;
  dispose(): void;
}

export function linkAbortSignals(
  ...parents: AbortSignal[]
): LinkedAbortSignal {
  const controller = new AbortController();
  const listeners: Array<{
    signal: AbortSignal;
    listener: () => void;
  }> = [];
  let disposed = false;
  const dispose = () => {
    if (disposed) {
      return;
    }
    disposed = true;
    for (const { signal, listener } of listeners) {
      signal.removeEventListener('abort', listener);
    }
    listeners.length = 0;
  };
  for (const parent of parents) {
    if (parent.aborted) {
      controller.abort(parent.reason);
      dispose();
      break;
    }
    const listener = () => {
      if (!controller.signal.aborted) {
        controller.abort(parent.reason);
      }
      dispose();
    };
    parent.addEventListener('abort', listener, { once: true });
    listeners.push({ signal: parent, listener });
  }
  return { signal: controller.signal, dispose };
}

export function awaitWithSignal<T>(
  work: Promise<T>,
  signal: AbortSignal,
  onLateValue?: (lateValue: T) => void,
): Promise<T> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const cleanup = () => signal.removeEventListener('abort', onAbort);
    const onAbort = () => {
      if (settled) {
        return;
      }
      settled = true;
      cleanup();
      reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    work.then(
      (resolvedValue) => {
        if (settled) {
          try {
            onLateValue?.(resolvedValue);
          } catch {
            // Late cleanup cannot replace the cancellation result.
          }
          return;
        }
        settled = true;
        cleanup();
        resolve(resolvedValue);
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
