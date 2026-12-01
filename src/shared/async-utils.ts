export function awaitWithSignal<T>(
  work: Promise<T>,
  signal: AbortSignal,
  onLateValue?: (lateValue: T) => void,
): Promise<T> {
  signal.throwIfAborted();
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
