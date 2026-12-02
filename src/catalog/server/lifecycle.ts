import type { Server } from 'node:http';
import type { Socket } from 'node:net';
import { IcebergError } from 'iceberg-typescript';
import type { IcebergCatalogServer, IcebergServerOptions } from '../types.js';
import type { ServerAddress, ServerRuntimeState } from './state.js';
import { waitForSqlWork } from './state.js';

function listenHttpServer(
  server: Server,
  state: ServerRuntimeState,
  port: number,
  host: string,
  beforeListen?: () => Promise<void>,
): Promise<ServerAddress> {
  const pending = (async () => {
    await beforeListen?.();
    if (state.closingOrClosed) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Catalog server cannot listen after it has closed',
      );
    }
    return await new Promise<ServerAddress>((resolve, reject) => {
      const cleanup = () => {
        server.off('error', onError);
        server.off('listening', onListening);
      };
      const onError = (error: Error) => {
        cleanup();
        reject(error);
      };
      const onListening = () => {
        cleanup();
        const address = server.address();
        if (!address || typeof address === 'string') {
          reject(new IcebergError(
            'INTERNAL_ERROR',
            'The HTTP server has no network address',
          ));
          return;
        }
        resolve({
          address: address.address,
          family: address.family,
          port: address.port,
        });
      };
      server.once('error', onError);
      server.once('listening', onListening);
      try {
        server.listen(port, host);
      } catch (error) {
        cleanup();
        reject(error);
      }
    });
  })();
  const tracked = pending.then(
    (address) => address,
    (error: unknown) => {
      state.listenPromise = undefined;
      throw error;
    },
  );
  state.listenPromise = tracked;
  return tracked;
}

async function waitForHandlers(
  states: readonly ServerRuntimeState[],
): Promise<void> {
  while (true) {
    const activeHandlers = states.flatMap((state) =>
      [...state.activeHandlers]);
    if (activeHandlers.length > 0) {
      await Promise.allSettled(activeHandlers);
      continue;
    }
    const activeSqlStates = states.filter((state) =>
      state.activeSqlRequests > 0);
    if (activeSqlStates.length === 0) {
      return;
    }
    await Promise.race(activeSqlStates.map(waitForSqlWork));
  }
}

async function waitForDrain(
  states: readonly ServerRuntimeState[],
  shutdownTimeoutMs: number,
): Promise<boolean> {
  let timer: NodeJS.Timeout | undefined;
  const drained = await Promise.race([
    waitForHandlers(states).then(() => true),
    new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), shutdownTimeoutMs);
    }),
  ]);
  if (timer) {
    clearTimeout(timer);
  }
  return drained;
}

async function forceCloseRequests(
  server: Server,
  states: readonly ServerRuntimeState[],
  timeoutMs: number,
): Promise<void> {
  for (const state of states) {
    for (const controller of state.activeRequests) {
      controller.abort(new IcebergError(
        'TIMEOUT',
        'Catalog server shutdown timed out',
      ));
    }
  }
  server.closeAllConnections();
  let timer: NodeJS.Timeout | undefined;
  try {
    await Promise.race([
      waitForHandlers(states),
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, timeoutMs);
      }),
    ]);
  } finally {
    if (timer) {
      clearTimeout(timer);
    }
  }
}

async function stopHttpServer(
  server: Server,
  states: readonly ServerRuntimeState[],
  shutdownTimeoutMs: number,
): Promise<unknown[]> {
  const errors: unknown[] = [];
  const state = states[0];
  if (!state) {
    return errors;
  }
  if (state.listenPromise) {
    try {
      await state.listenPromise;
    } catch {
      // A failed listen has no active HTTP server to drain.
    }
  }
  if (!server.listening) {
    return errors;
  }
  const stopped = new Promise<void>((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
  });
  const closeResult = stopped.then(
    () => true,
    (error: unknown) => {
      errors.push(error);
      return true;
    },
  );
  const deadline = Date.now() + shutdownTimeoutMs;
  const remainingTime = () => Math.max(0, deadline - Date.now());
  const forceCloseGraceMs = Math.min(5_000, shutdownTimeoutMs);
  server.closeIdleConnections();
  const drained = await waitForDrain(
    states,
    Math.max(0, shutdownTimeoutMs - forceCloseGraceMs),
  );
  if (!drained) {
    await forceCloseRequests(
      server,
      states,
      forceCloseGraceMs,
    );
    await waitForHandlers(states);
  }
  const waitForClose = async (): Promise<boolean> => {
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        closeResult,
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => resolve(false), remainingTime());
        }),
      ]);
    } finally {
      if (timer) {
        clearTimeout(timer);
      }
    }
  };
  let closed = await waitForClose();
  if (!closed) {
    await forceCloseRequests(
      server,
      states,
      forceCloseGraceMs,
    );
    server.closeAllConnections();
    for (const state of states) {
      for (const socket of state.sockets) {
        socket.destroy();
      }
    }
    await waitForHandlers(states);
    closed = await waitForClose();
    if (!closed) {
      errors.push(new IcebergError(
        'TIMEOUT',
        'HTTP connections did not close before the shutdown deadline',
      ));
    }
  }
  return errors;
}

async function closeResources(
  server: Server,
  states: readonly ServerRuntimeState[],
  options: IcebergServerOptions,
  shutdownTimeoutMs: number,
  closeAdditionalResources?: () => Promise<void>,
): Promise<void> {
  const errors = await stopHttpServer(server, states, shutdownTimeoutMs);
  if (options.closeCatalog) {
    try {
      await options.catalog.close?.();
    } catch (error) {
      errors.push(error);
    }
  }
  try {
    await options.snapshotValidationCache?.close?.();
  } catch (error) {
    errors.push(error);
  }
  if (closeAdditionalResources) {
    try {
      await closeAdditionalResources();
    } catch (error) {
      errors.push(error);
    }
  }
  if (errors.length === 1) {
    throw errors[0];
  }
  if (errors.length > 1) {
    throw new AggregateError(errors, 'Catalog server shutdown failed');
  }
}

function listen(
  server: Server,
  state: ServerRuntimeState,
  port = 8181,
  host = '127.0.0.1',
  beforeListen?: () => Promise<void>,
): Promise<ServerAddress> {
  if (state.closingOrClosed) {
    return Promise.reject(new IcebergError(
      'INVALID_OPERATION',
      'Catalog server cannot listen after it has closed',
    ));
  }
  if (server.listening || state.listenPromise) {
    return Promise.reject(new IcebergError(
      'INVALID_OPERATION',
      'Catalog server is already starting or listening',
    ));
  }
  return listenHttpServer(server, state, port, host, beforeListen);
}

function close(
  server: Server,
  state: ServerRuntimeState,
  additionalStates: readonly ServerRuntimeState[],
  options: IcebergServerOptions,
  shutdownTimeoutMs: number,
  closeAdditionalResources?: () => Promise<void>,
): Promise<void> {
  if (state.closePromise) {
    return state.closePromise;
  }
  state.closingOrClosed = true;
  for (const additionalState of additionalStates) {
    additionalState.closingOrClosed = true;
  }
  state.closePromise = closeResources(
    server,
    [state, ...additionalStates],
    options,
    shutdownTimeoutMs,
    closeAdditionalResources,
  );
  return state.closePromise;
}

export function createServerLifecycle(
  server: Server,
  state: ServerRuntimeState,
  options: IcebergServerOptions,
  shutdownTimeoutMs: number,
  additionalStates: readonly ServerRuntimeState[] = [],
  closeAdditionalResources?: () => Promise<void>,
  beforeListen?: () => Promise<void>,
): Pick<IcebergCatalogServer, 'listen' | 'close'> {
  server.on('connection', (socket: Socket) => {
    state.sockets.add(socket);
    socket.once('close', () => state.sockets.delete(socket));
    if (
      state.closingOrClosed ||
      additionalStates.some((additionalState) =>
        additionalState.closingOrClosed)
    ) {
      socket.destroy();
    }
  });
  return {
    listen: (port, host) => listen(server, state, port, host, beforeListen),
    close: () => close(
      server,
      state,
      additionalStates,
      options,
      shutdownTimeoutMs,
      closeAdditionalResources,
    ),
  };
}

export async function closeUnpreparedWarehouse(
  options: Omit<IcebergServerOptions, 'prefix'>,
): Promise<void> {
  const errors: unknown[] = [];
  if (options.closeCatalog) {
    try {
      await options.catalog.close?.();
    } catch (error) {
      errors.push(error);
    }
  }
  try {
    await options.snapshotValidationCache?.close?.();
  } catch (error) {
    errors.push(error);
  }
  if (errors.length > 0) {
    throw new AggregateError(errors, 'Failed to clean up warehouse setup');
  }
}
