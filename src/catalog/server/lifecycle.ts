import type { Server } from 'node:http';
import type { Socket } from 'node:net';
import { IcebergError } from 'iceberg-typescript';
import type {
  IcebergCatalogServer,
  IcebergServerOptions,
  ServerLogEntry,
} from '../types.js';
import type { ServerAddress, ServerRuntimeState } from './state.js';
import { waitForSqlWork } from './state.js';

type RuntimeStates = readonly ServerRuntimeState[] |
  (() => readonly ServerRuntimeState[]);

function additionalRuntimeStates(states: RuntimeStates):
  readonly ServerRuntimeState[] {
  return typeof states === 'function' ? states() : states;
}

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
    const activeWork = states.flatMap((state) => [...state.activeWork]);
    if (activeWork.length > 0) {
      await Promise.allSettled(activeWork);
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
    const forceCloseGraceMs = Math.min(
      5_000,
      Math.max(1, Math.ceil(shutdownTimeoutMs / 5)),
    );
    const drained = await waitForDrain(
      states,
      Math.max(0, shutdownTimeoutMs - forceCloseGraceMs),
    );
    if (!drained) {
      await forceCloseRequests(server, states, forceCloseGraceMs);
    }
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
  const forceCloseGraceMs = Math.min(
    5_000,
    Math.max(1, Math.ceil(shutdownTimeoutMs / 5)),
  );
  // Node arms each socket's idle timer from this value when a response
  // finishes, so connections that are still answering close right after
  // their last response instead of waiting for keep-alive clients to leave.
  server.keepAliveTimeout = 1;
  server.closeIdleConnections();
  const drained = await waitForDrain(
    states,
    Math.max(0, shutdownTimeoutMs - forceCloseGraceMs),
  );
  if (drained) {
    server.closeIdleConnections();
  } else {
    await forceCloseRequests(
      server,
      states,
      Math.min(forceCloseGraceMs, remainingTime()),
    );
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
      remainingTime(),
    );
    server.closeAllConnections();
    for (const state of states) {
      for (const socket of state.sockets) {
        socket.destroy();
      }
    }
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
  await closeCatalogResources(options, errors);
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

async function closeCatalogResources(
  options: Pick<
    IcebergServerOptions,
    'catalog' | 'closeCatalog' | 'snapshotValidationCache'
  >,
  errors: unknown[],
): Promise<void> {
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
  additionalStates: RuntimeStates,
  options: IcebergServerOptions,
  shutdownTimeoutMs: number,
  closeAdditionalResources?: () => Promise<void>,
): Promise<void> {
  if (state.closePromise) {
    return state.closePromise;
  }
  state.closingOrClosed = true;
  const states = additionalRuntimeStates(additionalStates);
  for (const additionalState of states) {
    additionalState.closingOrClosed = true;
  }
  state.closePromise = closeResources(
    server,
    [state, ...states],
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
  additionalStates: RuntimeStates = [],
  closeAdditionalResources?: () => Promise<void>,
  beforeListen?: () => Promise<void>,
): Pick<IcebergCatalogServer, 'listen' | 'close'> {
  server.on('connection', (socket: Socket) => {
    state.sockets.add(socket);
    socket.once('close', () => state.sockets.delete(socket));
    if (
      state.closingOrClosed ||
      additionalRuntimeStates(additionalStates).some((additionalState) =>
        additionalState.closingOrClosed)
    ) {
      socket.destroy();
    }
  });
  server.on('error', (error: Error) => {
    const entry: ServerLogEntry = {
      level: 'error',
      requestId: 'server',
      method: 'SERVER',
      path: '/',
      errorName: error.name,
      message: error.message,
      ...(error.stack && { stack: error.stack }),
    };
    try {
      if (options.logger) {
        options.logger(entry);
      } else {
        process.stderr.write(JSON.stringify(entry) + '\n');
      }
    } catch {
      // Logging failures must not affect the server lifecycle.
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
  await closeCatalogResources(options, errors);
  if (errors.length > 0) {
    throw new AggregateError(errors, 'Failed to clean up warehouse setup');
  }
}
