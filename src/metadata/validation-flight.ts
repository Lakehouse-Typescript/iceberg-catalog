import { IcebergError } from 'iceberg-typescript';
import { awaitWithSignal } from '../shared/async-utils.js';
import type { InFlightMetadataValidation } from './validation-context.js';

export async function coalesceMetadataValidation(
  flights: Map<string, InFlightMetadataValidation>,
  key: string,
  validate: (signal: AbortSignal) => Promise<void>,
  signal: AbortSignal | undefined,
): Promise<void> {
  let flight = flights.get(key);
  if (!flight) {
    const controller = new AbortController();
    const created: InFlightMetadataValidation = {
      controller,
      waiters: 0,
      settled: false,
      promise: Promise.resolve(),
    };
    created.promise = validate(controller.signal).finally(() => {
      created.settled = true;
      if (flights.get(key) === created) {
        flights.delete(key);
      }
    });
    flights.set(key, created);
    flight = created;
  }
  if (signal?.aborted) {
    throw signal.reason;
  }
  flight.waiters += 1;
  try {
    if (signal) {
      await awaitWithSignal(flight.promise, signal);
    } else {
      await flight.promise;
    }
  } finally {
    flight.waiters -= 1;
    if (flight.waiters === 0 && !flight.settled) {
      if (flights.get(key) === flight) {
        flights.delete(key);
      }
      flight.controller.abort(new IcebergError(
        'INTERNAL_ERROR',
        'Metadata validation has no waiters',
      ));
    }
  }
}
