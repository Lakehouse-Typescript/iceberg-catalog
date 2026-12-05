import type { IncomingMessage } from 'node:http';

const authenticationFailureWindowMs = 60_000;
const maximumAuthenticationFailures = 10;
const maximumTrackedAuthenticationClients = 4_096;

export class AuthenticationFailureLimiter {
  private readonly failuresByClient = new Map<string, number[]>();
  private readonly inFlightByClient = new Map<string, number>();

  retryAfterSeconds(request: IncomingMessage, now: number): number | undefined {
    const address = clientAddress(request);
    const failures = this.recentFailures(address, now);
    const inFlight = this.inFlightByClient.get(address) ?? 0;
    if (failures.length + inFlight < maximumAuthenticationFailures) {
      return;
    }
    const oldestFailure = failures[0];
    if (oldestFailure === undefined) {
      return 1;
    }
    return Math.max(
      1,
      Math.ceil(
        (oldestFailure + authenticationFailureWindowMs - now) / 1_000,
      ),
    );
  }

  beginAttempt(request: IncomingMessage, now: number): number | undefined {
    const retryAfter = this.retryAfterSeconds(request, now);
    if (retryAfter !== undefined) {
      return retryAfter;
    }
    const address = clientAddress(request);
    this.inFlightByClient.set(
      address,
      (this.inFlightByClient.get(address) ?? 0) + 1,
    );
    return;
  }

  finishAttempt(
    request: IncomingMessage,
    now: number,
    failed: boolean,
  ): void {
    const address = clientAddress(request);
    const inFlight = this.inFlightByClient.get(address) ?? 0;
    if (inFlight <= 1) {
      this.inFlightByClient.delete(address);
    } else {
      this.inFlightByClient.set(address, inFlight - 1);
    }
    if (failed) {
      this.recordFailure(request, now);
    }
  }

  private recordFailure(request: IncomingMessage, now: number): void {
    const address = clientAddress(request);
    const failures = this.recentFailures(address, now);
    failures.push(now);
    this.failuresByClient.delete(address);
    this.failuresByClient.set(address, failures);
    while (
      this.failuresByClient.size > maximumTrackedAuthenticationClients
    ) {
      const oldestAddress = this.failuresByClient.keys().next().value;
      if (oldestAddress === undefined) {
        break;
      }
      this.failuresByClient.delete(oldestAddress);
    }
  }

  private recentFailures(address: string, now: number): number[] {
    const failures = (this.failuresByClient.get(address) ?? []).filter(
      (timestamp) => now - timestamp < authenticationFailureWindowMs,
    );
    this.failuresByClient.delete(address);
    if (failures.length > 0) {
      this.failuresByClient.set(address, failures);
    }
    return failures;
  }
}

export function hasAuthenticationCredential(request: IncomingMessage): boolean {
  const authorization = request.headers.authorization;
  return typeof authorization === 'string' && authorization.length > 0;
}

function clientAddress(request: IncomingMessage): string {
  return request.socket.remoteAddress ?? 'unknown';
}
