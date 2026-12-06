import type { IncomingMessage } from 'node:http';
import { createHash } from 'node:crypto';

const authenticationFailureWindowMs = 60_000;
const maximumAuthenticationFailures = 10;
const maximumTrackedAuthenticationClients = 4_096;

export class AuthenticationFailureLimiter {
  private readonly failuresByClient = new Map<string, number[]>();

  retryAfterSeconds(
    request: IncomingMessage,
    credential: string,
    now: number,
  ): number | undefined {
    const key = clientKey(request, credential);
    if (key === undefined) {
      return;
    }
    const failures = this.recentFailures(key, now);
    if (failures.length < maximumAuthenticationFailures) {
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

  recordAttempt(
    request: IncomingMessage,
    credential: string,
    now: number,
    failed: boolean,
  ): void {
    if (failed) {
      const key = clientKey(request, credential);
      if (key !== undefined) {
        this.recordFailure(key, now);
      }
    }
  }

  private recordFailure(key: string, now: number): void {
    const failures = this.recentFailures(key, now);
    failures.push(now);
    this.failuresByClient.delete(key);
    this.failuresByClient.set(key, failures);
    while (
      this.failuresByClient.size > maximumTrackedAuthenticationClients
    ) {
      const oldestKey = this.failuresByClient.keys().next().value;
      if (oldestKey === undefined) {
        break;
      }
      this.failuresByClient.delete(oldestKey);
    }
  }

  private recentFailures(key: string, now: number): number[] {
    const failures = (this.failuresByClient.get(key) ?? []).filter(
      (timestamp) => now - timestamp < authenticationFailureWindowMs,
    );
    this.failuresByClient.delete(key);
    if (failures.length > 0) {
      this.failuresByClient.set(key, failures);
    }
    return failures;
  }
}

export function authenticationCredential(
  request: IncomingMessage,
): string | undefined {
  const authorization: unknown = request.headers.authorization;
  if (typeof authorization === 'string') {
    return authorization.length > 0 ? authorization : undefined;
  }
  if (Array.isArray(authorization)) {
    const combined = authorization.join(', ');
    return combined.length > 0 ? combined : undefined;
  }
  return;
}

function clientAddress(request: IncomingMessage): string | undefined {
  return request.socket.remoteAddress;
}

function clientKey(
  request: IncomingMessage,
  credential: string,
): string | undefined {
  const address = clientAddress(request);
  if (address === undefined) {
    return;
  }
  return createHash('sha256')
    .update(address)
    .update('\0')
    .update(credential)
    .digest('hex');
}
