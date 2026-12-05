import type { Authenticate } from './types.js';

const sharedBearerAuthenticators = new WeakSet<Authenticate>();

export function markSharedBearerAuthenticator(
  authenticate: Authenticate,
): Authenticate {
  sharedBearerAuthenticators.add(authenticate);
  return authenticate;
}

export function hasSharedBearerAuthorization(
  authenticate: Authenticate,
): boolean {
  return sharedBearerAuthenticators.has(authenticate);
}
