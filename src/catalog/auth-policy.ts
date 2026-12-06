import type { Authenticate, CatalogPrincipal } from './types.js';

const sharedBearerAuthenticators = new WeakSet<Authenticate>();
const sharedBearerHeaderAuthenticators = new WeakMap<
  Authenticate,
  (authorization: string | undefined) => CatalogPrincipal | undefined
>();

export function markSharedBearerAuthenticator(
  authenticate: Authenticate,
  authenticateHeader: (
    authorization: string | undefined,
  ) => CatalogPrincipal | undefined,
): Authenticate {
  sharedBearerAuthenticators.add(authenticate);
  sharedBearerHeaderAuthenticators.set(authenticate, authenticateHeader);
  return authenticate;
}

export function hasSharedBearerAuthorization(
  authenticate: Authenticate,
): boolean {
  return sharedBearerAuthenticators.has(authenticate);
}

export function authenticateSharedBearerHeader(
  authenticate: Authenticate,
  authorization: string | undefined,
): CatalogPrincipal | undefined {
  return sharedBearerHeaderAuthenticators.get(authenticate)?.(authorization);
}
