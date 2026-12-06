# Upgrade to 0.3.0

Install the matching client libraries with the catalog:

```sh
npm install iceberg-catalog@0.3.0 iceberg-typescript@^0.4.0 iceberg-sql@^0.4.0
```

## Update authentication callbacks

Server authentication now receives a standard Fetch `Request`. Read headers
with `request.headers.get()`:

```ts
const authenticate = (request: Request) => {
  const authorization = request.headers.get('authorization');
  return authorization === expectedHeader
    ? { subject: 'service-account' }
    : undefined;
};
```

The `authorize` callback now receives one context object. It includes the
principal, action, request, resource, and warehouse ID:

```ts
import type { CatalogAuthorizationContext } from 'iceberg-catalog';

const authorize = ({ principal, action, resource }: CatalogAuthorizationContext) => {
  return policy.allows(principal, action, resource);
};
```

When using custom or OIDC authentication, configure `authorize` or enable
`authorizationManagement.enforceResourceGrants`. The shared `bearerToken()`
authenticator can continue to represent one common identity. It now requires a
secret with at least 32 bytes; generate one with `openssl rand -hex 32`.

OIDC principals now use `issuer#sub` as their subject. Update stored principal
grants that use the previous raw `sub` value to the issuer-qualified subject.
Set `roleClaim` when your verified token includes identity role IDs.

Custom authorization stores must implement the `CatalogRegistry`,
`CatalogGrantManagementStore`, `CatalogRoleStore`, and
`CatalogAuthorizationAuditStore` interfaces. The server checks these contracts
at startup so authorization, management, auditing, and grant cleanup are ready
for every request.

Custom FileIO used for REST table registration must provide `readBounded()` or
both `size()` and `readRange()`. The server uses these methods to keep metadata
reads within the 64 MiB limit.

## Choose table deletion behavior

Non-purge table drops are recoverable by default. The catalog reserves the
table location until the table is restored or purged. Set
`softDelete: { retentionMs }` to use a fixed recovery period.

For purge-only operation, set `softDelete: false` and send
`purgeRequested=true` with REST table deletes. SQL table deletes can set
`purgeRequested: true` in the drop options. See the [REST API guide](rest-api.md)
for recovery and purge operations.

## New server adapters

Server instances expose `handler` for Node HTTP applications and `fetch` for
Fetch-based applications. See the [TypeScript server guide](server-api.md) for
examples and client-address configuration.
