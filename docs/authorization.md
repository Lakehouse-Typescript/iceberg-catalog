# Authentication and authorization

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The CLI accepts a fixed bearer token through `ICEBERG_BEARER_TOKEN` and OIDC
or custom authentication through `ICEBERG_CONFIG_MODULE`. A TypeScript server
can use a custom authenticator, an OIDC JSON Web Token, or a fixed bearer
token. Authentication identifies the caller; the `authorize` callback decides
whether that principal can read or change a catalog resource. CLI OIDC and
custom authentication use an `authorize` callback from the config module.
Library servers require `authorize` with OIDC or custom authentication.
`bearerToken()` represents one shared identity and can use a single access
policy for its token holders.

For CLI and Docker deployments, `ICEBERG_CONFIG_MODULE` can provide a
separate `authorizationManagement.authorize` callback. Management requests
pass catalog read or write authorization first, then this action-level check.
The following OIDC configuration maps the verified `groups` claim to roles and
gives management actions to the `catalog-admin` role:

```js
import { createOidcJwtAuthenticator } from 'iceberg-catalog';

export default async ({ environment }) => {
  const authenticate = await createOidcJwtAuthenticator({
    issuer: environment.ICEBERG_OIDC_ISSUER,
    audience: environment.ICEBERG_OIDC_AUDIENCE,
    roleClaim: 'groups',
  });
  return {
    authenticate,
    authorize: ({ principal, action }) => {
      const roles = principal.roles ?? [];
      return roles.includes('catalog-admin') || roles.includes(
        action === 'read' ? 'catalog-reader' : 'catalog-writer',
      );
    },
    authorizationManagement: {
      authorize: ({ principal }) =>
        principal.roles?.includes('catalog-admin') === true,
    },
  };
};
```

Set `ICEBERG_CONFIG_MODULE` to this file and configure the OIDC issuer and
audience. Management actions require both catalog access and the
`catalog-admin` role.

Configure bearer secrets with at least 32 bytes. The server limits failed
authorization-header attempts to 10 per direct client IP in a rolling
60-second window and returns `429` with `Retry-After` when the limit is reached.

## OIDC bearer tokens

Create the OIDC authenticator once when the app starts. It loads the provider
discovery document and checks token signature, issuer, audience, and
expiration. The verified subject is copied to `principal.subject`; verified
claims are available through `principal.claims`. By default, the authenticator
accepts OAuth JWT access tokens with `typ` set to `at+jwt` or
`application/at+jwt`. Configure `acceptedTokenTypes` when your provider uses a
different access-token type, such as `JWT`.

```ts
import {
  createOidcJwtAuthenticator,
  createSQLiteCatalogServer,
} from 'iceberg-catalog';

const authenticate = await createOidcJwtAuthenticator({
  issuer: process.env.ICEBERG_OIDC_ISSUER!,
  audience: process.env.ICEBERG_OIDC_AUDIENCE!,
  acceptedTokenTypes: ['at+jwt', 'application/at+jwt', 'JWT'],
  claimMapping: { email: 'email', tenant: 'tenant_id' },
});

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  authorize: ({ principal, action }) => {
    const permissions = principal.claims?.['catalog_permissions'];
    return Array.isArray(permissions) && permissions.includes(action);
  },
});
```

Use HTTPS for provider and key URLs; loopback HTTP URLs work for local
development. `claimMapping` copies selected string claims to
`principal.attributes`, while the full verified payload remains in
`principal.claims`. Use `authorize` to check verified groups, roles, tenants,
or permissions. In this example, `catalog_permissions` contains `read` or
`write`.

`authenticate` receives a Fetch `Request` with the request URL, method,
headers, and abort signal. The server streams the body to the catalog route.
`authorize` receives one context object containing `principal`, `action`,
`request`, `resource`, and the selected `warehouseId`.

For a shared token, use `bearerToken()`:

```ts
import { bearerToken, createSQLiteCatalogServer } from 'iceberg-catalog';

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate: bearerToken(process.env.ICEBERG_BEARER_TOKEN!),
  allowedHosts: ['localhost', '127.0.0.1', '::1'],
});
```

The shared token should be generated from a cryptographically secure random
source, such as `openssl rand -hex 32`. This helper treats all token holders as
the same principal. Use it as an administrator credential, or add `authorize`
to scope access by resource.

See [CLI configuration](configuration.md) for the default listener and host
settings, and the [security guide](../SECURITY.md) for deployment guidance.

## Roles, grants, and audit events

SQLite and PostgreSQL server factories enable persistent role, grant, and
authorization audit endpoints by default. They use the catalog database or
connection pool. Catalog roles, grants, and audit events use
`/management/v1/catalog/{catalog-name}`; the default catalog name is
`iceberg`. Deleted tabulars and maintenance policies use
`/management/v1/warehouse/{warehouse-id}` because their state belongs to a
warehouse.

The existing `authorize` callback controls catalog access. Set
`authorizationManagement.authorize` to approve management actions such as
`role.create`, `grant.apply`, or `audit.list`. Management requests require both
catalog access and an approval from this callback. The default audit principal
is the authenticated subject; set
`authorizationManagement.resolveAuditPrincipal` to choose another stable ID.
Project and warehouse reads use catalog read access, while project and warehouse
changes use catalog write access before this callback makes its action-level
decision.

The management callback receives the authenticated `principal` and specific
`action`, so it can restrict changes to an administrator role:

```ts
import type { CatalogAuthorizationManagementOptions } from 'iceberg-catalog';

const authorizationManagement: CatalogAuthorizationManagementOptions = {
  authorize: ({ principal }) =>
    principal.roles?.includes('catalog-admin') === true,
};
```

These routes store catalog roles, identity-provider role bindings, and
grants. Pass a compatible `grantStore` to enable automatic grant checks. The
SQLite and PostgreSQL factories can also use their built-in store by setting
`authorizationManagement.enforceResourceGrants: true`. When grant checks are
active, they can serve as the resource policy on their own. If you also
configure `authorize`, it remains an additional access gate. Factory stores
used only for the management API leave the existing access policy in place by
default.

Grant checks use `principal.subject` and the identity role IDs in
`principal.roles`. Custom authenticators can return `roles` directly. For OIDC,
set `roleClaim` to the verified string-array claim that contains those IDs.
Built-in OIDC authentication identifies principals as `issuer#sub`, matching
the REST server. Use that value for principal grants.
Set `authorizationManagement.enforceResourceGrants: false` to keep the stores
available for management while using a separate resource policy.

Create a catalog role and bind an identity-provider role ID:

```sh
curl http://127.0.0.1:8181/management/v1/catalog/iceberg/roles \
  -X POST \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"role-id":"analytics_readers","properties":{"team":"analytics"}}'

curl http://127.0.0.1:8181/management/v1/catalog/iceberg/roles/analytics_readers/bindings \
  -X POST \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"identity-role-id":"group-8d14"}'
```

Apply a grant batch:

```sh
curl http://127.0.0.1:8181/management/v1/catalog/iceberg/grants \
  -X POST \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"writes":[{"subject":{"type":"catalog-role","id":"analytics_readers"},"resource":{"type":"namespace","namespace":["analytics"]},"action":"table.read"}],"deletes":[]}'
```

A batch can include up to 100 grant writes and deletes and is applied as one
change. `GET` requests on the collection routes list roles, bindings, and
grants. List audit events with
`GET /management/v1/catalog/iceberg/audit-events?pageSize=100`. Filter by
`principalId`, `action`, or `outcome`, then continue with `next-page-token`.
These events include resource grant and management authorization decisions.
The query-based `/management/v1/audit-events?catalogId=iceberg` path remains
available for existing clients.
