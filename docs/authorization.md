# Authentication and authorization

The CLI accepts a fixed bearer token through `ICEBERG_BEARER_TOKEN` and OIDC
or custom authentication through `ICEBERG_CONFIG_MODULE`. A TypeScript server
can use a custom authenticator, an OIDC JSON Web Token, or a fixed bearer
token. Authentication identifies the caller; the `authorize` callback decides
whether that principal can read or change a catalog resource. CLI OIDC and
custom authentication use an `authorize` callback from the config module.
Bearer-token mode uses one configured access policy for token holders.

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
  authorize: (principal, action) => {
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

See [CLI configuration](configuration.md) for the default listener and host
settings, and the [security guide](../SECURITY.md) for deployment guidance.

## Roles, grants, and audit events

SQLite and PostgreSQL server factories enable persistent role, grant, and
authorization audit endpoints by default. They use the catalog database or
connection pool. Set `authorizationManagement: false` to disable these
routes. They use `/management/v1/catalog/{catalog-name}`; the default catalog
name is `iceberg`.

The existing `authorize` callback controls catalog access. Set
`authorizationManagement.authorize` to approve management actions such as
`role.create`, `grant.apply`, or `audit.list`. Management requests require both
catalog access and an approval from this callback. The default audit principal
is the authenticated subject; set
`authorizationManagement.resolveAuditPrincipal` to choose another stable ID.
Project and warehouse reads use catalog read access, while project and warehouse
changes use catalog write access before this callback makes its action-level
decision.

These routes store catalog roles, identity-provider role bindings, and
grants. Your `authorize` callback continues to decide access to REST and SQL
resources. To use stored grants in those decisions, provide the same
`grantStore` to the management routes and the callback.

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
`GET /management/v1/audit-events?catalogId=iceberg&pageSize=100`. Filter by
`principalId`, `action`, or `outcome`, then continue with `next-page-token`.
These events describe management authorization decisions.
