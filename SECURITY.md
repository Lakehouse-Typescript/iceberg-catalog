# Security

## Control client access

Clients authenticate with a bearer token. A TypeScript server can also use an
OIDC JSON Web Token (JWT) or a custom authenticator. The OIDC adapter checks
the token signature, issuer, audience, and expiration. It passes the verified
subject and claims to your authorization callback.

Use the `authorize` callback to choose what each client can read or change.
CLI OIDC and custom authentication require this callback through
`ICEBERG_CONFIG_MODULE`; the CLI checks this policy during startup. Bearer
token mode uses one configured access policy for token holders. The CLI listens
on `127.0.0.1` by default. For a public service, use HTTPS, set
`ICEBERG_ALLOWED_HOSTS` to your service's host names, and choose a long, random
bearer token.

SQL writes are disabled by default in the CLI. Set
`ICEBERG_SQL_WRITES=true` when clients need to change tables with SQL.

The built-in role and grant management routes use the catalog-level
`authorize` callback. Configure `authorizationManagement.authorize` to approve
management actions; management requests need approval from both callbacks.
To use stored grants for REST or SQL access, configure the same grant store for
those routes and your `authorize` callback. The audit route records management
authorization decisions.

## Protect table and view files

Before it uses a table, the server checks its metadata and file paths. Table
locations stay inside the configured namespace and warehouse locations.
View locations stay inside their configured namespace and warehouse locations.

## Report a security issue

Open an issue in this repository with the affected version, steps to reproduce
the issue, and its impact. We welcome clear reports and will work with you to
understand and address them. If you prefer to report privately, use the
[repository security advisories page](https://github.com/Lakehouse-Typescript/iceberg-catalog/security/advisories/new).
