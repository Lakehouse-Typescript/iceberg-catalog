# Upgrade to 0.6.0

Version 0.6.0 stores CLI idempotency responses in the configured SQLite or
PostgreSQL database. It also adds a SQL statement-length setting and raises the
default SQL token limit to 4,096.

## Retry CLI writes safely

The CLI stores keyed REST and SQL mutation responses for 30 minutes. Reuse the
same UUIDv7 `Idempotency-Key` when retrying a write, and choose a new key for
each new write. For multiple server instances, configure them to share the same
persistent catalog database.

The CLI prepares the idempotency table in the configured database at startup.
Applications using the TypeScript server API continue to provide their own
`CatalogRestIdempotencyStore` through the `idempotency.store` option.

## Set a SQL statement-length limit

Set `ICEBERG_SQL_MAX_LENGTH` to choose the maximum SQL statement length in
UTF-16 code units. The default is 16,384. The TypeScript server API configures
this with `limits.sql.query.maxSqlLength`.

The CLI allows 4,096 SQL tokens per statement by default. Configure
`limits.sql.query.maxSqlTokens` in the TypeScript server API to choose a
different limit.

See the [configuration guide](configuration.md), [REST retry guide](advanced-rest.md),
and [SQL guide](sql.md) for the server settings and request examples.
