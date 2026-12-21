# Changelog

## 0.8.0 — 2026-12-21

- Export stable catalog error definitions through `iceberg-catalog/errors`.
- Validate server SQL limits with the Iceberg SQL runtime validator.
- Observe PostgreSQL client errors and retire failed clients before reuse.
- Improve server configuration diagnostics and CLI runtime coverage.

## 0.7.0 — 2026-12-20

- Add atomic REST metadata checks for table transactions and property commits.
- Reuse validated metadata and coalesce persistent cache updates.
- Improve REST and SQL transaction validation, path checks, and interop tests.
- Use lower-bound-only dependency ranges, including the Iceberg SQL and
  Iceberg TypeScript peer dependencies.

## 0.6.1 — 2026-12-12

- Report metadata validation duration and in-memory cache lookups.
- Document coordinated catalog database and warehouse backup and recovery.
- Support `iceberg-sql` 0.6.x and 0.7.x with `iceberg-typescript` 0.7.x and
  0.8.x.
- Verify packed-package and PyIceberg REST interoperability.

## 0.6.0 — 2026-12-10

- Persist CLI REST and SQL mutation responses in SQLite or PostgreSQL so
  retries work across restarts and instances that share the catalog database.
- Configure SQL statement length with `ICEBERG_SQL_MAX_LENGTH` and raise the
  default SQL token limit to 4,096.
- Report Iceberg file-not-found errors as SQL table-not-found errors.
- Document maintenance for streaming tables and add runnable Kafka-to-Iceberg
  scenarios.

## 0.5.0 — 2026-12-09

### Breaking changes

- Route REST table access through `IcebergCatalogBackend.loadTable()` and use
  the returned handle for scan planning, credentials, and remote signing.
- Update custom backend `renameTable()` implementations to accept the
  `moveResourceGrants` option and report atomic grant-move support.
- Configure CLI management access through
  `ICEBERG_CONFIG_MODULE.authorizationManagement.authorize`.

### Other changes

- Pair with `iceberg-typescript` 0.7.x and `iceberg-sql` 0.6.x.
- Apply the same maintenance-policy validation to built-in and custom
  backends, and include `rowsWritten` in HTTP SQL append results.
- Advertise table creation and registration according to backend support.
- Enable `scanPlanning: {}` for custom backends and return handles with the
  planning methods they support.
- Move table resource grants with the table rename transaction when the
  catalog and grant store share a transaction.
- Start REST pagination with an empty `pageToken`. Complete listings and
  final pages return `"next-page-token": null`.
- Use one Iceberg REST error mapping for shared status codes and exception
  types; omit stack traces from client errors.

## 0.4.0 — 2026-12-07

- Improve cross-namespace table registration and storage-location recovery.
- Add SQL table registration and expose table placement controls.
- Strengthen metadata validation, table rename handling, and deleted-table
  restoration.
- Expand REST, authorization, SQL, workflow, and packed-stack coverage.

## 0.3.0 — 2026-12-06

- Add an [upgrade guide](docs/upgrade-0.3.md) for callback, OIDC subject, and
  table-deletion changes.
- Pair with `iceberg-sql` 0.4.x and `iceberg-typescript` 0.5.x.
- Add a Fetch request handler for applications that embed the catalog server.
- Strengthen bearer authentication and throttle repeated failed attempts.
- Validate custom authorization store contracts when the server starts.
- Bound metadata reads during REST table registration.
- Map verified OIDC role claims to catalog roles and namespace subjects by issuer.
- Check deleted table locations before registration and restoration, and allow
  tables to be safely re-registered after unregistration.
- Recheck metadata whenever its content changes so cache hits match the
  exact metadata version being validated.
- Improve request cancellation, streaming, authorization, and metadata commit handling.
- Expand server, authorization, SQL, and operations documentation and scenarios.

## 0.2.0 — 2026-12-04

- Run an Iceberg REST catalog and HTTP SQL service with SQLite or PostgreSQL,
  including safer authorization, warehouse routing, and request shutdown.
- Validate metadata snapshots and file versions while serving tables, and cache
  metadata with bounded storage and concurrency controls.
- Add catalog maintenance, multi-warehouse support, remote credential vending,
  table location checks, and clearer server and SQL guides.
- Expand REST, SQL, workflow, and interoperability scenarios for common
  lakehouse operations.

## 0.1.0

- Manage namespaces, tables, views, and functions through REST, with paginated
  results and quick checks for whether resources exist.
- Query tables through HTTP SQL, stream bounded results, and create tables with
  `CREATE TABLE AS SELECT`.
- Retry commits safely, include optional scan and commit reports, and plan large
  scans on the server.
- Use OIDC or custom authentication, authorize table and management requests,
  and review role and grant changes in audit records.
- Keep table and view files inside configured warehouses, and provide
  temporary storage credentials with signed remote requests.
- Schedule maintenance, review task status, monitor service metrics, and shut
  down cleanly after active requests finish.
