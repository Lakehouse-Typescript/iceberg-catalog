# Changelog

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
