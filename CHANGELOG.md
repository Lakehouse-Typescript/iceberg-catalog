# Changelog

## Unreleased

### Catalog and REST API

- Add persistent role, grant, and authorization audit management for SQLite
  and PostgreSQL catalogs.
- Add a callback for table-specific settings, read restrictions, and labels in
  table responses.
- Add routes to create and manage views, and read function metadata.
- Add table unregistration. It removes a table name and keeps its files in
  storage.
- Add REST routes for namespaces, tables, views, and functions that return
  paginated results.
- Add named prefixes for separate SQLite and PostgreSQL warehouses.
- Add ETags so clients can avoid reloading unchanged table metadata.
- Add `HEAD` routes to check whether namespaces, tables, and views exist.
- Add optional scan and commit reports from REST clients.
- Add server-side scan planning, with an optional store for large plans.
- Add idempotency keys for safe retries of REST changes.

### Authentication and storage

- Add OIDC JWT authentication with discovery and verified claims.
- Add temporary storage credentials and remote request signing.
- Check table file paths to keep metadata and data inside the configured
  warehouse.
- Check access to each table before SQL reads or writes.

### Maintenance and server operation

- Add management routes for maintenance policies and task statistics.
- Add a SQLite maintenance worker that runs scheduled tasks and shuts down
  cleanly.
- Wait for active requests during server shutdown.
- Add request time limits and catalog readiness checks.
- Add OpenTelemetry metrics for HTTP and SQL requests.
- Run CI on Node.js 22.15 and 24 with PostgreSQL integration coverage.
- Support SQL `CREATE TABLE AS SELECT`.
