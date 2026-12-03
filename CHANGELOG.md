# Changelog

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
