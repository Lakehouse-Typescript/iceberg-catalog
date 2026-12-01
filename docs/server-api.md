# Build a TypeScript server

Use `createSQLiteCatalogServer()` for a single server with SQLite, or
`createPostgreSQLCatalogServer()` to share catalog metadata across server
instances. The app opens and closes its PostgreSQL connection pool. Both
factories accept a `WritableFileIO` adapter for local or remote storage.

```ts
import { createSQLiteCatalogServer } from 'iceberg-catalog';

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  authorize,
});

await server.listen(8181, '127.0.0.1');
```

See [authentication and authorization](authorization.md) for authenticator
and access callback examples.

## Custom catalog backends

`createIcebergServer()` accepts a custom REST backend and an
`IcebergLocalCatalog` SQL adapter. Custom SQL tables provide full Iceberg
metadata so the server can check their snapshot files. The optional
`authorize` callback receives `read` or `write` and the catalog, namespace,
table, or SQL resource. For SQL, it checks access to each namespace and table
used by the statement.

To publish tables, a custom REST backend implements
`listTableLocations({ overlappingLocation })`. The server uses this lookup
to check for locations that may overlap.

To support `purgeRequested=true`, implement
`purgeTableScoped(identifier, tableLocation, { signal })` and limit file reads
and deletes to the table location. The built-in adapters check the full purge
plan and each delete. A custom backend can pass a `snapshotValidationCache`
store to `createIcebergServer()` to save validation checks with catalog data.

## Snapshot validation

Before returning a table or using it for SQL, the server checks its metadata
and referenced files. The in-memory cache keeps up to 100,000 snapshot checks
by default. SQLite and PostgreSQL can save up to 1,000,000 checks in the
catalog database. Storage adapters can provide file versions for these
checks; otherwise, the server uses bounded file hashes. Cache misses run the
full validation. Set `maxValidatedSnapshots` or
`ICEBERG_MAX_VALIDATED_SNAPSHOTS` to raise the snapshot limit.

## Metrics and shutdown

The server logs request ID, path, status, and duration. Detailed errors stay
in server logs; API responses keep internal paths and storage details
private. `getMetrics()` returns request, failure, and active-request totals.

The server records HTTP and SQL metrics through the OpenTelemetry Metrics
API. Configure a meter provider and exporter in your app. The instruments are:

| Instrument | Type | Meaning |
|---|---|---|
| `http.server.request.duration` | Histogram | Request time, method, scheme, and status |
| `http.server.active_requests` | UpDownCounter | Requests being handled |
| `iceberg.catalog.server.failed_requests` | Counter | Requests ending in a server error or early stop |
| `iceberg.catalog.sql.active_requests` | UpDownCounter | SQL requests running |
| `iceberg.catalog.sql.queued_requests` | UpDownCounter | SQL requests waiting |
| `iceberg.catalog.sql.queue_rejections` | Counter | Requests rejected because the SQL queue is full |

Configure OTLP or Prometheus export with the
[OpenTelemetry JavaScript exporter options](https://opentelemetry.io/docs/languages/js/exporters/).

On shutdown, the server stops accepting requests and waits up to 30 seconds
for active work. Set `shutdownTimeoutMs` to change the wait.
