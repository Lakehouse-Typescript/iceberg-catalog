# Build a TypeScript server

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Mount in an existing Node server](#mount-in-an-existing-node-server) · [Mount in a Fetch-based server](#mount-in-a-fetch-based-server) · [Server limits](#server-limits) · [Custom catalog backends](#custom-catalog-backends) · [Registry-managed warehouses](#registry-managed-warehouses) · [Snapshot validation](#snapshot-validation) · [Metrics and shutdown](#metrics-and-shutdown)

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
  limits: {
    http: { maxRequestBodyBytes: 4 * 1024 * 1024 },
    rest: { defaultPageSize: 100, maxPageSize: 1_000 },
    sql: {
      maxConcurrentRequests: 8,
      maxQueuedRequests: 32,
      query: { maxResultRows: 10_000 },
    },
    metadata: { maxValidatedSnapshots: 100_000 },
  },
});

await server.listen(8181, '127.0.0.1');
```

Set `allowCrossNamespaceRegistration: true` on a shared warehouse to enable
cross-namespace recovery and rename. A multi-warehouse server configures the
option per warehouse. Recovery requires read and write access to the source
namespace and write access to the destination namespace and table. Rename
requires write access to both namespaces and table identifiers. The catalog
keeps the approved storage location with the table across restarts.

## Mount in an existing Node server

The server exposes its Node request handler for applications that own the
HTTP listener:

```ts
const catalog = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  authorize,
});

app.use((request, response, next) => {
  void catalog.handler(request, response).catch(next);
});
```

In this setup, start and close the host application's listener. Call
`catalog.close()` during shutdown to drain requests and release catalog
resources.

## Mount in a Fetch-based server

`catalog.fetch()` accepts and returns standard Fetch API objects in a
Node-compatible runtime. It uses Node streams to preserve SQL response
streaming. For example, Hono's Node adapter can forward its raw request and
return the catalog response:

```ts
app.all('*', (context) => catalog.fetch(context.req.raw));
```

SQL response bodies remain streamed. Hosts that have a trusted peer address
can pass it as the second argument to keep failed-authentication limits scoped
per client:

```ts
catalog.fetch(request, { clientAddress: connection.remoteAddress });
```

See [authentication and authorization](authorization.md) for authenticator
and access callback examples.

## Server limits

Set `limits` by the layer that consumes each resource:

- `http`: `maxRequestBodyBytes` (4 MiB default) and `requestTimeoutMs`
  (120,000 ms default).
- `rest`: `defaultPageSize` (100) and `maxPageSize` (1,000) for paginated
  Iceberg REST lists, and `maxTransactionTables` (100) for atomic commits.
- `sql`: `maxRequestBodyBytes` (1 MiB default, or the HTTP body limit when
  set), `timeoutMs` (30,000 ms), `maxConcurrentRequests` (8),
  `maxQueuedRequests` (32), and `query` engine limits. Multi-warehouse servers
  share the lowest configured `maxConcurrentRequests` value across warehouses;
  each warehouse keeps its own request queue.
- `metadata`: `maxValidatedSnapshots` (100,000 in-memory validations).

The Iceberg REST protocol returns the full listing when `pageToken` is
omitted. When a client starts pagination with an empty `pageToken`, the server
uses `defaultPageSize` if `pageSize` is omitted and caps the requested size at
`maxPageSize`. Choose a `defaultPageSize` at or below `maxPageSize`.

For SQL, `query` accepts the `SqlLimits` fields from `iceberg-sql`, such as
`maxJoinComparisons`, `maxResultRows`, `maxScannedRows`, `maxSqlLength`,
`maxSqlTokens`, and `maxWorkingMemoryBytes`. The SQL engine validates these
fields and applies its limit semantics.
Use `maxJoinComparisons` with `iceberg-sql` 0.8.0 or later. Earlier versions
support the other limits listed above.
The catalog server allows up to 4,096 SQL tokens per statement by default;
set `limits.sql.query.maxSqlTokens` to choose a different limit.

SQL behavior options such as `enabled` and `writeEnabled` stay under `sql`;
resource bounds are configured under `limits`.

## Custom catalog backends

`createIcebergServer()` accepts a custom REST backend and an
`IcebergLocalCatalog` SQL adapter. Custom SQL tables provide full Iceberg
metadata so the server can check their snapshot files. The optional
`authorize` callback receives `read` or `write` and the catalog, namespace,
table, or SQL resource. For SQL, it checks access to each namespace and table
used by the statement.

The SQLite and PostgreSQL factories supply REST and SQL adapters automatically.
With a custom backend, set `scanPlanning: {}` and return scan-capable tables
from `catalog.loadTable()`. The same backend provides table metadata for
storage credential vending and request signing.

Set `supportsAtomicResourceGrantMutations: true` when the backend commits
resource changes and their grant changes in one transaction. When grants use a
separate authorization store, leave this capability unset and implement the
authorizer's grant mutation callbacks.

Custom location coordination hooks belong under `locking`:
`locking.catalogLocation` coordinates one storage location, and
`locking.catalogLocationSet` coordinates a set of locations.

When a deleted catalog entry records only the metadata location,
the server reads the metadata to recover the table location. Its `FileIO`
adapter must implement `size()` and `readRange()` for this lookup. The server
reads at most the reported size, up to 64 MiB, verifies the returned byte count,
then parses the metadata.

## Registry-managed warehouses

Set `allowedWarehouseRoots` on a multi-warehouse server to allow storage for
warehouses created through the management API or returned by a dynamic
warehouse resolver. Each registry-managed warehouse root must be contained in
one of these locations and must remain separate from configured warehouse
roots. The default empty list reserves storage access for configured
warehouses.

```ts
const server = await createSQLiteMultiWarehouseServer({
  database: './catalog.sqlite',
  warehouses: { primary: { warehouse: './warehouse' } },
  allowedWarehouseRoots: ['./managed-warehouses'],
  authenticate,
});
```

To publish tables, a custom REST backend implements
`listTableLocations({ overlappingLocation })`. The server uses this lookup
to check for locations that may overlap. A backend with `softDeleteTabular`
also provides `listDeletedTabularsPage` so publication respects retained
table locations. For a backend that can publish tables, the REST config
advertises registration when the backend implements `registerTable` and both
deletion methods, with soft deletion enabled. Set `softDelete: false` to use
purge-only table drops.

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
full validation. Set `limits.metadata.maxValidatedSnapshots` or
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
| `iceberg.catalog.metadata.validation.duration` | Histogram | Elapsed time per metadata validation request, including time waiting for shared in-flight validation |
| `iceberg.catalog.metadata.validation.cache_lookups` | Counter | In-memory metadata-cache lookups, with `result` set to `hit` or `miss` |

Metadata validation metrics use bounded `outcome` and `result` attributes and
omit catalog, warehouse, namespace, and table identifiers.

Configure OTLP or Prometheus export with the
[OpenTelemetry JavaScript exporter options](https://opentelemetry.io/docs/languages/js/exporters/).

On shutdown, the server stops accepting requests and waits up to 30 seconds
for active work. Set `shutdownTimeoutMs` to change the wait.
