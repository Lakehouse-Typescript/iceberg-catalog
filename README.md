# iceberg-catalog

Run an Apache Iceberg REST catalog and an HTTP SQL service from TypeScript.
The server combines the catalogs in `iceberg-typescript` with the SQL engine
in `iceberg-sql`.

The package includes SQLite and PostgreSQL catalog adapters, a `FileIO`
extension point for warehouse storage, bearer authentication, and
resource-aware authorization. Table metadata, snapshots, and table files stay
inside the configured warehouse, with distinct table roots.

## Run locally

Use Node.js 22.15 or later. From the repository, install dependencies and
build the package:

```sh
npm install
npm run build
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
export ICEBERG_WAREHOUSE=./warehouse
npm start
```

The CLI listens on `127.0.0.1:8181`, stores catalog metadata in
`./catalog.sqlite`, and stores table files in `./warehouse`. Every catalog and
SQL request uses the configured bearer token. The `/health` endpoint provides
a host-checked liveness response.

## Environment settings

| Variable | Default | Purpose |
| --- | --- | --- |
| `ICEBERG_BEARER_TOKEN` | required | Token accepted by the CLI |
| `ICEBERG_DATABASE` | `./catalog.sqlite` | SQLite catalog file |
| `ICEBERG_WAREHOUSE` | `./warehouse` | Table metadata and file root |
| `ICEBERG_HOST` | `127.0.0.1` | Listener host |
| `ICEBERG_PORT` | `8181` | Listener port (`0` selects an available port) |
| `ICEBERG_ALLOWED_HOSTS` | loopback host names | Comma-separated HTTP Host allowlist |
| `ICEBERG_CATALOG_PREFIX` | unset | Catalog route prefix |
| `ICEBERG_MAX_REQUEST_BYTES` | REST: 4 MiB | REST request body limit |
| `ICEBERG_SQL_ENABLED` | `true` | Enables the SQL endpoint |
| `ICEBERG_SQL_WRITES` | `false` | Enables SQL mutations when set to `true` |
| `ICEBERG_SQL_MAX_REQUEST_BYTES` | inherited or 1 MiB | SQL request body limit |
| `ICEBERG_SQL_TIMEOUT_MS` | `30000` | Maximum SQL request duration |
| `ICEBERG_SQL_MAX_CONCURRENT_REQUESTS` | `8` | Maximum concurrent SQL requests |

The CLI accepts `true` or `false` for the SQL switches and validates its numeric
settings before starting. A public listener should use a deliberate
`ICEBERG_ALLOWED_HOSTS` value and a high-entropy token.

## REST API

Iceberg clients discover the service through `GET /v1/config`. The service
implements namespace, table, registration, rename, and metadata commit routes.
With a prefix such as `analytics`, the catalog routes use
`/v1/analytics/...`; config continues at `/v1/config`.

List operations return every result when both `pageToken` and `pageSize` are
omitted. Supplying `pageSize` returns the first page even when the initial
request has no token. Clients continue with the returned `next-page-token`;
each token is scoped to its namespace and listing. The server accepts the
camelCase parameters used by Iceberg clients and the hyphenated aliases used by
older clients.

The REST endpoints accept JSON requests with `content-type: application/json`.
The server returns Iceberg exception names such as `NoSuchTableException` and
`CommitFailedException` and includes a `WWW-Authenticate` header on 401
responses.

## SQL over HTTP

The SQL endpoint is `POST /v1/sql`, or `POST /v1/{prefix}/sql` when a catalog
prefix is configured. Send a JSON object with a query, an optional namespace,
optional positional parameters, and an optional mode:

```sh
curl http://127.0.0.1:8181/v1/sql \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"query":"SELECT * FROM events WHERE event_date = $1","parameters":[{"$type":"date","value":"2026-11-30"}]}'
```

The request fields are:

| Field | Meaning |
| --- | --- |
| `query` | SQL statement text |
| `namespace` | Namespace path as an array of strings; defaults to `default` |
| `mode` | `query` for reads or `execute` for mutations |
| `parameters` | Positional values bound to `$1`, `$2`, and later placeholders |

Typed JSON values preserve SQL types across HTTP: `$type: "bigint"` uses a
decimal string, `$type: "date"` uses an ISO date, `$type: "timestamp"` uses an
ISO timestamp and `withTimeZone`, `$type: "binary"` uses base64, `$type:
"double"` preserves `NaN` and infinities, and `$type: "map"` carries typed key
and value pairs in `entries`.

JSON responses contain `columns` and `rows`. Set
`accept: application/x-ndjson` to stream frames: `columns`, one `row` frame per
result, then `complete`; an execution error appears in an `error` frame. Both
formats preserve typed values. SQL requests have a 30-second default duration,
eight concurrent request slots, a 10,000-row result cap, a one-million-row scan
cap, and a 64 MiB working-memory cap. The TypeScript API can tune those limits.

## TypeScript API

```ts
import { bearerToken, createSQLiteCatalogServer } from 'iceberg-catalog';

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate: bearerToken(process.env.ICEBERG_BEARER_TOKEN!),
  allowedHosts: ['localhost', '127.0.0.1', '::1'],
});

await server.listen(8181, '127.0.0.1');
console.log(server.getMetrics());
```

`createPostgreSQLCatalogServer()` uses a PostgreSQL pool and shares metadata
between server instances. The caller owns that pool lifecycle. Both server
factories accept a `WritableFileIO` adapter for local or remote warehouse
storage.

`createIcebergServer()` accepts a custom REST backend and an `IcebergLocalCatalog`
SQL adapter. Custom SQL tables expose their complete Iceberg metadata so the
server can validate every referenced snapshot file. The optional `authorize`
callback receives `read` or `write` together with the catalog, namespace,
table, or SQL resource. SQL authorization runs for the SQL request and for each
namespace or table the statement touches.

The server emits structured request logs with request IDs, paths, statuses, and
durations. It logs detailed server-side errors while responses keep internal
paths and storage messages private. `getMetrics()` returns request totals,
failed request totals, and active request counts.

## Development

The development dependencies use the adjacent `iceberg-typescript` and
`iceberg-sql` source checkouts. Install dependencies, build, and run the
regression suite with:

```sh
npm install
npm run build
npm test
```

Licensed under the Apache License 2.0.
