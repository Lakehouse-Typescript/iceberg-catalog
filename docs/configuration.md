# CLI and configuration

The CLI runs a SQLite-backed catalog by default. It listens on
`127.0.0.1:8181`, stores catalog records in `./catalog.sqlite`, and stores
table metadata and data files under `./warehouse`.

Use Node.js 22.15 or later. In a source checkout, place `iceberg-typescript`,
`iceberg-sql`, and `iceberg-catalog` folders side by side. From the catalog
folder, install dependencies, build, and start the server:

```sh
npm install
npm run build
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
export ICEBERG_WAREHOUSE=./warehouse
npm start
```

The CLI requires a bearer token. REST and SQL clients send it with each
request. The `/health` readiness endpoint checks the request host and catalog
availability without requiring a token.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `ICEBERG_BEARER_TOKEN` | required | Token accepted by the CLI |
| `ICEBERG_DATABASE` | `./catalog.sqlite` | SQLite catalog file |
| `ICEBERG_WAREHOUSE` | `./warehouse` | Table metadata and file root |
| `ICEBERG_WAREHOUSES` | unset | JSON map of warehouse names to file roots |
| `ICEBERG_DEFAULT_WAREHOUSE` | first configured name | Default warehouse for config requests |
| `ICEBERG_HOST` | `127.0.0.1` | Listener host |
| `ICEBERG_PORT` | `8181` | Listener port; `0` selects an available port |
| `ICEBERG_ALLOWED_HOSTS` | loopback host names | Comma-separated HTTP Host header allowlist |
| `ICEBERG_CATALOG_PREFIX` | unset | Prefix for catalog routes |
| `ICEBERG_MAX_REQUEST_BYTES` | 4 MiB | Maximum REST request body size |
| `ICEBERG_REQUEST_TIMEOUT_MS` | `120000` | Maximum REST request duration |
| `ICEBERG_SHUTDOWN_TIMEOUT_MS` | `30000` | Maximum wait for active requests at shutdown |
| `ICEBERG_MAX_VALIDATED_SNAPSHOTS` | `100000` | Maximum snapshot checks kept in memory |
| `ICEBERG_SQL_ENABLED` | `true` | Enables the SQL endpoint |
| `ICEBERG_SQL_WRITES` | `false` | Enables SQL mutations when `true` |
| `ICEBERG_SQL_MAX_REQUEST_BYTES` | REST limit or 1 MiB | Maximum SQL request body size |
| `ICEBERG_SQL_TIMEOUT_MS` | `30000` | Maximum SQL request duration |
| `ICEBERG_SQL_MAX_CONCURRENT_REQUESTS` | `8` | Maximum concurrent SQL requests |
| `ICEBERG_SQL_MAX_QUEUED_REQUESTS` | `32` | Maximum queued SQL requests; `0` disables the queue |

Set SQL switches to `true` or `false`. The CLI validates numeric settings at
startup. For a public service, use HTTPS, configure `ICEBERG_ALLOWED_HOSTS`
with client-facing host names, and use a long random bearer token. See
[authentication and authorization](authorization.md) for TypeScript server
authentication and access checks.

## Multiple warehouses

Set `ICEBERG_WAREHOUSES` instead of `ICEBERG_WAREHOUSE` to configure named
SQLite warehouses. They share a catalog database and use separate storage
roots. Each name becomes a catalog prefix:

```sh
ICEBERG_DATABASE=./catalog.sqlite \
ICEBERG_WAREHOUSES='{"analytics":"./warehouse/analytics","finance":"./warehouse/finance"}' \
ICEBERG_DEFAULT_WAREHOUSE=analytics \
ICEBERG_BEARER_TOKEN=local-token \
npm start
```

Select a warehouse with `GET /v1/config?warehouse=analytics`. Later REST and
SQL requests use `/v1/analytics/...`. If the selector is omitted, the server
uses the configured default. In `RestCatalog.connect()`, pass
`warehouse: 'analytics'`.

For one warehouse, set `ICEBERG_CATALOG_PREFIX` to add a path such as
`/v1/analytics/...` to REST and SQL requests. `GET /v1/config` remains at
`/v1/config`.

Applications can use `createSQLiteMultiWarehouseServer()` or
`createPostgreSQLMultiWarehouseServer()` for the same routing. PostgreSQL
warehouses share the supplied connection pool; each warehouse keeps its own
catalog name and storage root. See the [TypeScript server guide](server-api.md).
