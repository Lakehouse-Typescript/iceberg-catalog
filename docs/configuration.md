# CLI and configuration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Environment variables](#environment-variables) · [PostgreSQL and cloud storage](#postgresql-and-cloud-storage) · [Prometheus metrics](#prometheus-metrics) · [Docker Compose](#docker-compose) · [Multiple warehouses](#multiple-warehouses)

The CLI runs a SQLite-backed catalog by default. It listens on
`127.0.0.1:8181`, stores catalog records in `./catalog.sqlite`, and stores
table metadata and data files under `./warehouse`. It also accepts a
PostgreSQL connection URL and cloud warehouse locations.

Use Node.js 22.15 or later. Install the server and its client packages, then
start it with a local token and warehouse directory:

```sh
npm install iceberg-catalog iceberg-typescript iceberg-sql @opentelemetry/api
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
export ICEBERG_WAREHOUSE=./warehouse
npx iceberg-catalog serve
```

For a source checkout, see the [development guide](development.md).

The CLI accepts a bearer token or OIDC issuer and audience. REST and SQL
clients send their access token with each request. OIDC and custom
authentication use an `authorize` callback from `ICEBERG_CONFIG_MODULE`.
The `/health` readiness endpoint checks the request host and catalog
availability even for token-free requests.

The server allows ten failed authentication attempts per client address in a
rolling 60-second window. All credentials from that address share the limit.
The limit always uses the connection address, regardless of forwarded-IP headers.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `ICEBERG_BEARER_TOKEN` | required unless OIDC or a config module supplies auth | Static token accepted by the CLI |
| `ICEBERG_OIDC_ISSUER` | unset | OIDC issuer URL |
| `ICEBERG_OIDC_AUDIENCE` | unset | Audience checked on OIDC access tokens |
| `ICEBERG_DATABASE` | `./catalog.sqlite` | SQLite file or `postgres://` / `postgresql://` URL |
| `ICEBERG_SQLITE_BUSY_TIMEOUT_MS` | `5000` | Maximum time SQLite waits for a locked catalog database |
| `ICEBERG_POSTGRES_POOL_MAX` | `10` | Maximum PostgreSQL pool connections |
| `ICEBERG_POSTGRES_POOL_IDLE_TIMEOUT_MS` | `10000` | Time before an idle PostgreSQL connection is closed |
| `ICEBERG_POSTGRES_POOL_CONNECTION_TIMEOUT_MS` | `0` | Maximum wait for a PostgreSQL connection; `0` uses the driver default |
| `ICEBERG_WAREHOUSE` | `./warehouse` | Local path or `s3://`, `gs://`, `abfss://` storage root |
| `ICEBERG_WAREHOUSES` | unset | JSON map of warehouse names to storage roots |
| `ICEBERG_DEFAULT_WAREHOUSE` | first configured name | Default warehouse for config requests |
| `ICEBERG_ALLOW_CROSS_NAMESPACE_REGISTRATION` | `false` | Enables recovery and rename across namespaces on a single warehouse |
| `ICEBERG_CROSS_NAMESPACE_REGISTRATION_WAREHOUSES` | unset | Comma-separated warehouse names that enable cross-namespace recovery and rename |
| `ICEBERG_MAINTENANCE_WAREHOUSE` | unset | Warehouse selected by a CLI worker using `ICEBERG_WAREHOUSES` |
| `ICEBERG_CONFIG_MODULE` | unset | ESM module for custom authentication, catalog and management authorization, storage, vending, or metrics |
| `ICEBERG_HOST` | `127.0.0.1` | Listener host |
| `ICEBERG_PORT` | `8181` | Listener port; `0` selects an available port. `serve --port <port>` overrides this setting. |
| `ICEBERG_ALLOWED_HOSTS` | loopback host names | Comma-separated HTTP Host header allowlist |
| `ICEBERG_CATALOG_PREFIX` | unset | Prefix for catalog routes |
| `ICEBERG_MAX_REQUEST_BYTES` | 4 MiB | Maximum REST request body size |
| `ICEBERG_REQUEST_TIMEOUT_MS` | `120000` | Maximum REST request duration |
| `ICEBERG_REST_DEFAULT_PAGE_SIZE` | `100` | Default size for paginated REST lists |
| `ICEBERG_REST_MAX_PAGE_SIZE` | `1000` | Maximum size for paginated REST lists |
| `ICEBERG_SHUTDOWN_TIMEOUT_MS` | `30000` | Maximum wait for active requests at shutdown |
| `ICEBERG_MAX_VALIDATED_SNAPSHOTS` | `100000` | Maximum snapshot checks kept in memory |
| `ICEBERG_SQL_ENABLED` | `true` | Enables the SQL endpoint |
| `ICEBERG_SQL_WRITES` | `false` | Enables SQL mutations when `true` |
| `ICEBERG_SQL_MAX_REQUEST_BYTES` | REST limit or 1 MiB | Maximum SQL request body size |
| `ICEBERG_SQL_MAX_LENGTH` | `16384` UTF-16 code units | Maximum SQL statement length |
| `ICEBERG_SQL_TIMEOUT_MS` | `30000` | Maximum SQL request duration |
| `ICEBERG_SQL_MAX_CONCURRENT_REQUESTS` | `8` | Maximum concurrent SQL requests |
| `ICEBERG_SQL_MAX_QUEUED_REQUESTS` | `32` | Maximum queued SQL requests; `0` disables the queue |
| `ICEBERG_S3_ENDPOINT` | unset | S3-compatible endpoint, such as a MinIO URL |
| `ICEBERG_S3_PATH_STYLE` | endpoint-dependent | Use path-style S3 requests |
| `ICEBERG_R2_ACCOUNT_ID` | unset | Cloudflare R2 account for an S3 warehouse |
| `ICEBERG_R2_ENDPOINT` | unset | Custom R2-compatible S3 endpoint |
| `ICEBERG_R2_ACCESS_KEY_ID` | unset | R2 access key used as a fallback for standard AWS credentials |
| `ICEBERG_R2_SECRET_ACCESS_KEY` | unset | R2 secret key used as a fallback for standard AWS credentials |
| `ICEBERG_GCS_ACCESS_TOKEN` | unset | Google Cloud access token; otherwise Application Default Credentials are used |
| `ICEBERG_AZURE_SAS_TOKEN` | unset | Azure SAS token; otherwise `DefaultAzureCredential` is used |
| `ICEBERG_CREDENTIAL_VENDING` | `false` | Enables built-in S3, GCS, or Azure storage credentials |
| `ICEBERG_S3_CREDENTIAL_ROLE_ARN` | unset | AWS role assumed for S3 credential vending |
| `ICEBERG_METRICS_PORT` | unset | Enables a Prometheus scrape endpoint on this port |
| `ICEBERG_METRICS_HOST` | `127.0.0.1` | Prometheus endpoint bind address |

Set SQL switches to `true` or `false`. The CLI validates numeric settings at
startup. Set `ICEBERG_BEARER_TOKEN` to at least 32 random bytes. Configure one
authentication source: either `ICEBERG_BEARER_TOKEN`, or both OIDC variables.
For a public service, use HTTPS and configure
`ICEBERG_ALLOWED_HOSTS` with client-facing host names. See
[authentication and authorization](authorization.md) for access checks and
the [TypeScript server guide](server-api.md) for custom authentication.

The CLI maps `ICEBERG_SQL_MAX_LENGTH` to `limits.sql.query.maxSqlLength`.
The TypeScript server API groups resource settings under `limits.http`,
`limits.rest`, `limits.sql`, and `limits.metadata`. The CLI maps the HTTP,
REST pagination, SQL runtime, and metadata variables above into those groups.
Configure SQL engine query limits through `limits.sql.query` in TypeScript.
Set `limits.rest.maxTransactionTables` to choose the maximum table count in
one atomic transaction; it defaults to 100.

The CLI stores keyed REST and SQL mutation responses in the configured
SQLite or PostgreSQL catalog database for 30 minutes. Reuse the same UUIDv7
`Idempotency-Key` for a retry; each new write uses a new key. This keeps
retries coordinated across CLI restarts and instances that share the catalog
database.

Snapshot validation dependencies stay warm for five minutes on local and
remote storage. Repeated table loads during those windows reuse the validated
manifest versions.

## PostgreSQL and cloud storage

Set `ICEBERG_DATABASE` to a PostgreSQL URL to use PostgreSQL for catalog and
maintenance state. The CLI creates and closes its connection pool. Workers use
the same URL and warehouse settings as the server.

The CLI selects a storage adapter from the warehouse scheme. S3 uses the AWS
credential provider chain (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
`AWS_SESSION_TOKEN`, and `AWS_REGION` are supported). Set
`ICEBERG_S3_ENDPOINT` and `ICEBERG_S3_PATH_STYLE=true` for S3-compatible
services such as MinIO. `s3://` locations with `ICEBERG_R2_ACCOUNT_ID` use the
R2 adapter. `gs://` uses `ICEBERG_GCS_ACCESS_TOKEN` or Google Application
Default Credentials. `abfs://` and `abfss://` use `ICEBERG_AZURE_SAS_TOKEN` or
Azure `DefaultAzureCredential`.

Enable `ICEBERG_CREDENTIAL_VENDING=true` to return short-lived storage
credentials to supported clients. AWS S3 also requires
`ICEBERG_S3_CREDENTIAL_ROLE_ARN`; GCS and Azure use their configured identity
chains. The config module can provide a custom vendor for S3-compatible
services or organization-specific credentials.

`ICEBERG_CONFIG_MODULE` is an ESM file path resolved from the current working
directory. Its default export (or `configure` export) can be an extension
object or a factory that receives the environment, database URL, and
warehouses. The exported `IcebergCatalogCliExtension` type describes the
available hooks for FileIO, authentication, authorization, credential vending,
request signing, metrics, and cleanup.

## Prometheus metrics

Set `ICEBERG_METRICS_PORT` to start a Prometheus endpoint at
`http://<ICEBERG_METRICS_HOST>:<ICEBERG_METRICS_PORT>/metrics`. The default
host is `127.0.0.1`, so set `ICEBERG_METRICS_HOST=0.0.0.0` when a scraper runs
in another container. A custom `meterProvider` can be supplied through
`ICEBERG_CONFIG_MODULE`.

## Docker Compose

From a source checkout with `iceberg-catalog` and `iceberg-typescript` as
sibling directories, start the PostgreSQL, MinIO, catalog, and maintenance
worker services with:

```sh
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
docker compose -f iceberg-catalog/compose.yaml up --build
```

The example serves the catalog on port `8181`, MinIO's S3 API on `9000`, and
Prometheus metrics on `9090`. Published ports bind to `127.0.0.1` by default,
and containers on the Compose network can reach the catalog at
`http://catalog:8181`. Set `ICEBERG_COMPOSE_BIND_ADDRESS` before starting
Compose to publish the ports on another host address.

## Multiple warehouses

For named warehouses, replace `ICEBERG_WAREHOUSE` with `ICEBERG_WAREHOUSES`. They share a catalog database and use separate storage roots.
Each name becomes a catalog prefix:

```sh
ICEBERG_DATABASE=./catalog.sqlite \
ICEBERG_WAREHOUSES='{"analytics":"./warehouse/analytics","finance":"./warehouse/finance"}' \
ICEBERG_DEFAULT_WAREHOUSE=analytics \
ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)" \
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

Multi-warehouse servers can also create and manage warehouses through the
management API. Configure `authorizationManagement.authorize` to allow project
and warehouse actions, then create a project with `POST /management/v1/project`
and a warehouse with
`POST /management/v1/project/{project-id}/warehouse`. The returned warehouse
ID is available immediately as a REST prefix and can be selected with
`GET /v1/config?warehouse={warehouse-id}`. Each API-managed warehouse uses the
server's shared `FileIO`; its `credential-reference` is retained in registry
metadata. Set `allowedWarehouseRoots` on the multi-warehouse server options to
the storage roots available to registry-managed warehouses. An empty list is
the default and keeps storage access limited to configured warehouses.
