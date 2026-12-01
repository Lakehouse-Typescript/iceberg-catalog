# iceberg-catalog

Run an Apache Iceberg catalog and SQL service over HTTP.

An Iceberg catalog stores table names and points clients to table metadata.
Metadata describes a table; data files hold its rows. A warehouse stores both
types of files. This service connects the catalog and warehouse and provides:

- An Iceberg REST API to find and manage namespaces, tables, and views.
- A SQL API to query tables or, when enabled, change them.
- SQLite or PostgreSQL for the catalog database, plus local or custom storage.

SQLite is a simple choice for one server. PostgreSQL lets multiple server
instances share catalog data.

The service uses `iceberg-typescript` for catalog and storage access and
`iceberg-sql` to run SQL. Each table has its own storage root: a folder or
object-storage prefix inside its namespace and warehouse. By default, this is
a `table-<name>` folder.

## Contents

- [Run locally](#run-locally)
- [Configure one or more warehouses](#environment-settings)
- [Use the REST API](#rest-api)
- [OpenTelemetry metrics](#opentelemetry-metrics)
- [Role, grant, and audit management](#role-grant-and-audit-management)
- [Manage scheduled maintenance](#maintenance-management)
- [Advanced REST features](#advanced-rest-features)
  - [Plan large scans](#plan-large-scans)
  - [Give clients temporary storage credentials](#give-clients-temporary-storage-credentials)
  - [Sign storage requests](#sign-storage-requests)
  - [Enrich table responses](#enrich-table-responses)
  - [Retry REST changes safely](#retry-rest-changes-safely)
- [Java REST compatibility](#java-rest-compatibility)
- [Connect with a TypeScript client](#connect-with-a-typescript-client)
- [Use SQL over HTTP](#sql-over-http)
- [Build a server in TypeScript](#build-a-server-in-typescript)
- [Architecture](ARCHITECTURE.md)
- [Security](SECURITY.md)
- [Changelog](CHANGELOG.md)
- [Development](#development)

## Run locally

Use Node.js 22.15 or later. This source checkout loads `iceberg-typescript`
and `iceberg-sql` from local folders. If you cloned only `iceberg-catalog`,
place the `iceberg-typescript`, `iceberg-sql`, and `iceberg-catalog` folders
next to each other. Then run these commands from the catalog folder:

```sh
npm install
npm run build
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
export ICEBERG_WAREHOUSE=./warehouse
npm start
```

The CLI listens on `127.0.0.1:8181`. This example uses SQLite: the catalog
index is in `./catalog.sqlite`, and table files are in `./warehouse`. REST
and SQL clients send the bearer token with each request. For PostgreSQL, use
`createPostgreSQLCatalogServer()` from the TypeScript API.

Check that the server is ready by requesting its configuration:

```sh
curl http://127.0.0.1:8181/v1/config \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN"
```

`/health` is a readiness endpoint. It checks the request host and catalog
availability, then caches probe results briefly. It does not require a bearer
token.

## Environment settings

| Variable | Default | Purpose |
| --- | --- | --- |
| `ICEBERG_BEARER_TOKEN` | required | Token accepted by the CLI |
| `ICEBERG_DATABASE` | `./catalog.sqlite` | SQLite catalog file |
| `ICEBERG_WAREHOUSE` | `./warehouse` | Table metadata and file root |
| `ICEBERG_WAREHOUSES` | unset | JSON object mapping warehouse names to file roots |
| `ICEBERG_DEFAULT_WAREHOUSE` | first configured name | Warehouse returned for config requests when the selector is omitted |
| `ICEBERG_HOST` | `127.0.0.1` | Listener host |
| `ICEBERG_PORT` | `8181` | Listener port (`0` selects an available port) |
| `ICEBERG_ALLOWED_HOSTS` | loopback host names | Allowed host names in the HTTP Host header, separated by commas |
| `ICEBERG_CATALOG_PREFIX` | unset | Catalog route prefix |
| `ICEBERG_MAX_REQUEST_BYTES` | 4 MiB | Maximum REST request body size |
| `ICEBERG_REQUEST_TIMEOUT_MS` | `120000` | Maximum REST request duration |
| `ICEBERG_SHUTDOWN_TIMEOUT_MS` | `30000` | Maximum wait for active requests during shutdown |
| `ICEBERG_MAX_VALIDATED_SNAPSHOTS` | `100000` | Maximum snapshot checks kept in memory |
| `ICEBERG_SQL_ENABLED` | `true` | Enables the SQL endpoint |
| `ICEBERG_SQL_WRITES` | `false` | Enables SQL mutations when set to `true` |
| `ICEBERG_SQL_MAX_REQUEST_BYTES` | REST limit or 1 MiB | Maximum SQL request body size |
| `ICEBERG_SQL_TIMEOUT_MS` | `30000` | Maximum SQL request duration |
| `ICEBERG_SQL_MAX_CONCURRENT_REQUESTS` | `8` | Maximum concurrent SQL requests |
| `ICEBERG_SQL_MAX_QUEUED_REQUESTS` | `32` | Maximum SQL requests waiting for an active slot; `0` sets the queue size to zero |

Set the SQL switches to `true` or `false`. The CLI checks numeric settings
when it starts. For a public service, use HTTPS, set `ICEBERG_ALLOWED_HOSTS`
to the host names clients use, and choose a long, random bearer token.

Set `ICEBERG_WAREHOUSES` instead of `ICEBERG_WAREHOUSE` to configure named
SQLite warehouses. They share the catalog database and use separate storage
roots. The CLI uses each warehouse name as its catalog prefix:

```sh
ICEBERG_DATABASE=./catalog.sqlite \
ICEBERG_WAREHOUSES='{"analytics":"./warehouse/analytics","finance":"./warehouse/finance"}' \
ICEBERG_DEFAULT_WAREHOUSE=analytics \
ICEBERG_BEARER_TOKEN=local-token \
npm start
```

Choose a warehouse with `GET /v1/config?warehouse=analytics`. The response
sets `analytics` as the REST prefix, so later catalog requests use
`/v1/analytics/...`. Omit the warehouse selector to use the configured
default. In `RestCatalog.connect()`, pass `warehouse: 'analytics'`.

For one warehouse, set `ICEBERG_CATALOG_PREFIX` to add a path such as
`/v1/analytics/...` to REST and SQL requests. `GET /v1/config` always stays at
`/v1/config`.

Applications can use `createSQLiteMultiWarehouseServer()` or
`createPostgreSQLMultiWarehouseServer()` for the same routing. PostgreSQL
warehouses share the supplied connection pool. Each warehouse keeps its own
catalog name and storage root.

## REST API

An Iceberg client first calls `GET /v1/config` to learn which features the
server supports. The REST API can create, list, load, update, and delete
namespaces and tables. It can also register, unregister, and rename tables.
Backends that support views can also create and manage views. Some backends can
list and load function metadata. The config route stays at `/v1/config`; a
catalog prefix such as `analytics` is used for later REST and SQL requests:
`/v1/analytics/...`.

For example, create a namespace with one REST request:

```sh
curl http://127.0.0.1:8181/v1/namespaces \
  -X POST \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"namespace":["analytics"]}'
```

A namespace groups related tables, like a folder. A snapshot is a saved
version of a table.

By default, a list request returns all results. To use pages, include an empty
`pageToken` for the first request and set `pageSize` to the maximum number of
results per page. If you omit `pageSize`, each page contains up to 100 results.
The maximum page size is 1,000 results. Use the returned `next-page-token` to
request the next page. Each token belongs to one listing and namespace. The
server accepts both camelCase names such as `pageToken` and hyphenated names
such as `page-token`.

SQLite and PostgreSQL use the catalog database to serve pages of namespaces,
tables, views, and functions. A custom backend can serve pages from its own
storage by implementing `listNamespacesPage`, `listTablesPage`,
`listViewsPage`, or `listFunctionsPage`.

When a backend supports views, clients can list, create, load, check, update,
register, rename, and delete views. The server keeps view metadata and files
inside the configured warehouse and namespace locations. The authorization
callback receives view resources and the same `read` and `write` actions used
for tables. A custom backend enables these routes by implementing
`CatalogViewBackend` and the indexed `listTableLocations` lookup.

Backends with function support let clients list and load function metadata.
These endpoints are read-only. A load response includes every definition and
overload for the function. The server checks read access for each function.
A custom backend enables these endpoints by implementing both methods in
`CatalogFunctionBackend`.

Set `reportMetrics` to receive scan and commit reports from Iceberg REST
clients. The server checks the report format, table existence, and read
permission before it calls your callback. The callback receives the table
identifier, report, request, and cancellation signal. Use it to send reports
to your monitoring or storage system.

## OpenTelemetry metrics

The server records HTTP and SQL metrics through the OpenTelemetry Metrics API.
Configure the meter provider and exporter in your app. The server records:

| Instrument | Type | Meaning |
|---|---|---|
| `http.server.request.duration` | Histogram | Time for each request, with method, scheme, and status |
| `http.server.active_requests` | UpDownCounter | Number of requests being handled |
| `iceberg.catalog.server.failed_requests` | Counter | Requests that end with a server error or stop early |
| `iceberg.catalog.sql.active_requests` | UpDownCounter | SQL requests running now |
| `iceberg.catalog.sql.queued_requests` | UpDownCounter | SQL requests waiting to run |
| `iceberg.catalog.sql.queue_rejections` | Counter | Requests rejected because the SQL queue is full |

Configure OTLP or Prometheus export with the
[OpenTelemetry JavaScript exporter options](https://opentelemetry.io/docs/languages/js/exporters/).

## Role, grant, and audit management

SQLite and PostgreSQL server factories provide persistent role, grant, and
authorization audit endpoints. The stores use the configured catalog database
or connection pool. These endpoints are enabled by default. Set
`authorizationManagement: false` to disable them. Role and grant routes use
`/management/v1/catalog/{catalog-name}`. The default catalog name is
`iceberg`; a named warehouse uses its configured catalog name. Set
`authorizationManagement.authorize` for action-level checks such as
`role.create`, `grant.apply`, or `audit.list`.

The existing `authorize` callback controls catalog-level access: reads require
`read` and changes require `write`. Audit events record decisions for these
management routes. By default, the audit log uses the authenticated subject as
the principal ID. Provide `authorizationManagement.resolveAuditPrincipal` to
choose another stable ID.

These routes store roles, bindings, and grants. A catalog role is a named
group you can bind to an identity-provider role and assign permissions to.
Your `authorize` callback still decides access to REST and SQL resources. To
use these grants for access decisions, configure the same `grantStore` for the
management routes and your `authorize` callback.

Create a catalog role and bind an identity-provider role ID:

```sh
curl http://127.0.0.1:8181/management/v1/catalog/iceberg/roles \
  -X POST \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"role-id":"analytics_readers","properties":{"team":"analytics"}}'

curl http://127.0.0.1:8181/management/v1/catalog/iceberg/roles/analytics_readers/bindings \
  -X POST \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"identity-role-id":"group-8d14"}'
```

Apply a grant batch to the catalog role:

```sh
curl http://127.0.0.1:8181/management/v1/catalog/iceberg/grants \
  -X POST \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"writes":[{"subject":{"type":"catalog-role","id":"analytics_readers"},"resource":{"type":"namespace","namespace":["analytics"]},"action":"table.read"}],"deletes":[]}'
```

One batch can include up to 100 grant writes and deletes. The server applies
the whole batch as one change. You can also list roles, bindings, and grants
with `GET` requests to their collection routes.

Request `GET /management/v1/audit-events?catalogId=iceberg&pageSize=100` to
list authorization audit events. Filter with `principalId`, `action`, or
`outcome`, then continue with the returned `next-page-token`. These events
describe management authorization decisions.

## Maintenance management

The management API is separate from the Iceberg REST API. SQLite and
PostgreSQL store maintenance policies and task state in the catalog database.
The API path starts with `/management/v1/warehouse/{catalog-name}`. Built-in
catalogs use the name `iceberg` by default. If your app sets an authorization
callback, listing or resolving policies and viewing task statistics require
catalog `read` permission. Creating, changing, or deleting a policy requires
catalog `write` permission.

This example creates a warehouse policy for orphan-file cleanup:

```sh
curl http://127.0.0.1:8181/management/v1/warehouse/iceberg/maintenance-policies \
  -X PUT \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"type":"system.orphan-file-removal","scope":{"type":"warehouse"},"content":{"version":"1","enabled":true,"config":{"dry-run":true}}}'
```

The example sets `dry-run` to `true`, so the worker reports candidate files
and leaves storage unchanged.

You can set policies for a warehouse, namespace, or table. When several
policies apply, the most specific policy overrides the settings it defines.
The API lists policies with `GET /maintenance-policies` and deletes one with
`DELETE /maintenance-policies`. A delete request includes the policy `type`
and `scope` in its JSON body. Resolve the policy for a resource with
`POST /maintenance-policies/resolve`. Policy lists accept `pageSize` and
`pageToken`. `GET /tasks/stats` shows task counts by type.
The supported actions are:

- `system.snapshot-expiry`: remove old snapshots using the table retention
  settings. Set `max-snapshot-age-ms` or `min-snapshots-to-keep` to choose
  which snapshots to keep. Set `cleanup-level` to `none`, `metadata-only`, or
  `all` to choose what cleanup includes.
- `system.orphan-file-removal`: find older storage files for review or
  cleanup. It waits seven days by default. Set `older-than-ms` to choose the
  minimum file age. Set `dry-run` to `false` to remove eligible files.
- `system.data-compaction`: rewrite data files to improve table layout.

Create an enabled policy before the worker schedules an action. Orphan-file
cleanup uses dry-run mode by default.

Set `interval-ms` to change how often an action runs. The default is one day,
and the shortest interval is one minute. Snapshot and orphan-file age settings
have a 24-hour minimum. Set `disable-min-age-check` to `true` to use a shorter
age. Cleanup follows the table's `gc.enabled` property. For data compaction,
set `min-input-files` or `max-files-to-rewrite` to control the work. Set
`target-file-size-bytes` to use a policy value instead of the table's target.

### Run the maintenance worker

Run the CLI worker in a separate process for a single SQLite warehouse. Give it
the same database and warehouse paths as the server. This worker uses the
default catalog name `iceberg` and does not need a bearer token:

```sh
ICEBERG_DATABASE=./catalog.sqlite ICEBERG_WAREHOUSE=./warehouse npm start -- worker
```

The worker reads queued tasks from the catalog database and processes them. It
stops cleanly on `SIGINT` or `SIGTERM`. For PostgreSQL, use
`runPostgreSQLCatalogMaintenanceWorker` with a connection pool and warehouse
path for the same database and storage as the server. For multiple warehouses,
start one TypeScript worker for each warehouse and use the same catalog name
and storage path as the server.

## Advanced REST features

### Plan large scans

The SQLite and PostgreSQL server factories advertise server-side scan
planning by default. The server prepares a list of files for the client to
read. A custom backend can enable it with `scanPlanning: {}` when its tables
support file planning. Small plans return in the request.
Provide a shared `store` to return large plans in batches and let clients
check, cancel, or fetch parts of a plan:

```ts
const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  scanPlanning: {
    store: scanPlanStore,
    batchSize: 100,
    lifetimeMs: 30 * 60 * 1000,
  },
});
```

The app supplies the store. It must implement `IcebergRestScanPlanStore` from
`iceberg-typescript/server`. Share it across server instances that may handle
the same plan. The REST config response advertises scan planning and says that
incremental scans include the start snapshot by default. A TypeScript REST
client can set `planning: 'server'`, or choose automatically from the catalog
capabilities.

### Give clients temporary storage credentials

Set `loadStorageCredentials` to issue temporary credentials for table
storage. The callback receives the request, table identifier and metadata,
whether access is `read-only` or `read-write`, and an optional scan plan ID.
When a client sends `X-Iceberg-Access-Delegation: vended-credentials`, the
server returns temporary credentials with table responses and scan plans. It
also advertises and serves a credential refresh route. Use a provider helper
from `iceberg-typescript/server`:

```ts
import { createS3StorageCredentialVendor } from 'iceberg-typescript/server';

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  loadStorageCredentials: createS3StorageCredentialVendor({
    roleArn: process.env.ICEBERG_S3_ROLE_ARN!,
  }),
});
```

Provider helpers limit credentials to table storage locations. Your app owns
the provider and closes it when the server stops if it has a `close()` method.
To refresh credentials for a staged table before it is published, a custom
backend implements `loadStagedTableMetadata`.

### Sign storage requests

Set `signStorageRequest` to sign storage requests on behalf of table clients.
The server advertises the table `/sign` route and enables S3 remote signing in
the catalog defaults. The S3 helper checks that each request stays within the
table location:

```ts
import { createS3StorageRequestSigner } from 'iceberg-typescript/server';

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  signStorageRequest: createS3StorageRequestSigner({
    region: 'us-east-1',
    credentials: ({ identifier }) => credentialStore.forTable(identifier),
  }),
});
```

The signer callback receives the table and storage method. Grant `table.sign`
and `table.data.read` for `GET` and `HEAD` requests. Grant
`table.data.write` for other storage methods.

### Enrich table responses

Use `loadTableEnrichment` to add information such as settings, read
restrictions, or labels to a table response. The callback receives the request,
table identifier, metadata, and optional metadata location. The server
includes these values in the table ETag, so clients can detect when they
change. Return values that are safe to share with clients who can read the
table.

```ts
const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  loadTableEnrichment: async ({ identifier, metadata }) => ({
    labels: {
      'object-labels': { owner: ownerFor(identifier) },
    },
    config: { 'access-policy': 'restricted' },
    readRestrictions: await restrictionsFor(identifier, metadata),
  }),
});
```

### Retry REST changes safely

Use idempotency keys to make retries safe when a client does not know whether
a catalog change completed. Configure `idempotency: { store, keyLifetime,
scope }`. The server accepts UUIDv7 `Idempotency-Key` values and advertises the
key lifetime in `GET /v1/config`. The store saves a response for each key, so a
retry of the same request receives the saved response. Give each different
request a new key. A request match uses its method, path, query, content type,
and body. Successful responses and predictable client errors can be replayed;
the client can also retry timeouts and server errors. The server checks
authorization on every retry.

The app owns the store. It must return a new `Response` for each call. Share
the store across server instances that can receive the same retry. The default
key lifetime is `PT30M`.

### Keep table files inside the warehouse

When a table is created or its metadata properties change, a relative custom
write path uses the table location as its root. The server saves the resolved
path as a full URI. A table location must stay inside its namespace location
and the configured warehouse. By default, a table uses a `table-<name>` folder
inside its namespace location. You can update a namespace location while
keeping all its table roots inside the new location.

A request with `stage-create=true` prepares a table. A later commit with an
`assert-create` requirement publishes it as one atomic change.

### Check and update REST resources

REST requests use JSON with `content-type: application/json`. Error responses
use Iceberg names such as `NoSuchTableException` and
`CommitFailedException`. A 401 response includes a `WWW-Authenticate` header.

The config response lists `HEAD` routes that clients can use to check whether
a namespace, table, or view exists. Table responses include an ETag. When a
client sends a matching `If-None-Match` value, the server returns status `304`
so the client can use its cached table metadata.

Table reads accept `snapshots=all` or `snapshots=refs`. The default is `all`.
The `refs` option returns snapshots used by table references and the current
snapshot. Backends that support atomic changes to several tables advertise
`POST /v1/{prefix}/transactions/commit`.

Renaming a table keeps its storage location. To create a new table with the old
name, give it a different storage location. The server keeps table roots
separate.

Backends with table unregistration support advertise
`POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister`. This
removes the table name from the catalog and returns its metadata and location.
The table metadata and data files stay in storage.

## Java REST compatibility

The CI workflow checks the catalog and view APIs with Apache Iceberg's REST
Compatibility Kit (RCK). It uses Java Iceberg 1.11.0 and 1.12.0, the SQLite
catalog, and a local file warehouse. The RCK uses the same bearer token as the
CLI.

To run the suite locally, install dependencies and build this package as shown
in [Run locally](#run-locally). Start the CLI in one terminal with:

```sh
ICEBERG_BEARER_TOKEN=rck-token \
ICEBERG_DATABASE=/tmp/iceberg-rck-catalog.sqlite \
ICEBERG_WAREHOUSE=/tmp/iceberg-rck-warehouse \
npm start
```

From an Apache Iceberg 1.11.0 or 1.12.0 checkout with JDK 17, run:

```sh
CATALOG_URI=http://127.0.0.1:8181 \
CATALOG_WAREHOUSE=file:///tmp/iceberg-rck-warehouse \
CATALOG_REST_AUTH_TYPE=oauth2 \
CATALOG_TOKEN=rck-token \
./gradlew :iceberg-open-api:test --tests RESTCompatibilityKitSuite \
  -Drck.local=false \
  -Drck.requires-namespace-create=true \
  -Drck.supports-serverside-retry=false \
  --no-daemon
```

## Connect with a TypeScript client

Install `iceberg-typescript` in the client app with
`npm install iceberg-typescript`, then use `RestCatalog` to connect. For
local development, set `allowLocalFileIO: true` when the client and server can
access the same files:

```ts
import { RestCatalog } from 'iceberg-typescript';

const catalog = await RestCatalog.connect('http://127.0.0.1:8181', {
  token: process.env.ICEBERG_BEARER_TOKEN!,
  allowLocalFileIO: true,
});
```

The client can find namespaces, tables, and views through the REST API. For a
remote warehouse, configure the matching storage adapter: `s3`, `gcs`,
`azure`, or a custom `fileIO` callback. SQL queries can read metadata tables
such as `events.snapshots`.

## SQL over HTTP

Send SQL to `POST /v1/sql`. If the catalog has a prefix, use
`POST /v1/{prefix}/sql`. The JSON request can include a query, namespace,
parameters, and a mode:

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

The default namespace is `default`. Set `ICEBERG_SQL_WRITES=true` to allow SQL
writes. The default setting is `false`.

Use a typed value for SQL data that needs more detail than standard JSON can
carry. For example, `$type: "bigint"` uses a decimal string, `$type: "date"`
uses an ISO date, and `$type: "binary"` uses base64. Timestamps include a
`withTimeZone` value. The `double` type preserves `NaN` and infinities.
Maps use typed key and value pairs in `entries`.

JSON responses contain `columns` and `rows`. To receive results as a stream,
set `accept: application/x-ndjson`. The server sends a `columns` frame, one
`row` frame per result, and a final `complete` frame. When an error occurs,
the server sends an `error` frame. Both response types preserve SQL values.

By default, a SQL request can run for 30 seconds. The server allows eight
requests to run at once and queues up to 32 more. It limits results to 10,000
rows, scans to one million rows, and working memory to 64 MiB. The TypeScript
API can change these limits.

## Build a server in TypeScript

### Verify OIDC bearer tokens

Use this helper when your identity provider issues JSON Web Token (JWT)
bearer tokens through OpenID Connect (OIDC). Create the authenticator once
when the app starts. It reads the provider's discovery document, then checks
the token signature, issuer, audience, and expiration. It copies the subject to
`principal.subject`. Your `authorize` callback can also read verified claims
from `principal.claims`:

```ts
import {
  createOidcJwtAuthenticator,
  createSQLiteCatalogServer,
} from 'iceberg-catalog';

const authenticate = await createOidcJwtAuthenticator({
  issuer: process.env.ICEBERG_OIDC_ISSUER!,
  audience: process.env.ICEBERG_OIDC_AUDIENCE!,
  claimMapping: {
    email: 'email',
    tenant: 'tenant_id',
  },
});

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  authorize: (principal, action) => {
    const permissions = principal.claims?.['catalog_permissions'];
    return Array.isArray(permissions) && permissions.includes(action);
  },
});
```

Use HTTPS for the provider and key URLs. Loopback HTTP URLs work for local
development. Set `algorithms` if your provider needs a shorter list of allowed
signature algorithms. `claimMapping` copies selected string claims into
`principal.attributes`. The full verified token payload stays in
`principal.claims`, including arrays such as groups. Use `authorize` to
decide which verified groups, roles, or tenants can access each resource. This
example expects `catalog_permissions` to contain `read` or `write`.

### Use a fixed bearer token

For a server with one shared token, create an authenticator with
`bearerToken()`:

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

Authentication checks who sent a request. Set the `authorize` callback to
choose which catalog and SQL resources each authenticated client can access.
When the callback is omitted, all authenticated clients share access to those
resources.

`createPostgreSQLCatalogServer()` uses a PostgreSQL connection pool and shares
catalog metadata between server instances. Your app opens and closes the pool.
Both server factories accept a `WritableFileIO` adapter for local or remote
storage.

The server checks a table's metadata and referenced files before it returns
the table or uses it for SQL. The in-memory cache keeps up to 100,000 snapshot
checks by default. SQLite and PostgreSQL can save up to 1,000,000 checks in the
catalog database. Storage adapters can provide file versions for these checks;
otherwise, the server uses bounded file hashes. A cache miss still runs the
full validation. Set `maxValidatedSnapshots` or
`ICEBERG_MAX_VALIDATED_SNAPSHOTS` to raise the snapshot limit.

### Add a custom catalog backend

`createIcebergServer()` accepts a custom REST backend and an
`IcebergLocalCatalog` SQL adapter. Custom SQL tables provide complete Iceberg
metadata so the server can check their snapshot files. The optional
`authorize` callback receives `read` or `write` and the catalog, namespace,
table, or SQL resource. For SQL, the server checks access to each namespace and
table used by the statement.

To publish tables, a custom REST backend implements
`listTableLocations({ overlappingLocation })`. The server uses this lookup to
check for table locations that may overlap.

To support `purgeRequested=true`, a custom REST backend implements
`purgeTableScoped(identifier, tableLocation, { signal })` and limits file
reads and deletes to the table location. The built-in adapters check the full
purge plan and each delete. A custom backend can pass a `snapshotValidationCache`
store to `createIcebergServer()` to save validation checks with catalog data.

### Stop the server

On shutdown, the server stops accepting requests and waits for active work for
up to 30 seconds. Set `shutdownTimeoutMs` to change this period.

The server logs each request ID, path, status, and duration. Detailed errors
stay in the server logs; API responses keep internal paths and storage details
private. `getMetrics()` returns request, failure, and active-request totals.

## Development

With the sibling repositories in place, install dependencies, build the
catalog, and run its regression suite:

```sh
npm install
npm run build
npm test
```

Licensed under the Apache License 2.0.
