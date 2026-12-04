# SQL and TypeScript clients

The server lets TypeScript apps use the Iceberg REST API and lets HTTP clients
send SQL queries. This guide shows both ways to connect.

## Connect with a TypeScript client

Install `iceberg-typescript` in the client app and use `RestCatalog` to
connect. For local development, set `allowLocalFileIO: true` when the client
and server can access the same files:

```ts
import { RestCatalog } from 'iceberg-typescript';

const catalog = await RestCatalog.connect('http://127.0.0.1:8181', {
  token: process.env.ICEBERG_BEARER_TOKEN!,
  allowLocalFileIO: true,
});
```

The client can find namespaces, tables, and views through REST. For a remote
warehouse, configure the matching `s3`, `gcs`, or `azure` storage adapter, or
provide a custom `fileIO` callback. SQL can query metadata tables such as
`events.snapshots`.

## Send SQL over HTTP

Send SQL to `POST /v1/sql`. With a catalog prefix, use
`POST /v1/{prefix}/sql`.

```sh
curl http://127.0.0.1:8181/v1/sql \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"query":"SELECT * FROM events WHERE event_date = $1","parameters":[{"$type":"date","value":"2026-11-30"}]}'
```

The JSON request can include:

| Field | Meaning |
| --- | --- |
| `query` | SQL statement text |
| `namespace` | Namespace path array; defaults to `default` |
| `mode` | `query` for reads or `execute` for mutations |
| `parameters` | Positional values bound to `$1`, `$2`, and later placeholders |

SQL writes are disabled by default. Set `ICEBERG_SQL_WRITES=true` to allow
mutations. See [CLI configuration](configuration.md) and the
[server API guide](server-api.md) to configure SQL limits.

To retry a write safely after a lost response, send the same UUIDv7
`Idempotency-Key` header with each attempt. When the server has an
idempotency store, the retry returns the first answer instead of writing
again. See [Retry REST changes safely](advanced-rest.md#retry-rest-changes-safely).

When a server has soft deletion enabled, `DROP TABLE` keeps table files for
the configured retention period. `DROP TABLE ... PURGE` uses the catalog's
scoped purge path. `CREATE TABLE` and `CREATE TABLE AS SELECT` check their
storage locations against retained deleted tables before publishing.

Use typed values when standard JSON cannot represent a SQL value. `bigint`
uses a decimal string, `date` uses an ISO date, and `binary` uses base64.
Timestamps include a `withTimeZone` value. The `double` type preserves `NaN`
and infinities. Maps use typed key and value pairs in `entries`.

JSON responses contain `columns` and `rows`. Set
`accept: application/x-ndjson` to stream a `columns` frame, one `row` frame
per result, and a final `complete` frame. Errors are sent as an `error`
frame. Both response types preserve SQL values.

By default, SQL requests can run for 30 seconds. The server runs up to eight
requests at once. A multi-warehouse server shares this limit across its
warehouses; the lowest configured `maxConcurrentRequests` value sets the
shared cap. Each warehouse queues up to 32 requests by default. The server
limits results to 10,000 rows, scans
to one million rows, and working memory to 64 MiB. The TypeScript API can
change these with `limits.sql.query`; request size, time, concurrency, and
queue limits are grouped under `limits.sql`.
