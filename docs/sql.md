# SQL and TypeScript clients

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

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

Append and overwrite responses report `rowsWritten` as a tagged bigint.
Delete, update, and merge responses report `rowsAffected` when the provider
reports an exact count.

### Register an existing Iceberg table

Use the `register_table` procedure to add an existing metadata file to the
catalog. The destination namespace is the request's `namespace` value:

```sql
CALL iceberg.system.register_table(
  table => 'orders', metadata_file => $1);
```

Send the call with `mode: "execute"` and pass the metadata file location as
the first parameter. The result may include `metadataLocation` and returns
`current_snapshot_id`, `total_records_count`, and `total_data_files_count` as
nullable bigint values. HTTP responses use the bigint encoding described
below. For a catalog move, call `unregisterTable()` on the source
`iceberg-typescript` catalog, then pass its returned `metadataLocation` to
this procedure.

To retry a write safely after a lost response, send the same UUIDv7
`Idempotency-Key` header with each attempt. When the server has an
idempotency store, the retry returns the original response. The write takes effect
once. The `iceberg-catalog` CLI stores these responses in its catalog
database for 30 minutes. See
[Retry REST changes safely](advanced-rest.md#retry-rest-changes-safely).

When a server has soft deletion enabled, `DROP TABLE` keeps table files for
the configured retention period. `DROP TABLE ... PURGE` uses the catalog's
scoped purge path. `CREATE TABLE` and `CREATE TABLE AS SELECT` check their
storage locations against retained deleted tables before publishing.

### SQL value encodings

SQL `parameters` use JSON values. `null`, booleans, finite numbers, and strings
keep their JSON types. Arrays represent lists, and plain objects represent
structs. Values can be nested. Use `$type` tags for values that need an
explicit representation; variants use the `kind` form shown.

| Value | Fields and constraints |
| --- | --- |
| `bigint` | `$type: "bigint"`; `value` is decimal text in the signed 64-bit range. |
| `binary` | `$type: "binary"`; `base64` contains the bytes. |
| `date` | `$type: "date"`; `value` is an ISO date string. |
| `decimal` | `$type: "decimal"`; `value` is decimal text with precision and scale up to 38. |
| Special `double` | `$type: "double"`; `value` is `NaN`, `Infinity`, `-Infinity`, or `-0`. Finite values use JSON numbers. |
| `map` | `$type: "map"`; `entries` is an array of two-element key/value arrays. Each nested key and value uses these forms. |
| `record` | `$type: "record"`; `entries` is an array of string/value pairs. Use this form when a record has a `$type` field; other records use ordinary JSON objects. |
| `time` | `$type: "time"`; `microseconds` is a decimal string from `0` through `86399999999`, measured since midnight. |
| `timestamp` | `$type: "timestamp"`; `value` is an ISO timestamp string and `withTimeZone` is a boolean. |
| `variant` | `kind: "variant"`; `metadata` and `value` are binary values encoded with the `binary` form. |

For example, these values can appear together in a `parameters` array:

```json
[
  { "$type": "decimal", "value": "123.45" },
  { "$type": "time", "microseconds": "34200000000" },
  { "$type": "map", "entries": [["north", 1], ["south", 2]] },
  {
    "$type": "record",
    "entries": [["$type", "domain-value"], ["value", 1]]
  },
  {
    "kind": "variant",
    "metadata": { "$type": "binary", "base64": "AA==" },
    "value": { "$type": "binary", "base64": "AQ==" }
  }
]
```

Nested parameter values support up to 64 levels. Records and map entries can
contain any of the encodings above.

JSON responses contain `columns` and `rows`. Set
`accept: application/x-ndjson` to stream a `columns` frame, one `row` frame
per result, and a final `complete` frame. Errors are sent as an `error`
frame. Both response types preserve SQL values with recursive encodings.
Scalar tags above are used for `bigint`, `binary`, `date`, `decimal`, `time`,
`timestamp`, and special `double` values. Structured results use `kind`
objects:

| Result value | JSON form |
| --- | --- |
| `struct` | `kind: "struct"` with a `fields` object. |
| `list` | `kind: "list"` with an `elements` array. |
| `map` | `kind: "map"` with an `entries` array of key/value pairs. |
| `variant` | `kind: "variant"` with `metadata` and `value` binary values. |

Record results with a `$type` field use the `record` encoding above. Interval
results include `kind`, `type`, and `value`; calendar intervals use `months`,
`days`, and `microseconds`. File results include `kind`, `uri`, `offset`,
`size`, `content_type`, `checksum`, and `inline`. Nullable file fields use
JSON `null`; nested bigint and binary values use their scalar tags above.

SQL errors use the same fields as REST errors: `error.code` is the HTTP status,
`error.type` is the exception name, and `error.sqlCode` carries the SQL error
classification such as `LIMIT_EXCEEDED`.
If a write returns `COMMIT_STATE_UNKNOWN` with HTTP 500, check whether the
change was published before retrying.

By default, SQL requests can run for 30 seconds. The server runs up to eight
requests at once. A multi-warehouse server shares this limit across its
warehouses; the lowest configured `maxConcurrentRequests` value sets the
shared cap. Each warehouse queues up to 32 requests by default. The server
limits results to 10,000 rows, scans
to one million rows, and working memory to 64 MiB. The TypeScript API can
change these with `limits.sql.query`; request size, time, concurrency, and
queue limits are grouped under `limits.sql`.

### Concurrent inserts

A server queues ordinary `INSERT INTO` statements for the same table before
planning. It still applies the normal request deadline and admission limits.
This coordination is local to one catalog instance. Concurrent writers on other servers
can still conflict. After an ambiguous commit, the server leaves the retry
decision to the client. Reuse the idempotency key when retrying the request.
