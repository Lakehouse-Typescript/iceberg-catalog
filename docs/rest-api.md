# REST API

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Listing and loading resources](#listing-and-loading-resources) · [Resource checks and errors](#resource-checks-and-errors) · [Committing changes](#committing-changes) · [Table locations](#table-locations) · [Recover deleted tables and views](#recover-deleted-tables-and-views)

Iceberg clients call `GET /v1/config` first to learn which server features are
available. The REST API can create, list, load, update, and delete namespaces
and tables. Backends can also support table registration, unregistration,
renames, views, and function metadata. A catalog prefix such as `analytics`
applies to later REST and SQL requests as `/v1/analytics/...`; the config
route stays at `/v1/config`.

New namespaces, tables, and views support up to 8,192 bytes per URL-encoded
identifier, including the namespace and separators. Registration and rename
destinations use the same limit.

For example, create a namespace:

```sh
curl http://127.0.0.1:8181/v1/namespaces \
  -X POST \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"namespace":["analytics"]}'
```

## Listing and loading resources

List requests return all results by default. To paginate, send an empty
`pageToken` on the first request and set `pageSize`. Omit
`pageToken` for the complete listing. The default page size is
100 and the maximum is 1,000. Continue with the returned `next-page-token`.
Tokens belong to one listing and namespace. The server accepts both camelCase
and hyphenated query names, such as `pageToken` and `page-token`.

Page tokens are encrypted. By default, server instances in the same process
share an ephemeral key. Set `pageTokenEncryptionKey` to the same secret on each
replica when tokens need to remain valid across replicas or restarts; use at
least 32 bytes of secret material.

The TypeScript server API can set `limits.rest.defaultPageSize` and
`limits.rest.maxPageSize`. The Iceberg REST protocol's full-list behavior when
`pageToken` is omitted stays available; these settings apply to paginated
requests.

SQLite and PostgreSQL page namespaces, tables, views, and functions from the
catalog database. A custom backend can implement `listNamespacesPage`,
`listTablesPage`, `listViewsPage`, or `listFunctionsPage` to page from its own
storage.

When supported by the backend, clients can list, create, load, check, update,
register, rename, and delete views. View metadata and files stay inside the
configured warehouse and namespace locations. Function endpoints list and
load metadata, including all definitions and overloads, and are read-only.

Set `reportMetrics` to receive scan and commit reports from REST clients. The
server validates the report format, table existence, and read permission
before calling your callback with the table identifier, report, request, and
cancellation signal.

## Resource checks and errors

REST requests use `content-type: application/json`. Error responses use
Iceberg exception names such as `NoSuchTableException` and
`CommitFailedException`. A 401 response includes a `WWW-Authenticate` header.

The config response lists `HEAD` routes for checking namespace, table, and
view existence. Table responses include an ETag. A matching `If-None-Match`
request returns `304`, so clients can reuse cached metadata. Table reads
accept `snapshots=all` or `snapshots=refs`; the default is `all`. The `refs`
option returns snapshots referenced by table refs and the current snapshot.

## Committing changes

For a single table or view, the request URL identifies the commit target.
If the body includes an `identifier`, its name and namespace components must
match the decoded URL exactly. The catalog returns `400 BadRequestException`
for a malformed or mismatched identifier before writing metadata.
Include an `updates` array for both kinds of commits. Tables also require a
`requirements` array. Views treat omitted `requirements` as an empty array.

Backends that support atomic changes across several tables advertise
`POST /v1/{prefix}/transactions/commit`. Atomic commits accept up to 100 tables
by default. Each entry in `table-changes` requires an `identifier`.
TypeScript servers can configure `limits.rest.maxTransactionTables`.

## Table locations

By default, the server keeps each table location inside its namespace and
warehouse locations. A relative custom write path uses the table location as
its root, and the server saves the resolved path as a full URI. A table uses
a `table-<name>` folder inside its namespace location.
When namespaces share the warehouse root, the default path includes the
namespace path so same-named tables keep separate locations.
If that default folder still contains files from an earlier table, a new table
with the same name uses a fresh folder in the namespace.

Use the storage locations returned by the catalog as supplied. On local
storage, Hadoop-style `file:/` paths contain literal folder names. For
example, a namespace named `tenant one` appears as `tenant%20one` in REST
request URLs and as `tenant one` in its Hadoop-style path. The catalog
maps `?`, `#`, `%`, and `~` in local namespace names to distinct folder
names such as `q~3Fmark` for `q?mark`.

`stage-create=true` prepares a table. A later commit with an `assert-create`
requirement publishes it as one atomic change. Renaming a table keeps its
storage location; create a table with the old name at a different location.
Staged location reservations expire after six hours. A new create request for
the same table claims a fresh reservation, and only the matching staged commit
can publish it.

Backends that support unregistration advertise
`POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister`. This
removes the table name from the catalog and returns its metadata and location;
the metadata and data files remain in storage.
To register the table again, choose its original name or a new name and pass
the returned `metadata-location` to
`POST /v1/{prefix}/namespaces/{namespace}/register`.
With [cross-namespace registration](server-api.md) enabled, send the request
to another namespace in the same warehouse to preserve the table's location
and UUID under its new identifier. The same setting enables a single REST
rename for an active table in the warehouse. The new name uses the existing
metadata pointer and files. A successful recovery or rename records the
placement for later reads and writes.

## Recover deleted tables and views

Non-purge table drops retain a deleted-table record and reserve the table's
storage location. By default, the reservation remains available until the
table is restored or purged. Set `softDelete: { retentionMs }` to configure
recovery retention for dropped tables and views. Set `softDelete: false` for
purge-only table drops with `purgeRequested=true`; that option purges table
files as well.

List recoverable tables and views with the warehouse management API:

```sh
curl 'http://127.0.0.1:8181/management/v1/warehouse/iceberg/deleted-tabulars?pageSize=100' \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN"
```

Restore a table or view by its `deleted-id`:

```sh
curl -X POST \
  'http://127.0.0.1:8181/management/v1/warehouse/iceberg/deleted-tabulars/{deleted-id}/undrop' \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN"
```

Namespace cleanup follows the same recovery lifecycle. Restore and purge
recoverable tables, or let configured retention expire and run the purge
operation, before removing the namespace. The catalog releases a namespace
after its tables, views, child namespaces, and recovery entries are cleared.

The listing supports `pageSize` from 1 to 1,000 and `pageToken` pagination.
Listing requires catalog `read` authorization; restoring requires catalog
`write` authorization. When `authorizationManagement.authorize` is configured,
it also checks `deleted-tabular.list` and `deleted-tabular.undrop`.

Purge expired entries in batches with `POST
/management/v1/warehouse/{catalog-name}/deleted-tabulars/purge-expired`. Send
`{"limit":100}` to set the batch size; it defaults to 100 and accepts values
from 1 to 1,000. The response reports `purged` and `failed` counts. Purging
requires catalog `write` authorization and, when configured,
`deleted-tabular.purge` authorization. The catalog maintenance worker also
purges expired entries automatically.

The [architecture guide](../ARCHITECTURE.md) describes how the server checks
storage paths and validates table metadata.
