# REST API

Iceberg clients call `GET /v1/config` first to learn which server features are
available. The REST API can create, list, load, update, and delete namespaces
and tables. Backends can also support table registration, unregistration,
renames, views, and function metadata. A catalog prefix such as `analytics`
applies to later REST and SQL requests as `/v1/analytics/...`; the config
route stays at `/v1/config`.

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
`pageToken` on the first request and set `pageSize`. The default page size is
100 and the maximum is 1,000. Continue with the returned `next-page-token`.
Tokens belong to one listing and namespace. The server accepts both camelCase
and hyphenated query names, such as `pageToken` and `page-token`.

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

Backends that support atomic changes across several tables advertise
`POST /v1/{prefix}/transactions/commit`.

## Table locations

The server keeps each table location inside its namespace and warehouse
locations. A relative custom write path uses the table location as its root,
and the server saves the resolved path as a full URI. By default, a table uses
a `table-<name>` folder inside its namespace location.

`stage-create=true` prepares a table. A later commit with an `assert-create`
requirement publishes it as one atomic change. Renaming a table keeps its
storage location; create a table with the old name at a different location.

Backends that support unregistration advertise
`POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister`. This
removes the table name from the catalog and returns its metadata and location;
the metadata and data files remain in storage.

The [architecture guide](../ARCHITECTURE.md) describes how the server checks
storage paths and validates table metadata.
