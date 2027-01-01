# How the catalog works

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md) · [Guide](GUIDE.md)

Iceberg clients use this service through its REST API or SQL endpoint. The
service reads catalog records from SQLite or PostgreSQL and table files from a
warehouse.

## Where metadata and data live

The catalog database stores namespace and table names and points to each
table's current metadata file. The warehouse stores metadata files and data
files. Metadata describes a table's schema and snapshots, and points to the
files that hold its rows. Each table has its own storage root inside its
namespace and warehouse.

```mermaid
flowchart LR
  client[Iceberg client] -->|REST or SQL| server[iceberg-catalog]
  server --> catalog[Catalog database: names and metadata pointers]
  server --> warehouse[Warehouse: metadata files and table data]
```

## What happens during a request

For each REST or SQL request, the server:

1. Checks the request host and bearer token.
2. Sends the request to the REST or SQL handler.
3. Checks whether the client can use the requested resources.
4. Reads or updates catalog records and table files.
5. Checks table metadata and file paths.
6. Returns the result.

The server also limits request size and run time, waits for active requests
during shutdown, and records logs and metrics. The `/health` readiness route
checks the host and catalog independently of bearer tokens. For SQL, the
server checks access to each namespace and table used by the statement.

For a server with multiple warehouses, the client selects one with the
`warehouse` parameter on `GET /v1/config`. The response gives the prefix for
later REST and SQL requests. Those requests use the selected warehouse's
catalog and storage root.

When a client lists tables inside a namespace, the server checks access to the
namespace before reading the list. It then checks access to each returned
resource. For an empty root-level list, the server checks catalog-level
access.

## Keep table files in their storage root

New table and view locations must be inside their namespace location and the
warehouse. A catalog rename changes the identifier and keeps the existing
storage location. Renamed objects remain inside the warehouse, and table
metadata and write paths stay inside each table's storage root.

For local storage, the server checks the real filesystem path, including
existing symbolic links. For remote storage, it checks the URL scheme, host,
and path. It also checks the original URL for `..` path segments before it
normalizes the URL.

When the server creates a table or changes a namespace location, a location
lock makes related changes run in order. The server then reads the latest
namespace location again. Before publishing a table, it checks that its storage
location is disjoint from every other table location.

## Check metadata and reuse safe results

Before returning a table or using it for SQL, the validator checks its
metadata paths, snapshot manifests, and referenced data files. The checks must
stay inside the table root.

The server caches validation results for each snapshot. SQLite and PostgreSQL
can save the checked files and their versions in the catalog database. Storage
adapters can provide object versions; otherwise, the validator can compare
bounded content hashes. On a cache miss, the validator checks the files again.

## Connect custom components

- `IcebergCatalogBackend` connects REST requests to catalog operations. It can
  find tables by storage location and share a lock for location changes.
- `FileIO` reads and writes Iceberg metadata and table files. Use a local,
  object storage, or custom adapter.
- `CatalogFileIO` extends `FileIO` with optional object versions. These let the
  server reuse validation results when the files are unchanged.
- Authentication and authorization callbacks connect the server to your
  identity provider and access rules.
