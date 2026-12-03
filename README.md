# iceberg-catalog

A catalog stores table names and locations so applications can find tables.
This server provides a catalog over HTTP and also accepts SQL queries. It
stores catalog records in SQLite or PostgreSQL and table files in a warehouse
directory or object store. It uses `iceberg-typescript` for table access and
`iceberg-sql` to run SQL.

- Create and manage namespaces (groups of tables), tables, and views.
- Query tables with SQL over HTTP. Read queries work by default; enable writes
  in the [configuration](docs/configuration.md).
- Store catalog records in SQLite or PostgreSQL.

## Quick start

Use Node.js 22.15 or later. Install the server and its client packages:

```sh
npm install iceberg-catalog iceberg-typescript iceberg-sql @opentelemetry/api
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
export ICEBERG_WAREHOUSE=./warehouse
npx iceberg-catalog serve
```

The server listens on `127.0.0.1:8181`. It stores catalog records in
`./catalog.sqlite` and table files in `./warehouse`. Check the server with:

```sh
curl http://127.0.0.1:8181/v1/config \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN"
```

## Documentation

- [CLI, configuration, and Docker Compose](docs/configuration.md)
- [REST API](docs/rest-api.md)
- [Authentication and authorization](docs/authorization.md)
- [Scheduled maintenance](docs/maintenance.md)
- [Advanced REST features](docs/advanced-rest.md)
- [SQL and TypeScript clients](docs/sql.md)
- [Build a TypeScript server](docs/server-api.md)
- [Development and Java compatibility](docs/development.md)
- [Performance workload matrix](bench/WORKLOADS.md)
- [Architecture](ARCHITECTURE.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md)

## Development

See the [development guide](docs/development.md) for build, lint, and
compatibility instructions.

Licensed under the [Apache License 2.0](LICENSE).
