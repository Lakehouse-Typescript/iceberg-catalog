# iceberg-catalog

Run an Apache Iceberg REST catalog and SQL service over HTTP.

The service stores catalog records in SQLite or PostgreSQL and table metadata
and data files in a warehouse. It uses `iceberg-typescript` for catalog and
storage access and `iceberg-sql` for SQL.

- Manage namespaces, tables, and views through the Iceberg REST API.
- Query tables through HTTP SQL; SQL writes are disabled by default.
- Use local or custom storage with SQLite or PostgreSQL.

## Quick start

Use Node.js 22.15 or later. In a source checkout, place the
`iceberg-typescript`, `iceberg-sql`, and `iceberg-catalog` folders side by
side. From `iceberg-catalog`, run:

```sh
npm install
npm run build
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
export ICEBERG_WAREHOUSE=./warehouse
npm start
```

The CLI listens on `127.0.0.1:8181`. The catalog database defaults to
`./catalog.sqlite`. Check the server configuration with:

```sh
curl http://127.0.0.1:8181/v1/config \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN"
```

## Documentation

- [CLI and configuration](docs/configuration.md)
- [REST API](docs/rest-api.md)
- [Authentication and authorization](docs/authorization.md)
- [Scheduled maintenance](docs/maintenance.md)
- [Advanced REST features](docs/advanced-rest.md)
- [SQL and TypeScript clients](docs/sql.md)
- [Build a TypeScript server](docs/server-api.md)
- [CLI configuration and Docker Compose](docs/configuration.md)
- [Scheduled maintenance policies](docs/maintenance.md)
- [Development and Java compatibility](docs/development.md)
- [Performance workload matrix](bench/WORKLOADS.md)
- [Architecture](ARCHITECTURE.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md)

## Development

See the [development guide](docs/development.md) for build, lint, and
compatibility instructions.

Licensed under the [Apache License 2.0](LICENSE).
