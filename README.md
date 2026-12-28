# Iceberg Catalog — Apache Iceberg REST catalog and SQL server

Host an Apache Iceberg catalog in Node.js. Manage namespaces, tables and views over REST and query tables with SQL over HTTP. Store metadata in SQLite or PostgreSQL and table files on disk or in object storage.

Node.js 22.15+ · [`iceberg-catalog` on npm](https://www.npmjs.com/package/iceberg-catalog) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

In a shell with OpenSSL, generate a bearer token and start a local SQLite catalog.

```sh
npm install iceberg-catalog iceberg-typescript iceberg-sql @opentelemetry/api
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
export ICEBERG_WAREHOUSE=./warehouse
npx iceberg-catalog serve &
```

The server listens on `127.0.0.1:8181`. It stores catalog records in
`./catalog.sqlite` and table files in `./warehouse`. Wait for the listening
message, then run this in the same shell so the request uses the token you
just generated.

```sh
curl --fail --show-error http://127.0.0.1:8181/v1/config \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN"
```

The JSON response includes `defaults`, `overrides`, and `endpoints`. To stop
the server in a job-control shell, bring it forward with `fg` and press
Ctrl+C. Restart it from the same directory to reuse the catalog and files.

## Guides

[Connect a TypeScript client](https://github.com/Lakehouse-Typescript/iceberg-typescript#connect-a-catalog) · [Run SQL over HTTP](docs/sql.md) · [Configure cloud storage](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/GUIDE.md#cloud-storage-sdks) · [Authorization](docs/authorization.md) · [Development](docs/development.md)
