# Iceberg Catalog — Apache Iceberg REST and SQL server

`iceberg-catalog` is a self-hosted Apache Iceberg REST catalog and HTTP SQL server written in TypeScript. Store catalog metadata in SQLite or PostgreSQL and table files in a warehouse directory or object store.

[![npm version](https://img.shields.io/npm/v/iceberg-catalog)](https://www.npmjs.com/package/iceberg-catalog)
[![weekly downloads](https://img.shields.io/npm/dw/iceberg-catalog)](https://www.npmjs.com/package/iceberg-catalog)
[![license](https://img.shields.io/npm/l/iceberg-catalog)](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/iceberg-catalog)](https://www.npmjs.com/package/iceberg-catalog)

Node.js 22.15+ · [`iceberg-catalog` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Local verification](#check-a-local-release-set) · [Features](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/FEATURES.md) · [Guides](#documentation) · [Development](#development) · [License](#license)

- Create and manage namespaces (groups of tables), tables, and views.
- Query tables with SQL over HTTP. Read queries work by default; enable writes
  in the [configuration](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/configuration.md).
- Store catalog records in SQLite or PostgreSQL.

Connect a [TypeScript table client](https://github.com/Lakehouse-Typescript/iceberg-typescript#connect-a-catalog) or [run SQL over HTTP](docs/sql.md).

## Cloud storage SDKs

For a local warehouse, go straight to the [quick start](#quick-start). For an object store, add the SDKs for your provider to the same application as the catalog.

```sh
# Amazon S3
npm install @aws-sdk/client-s3 @aws-sdk/client-sts @aws-sdk/credential-provider-node @smithy/hash-node @smithy/protocol-http @smithy/signature-v4
# Azure
npm install @azure/identity @azure/storage-blob @azure/storage-file-datalake
# Google Cloud
npm install google-auth-library
```

## Quick start

Use Node.js 22.15 or later. Install the server and its client packages:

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

## Check a local release set

Before releasing the catalog, run `npm run test:packed-stack -- --registry`.
This installs only the catalog archive and resolves Iceberg and SQL through
npm, prints their installed versions and checks a strict consumer. Publish
the tested provider first and set the catalog dependency minimum to its
first verified release. Run the registry check again to confirm the release set.

With sibling checkouts of `iceberg-typescript` and `iceberg-sql`, run
`npm run test:packed-stack`. This installs the three archives in an
isolated application, compiles a strict TypeScript consumer and exercises
a SQLite-backed catalog over HTTP. The consumer uses the server and REST
entry points with just the core dependencies.

## Documentation

- Generate the public TypeScript API reference with `npm run docs:api`; CI
  uploads the HTML as the `api-reference` artifact.
- [CLI, configuration, and Docker Compose](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/configuration.md)
- [REST API](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/rest-api.md)
- [Authentication and authorization](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/authorization.md)
- [Scheduled maintenance](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/maintenance.md)
- [Backup and restore](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/recovery.md)
- [Advanced REST features](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/advanced-rest.md)
- [SQL and TypeScript clients](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/sql.md)
- [Build a TypeScript server](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/server-api.md)
- [Development and Java compatibility](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/development.md)
- [Performance workload matrix](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/bench/WORKLOADS.md)
- [Architecture](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/ARCHITECTURE.md) · [Security](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/SECURITY.md)

## Scope a catalog server

The single and multi-warehouse factories support `await using` in TypeScript.
For example, `await using server = await createSQLiteCatalogServer(options)`
keeps the server open for the enclosing scope. Scope exit awaits `close()`,
including cleanup for the configured authorization store.

## Narrow caught errors

Import `isHttpError` from `iceberg-catalog/errors`. `isHttpError(error, 404)`
narrows `error.status` to `404`. Pass several values to match any of them, or
just `error` to match the class.

## Development

See the [development guide](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/development.md) for build, lint, and
compatibility instructions.

To check a multi-table commit from a built checkout, run
`node --test test/data-engineering/07-ledger-atomic-transactions.test.mjs`.
The local ledger example commits journal headers and lines together, then
checks recovery when a writer stops before the commit.

To run the Delta recovery scenarios too, point `DELTA_LAKE_TS_DIST` at the
built Delta package. Adjust the path to your checkout.

```sh
DELTA_LAKE_TS_DIST=../delta-lake/dist node --test test/scenarios-extended/49-54-delta-protocol.test.mjs
```

### Check metadata cache freshness

Key cache entries by immutable metadata location. The fixtures exercise a
file change, a dirty dependency and an expired snapshot record across memory
and persistent storage.

```sh
npm run build
node --test test/metadata-cache-branches.test.mjs
```

## Lakehouse TypeScript ecosystem

Open-source data infrastructure libraries for TypeScript and JavaScript.

- [iceberg-typescript](https://www.npmjs.com/package/iceberg-typescript) — Apache Iceberg tables.
- [delta-typescript](https://www.npmjs.com/package/delta-typescript) — Delta Lake tables.
- [iceberg-sql](https://www.npmjs.com/package/iceberg-sql) — Embedded SQL.
- [iceberg-catalog](https://www.npmjs.com/package/iceberg-catalog) — REST catalog and SQL server.
- [parquet-typescript](https://www.npmjs.com/package/parquet-typescript) — Parquet files.
- [avro-type](https://www.npmjs.com/package/avro-type) — Avro files and serialization.

## License

[Apache License 2.0](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/LICENSE).

[lh-pkg]: https://www.npmjs.com/package/iceberg-catalog
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
