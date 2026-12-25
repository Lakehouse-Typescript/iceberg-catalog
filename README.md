# iceberg-catalog

[![npm version](https://img.shields.io/npm/v/iceberg-catalog)](https://www.npmjs.com/package/iceberg-catalog)
[![weekly downloads](https://img.shields.io/npm/dw/iceberg-catalog)](https://www.npmjs.com/package/iceberg-catalog)
[![license](https://img.shields.io/npm/l/iceberg-catalog)](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/iceberg-catalog)](https://www.npmjs.com/package/iceberg-catalog)

Node.js 22.15+ · [npm][lh-pkg] · [Ecosystem][lh-hub]

Self-host an Apache Iceberg REST catalog and HTTP SQL server in TypeScript. Store catalog records in SQLite or PostgreSQL and table files in a warehouse directory or object store. Connect applications with iceberg-typescript and run SQL with iceberg-sql.

[Quick start](#quick-start) · [Guides](#documentation) · [Development](#development) · [License](#license)


- Create and manage namespaces (groups of tables), tables, and views.
- Query tables with SQL over HTTP. Read queries work by default; enable writes
  in the [configuration](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/configuration.md).
- Store catalog records in SQLite or PostgreSQL.

## Cloud storage SDKs

For local storage, follow the quick start. For cloud storage, install the SDKs for your provider alongside the catalog.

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
npx iceberg-catalog serve
```

The server listens on `127.0.0.1:8181`. It stores catalog records in
`./catalog.sqlite` and table files in `./warehouse`. Check the server with:

```sh
curl http://127.0.0.1:8181/v1/config \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN"
```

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
- [Upgrade to 0.6.0](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/upgrade-0.6.md)
- [Upgrade to 0.5.0](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/upgrade-0.5.md)
- [Build a TypeScript server](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/server-api.md)
- [Upgrade to 0.3.0](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/upgrade-0.3.md)
- [Development and Java compatibility](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/development.md)
- [Performance workload matrix](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/bench/WORKLOADS.md)
- [Architecture](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/ARCHITECTURE.md) · [Security](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/SECURITY.md) · [Changelog](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/CHANGELOG.md)

## Development

See the [development guide](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/docs/development.md) for build, lint, and
compatibility instructions.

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
