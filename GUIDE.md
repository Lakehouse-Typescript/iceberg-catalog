# Iceberg catalog storage, deployment and development

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

- [Cloud storage SDKs](#cloud-storage-sdks)
- [Scope a catalog server](#scope-a-catalog-server)
- [Narrow caught errors](#narrow-caught-errors)
- [Documentation](#documentation)
- [Check a local release set](#check-a-local-release-set)
- [Development](#development)

## Cloud storage SDKs

For a local warehouse, go straight to the [quick start](README.md#quick-start). For an object store, add the SDKs for your provider to the same application as the catalog.

```sh
# Amazon S3
npm install @aws-sdk/client-s3 @aws-sdk/client-sts @aws-sdk/credential-provider-node @smithy/hash-node @smithy/protocol-http @smithy/signature-v4
# Azure
npm install @azure/identity @azure/storage-blob @azure/storage-file-datalake
# Google Cloud
npm install google-auth-library
```

## Scope a catalog server

The single and multi-warehouse factories support `await using` in TypeScript.
For example, `await using server = await createSQLiteCatalogServer(options)`
keeps the server open for the enclosing scope. Scope exit awaits `close()`,
including cleanup for the configured authorization store.
Use `DisposableIcebergCatalogServer` as the return type of a shared server
factory so callers can use `await using` with either backend.

## Narrow caught errors

Import `isHttpError` from `iceberg-catalog/errors`. `isHttpError(error, 404)`
narrows `error.status` to `404`. Pass several values to match any of them, or
just `error` to match the class.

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
