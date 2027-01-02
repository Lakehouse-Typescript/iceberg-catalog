# Iceberg Catalog - Host an Apache Iceberg REST catalog and SQL server

Manage namespaces, tables and views over REST and run SQL queries over HTTP. The Node.js server stores metadata in SQLite or PostgreSQL and keeps table files on disk or in object storage.

Node.js 22.15+ · [`iceberg-catalog` on npm](https://www.npmjs.com/package/iceberg-catalog) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Start a local Iceberg catalog and request its configuration over HTTP. Use a fresh directory with OpenSSL available. These commands generate a bearer token and start a SQLite catalog in the background.

```sh
npm install iceberg-catalog iceberg-typescript iceberg-sql @opentelemetry/api
export ICEBERG_BEARER_TOKEN="$(openssl rand -hex 32)"
export ICEBERG_WAREHOUSE=./warehouse
npx iceberg-catalog serve &
```

When the server is listening on `127.0.0.1:8181`, request its configuration in the same shell so `curl` can use the token.

```sh
curl --fail --show-error http://127.0.0.1:8181/v1/config \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN"
```

The JSON response lists `defaults`, `overrides` and `endpoints`.

In a shell with job control, run `fg` and press Ctrl+C to stop the server. Start it again in the same directory to reuse the catalog in `./catalog.sqlite` and the table files in `./warehouse`.

## Command line

Run `npx iceberg-catalog --help` to see available options. Run `npx iceberg-catalog --version` to check the installed version.

Use `--port` to choose a port for the catalog server. The [Python client example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/python-interop.md) shows how another process discovers tables through the same REST endpoint.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `iceberg-catalog`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `iceberg-catalog` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/iceberg-catalog" --version
```

## Guides

[Connect a TypeScript client](https://github.com/Lakehouse-Typescript/iceberg-typescript#connect-a-catalog) · [Run SQL over HTTP](docs/sql.md) · [Configure cloud storage](https://github.com/Lakehouse-Typescript/iceberg-catalog/blob/main/GUIDE.md#cloud-storage-sdks) · [Authorization](docs/authorization.md) · [Development](docs/development.md)
