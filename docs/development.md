# Development and Java compatibility

With the `iceberg-typescript` and `iceberg-sql` sibling repositories in place,
install dependencies, build the catalog, and run its checks:

```sh
npm install
npm run build
npm run lint
npm test
```

## Java REST Compatibility Kit

The Java compatibility workflow runs Apache Iceberg's REST Compatibility Kit
(RCK) against Java Iceberg 1.11.0 and 1.12.0, the SQLite catalog, and a local
file warehouse. Start it with `workflow_dispatch` in GitHub Actions. The RCK
uses the same bearer token as the CLI.

Start the CLI from the catalog source checkout:

```sh
ICEBERG_BEARER_TOKEN=rck-token \
ICEBERG_DATABASE=/tmp/iceberg-rck-catalog.sqlite \
ICEBERG_WAREHOUSE=/tmp/iceberg-rck-warehouse \
npm start
```

From an Apache Iceberg 1.11.0 or 1.12.0 checkout with JDK 17, run:

```sh
CATALOG_URI=http://127.0.0.1:8181 \
CATALOG_WAREHOUSE=file:///tmp/iceberg-rck-warehouse \
CATALOG_REST_AUTH_TYPE=oauth2 \
CATALOG_TOKEN=rck-token \
./gradlew :iceberg-open-api:test --tests RESTCompatibilityKitSuite \
  -Drck.local=false \
  -Drck.requires-namespace-create=true \
  -Drck.supports-serverside-retry=false \
  --no-daemon
```
