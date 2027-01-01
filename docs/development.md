# Development and Java compatibility

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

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
RCK_TOKEN="$(openssl rand -hex 32)"
ICEBERG_BEARER_TOKEN="$RCK_TOKEN" \
ICEBERG_DATABASE=/tmp/iceberg-rck-catalog.sqlite \
ICEBERG_WAREHOUSE=/tmp/iceberg-rck-warehouse \
npm start
```

From an Apache Iceberg 1.11.0 or 1.12.0 checkout with JDK 17, run:

```sh
CATALOG_URI=http://127.0.0.1:8181 \
CATALOG_WAREHOUSE=file:///tmp/iceberg-rck-warehouse \
CATALOG_REST_AUTH_TYPE=oauth2 \
CATALOG_TOKEN="$RCK_TOKEN" \
./gradlew :iceberg-open-api:test --tests RESTCompatibilityKitSuite \
  -Drck.local=false \
  -Drck.requires-namespace-create=true \
  -Drck.supports-serverside-retry=false \
  --no-daemon
```

## Local Spark interoperability

The Spark interoperability check uses the local Spark shim with the Apache
Iceberg Java runtime. Spark and the TypeScript REST catalog share a file
warehouse, so the check covers both write directions and reads each committed
table through the TypeScript client and SQL service.
At create time, the catalog assigns the table's initial field IDs and remaps
identifier, partition, and sort references to those IDs. The workflow checks
this with a partitioned Spark-created table.

Set `ICEBERG_REFERENCE_SPARK_HOME` to a Spark 4.1 installation and
`ICEBERG_REFERENCE_SPARK_RUNTIME_JAR` to the matching Iceberg Spark runtime
JAR. Use the required JDK on `PATH` or set `JAVA_HOME`. Start the
Spark-only shim in one terminal:

```sh
node test/reference/stack.mjs /tmp/iceberg-spark-stack.json
```

Then run the opt-in check in another terminal:

```sh
ICEBERG_REFERENCE_STACK=/tmp/iceberg-spark-stack.json \
npm run test:spark-interop
```

The stack starts Polaris too when `ICEBERG_REFERENCE_POLARIS_HOME` is set.
