# Engine interop workflows

These opt-in cases (241–248) attach a second engine to the same catalog the
TypeScript stack uses and check that both engines see the same tables. The
catalog is the SQLite-backed server from the other scenario suites, reached
over its Iceberg REST endpoint. DuckDB runs as a CLI process with its
`iceberg` extension.

They are not part of `npm test`, any `package.json` script, or CI. Without
`ICEBERG_DUCKDB_BIN`, every case is skipped.

## Cases

- **241 — TypeScript writes, DuckDB reads**
  - 64-bit extremes, `decimal(38,9)`, `-0.0`, `NaN`, years 1 and 9999,
    microsecond timestamps, and wall-clock timestamps.
- **242 — Equality deletes**
  - NULL keys and position deletes hide the same rows after a rename.
- **243 — Format v3**
  - Deletion vectors and column defaults read the same in both engines.
- **244 — DuckDB writes, TypeScript edits**
  - DuckDB's inserts, deletes, and updates, then TypeScript `MERGE` and
    compaction.
- **245 — Racing writers**
  - Six DuckDB and six TypeScript inserts race; none is lost.
- **246 — Kafka sink beside DuckDB**
  - Exactly-once survives DuckDB backfills and deletes between batches.
- **247 — Time travel**
  - Every snapshot reads the same, and both engines list the same history.
- **248 — Names and namespaces** (todo for staged creates)
  - Schemas, drops, and names with spaces, umlauts, `#`, and `%`.

## Open gaps

- **248b**: `stage-create=true` returns a percent-encoded location
  (`table-Daily%20Revenue`) while a plain create returns the raw path, so a
  DuckDB `CREATE TABLE` followed by `INSERT` fails for such names.

## Run locally

Build a private copy of the catalog as in the other suites, then point
`ICEBERG_DUCKDB_BIN` at a DuckDB 2.0+ CLI with the `iceberg` extension
installed:

```sh
TMPDIR=$HOME/.cache/iceberg-scenario-tmp \
ICEBERG_CATALOG_DIST=node_modules/.cache/jvm-migration-dist \
ICEBERG_DUCKDB_BIN=/path/to/duckdb \
  node --test "test/scenarios-engine-interop/*.test.mjs"
```

The cases were written against DuckDB 2.0.1.
