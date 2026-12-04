# Thirty JVM edge-case workflows

These opt-in cases (279–308) continue the JVM-migration cases in
`../scenarios-jvm-migration/`. The same data engineer, after years of
Polaris, Lakekeeper, Spark, Iceberg Java, and Kafka Connect, now runs the
TypeScript stack in production. They go past SQL habits into the work that
production brings: catalog replicas on one database, another process holding
the database lock, volumes that turn read-only, rolling deploys, Schema
Registry topics, producer clocks, SQL pasted from Confluence, Ctrl-C, flaky
VPNs, S3 lifecycle rules, and an intern's `DELETE` without `WHERE`.

Every case runs against a real SQLite-backed catalog server on a loopback
port, through the Iceberg REST API, `POST /v1/sql`, the `iceberg-typescript`
REST client, in-process `iceberg-sql`, and the real `lakehouse-kafka` sink.
Some cases start a second server on the same database, a server in a child
process with another `TZ`, or a child process that holds the SQLite lock.

They are not part of `npm test`, any `package.json` script, or CI.

## Cases

### Running it like Polaris (`279-284`)

- **279 — Two replicas on one database**
  - Read-your-writes, ETags, stale writers, linear history under racing
    writers, and page tokens across replicas with a shared key.
- **280 — Another process holds the database lock**
  - Reads keep answering. Writes ride out the lock or fail cleanly, and the
    sink replays exactly once.
- **281 — The volume turns read-only**
  - Sink and SQL writes fail without moving the table; orphan cleanup removes
    what the failed commit left.
- **282 — Writers pile up on one table**
  - Defaults give clean `409`s; Java's `commit.retry.*` properties make SQL
    and client appends all land.
- **283 — A rolling deploy**
  - In-flight queries and writes finish, and the old process exits once
    they do, even when clients keep idle connections open.
- **284 — An online backup**
  - `VACUUM INTO` during writes restores to a consistent catalog, and the
    sink replays exactly what the backup missed.

### Kafka realities (`285-290`)

- **285 — Schema Registry framing**
  - Avro with Confluent framing, schema v1 to v2, decimals, binary keys,
    repeated headers, tombstones, and an unknown schema ID in a DLQ.
- **286 — Producer clocks**
  - `-1`, pre-1970, year 2286, and microseconds sent as milliseconds under
    `hours()` partitioning; retention deletes drop whole files.
- **287 — Filtering like a Connect SMT**
  - Pre-filtering with the coordinator, and a mapper can return `undefined`
    to skip a record while advancing the checkpoint.
- **288 — Two pods, one table**
  - Disjoint partitions commit concurrently; a rebalance adds no duplicates.
- **289 — Table write properties**
  - Avro, ORC, Parquet codecs, compaction, and gzip metadata through the
    sink.
- **290 — Transactional producers**
  - Offset gaps from markers and aborted transactions raise no false alarms.

### Iceberg spec corners (`291-296`)

- **291 — Metadata written by Spark**
  - Gzip metadata with `current-snapshot-id: -1` registers, takes writes,
    and keeps Spark's codec.
- **292 — Partition sources inside structs**
  - `day`, `bucket`, and `identity` on nested fields survive renames; drops
    are refused.
- **293 — Definition levels**
  - Null structs, structs of nulls, empty and null lists and maps survive
    the client, the sink, SQL, compaction, and a nested column add.
- **294 — Snapshot summaries**
  - `total-*` counters match the `files` table after ten kinds of commit.
- **295 — Wide and deep schemas**
  - 1,200 columns and a 40-level struct.
- **296 — Files without field IDs**
  - Name mapping binds pyarrow-style files by name and survives a rename;
    files with contradicting IDs are refused.

### SQL workbench reality (`297-302`)

- **297 — A 5 MB stack trace**
  - Limits fail with `422` the engineer can raise; a 15k-row export never
    ends as a quiet partial file.
- **298 — Doubles that do not wobble**
  - Aggregates are identical across reruns, concurrency, and the
    in-process session.
- **299 — Views that loop, chain, drift, and pin tags**
  - Cycles fail fast, 60-deep chains resolve, a view never labels text as
    `int`, and tag-pinned views follow the tag.
- **300 — SQL pasted from Confluence**
  - BOM, CRLF, tabs, and non-breaking spaces work; smart quotes and stacked
    statements fail without running anything.
- **301 — Ctrl-C storms**
  - Aborted and timed-out queries free their slots; bursts get `429`.
- **302 — Ctrl-C and VPN retries**
  - An aborted write lands fully or not at all, and an `Idempotency-Key`
    retry of a SQL write replays the first answer.

### Platform surgery (`303-308`)

- **303 — Symlinked volumes**
  - Orphan cleanup never follows a symlink out of a table, and the real path
    cannot register a second copy of a table.
- **304 — Names that break filesystems**
  - 255-byte limits, NFC and NFD twins, trailing spaces, and path syntax.
- **305 — Paging under churn**
  - No table is listed twice or skipped while jobs create and drop others.
- **306 — An S3 lifecycle rule**
  - Detect lost files, drop their references, and replay the lost offsets
    through a dedicated repair stream.
- **307 — A container in a local time zone**
  - Servers in UTC, Chatham, St. John's, and Kolkata answer identically.
- **308 — `DELETE` without `WHERE`**
  - Re-inserting from `VERSION AS OF`, or recovering the checkpoint after
    rollback and cherry-pick, keeps exactly-once.

## Run locally

Build private copies of the catalog and its sibling packages from their
working trees, so other checkouts' rebuilds cannot break a run. Point
`TMPDIR` at a roomy disk. `parquet-typescript` must sit next to this
repository for case 296 (or set `PARQUET_TS_DIST`).

```sh
npx tsc -p tsconfig.json --outDir node_modules/.cache/jvm-edge-dist \
  --noEmitOnError false --declaration false
TMPDIR=$HOME/.cache/iceberg-scenario-tmp \
ICEBERG_CATALOG_DIST=node_modules/.cache/jvm-edge-dist \
  node --test --test-concurrency=2 "test/scenarios-jvm-edge/*.test.mjs"
```

`LAKEHOUSE_KAFKA_TS_DIST`, `DELTA_LAKE_TS_DIST`, and `PARQUET_TS_DIST`
select other sibling builds, as in the pipeline cases. Sibling checkouts
rebuild their `dist/` folders often, which empties them for a while; compile
each sibling into a private folder with
`npx tsc -p tsconfig.json --outDir <folder> --noEmitOnError false` and
point these variables at the copies.

Under `node --test`, CPU-bound SQL such as a large cross join runs several
times slower than under plain `node`, so case 283 sizes its slow query and
shutdown timeout for the test runner.
