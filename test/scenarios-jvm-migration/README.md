# Ninety JVM-migration workflows

These opt-in cases (121–210) follow the Lakekeeper cases (91–120). Each one
replays what a data engineer does in the first weeks on this TypeScript stack
after years of Spark, Iceberg Java, Polaris, Lakekeeper, Kafka Connect, and
Flink. The engineer pastes Spark DDL, calls Spark procedures, re-points
tables like a catalog migration, and cuts a Kafka Connect pipeline over to
`lakehouse-kafka`. Where the stack differs from the JVM tools, the case
checks that the difference fails loudly and leaves the table unchanged.

Every case runs against a real SQLite-backed catalog server on a loopback
port. Cases use the Iceberg REST API, `POST /v1/sql`, the `iceberg-typescript`
REST client, in-process `iceberg-sql`, and the real `lakehouse-kafka` sink.
The KafkaJS runner cases use the fake consumer from
`../lakehouse-kafka/test/support/fake-kafka.mjs`.

They are not part of `npm test`, any `package.json` script, or CI.

## Cases

- **121 — Spark DDL**
  - `USING iceberg`, partition transforms, and evolution port unchanged.
    Truncate fields use Java's `<column>_trunc` name. Spark-only statements
    fail to parse and leave the table unchanged.
- **122 — A table named `branch_locations`**
  - Real `branch_<name>` writes work, and the qualified table name stays
    reachable.
- **123 — Spark procedures**
  - Positional and catalog-qualified calls work. Missing procedures return
    `501`. The Java `ManageSnapshots` calls are available on the client.
- **124 — Time travel**
  - `FOR SYSTEM_TIME`/`FOR SYSTEM_VERSION` work. Epoch seconds and numeric
    tag names fail instead of returning the wrong data.
- **125 — Metadata tables**
  - `snapshots`, `history`, `refs`, `files`, `partitions`, and `properties`
    agree with REST metadata after merge-on-read deletes.
- **126 — Quoting and case**
  - `"x"` is text, as in Spark. Names that differ only by case are
    ambiguous in SQL but readable through the client.
- **127 — Client bootstrap**
  - Polaris OAuth probes, `?warehouse=` selection with typos, the
    vended-credentials header, and `snapshots=refs`.
- **128 — Register with `overwrite`**
  - Re-pointing to stale metadata rewinds the Kafka checkpoint too. A replay
    lands exactly the lost batch.
- **129 — DROP habits**
  - Drop without purge keeps files. `gc.enabled=false` blocks purge.
    Purged tables cannot be registered back.
- **130 — Branch and tag lifecycle**
  - `DROP TAG/BRANCH` rules and a sink whose staging branch disappears.
- **131 — Nested namespaces**
  - Three-level names in SQL and REST, property updates, and non-empty drops.
- **132 — Views from other engines**
  - Spark-dialect views run. Unknown dialects return `501`. A Trino view
    must not turn quoted names into text.
- **133 — Kafka Connect cutover**
  - `UNINITIALIZED_TABLE` until the sink starts at Connect's committed group
    offsets. No duplicates.
- **134 — Route-field fan-out**
  - One mixed topic routed to typed tables with idempotent `MERGE` windows.
- **135 — Clocks before 1970**
  - Hour partitions floor below zero. Filters and the client agree.
- **136 — v3 write defaults**
  - Stale producers get the default in force when they write. Explicit nulls
    stay null.
- **137 — Strict types at the sink**
  - Rejected values leave no snapshot. Epoch milliseconds as a bare number
    land in 1970 and a freshness check catches them.
- **138 — Rolling back a bad deploy**
  - The checkpoint rewinds with the data. Incremental reads from the
    abandoned snapshot fail in SQL and in the client. Unknown scan options
    fail instead of changing the range silently.
- **139 — ANSI arithmetic**
  - Overflow, divide by zero, and bad casts fail. Decimal result types and
    rounding match Spark.
- **140 — `TIMESTAMP` semantics**
  - Plain `TIMESTAMP` is zone-less here, unlike Spark. No implicit shifts.
- **141 — `MERGE … SET *`**
  - Columns bind by name. Missing columns and duplicate keys fail cleanly.
- **142 — `INSERT` and `OVERWRITE`**
  - Positional binding, `PARTITIONS` overwrite, and empty upstream inputs.
- **143 — Porting a KPI job**
  - Supported Spark functions give Spark's answers. Missing ones return
    `400` or `501`.
- **144 — Nested columns**
  - Zero-based arrays, maps, named structs, and `UNNEST … WITH ORDINALITY`.
- **145 — `gc.enabled=false`**
  - Expiry and orphan cleanup refuse. Shared files survive.
- **146 — Metadata cleanup and formats**
  - `previous-versions-max`, plus ORC, Avro, and Parquet files in one table.
- **147 — Ref retention**
  - Tag max age, branch minimums, and table expiry defaults.
- **148 — v3 upgrade under a stream**
  - The Java property is refused. `upgrade_table` starts row lineage. The
    stream continues.
- **149 — Maintenance during writes**
  - Compaction and manifest rewrites run during sink commits. No rows are
    lost or duplicated.
- **150 — Maintenance policies**
  - Warehouse, namespace, and table scopes merge. Polaris-shaped bodies are
    refused.
- **151 — Copy-on-write and merge-on-read**
  - `write.delete/update/merge.mode` change the files written, not the
    answers.
- **152 — Racing `UPDATE` and `DELETE`**
  - One commit wins, the loser gets `409`, and a retry ends in the serial
    result.
- **153 — Flink equality deletes**
  - SQL and the client respect them. On v3 they convert to position deletes.
- **154 — Position-delete hygiene**
  - Rewrite, compact, and drop dangling deletes without changing results.
- **155 — dbt-style `CREATE OR REPLACE TABLE … AS SELECT`** (todo for HTTP)
  - The table keeps its UUID, history, and field IDs by name.
- **156 — Java `Transaction`**
  - A schema change, a property, and an append commit once or not at all.
- **157 — Bucket hashes**
  - Every source type matches the spec's Murmur3 vectors.
- **158 — Truncate widths** (todo for width 10 on integers)
  - Decimal and code-point string vectors. Spark tables with
    `truncate(10, id)` read fine, and evolving to width 16 makes them
    writable.
- **159 — Temporal ordinals**
  - Months, years, and days around 1970, leap days, and years 1 and 9999.
- **160 — Hive-era v1 tables**
  - A dropped partition field becomes `void`, then upgrades to v2 and v3.
- **161 — Location providers**
  - Object-storage hashing and `write.data.path` survive orphan cleanup.
- **162 — Sort orders**
  - A client sort order stands in for `WRITE ORDERED BY` and survives
    compaction.
- **163 — Nested evolution**
  - Dotted SQL `ALTER` fails cleanly; the client's `UpdateSchema` works.
- **164 — Nullability and promotion** (todo for `requireColumn`)
  - Java's promotion rules hold, and old files read as the wider type.
- **165 — Column reordering**
  - Positional `INSERT`s change meaning after a move; time travel keeps the
    old order.
- **166 — Identifier fields**
  - Required columns only, cannot be dropped, and drive `MERGE` upserts.
- **167 — Java-legal names**
  - Spaces, dots, `#`, and Unicode round-trip through Parquet, ORC, and
    Avro.
- **168 — v4 `CHECK` constraints**
  - SQL enforces them. The client and the Kafka sink refuse to bypass them.
- **169 — A shared `sourceId`**
  - Two topics under one checkpoint fail with `TOPIC_RECREATED`.
- **170 — Consumer group rename**
  - The checkpoint follows the topic. A new `sourceId` must be explicit.
- **171 — Concurrent KafkaJS partitions**
  - Four partitions, tiny buffers, a rewound group, and no duplicates.
- **172 — Partition expansion**
  - New Kafka partitions start at offset zero.
- **173 — Partitioned streams**
  - `days` and `bucket` layouts compact to one file per partition and
    prune correctly.
- **174 — Metrics reports**
  - Java scan and commit reports reach `reportMetrics`, or get `406`.
- **175 — Three-valued logic**
  - `NOT IN` with a NULL, null-safe joins, and anti and semi joins.
- **176 — Set operations**
  - NULLs compare equal, `ALL` keeps duplicates, and precedence runs left
    to right.
- **177 — Time zones**
  - No session zone or conversion functions; a calendar table handles DST.
- **178 — Window frames**
  - The default `RANGE` frame groups ties and limits `LAST_VALUE`.
- **179 — CTAS types**
  - Spark literal types, decimal sums, and a refused untyped `NULL`.
- **180 — Binary values**
  - Typed parameters and unsigned ordering work. Spark's binary literals
    and functions do not.
- **181 — Versioned reads**
  - Tags and snapshot IDs use the snapshot schema; branches use the current
    one, as in Spark.
- **182 — Views over evolving tables** (todo for added columns)
  - A dropped base table gives `404`, and a recreated one restores the view.
- **183 — View default namespace**
  - Unqualified names resolve in the view's namespace, not the session's.
- **184 — View versions**
  - Java's dialect-loss guard, `replace.drop-dialect.allowed`, and rollback.
- **185 — Table statistics**
  - Puffin NDV sketches and partition stats expire with their snapshot.
- **186 — Spark catalog commands**
  - `DESCRIBE`, `SHOW TBLPROPERTIES`, `RENAME TO`, `DROP VIEW`, and others
    fail cleanly; metadata tables and REST calls replace them.
- **187 — Kafka sink account**
  - Read/write alone lets a writer drop its table; a request-aware
    authorizer emulates Polaris `TABLE_DROP`.
- **188 — Analyst account**
  - Joins, unions, metadata tables, subqueries, and views never leak
    bronze.
- **189 — SQL namespaces**
  - The request namespace is a default, not a sandbox; listings hide `hr`.
- **190 — Credential vending**
  - Readers get read-only credentials and writers read-write, scoped to the
    table location.
- **191 — Read restrictions** (todo for `POST /v1/sql`)
  - REST clients fail closed on row filters and column projections.
- **192 — Polaris login** (todo for `issueOAuthToken`)
  - Bad tokens get `401` on REST and SQL.
- **193 — Recreated topic, same identity**
  - `OFFSET_REGRESSION` until a new identity is approved.
- **194 — Group offset commit failure** (todo for lagging partitions)
  - Iceberg keeps the data and a restart adds no duplicates.
- **195 — Ignored seeks**
  - Redelivered records below the checkpoint are skipped.
- **196 — Starting at `latest`**
  - Needs broker watermarks; an ignored seek fails `BROKER_OFFSET_BEHIND`.
- **197 — SIGTERM during a deploy**
  - Stops cleanly, never commits Kafka past Iceberg, and resumes exactly.
- **198 — Group reset to latest**
  - The runner seeks back to the checkpoint or fails `BROKER_OFFSET_AHEAD`.
- **199 — Regex**
  - Java-only regex features fail; `SPLIT` takes a regex, as in Spark.
- **200 — JSON payloads** (todo for `[*]`)
  - Paths, malformed input, `from_json`, `explode`, and `to_json`.
- **201 — Date arithmetic** (todo for `MAKE_DATE`)
  - `date ± int`, `date - date`, month clamping, and ANSI cast errors.
- **202 — Strings compared to numbers**
  - ANSI casts fail on postcodes and match leading zeros.
- **203 — Subqueries**
  - Cardinality errors and the join rewrite for tuple `IN`.
- **204 — `EXPLAIN ANALYZE`**
  - Partition and min/max pruning show in `files_pruned`.
- **205 — Erasure and tags**
  - A forgotten tag keeps erased PII on disk until it is dropped.
- **206 — Importing Parquet files**
  - `add_files`-style imports check location and column types.
- **207 — Renames and moves**
  - Cross-namespace renames are refused; a CTAS copy does not carry the
    Kafka checkpoint.
- **208 — Point-in-time restore**
  - `rollback_to_timestamp` undoes a bad `MERGE`; the stream replays.
- **209 — Deploy audit trail**
  - Custom snapshot summaries find the deploy that wrote bad rows.
- **210 — A production week**
  - Streaming, nightly compaction, expiry, a tag, and orphan cleanup stay
    exact and bounded.

## Open gaps

These `todo` subtests describe behavior a JVM engineer expects that the
stack does not provide yet:

- **155b**: `POST /v1/sql` returns `501` for `CREATE OR REPLACE TABLE … AS
  SELECT`, which the in-process session runs.
- **158b**: writes to tables partitioned by `truncate(10, <int or long>)` are
  refused unless the width is a power of two.
- **164b**: `allowIncompatibleChanges().requireColumn()` is accepted by the
  builder but rejected at commit.
- **182b**: a `SELECT *` view over a table that gained a column returns
  `500`.
- **191b**: `POST /v1/sql` ignores read restrictions that REST clients must
  honor.
- **192b**: `createSQLiteCatalogServer` rejects the `issueOAuthToken` option.
- **194b**: a partition already durable in Iceberg never commits its Kafka
  group offset.
- **200b**: `get_json_object` returns `NULL` for `[*]` paths.
- **201b**: `MAKE_DATE` returns `NULL` for an impossible day instead of an
  ANSI error.

## Run locally

Build a private copy of the catalog so other checkouts' rebuilds of `dist/`
cannot break a run. Point `TMPDIR` at a roomy disk:

```sh
npx tsc -p tsconfig.json --outDir node_modules/.cache/jvm-migration-dist \
  --noEmitOnError false --declaration false
TMPDIR=$HOME/.cache/iceberg-scenario-tmp \
ICEBERG_CATALOG_DIST=node_modules/.cache/jvm-migration-dist \
  node --test --test-concurrency=2 "test/scenarios-jvm-migration/*.test.mjs"
```

`LAKEHOUSE_KAFKA_TS_DIST` and `DELTA_LAKE_TS_DIST` select other sibling
builds, as in the pipeline cases.
