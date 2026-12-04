# One hundred fifty JVM-migration workflows

These opt-in cases (121–240 and 249–278) follow the Lakekeeper cases
(91–120); cases 241–248 live in `../scenarios-engine-interop/`. Each one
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

`../scenarios-iceberg-go/` runs the same workloads with iceberg-go against
Polaris and Spark.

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

- **211 — Read-modify-write counters**
  - Eight racing `UPDATE`s and `MERGE`s lose no increment in either write
    mode.
- **212 — Rows moving partitions**
  - A partition-changing `UPDATE` races a `DELETE` of its destination; only
    serial outcomes survive.
- **213 — In-place dedupe**
  - A self-referencing `MERGE` races the sink appending duplicates.
- **214 — Register overwrite vs. a writer**
  - History never mixes; a writer holding the discarded head is refused.
- **215 — Racing ref creation**
  - One branch wins; `CREATE TAG IF NOT EXISTS` stays idempotent under
    commits.
- **216 — Racing fast-forwards**
  - Diverged branches: exactly one fast-forward lands.
- **217 — NULL equality-delete keys**
  - NULL matches NULL, and later rows survive older deletes.
- **218 — Deletion vectors**
  - Concurrent v3 deletes keep one live vector per data file.
- **219 — Equality deletes by field ID**
  - They survive type promotion, rename, and compaction.
- **220 — Subquery DML**
  - `IN` subqueries match a `MERGE` rewrite; correlated forms refuse
    cleanly.
- **221 — Orphan cleanup safety**
  - Files reached only by a tag, a branch, or a staged WAP snapshot survive.
- **222 — Change feeds**
  - Compaction and manifest rewrites produce no changes.
- **223 — Java create requests**
  - Unbound specs, sort orders, and a staged CTAS that only one driver can
    publish.
- **224 — Java commit actions**
  - "Last added" `-1` IDs and invalid actions that change nothing.
- **225 — Racing requirements**
  - Exactly one schema change and one branch creation win.
- **226 — Freshness**
  - ETags, `304`, `snapshots=refs`, and `HEAD` probes.
- **227 — Error envelopes**
  - Every failure is JSON Java can parse, with no stack traces.
- **228 — Page tokens**
  - Tampered and cross-listing tokens fail; a replica with another key
    refuses old tokens.
- **229 — Time travel after rollback**
  - The history log decides, and `rollback_to_timestamp` picks ancestors.
- **230 — Metadata cleanup** (todo for `clean_expired_metadata`)
  - Plain expiry keeps every schema and spec.
- **231 — Manifest merging**
  - Java's merge properties bound manifests under streaming appends.
- **232 — Target file size**
  - Compaction splits output near `write.target-file-size-bytes`.
- **233 — Spark WAP with `wap.id`**
  - Staged snapshots, audit reads, publish, and refused double publishes.
- **234 — Ref-graph puzzle**
  - Rollback, divergence, `setCurrentSnapshot`, and expiry keep reachable
    data.
- **235 — Parser abuse**
  - Deep nesting, huge lists, and stacked statements get `4xx`.
- **236 — Unencodable strings**
  - Lone surrogates are refused; NUL, emoji, BOM, and RTL round-trip.
- **237 — Timestamp extremes** (todo for offsets past ±18:00)
  - Years 1 and 9999, ±14:00 zones, and invalid instants.
- **238 — Decimal edges**
  - Half-up rounding, no wraparound, and scale-insensitive joins.
- **239 — Colliding names** (todo for `ns.snapshots`)
  - `tag_*` and `snapshot_id_*` tables, a `system` namespace, and keywords.
- **240 — Forged snapshots**
  - Duplicate IDs, stale sequence numbers, and foreign manifest lists fail.

Cases 249–278 replay tricks engineers trade on forums and in production
war stories: catalog surgery, erasure, dead-letter queues, blog-post SQL
recipes, and format v3 types.

- **249 — Zero-copy clones**
  - Re-registering a table's metadata, or a `cp -r` copy of it, is
    refused. Orphan cleanup spares a sibling folder that shares the name
    prefix. A CTAS copy owns its files.
- **250 — Hand-edited `metadata.json`**
  - Nine kinds of corruption are refused before registration. A careful
    edit joins `metadata-log`.
- **251 — Moving a table between namespaces**
  - Register refuses locations outside the namespace, and namespace
    locations cannot overlap. The table goes back with its Kafka checkpoint.
- **252 — Blue/green swap by rename**
  - Cached ETags revalidate to green. Writers holding blue get `409`. Views
    bind by name.
- **253 — Undrop**
  - A dropped table registers beside its replacement. Orphan cleanup on
    either spares the other.
- **254 — Watermarks in table properties**
  - Client transactions replay staged writes on conflict without re-running
    the callback. `retries: 0` keeps the slots exact.
- **255 — Erasure with equality deletes**
  - The delete file stores the erased email. Compaction, dangling-delete
    removal, expiry, and orphan cleanup remove every byte.
- **256 — Nested PII**
  - SQL `named_struct`, `map`, and `array_remove` plus client rewrites
    redact struct fields and list elements.
- **257 — Retention deletes**
  - Whole-file matches drop data files in the metadata commit.
- **258 — Time travel after erasure**
  - Expired versions, timestamps, change feeds, and rollbacks fail with
    `4xx`.
- **259 — Erasure across refs**
  - A branch and a tag keep the row until both are cleaned.
- **260 — Orphan cleanup during a write**
  - A two-day window spares in-flight files. A zero window kills the commit
    instead of corrupting the table. A lost file fails reads.
- **261 — Dead-letter table**
  - Poison batches go to an Iceberg DLQ; restarts quarantine only pending
    offsets. Multi-table commits move replayed rows back.
- **262 — Debezium CDC**
  - A `ROW_NUMBER` `MERGE` over `TABLE_APPENDS` rebuilds the source table
    through key changes, recreates, and redelivered events.
- **263 — Rename under a running sink**
  - The stale mapper fails without committing; the redeployed one resumes.
    Widening to `BIGINT` mid-stream is safe.
- **264 — Swap under a running sink**
  - `UNINITIALIZED_TABLE` instead of writing to green. Blue resumes exactly,
    and green starts with `allow-existing`.
- **265 — JSON numbers past 2^53**
  - `JSON.parse` damage is silent below 2^63 and refused above. Raw
    payloads let SQL find and repair it. A source-text reviver is exact.
- **266 — Partition explosion**
  - 200 files per commit, repaired by `bucket(8)` and two compaction passes.
- **267 — SCD2 with a NULL merge key**
  - The blog recipe's `<>` misses NULL transitions; `<=>` catches them.
- **268 — Point-in-time feature joins**
  - No future leakage. Tags pin the training set through updates and
    expiry.
- **269 — Sessionization**
  - Gaps and islands with ties and exact 30-minute boundaries match a
    reference.
- **270 — Self-referencing DML**
  - `INSERT`, `UPDATE`, `MERGE`, and `DELETE` read the pre-statement
    snapshot. `MERGE ON` accepts boolean predicates and table overwrite
    supports the in-place dedupe recipe.
- **271 — Change-feed carry-overs**
  - Copy-on-write and merge-on-read report only real changes, including
    NULL to NULL no-ops.
- **272 — Hash surrogate keys**
  - Spark-compatible `hash()`, `sha1`, `sha2`, `md5`, and `crc32` build
    deterministic keys; `coalesce` preserves NULL distinctions.
- **273 — VARIANT**
  - Drifting JSON, strict and `try_` reads, 64-bit values, JSON null, and
    client encoding.
- **274 — Row lineage**
  - SQL reads `_row_id` and sequence numbers, which survive updates, merges,
    and compaction.
- **275 — Nanosecond timestamps**
  - Every digit, the int64 limits, and one-nanosecond ordering in SQL.
- **276 — Geometry**
  - WKB round-trips, and bounding boxes prune files.
- **277 — The `unknown` type**
  - Optional only, v3 only, always null, then promoted to `STRING`.
- **278 — A table as a work queue**
  - Tags as consumer offsets with compare-and-set. Compaction is not new
    work. A lagging cursor past expired snapshots fails loudly.

## Compatibility work in progress

These `todo` subtests track JVM compatibility behavior that is still in
progress. Completed cases keep their IDs and now run as regular subtests.

- **155b**: `POST /v1/sql` returns `501` for `CREATE OR REPLACE TABLE … AS
  SELECT`, which the in-process session runs.
- **182b**: a `SELECT *` view over a table that gained a column returns
  `500`.
- **191b**: `POST /v1/sql` ignores read restrictions that REST clients must
  honor.
- **192b**: `createSQLiteCatalogServer` rejects the `issueOAuthToken` option.
- **230b**: no SQL or REST path prunes schemas and specs on expiry.
- **237b**: offsets beyond ±18:00 (up to ±23:59) are accepted.
- **239b**: `orders.snapshots` resolves to the metadata table of
  `<session namespace>.orders` instead of the table `orders.snapshots`.

Case 130 also fails on `lakehouse-kafka-ts` from `ae45b65` onward: a branch
checkpoint stored as a table property outlives `DROP BRANCH`, so a rebuilt
branch skips records.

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
