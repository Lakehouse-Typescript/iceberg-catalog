# iceberg-go against Polaris and Spark

Thirty opt-in Go cases (G01–G30) run the JVM-migration workloads from
`../scenarios-jvm-migration/` with [iceberg-go] as the client. Each case
gets its own Polaris catalog (an isolated warehouse on local disk) and uses
the reference Spark driver (Spark 4.1, Iceberg Java 1.12) from
`../reference/stack.mjs` as the second engine. Spark reads what iceberg-go
writes, iceberg-go reads what Spark writes, and both must return the same
rows.

Cases that test this repository's SQL dialect, its Kafka sink or its own
catalog server do not apply to a client library and are not ported. Spark
SQL plays the part of `iceberg-sql`, and G25 rebuilds the exactly-once sink
pattern on iceberg-go transactions.

They are not part of `npm test`, any `package.json` script, or CI.

[iceberg-go]: https://github.com/apache/iceberg-go

## Run locally

Start the reference stack, point a Go workspace at an iceberg-go checkout,
and run the cases:

```sh
JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 \
ICEBERG_REFERENCE_POLARIS_HOME=/path/to/polaris \
ICEBERG_REFERENCE_SPARK_HOME=/path/to/spark-4.1.4-bin-hadoop3 \
ICEBERG_REFERENCE_SPARK_RUNTIME_JAR=/path/to/iceberg-spark-runtime.jar \
  node test/reference/stack.mjs /path/to/state.json &

cd test/scenarios-iceberg-go
printf 'go 1.26.3\n\nuse (\n\t.\n\t/path/to/iceberg-go\n)\n' > go.work
ICEBERG_REFERENCE_STACK=/path/to/state.json \
  go test -count=1 -parallel 8 -v .
```

`go.work`, `go.sum`, and `go.work.sum` stay local: checksum lines are longer
than the repository's 80-column limit. Set `GOWORK` to use a workspace file
elsewhere, for example one that points at a pinned copy of iceberg-go.
Set `ICEBERG_GO_KEEP_WAREHOUSES=1` to keep each case's warehouse on disk.

iceberg-go asks for vended credentials on every request, so each catalog
grants `TABLE_WRITE_DATA` and `TABLE_READ_DATA` to `catalog_admin`. Without
the grants Polaris refuses the first table create.

## Cases

The numbers in brackets are the JVM-migration cases each one ports.

- **G01 — Partition transforms** [121, 157–159]
  - bucket, truncate, month, day and hour place rows in the same
    partitions Java does: negative numbers, decimals, dates before 1970,
    int64 extremes and UUIDs. Spark prunes Go's files correctly and the
    other way round.
- **G02 — Type extremes** [135, 180, 236–238]
  - int and decimal(38,9) limits, NaN, -0.0, infinities, years 1 and 9999,
    microseconds around the epoch, NUL in strings, empty binary, fixed and
    UUID round-trip in both directions.
- **G03 — Nested columns** [144, 163]
  - Structs, lists and maps, then nested adds, renames and a widened field
    from iceberg-go, and a nested rename, add and drop from Spark.
- **G04 — Schema evolution** [164–166]
  - Promotions, a rename and move in one update, a drop and re-add that
    must not bring old values back, identifier fields, and refused
    narrowing.
- **G05 — v3 upgrade** [136, 148, 274]
  - Upgrading under writes gives every row a `_row_id` that matches Java.
    A copy-on-write delete keeps the IDs it rewrites. Column defaults fill
    old rows in both engines.
- **G06 — Write properties** [161, 162, 231, 232]
  - Codec, `write.data.path`, row-group limit, manifest merging, object
    storage layout, and sort-order claims.
- **G07 — Copy-on-write and merge-on-read** [151]
  - Go and Spark take turns deleting, updating and merging one table.
- **G08 — Equality deletes and erasure** [153, 217, 219, 255]
  - NULL keys, field IDs across a rename, a later insert that survives,
    then compaction, dangling deletes, expiry and orphan cleanup until no
    byte of the erased email is left on disk.
- **G09 — Deletion vectors** [218]
  - Spark and iceberg-go add DVs to one data file. There is one DV per
    file, and both engines agree.
- **G10 — Partition deletes** [154, 257]
  - Deleting whole partitions drops files without writing deletes. Deletes
    left dangling by compaction are removed.
- **G11 — Racing writers** [152, 211–213]
  - Eight read-modify-write workers lose no increment. A stale delete
    cannot undo Spark's update. A row moves partitions. In-place dedupe.
- **G12 — CDC batch** [262, 267]
  - A Debezium batch applied as one iceberg-go row delta equals Spark's
    `MERGE` of the same batch.
- **G13 — Transactions and watermarks** [156, 225, 254]
  - All or nothing, appends that rebase, and a watermark claim that needs a
    pinned head to run once.
- **G14 — Branches and tags** [130, 147, 215, 216]
  - Branch writes from both engines, fast-forward, a refused stale
    fast-forward, a racing tag, and ref retention on expiry.
- **G15 — Write-audit-publish** [233]
  - Spark stages with `spark.wap.id` and `spark.wap.branch`. iceberg-go
    audits and publishes, and refuses to publish a `wap.id` twice.
- **G16 — Rollback and time travel** [124, 138, 208, 229]
  - `VERSION AS OF` and `TIMESTAMP AS OF` agree with Java, also after a
    rollback, and a non-ancestor rollback fails.
- **G17 — Multi-table transaction** [10]
  - An atomic commit across two tables, and a failed one that changes
    neither.
- **G18 — Work queue** [278]
  - Tag cursors with compare-and-set, incremental reads that skip
    compaction, and a race to advance one cursor.
- **G19 — Compaction under writes** [149, 260]
  - A concurrent append is kept, a concurrent delete is never revived,
    and a stale plan yields to Spark's compaction.
- **G20 — Expiry and GC** [145–147, 230]
  - Table `history.expire.*` defaults, file reachability through a tag,
    and `gc.enabled=false`.
- **G21 — Orphan cleanup** [221, 260]
  - Spark's `file:/` paths, a sibling table sharing a name prefix, a
    branch, and an in-flight write all survive. Only the stray file goes.
- **G22 — Small files and spec change** [231, 232, 266]
  - Manifest rewrite, compaction of 40 tiny files, and identity to bucket
    partitioning with compaction into the new spec.
- **G23 — Statistics** [185]
  - iceberg-go reads Spark's NDV statistics and computes the same NDVs.
    Partition statistics files from both engines agree.
- **G24 — Importing Parquet** [206]
  - Files without field IDs import with a name mapping that survives a
    rename. Duplicates and incompatible files are refused.
- **G25 — Exactly-once sink** [133, 187, 193–198, 261]
  - Rows and dead letters in one multi-table commit that records the
    offset. Redelivery, overlap, a foreign writer and a zombie.
- **G26 — Change feeds** [222, 271]
  - iceberg-go's normalized feed equals Spark's changelog view on a
    copy-on-write table. It also reads merge-on-read deletes, which Java's
    changelog scan refuses.
- **G27 — Drop, register, purge, swap** [128, 129, 249–253]
  - Drop keeps files, register restores the identity, and a stale handle
    cannot write into a swapped-in table.
- **G28 — v1 tables** [160]
  - A Spark-created v1 table gets Go appends, deletes and a spec change,
    then an upgrade to v2.
- **G29 — v3 types** [273, 275, 277]
  - Nanosecond timestamps (which Spark cannot load), variants in both
    directions including JSON `null`, and the `unknown` type promoted to a
    string.
- **G30 — A production week** [210]
  - Appends, Spark corrections, an erasure, schema evolution,
    maintenance and a branch publish, checked against a model.

## Open gaps

Gap subtests report as `SKIP` with a `GAP` message while the behavior is
missing, and pass once it lands.

- **G01b**: a partition value that needs escaping in a path (non-ASCII,
  space, `%`, `/`) is written to an unescaped folder while the manifest
  records the escaped path. Java cannot open the file.
- **G01c**: the reverse: iceberg-go cannot open files Java wrote under
  escaped partition folders (`name_trunc=x%2Fy`).
- **G02b**: iceberg-go writes strings that are not valid UTF-8; Java never
  does, and the spec requires UTF-8.
- **G06b**: `write.target-file-size-bytes` below the Parquet row-group size
  is ignored, because the writer only counts flushed row groups.
- **G14b**: there is no `CreateBranch`, `CreateTag`, `RemoveBranch` or
  `RemoveTag`. Callers build catalog updates and requirements by hand.

## Notes

- A writer that loses a race gets `ErrCommitFailed` or
  `ErrTransactionUnusable`. Both mean "reload and rebuild". A retry loop
  that checks only `ErrCommitFailed` gives up on ordinary conflicts.
- Aggressive orphan cleanup deletes Hadoop's hidden `.crc` files. Java's
  cleanup skips hidden names. No table file is affected.
- An exclusive incremental scan from the head to itself is an error, as in
  Java; a consumer checks for "already at head" first.
