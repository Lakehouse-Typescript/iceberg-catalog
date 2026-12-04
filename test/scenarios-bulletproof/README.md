# Thirty bulletproofing workflows

These opt-in cases (321–350) follow the JVM-migration and JVM edge-case
suites (121–320). The same data engineer spent years on Polaris, Lakekeeper,
Spark, Iceberg Java, and Kafka Connect, and now runs the TypeScript stack for
the first time: `iceberg-catalog`, `iceberg-sql` (server-side `POST /v1/sql`
and in-process), `iceberg-typescript`, and the `lakehouse-kafka` Iceberg sink.

This time they test what the JVM tooling used to guarantee without being
asked. Iceberg Java validates every commit against what it read, Hive taught
them to fear table locations, Spark answered `COUNT(*)` correctly even after
deletes, and Kafka Connect survived rebalances and lost responses. Each case
checks that the TypeScript stack keeps the same promise.

Most cases put a fault-injecting HTTP proxy (`startProxy` in
`bulletproof.mjs`) between a client and the catalog. The proxy can hold a
commit until another writer lands, lose a response after the server
committed, answer `504` like an ingress, or slow the catalog down. Races that
would otherwise depend on timing replay the same way on every run.

They are not part of `npm test`, any `package.json` script, or CI.

## Cases

### Races Iceberg Java's validation used to catch (`321-326`)

- **321 — Nightly `INSERT OVERWRITE` against late events**
  - Dynamic and static overwrites conflict with events the sink appended
    while their commit was held, and never touch today's partition.
- **322 — A GDPR `DELETE` against a running sink**
  - `DELETE` rebases past unrelated appends and conflicts on new rows of
    the erased user, in both write modes and isolation levels; `UPDATE`
    plans again on the latest snapshot.
- **323 — Airflow retries a `MERGE` that is still committing**
  - The stalled attempt conflicts, no key is inserted twice, and a third
    run commits nothing.
- **324 — A zombie pod's commit lands after the rebalance**
  - Checkpoints filter a zombie's late commit, and a newer writer epoch
    fences it.
- **325 — The commit response is lost**
  - Lost responses and `5xx` answers never duplicate rows or delete files;
    `Idempotency-Key` retries replay the first answer.
- **326 — DDL lands between a sink's write and its commit**
  - Nine DDL changes against a held sink commit: the sink rewrites under the
    new schema or fails loudly, and old rows stay `NULL` in a re-added
    column.

### Kafka topics as they exist in the wild (`327-332`)

- **327 — A 2,048-partition topic with offsets past 2^53**
  - Commits stay far below the 4 MiB request limit, metadata shrinks back
    after expiry, and 64-bit offsets survive restarts and SQL exactly.
- **328 — Topic and group names that Kafka allows**
  - Names that differ only by `.` and `_`, 249-character names, and
    percent-encoded source IDs keep separate checkpoints.
- **329 — Producers drift ahead of the table**
  - New, renamed, overflowing, nested, and missing fields fail with
    `INVALID_ARGUMENT` and leave the table unchanged; after the `ALTER`, the
    same records land once.
- **330 — A quiet topic and a loud topic under aggressive maintenance**
  - The quiet sink resumes from its table property after its snapshots
    expire, and refuses rather than guesses once the property is gone.
- **331 — A shadow pipeline cutover through a branch**
  - A shadow branch promoted over main, ahead or behind, and a rolled-back
    main resume from the checkpoint of the snapshot main points to.
- **332 — A slow catalog and a rebalance storm**
  - Commits held from old generations are fenced, and group offsets never
    run ahead of the table.

### Locations Hive taught them to fear (`333-338`)

- **333 — One directory, five spellings**
  - `file:/`, `localhost`, bare, encoded, and dotted spellings of one
    directory are refused; Hadoop-style `file:/` tables survive MoR deletes,
    compaction, and orphan cleanup.
- **334 — Rename, recreate, and undrop over one directory**
  - Renames, soft-delete reservations, and undrops never put two tables on
    one directory, and a running sink stops when its table is replaced.
- **335 — Nested and prefix-sibling table locations**
  - Nesting is refused in either order; cleanup and purge spare prefix
    siblings.
- **336 — Purging and reusing a location at the same time**
  - A parked purge holds its location; a sink's commit into a purged table
    fails and never recreates it.
- **337 — Partition values that look like paths**
  - Path-like partition values stay inside the table and prune exactly,
    including values such as `../../escape` that decode to `..`.
- **338 — A curious analyst against read restrictions**
  - Row and column restrictions hold across views, time travel, metadata
    tables, DML oracles, NDJSON, and REST.

### SQL answers Spark would give (`339-344`)

- **339 — Aggregates answered from metadata after deletes**
  - `COUNT`, `MIN`, `MAX`, `SUM`, and `countRows` match full scans after
    position, equality, and DV deletes, truncated bounds, NaN, and UTF-8
    extremes.
- **340 — Year-end tags named like numbers**
  - Tags like `20241231` and `2024-12-31` resolve, numbers stay snapshot
    IDs, and time travel floors to the commit millisecond.
- **341 — An fsck for Iceberg Java readers**
  - Sequence numbers, delete-file specs and partitions, DVs, partition
    summaries, bounds, totals, and row IDs after a mixed workload.
- **342 — Log-shipper columns named like metadata columns**
  - User `_file`, `_pos`, `_row_id`, and `_partition` columns win over
    metadata columns through the sink, DML, compaction, and change feeds.
- **343 — A dashboard during a commit storm**
  - Dashboards never see a half-committed batch, and reads and commits that
    race `expire_snapshots` never fail.
- **344 — Partition metadata and top-N answers after deletes**
  - `DISTINCT`, `MIN`/`MAX`, `.partitions`, top-N with NULL and NaN, and
    `LIMIT`/`OFFSET` stay right after deletes empty partitions and files.

### Day-two operations from the JVM runbook (`345-350`)

- **345 — Nothing secret in the logs**
  - Tokens, passwords, secret table properties, OAuth form bodies, and
    vended credentials stay out of logs, error bodies, and the idempotency
    store.
- **346 — Outgrowing SQLite: PostgreSQL replicas under load**
  - Two PostgreSQL replicas take racing sink pods and `MERGE`s with linear
    history, and share page tokens and idempotency keys.
- **347 — The OOM killer during commits**
  - Ten `SIGKILL`s of a child-process catalog, some with commits in flight,
    leave every table loadable and the sink exactly once.
- **348 — A corrupted metadata pointer**
  - Deleted, truncated, and swapped metadata files fail with coded errors
    and repair by registering the previous file; the sink replays what a
    rollback removed.
- **349 — Object storage instead of a laptop disk**
  - SeaweedFS S3: sink exactly once, MoR `DELETE`, compaction, a 13 MB
    multipart file, orphan cleanup, and purge under unicode names.
- **350 — Game day: everything at once**
  - 60 seeded chaos steps leave the table equal to the topic model, with no
    torn dashboard reads and no failed reads during expiry.

## Fixed while building this suite

- `lakehouse-kafka`: the table-property checkpoint counts only while the
  commit that wrote it is still on the branch, so a rollback or a promoted
  branch no longer skips records (331, 348). A running sink stops with
  `TABLE_REPLACED` when its table is dropped and recreated (334).
- `iceberg-typescript`: a whole-table `INSERT OVERWRITE` conflicts instead
  of deleting rows appended during its commit (321). `UPDATE` plans again on
  the latest snapshot instead of failing on any concurrent commit (322).
  Encoded `..` in Hadoop-style data paths is allowed when every decoding
  stays inside the table (337).
- `iceberg-sql`: `VERSION AS OF '<digits>'` reads the branch or tag of that
  name when no snapshot has that ID (340).
- `iceberg-catalog`: a load, commit, or SQL query that read metadata just
  before `expire_snapshots` deleted its manifest lists validates the newer
  metadata instead of answering `500` (343, 350). Encoded `..` in data paths
  is checked against every decoding (337).

## Timestamp and recovery checks

- **329b** checks epoch-millisecond numbers from Kafka through SQL.
- **345b** checks that credential vendor failures produce a coded response
  and a credential-free error log.
- **348b, 348c, 348d, 348f** check safe SQL metadata diagnostics, time travel
  and rollback past missing files, and an already-exists response for a
  registered table whose metadata file is missing.

## Run locally

`build-private.sh` compiles this repository and its sibling packages
(`iceberg-typescript`, `iceberg-sql`, `lakehouse-kafka-ts`, `delta-lake-ts`,
`parquet-typescript`) from their working trees, dirty files included, into
`node_modules/.cache/`. Other checkouts often rebuild their `dist/` folders,
which empties them for a while, and the private copies keep a run stable.
`run.sh` points every build override at those copies and sets `TMPDIR` to
`~/.cache/iceberg-scenario-tmp`, because `/tmp` is a small tmpfs.

```sh
test/scenarios-bulletproof/build-private.sh
test/scenarios-bulletproof/run.sh
```

To run one file, pass it to `run.sh`. `CONCURRENCY` sets the number of
files that run at once (default 2). Several sessions share this checkout;
set `BULLETPROOF_CACHE` to the same name for both scripts (for example
`BULLETPROOF_CACHE=bp-mine`) so that nobody rebuilds your copy mid-run.

Case 346 needs PostgreSQL 16 in `/usr/lib/postgresql/16/bin` and case 349
needs SeaweedFS (`SEAWEEDFS_BIN`); each is skipped when its binaries are
missing.
