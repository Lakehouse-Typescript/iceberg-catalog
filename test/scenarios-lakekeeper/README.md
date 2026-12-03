# Thirty Lakekeeper interoperability workflows

These opt-in cases (91–120) drive [Lakekeeper][lakekeeper], an Iceberg REST
catalog written in Rust, with the `iceberg-typescript` REST client and
in-process `iceberg-sql` sessions. Some cases also mix Lakekeeper with this
repository's catalog on the same S3 store. They check whether the TypeScript
stack behaves the same against a catalog it was not built with.

They are not part of `npm test`, any `package.json` script, or CI. Without
`LAKEKEEPER_STACK`, every case is skipped.

## Stack

`stack.mjs` starts a private PostgreSQL 16 cluster, a SeaweedFS server with
its S3 gateway, and Lakekeeper with two S3 warehouses (`scenarios` and
`tenant-b`). Every service listens on `127.0.0.1` on a free port. The client
holds no S3 keys by default; Lakekeeper signs each storage request.

```sh
LAKEKEEPER_BIN=/path/to/lakekeeper \
SEAWEEDFS_BIN=/path/to/weed \
LAKEKEEPER_STACK_ROOT=$HOME/.cache/iceberg-lakekeeper-scenarios \
  node test/scenarios-lakekeeper/stack.mjs /tmp/lakekeeper-stack.json
```

Wait for `Lakekeeper stack ready`, then run the cases in another shell.
Stop the stack with Ctrl+C; it deletes its data directory.

```sh
LAKEKEEPER_STACK=/tmp/lakekeeper-stack.json \
ICEBERG_CATALOG_DIST=node_modules/.cache/pipelines-dist \
  node --test --test-concurrency=2 "test/scenarios-lakekeeper/*.test.mjs"
```

`POSTGRES_BIN_DIR` defaults to `/usr/lib/postgresql/16/bin`. The suite was
written against Lakekeeper 0.15.1 and SeaweedFS 4.56. Each case creates its
own namespaces, so a long-running stack can be reused.

## Cases

- **91 — Remote-signed storage**
  - A keyless client writes and a static-key client reads the same rows.
    Lakekeeper writes gzip metadata; files stay under the table prefix.
- **92 — v3 types over S3**
  - `decimal(38,10)`, UUID, fixed, dates at both ends, `timestamptz_ns`,
    nested maps, `-0`, variants, and row lineage.
- **93 — Names and paging**
  - Unicode and nested namespaces, dotted table names, 130 tables across
    pages, and dots rejected inside namespace parts.
- **94 — Two warehouses**
  - Same names stay isolated; dropping in one leaves the other intact.
- **95 — Location ownership**
  - Overlapping, parent, foreign, and duplicate-registration locations are
    refused.
- **96 — Signer scope** (todo)
- **97 — Order lifecycle**
  - `INSERT`, `UPDATE`, `DELETE`, and `MERGE` replay at every snapshot and
    by timestamp.
- **98 — Partitioned CTAS**
  - `INSERT OVERWRITE … PARTITIONS` restates one region's files only.
- **99 — Write-audit-publish**
  - Branch writes and fast-forward; a stale branch cannot fast-forward.
- **100 — Changelogs**
  - Identifier fields pair updates; `TABLE_APPENDS` skips `MERGE` inserts.
- **101 — Evolution**
  - Rename, drop and re-add, and partition changes keep old snapshots exact.
- **102 — Maintenance**
  - Compaction and expiration clean S3; an authorized orphan sweep preserves
    live files.
- **103 — Twelve concurrent writers**
  - 1,800 rows, 36 snapshots, one linear history.
- **104 — Upsert vs. blind append**
  - A held `MERGE` commit never duplicates a key.
- **105 — Lost commit reply**
  - The failure is reported as unknown; an idempotent retry skips.
- **106 — Two-table commit**
  - All-or-nothing, including when a peer writes mid-commit.
- **107 — Stale writer after rename**
  - The write never lands in the rebuilt table.
- **108 — Signer refuses mid-write**
  - Nothing commits; uploaded files appear as orphan candidates.
- **109 — Federated join**
  - One SQL session joins a Lakekeeper fact to an iceberg-catalog dimension.
- **110 — Cross-catalog ETL**
  - Bronze in Lakekeeper, silver in iceberg-catalog, gold back in Lakekeeper.
- **111 — Migration to iceberg-catalog**
  - History and tags survive, multiple namespaces can be adopted, and
    Lakekeeper's drop without purge keeps files.
- **112 — Migration to Lakekeeper**
  - Only tables inside Lakekeeper's warehouse can be registered.
- **113 — Dual registration**
  - History forks; overwrite registration reconciles; a sweep spares the
    winner.
- **114 — Differential queries**
  - 3,000 seeded rows give identical answers from both catalogs.
- **115 — Soft delete**
  - Undrop restores the table but never replaces a live successor.
- **116 — Protection**
  - A protected table and namespace survive drops until unprotected; SQL
    `DROP TABLE` reaches the catalog.
- **117 — Format-version policy**
  - A v2-only warehouse refuses v3 until relaxed; then lineage starts.
- **118 — Views**
  - SQL creates and reads REST views; versions, replace, and rollback work.
- **119 — Kafka sink**
  - Exactly-once over remote signing, replay, and writer fencing.
- **120 — Metadata polling**
  - ETag polling sees commits; a rename removes the old name.

## Follow-up coverage

- **96 — Storage signer isolation**: verify warehouse-path authorization with
  a scoped authorizer.
- **120b — Conditional metadata polling**: verify that a matching weak ETag
  receives a `304` response.

[lakekeeper]: https://github.com/lakekeeper/lakekeeper
