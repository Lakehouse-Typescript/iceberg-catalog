# Thirty streaming-lakehouse pipeline workflows

These opt-in cases (61–90) follow the extended scenarios (31–60). They exercise
the catalog's REST and SQL APIs, the `iceberg-typescript` REST client, and the
real `lakehouse-kafka` Iceberg sink, so they run like a data platform runs.
Kafka topics are deterministic in-memory logs. The KafkaJS runner cases use the
fake consumer from `../lakehouse-kafka-ts/test/support/fake-kafka.mjs`. Every
catalog is a real SQLite-backed server on a loopback port.

Run `npm run test:scenarios-pipelines` to exercise the catalog and Kafka sink
together across all thirty workflows.

## Cases

- **61 — Clickstream redelivered after a rebalance**
  - Overlapping and duplicate fetches land once per offset.
- **62 — Compacted account-state topic**
  - Sparse offsets up to 2^63−2 and stragglers behind the checkpoint.
- **63 — EU and US topics share one table**
  - Independent checkpoints and the `allow-existing` guard.
- **64 — Zombie consumer after a rebalance**
  - Writer-epoch fencing against a real catalog.
- **65 — Recreated payments topic**
  - Approved resets; stale incarnations stay out.
- **66 — Raw JSON ledger bytes**
  - Unsafe integers, `decimal(38,9)`, tombstones, binary headers.
- **67 — GDPR erasure under streaming**
  - Replay, rewrite, expiry, and a physical orphan sweep.
- **68 — Snapshot expiry with a durable checkpoint**
  - Replays safely and resumes from the retained table-property checkpoint.
- **69 — Debezium-style CDC into silver**
  - `MERGE` from `TABLE_APPENDS` with latest-per-key; idempotent rerun.
- **70 — Incremental energy rollup**
  - `TABLE_APPENDS` misses deletes that `TABLE_CHANGES` reports.
- **71 — SQL backfill racing the sink**
  - No lost rows or offsets under commit conflicts.
- **72 — Write-audit-publish on a branch**
  - Rejected audit rewinds the branch and its checkpoint.
- **73 — Sessionization**
  - Strict 30-minute gap, ties, late arrivals, midnight.
- **74 — Producer-retry dedupe**
  - `NULL` keys collapsing in `ROW_NUMBER`; CTAS silver and quarantine.
- **75 — Late sales restatement**
  - `INSERT OVERWRITE … PARTITIONS` leaves the closed hour's file alone.
- **76 — First- and last-touch attribution**
  - `MIN_BY`/`MAX_BY` keep `NULL` direct touches; 7-day window.
- **77 — Data-quality monitor**
  - Transaction markers vs real offset loss; freshness SLA.
- **78 — Running ledger balances**
  - 1,200 seeded rows checked against a BigInt model.
- **79 — Rename while a stale mapper runs**
  - Unknown fields fail closed; time travel keeps the old schema.
- **80 — Partition evolution mid-stream**
  - `days` → `hours` + `bucket` with exact filters across specs.
- **81 — End-of-day tag**
  - Survives restatement and expiry until it is dropped.
- **82 — Client SQL vs server SQL**
  - NaN, ±0, infinities, and UTF-8 ordering across pruned files.
- **83 — Client row edits and SQL DML**
  - `scanChanges` and `TABLE_CHANGES` agree on every change.
- **84 — Two-table stock move**
  - Atomic abort; no lost update under a concurrent SQL write.
- **85 — Lost commit acknowledgement**
  - A durable commit is never applied twice.
- **86 — Catalog restart mid-stream**
  - The sink resumes exactly once on the same database.
- **87 — Split-brain consumers**
  - Same writer epoch, concurrent commits, no duplicates or gaps.
- **88 — Purged bronze table**
  - KafkaJS runner rebuild, then `OFFSET_RETENTION_GAP`.
- **89 — Poison pill**
  - Partition stops; a dead-letter mapper lands it.
- **90 — Routine snapshot expiry**
  - A healthy stream keeps running after expiry.

## Run locally

The script builds a private catalog copy so other checkouts' rebuilds of `dist/`
cannot break a run. Build the sibling projects in dependency order, then run the
pipeline suite:

```sh
npm run build --prefix ../iceberg-typescript
npm run build --prefix ../iceberg-sql
npm run build --prefix ../delta-lake-ts
npm run build --prefix ../lakehouse-kafka-ts
npm run test:scenarios-pipelines
```

`ICEBERG_CATALOG_DIST`, `DELTA_LAKE_TS_DIST`, and `LAKEHOUSE_KAFKA_TS_DIST` can
select other builds for the corresponding projects.
