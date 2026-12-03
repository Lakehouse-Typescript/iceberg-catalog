# Thirty streaming-lakehouse pipeline workflows

These opt-in cases (61–90) follow the extended scenarios (31–60). They exercise
the catalog's REST and SQL APIs, the `iceberg-typescript` REST client, and the
real `lakehouse-kafka-ts` Iceberg sink, so they run like a data platform runs.
Kafka topics are deterministic in-memory logs. The KafkaJS runner cases use the
fake consumer from `../lakehouse-kafka-ts/test/support/fake-kafka.mjs`. Every
catalog is a real SQLite-backed server on a loopback port.

They are not part of `npm test`, any `package.json` script, or CI.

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
- **68 — Over-eager retention**
  - Fail-closed `CHECKPOINT_EXPIRED` and a hand re-seeded checkpoint.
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

## Known gaps (reported as `todo`)

- **68, 90**: the uncommitted legacy-checkpoint merge in
  `lakehouse-kafka-ts/src/iceberg-sink.ts` walks the full snapshot ancestry
  for the legacy key. Any expired parent then throws `CHECKPOINT_EXPIRED`, even
  though the head snapshot holds the current checkpoint. Both cases pass
  against that package's last commit.
- **77b**: `iceberg-sql` rejects bare `CURRENT_TIMESTAMP` and `CURRENT_DATE`
  ("Unknown column") and does not support `current_timestamp()`.
- **81b**: `iceberg-sql` parses `ALTER TABLE … CREATE BRANCH/TAG` but not
  `DROP TAG` or `DROP BRANCH`.

## Run locally

Build a private copy of the catalog so other checkouts' rebuilds of `dist/`
cannot break a run. Point `TMPDIR` at a roomy disk:

```sh
npx tsc -p tsconfig.json --outDir node_modules/.cache/pipelines-dist \
  --noEmitOnError false --declaration false
TMPDIR=$HOME/.cache/iceberg-scenario-tmp \
ICEBERG_CATALOG_DIST=node_modules/.cache/pipelines-dist \
  node --test --test-concurrency=2 "test/scenarios-pipelines/*.test.mjs"
```

`LAKEHOUSE_KAFKA_TS_DIST` selects another `lakehouse-kafka-ts` build, in the
same way that `ICEBERG_CATALOG_DIST` and `DELTA_LAKE_TS_DIST` select other
builds.
