# Thirty rigorous lakehouse fixtures

These fixtures exercise realistic data-engineering workflows across protocol,
type, concurrency, scale, and recovery scenarios. Each numbered case has a
matching Spark and Polaris reference case in `test/scenarios-reference/`.

The [Iceberg Table Specification][iceberg-spec] and
[Iceberg REST Catalog Specification][rest-spec] define the Iceberg and catalog
expectations. The reference stack runs Apache Iceberg's Java Spark runtime
through Spark SQL and commits through Polaris; its setup is in
`test/reference/stack.mjs`. Delta behavior follows the
[Delta Transaction Protocol][delta-protocol].
The local Kafka fixture also loads the compiled `lakehouse-kafka-ts`
acceptance scenario when that sibling package is built.

## Scenarios

- **01 — Kafka orders into Delta bronze and an Iceberg exactly-once sink**
  - Per-partition offsets, snapshot checkpoints, replay, writer fencing,
    topic recreation, dual-sink recovery, and retries with exact 64-bit Delta
    transaction IDs.
- **02 — Commit requirements and atomic branch promotion**
  - REST commit requirements, ordered updates, branch heads, and coordinated
    multi-table promotion.
- **03 — CRM rename chains and writer handles**
  - Table identity, rename, metadata refresh, cached handles, and commit
    fencing.
- **04 — Flight operations across clock skew and time travel**
  - Snapshot timestamps, microsecond boundaries, time zones, and out-of-order
    clocks.
- **05 — Mega-commit backfill with 400 files**
  - Manifest scaling, empty commits, result limits, compaction, expiration, and
    Delta V2 checkpoint sidecars with retained ingest progress.
- **06 — CRM schema evolution with dropped and reused names**
  - Stable field IDs, nested evolution, equality deletes, identifier fields,
    and historical schemas.
- **07 — Legacy order migration through type promotion**
  - Supported promotions, old-file bounds, partition stability, and time
    travel.
- **08 — Sensor feeds with NaN, infinities, and signed zero**
  - Floating-point values, metrics, predicates, grouping, ordering, and wire
    encoding.
- **09 — Marketplace string and binary metrics**
  - Truncated bounds, metrics modes, predicate pruning, and equality-delete
    planning.
- **10 — Flight schedules across daylight-saving changes**
  - UTC instants, wall-clock timestamps, DST gaps and folds, and pre-epoch
    precision.
- **11 — Inventory MERGE across four table layouts**
  - Match cardinality, NULL keys, clause order, numeric equality, and row-level
    mutations.
- **12 — Daily partition replacement across spec generations**
  - Dynamic and static overwrite, late data, NULL partitions, and partition
    evolution.
- **13 — DML differential fuzz against a three-valued-logic model**
  - Seeded inserts, updates, deletes, NULL predicates, and snapshot replay.
- **14 — Predicate pushdown across physical layouts**
  - SQL three-valued logic, file pruning, residual filters, and numeric edge
    values.
- **15 — Compaction racing with deletes**
  - Row-level delete applicability, concurrent commits, retries, and correct
    row visibility, plus Delta deletion-vector identity and change-feed parity.
- **16 — Bitemporal insurance restatements**
  - Transaction-time snapshots, valid-time intervals, exact premium arithmetic,
    and reproducible closes.
- **17 — Feature-store point-in-time joins**
  - As-of joins, leakage checks, late features, reproducible tags, and serving
    skew.
- **18 — Delta event replay into Iceberg projections**
  - Delta transaction markers, idempotent batch replay, change-data feed,
    duplicate and malformed events, incremental rebuilds, and writer races.
- **19 — Fraud-ring graph investigation**
  - Recursive queries, cycles, components, recursion limits, and unusual
    identifiers.
- **20 — Sensor time-series gap filling**
  - Dense calendars, interpolation, outages, timestamp windows, and boundary
    readings.
- **21 — FX triangulation and allocation**
  - Exact decimals, minor-unit rounding, and deterministic remainder
    allocation.
- **22 — Fiscal calendar reporting at date extremes**
  - ISO week 53, 4-4-5 periods, month ends, and representable date boundaries.
- **23 — Multilingual search and keyset pagination**
  - Unicode casing, code points, UTF-8 ordering, and stable page tokens.
- **24 — Returns, refunds, and payment reconciliation**
  - Signed money, duplicate settlements, PSP corrections, and balanced close
    totals.
- **25 — Late dimensions and inferred members**
  - SCD1/SCD2, surrogate-key races, inferred rows, and referential integrity.
- **26 — Complex REST payloads and commit bodies**
  - JSON framing, prototype-shaped keys, 64-bit IDs, deep nesting, and safe
    error handling.
- **27 — Secure BI parameter binding**
  - Bound SQL values, nested parameters, namespace scope, and typed limits.
- **28 — Warehouse recovery after catalog loss**
  - Metadata-chain discovery, registration, pointer refresh, crash cleanup, and
    resumed writes, plus recovery through a prior Delta V2 checkpoint and a
    surviving commit tail.
- **29 — Deferred server-side scan planning**
  - Paged scan tasks, cancellation, filter correctness, deletes, time travel,
    and token validation.
- **30 — Snapshot expiration during active exports**
  - Retention, pinned reads, concurrent rewrites, orphan cleanup, and
    stream-slot recovery.

The local fixtures exercise the TypeScript catalog, Iceberg client, and SQL
engine together. Delta protocol behavior is checked directly for transaction
replay, change feeds, checkpoints, and deletion vectors. The reference fixtures
check Iceberg behavior through Spark and Polaris, with independent data oracles
for SQL behavior that is engine-specific.

To include the real Kafka adapter acceptance fixture, build the sibling
package before running the local scenario set:

```sh
npm --prefix ../lakehouse-kafka-ts run build
npm run test:scenarios
```

[iceberg-spec]: https://iceberg.apache.org/spec/
[rest-spec]:
  https://iceberg.apache.org/rest-catalog-spec/
[delta-protocol]:
  https://github.com/delta-io/delta/blob/master/PROTOCOL.md
