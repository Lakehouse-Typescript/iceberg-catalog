# Thirty extended lakehouse stress scenarios

These opt-in cases extend the first 30 without changing the default test glob.
They model two demanding data-engineering workloads: HFT market data and
frontier-model training data. Each repo contributes three scenarios to each
workload. They run locally against the checked-out TypeScript catalog, Iceberg
client, SQL engine, Delta library, and Kafka adapters. Expected values come
from explicit fixture data; the Kafka group also drives real Iceberg and Delta
adapters through a restart and replay.

## Cases: 15 HFT and 15 model-data scenarios

| Case | Workload | Stress point |
| --- | --- | --- |
| 31 | HFT | Book updates with nullable depth, empty depth, and untrusted feed tags |
| 32 | HFT | Pre-epoch nanoseconds, 64-bit event IDs, and 38-digit notionals |
| 33 | Model data | Heterogeneous training-trace variants and nested annotation bytes |
| 34 | Model data | Nested label drop/re-add with fresh field IDs and no old-value resurrection |
| 35 | HFT | Failed batch validation leaves the published snapshot head unchanged |
| 36 | Model data | Training snapshot remains reproducible after deletes and file rewrite |
| 37 | HFT | Namespace path attacks and encoded venue/feed identities |
| 38 | Model data | Same corpus table names isolated across warehouse tenants |
| 39 | HFT | Sixteen concurrent writers commit 2,048 uniquely identified events |
| 40 | Model data | Fresh-client recovery after a lost training-ingest acknowledgement |
| 41 | Model data | Duplicate schema IDs rejected before a table pointer is registered |
| 42 | HFT | Independent REST clients recover exact 64-bit event and snapshot IDs |
| 43 | Model data | Missing, empty, and null token slots through outer `UNNEST` |
| 44 | HFT | Venue rollups distinguish source NULLs from generated totals |
| 45 | HFT | Duplicate order corrections fail without a partial `MERGE` snapshot |
| 46 | Model data | One poison row aborts an 80-row training ingest atomically |
| 47 | Model data | Exact token-cost decimals through `UNION`, aggregation, and casts |
| 48 | HFT | Late trade busts preserve state and emit auditable change records |
| 49 | Model data | Column-mapped corpus rename preserves old files and historical schema |
| 50 | HFT | Independent producer transaction IDs and stale replay |
| 51 | HFT | A poisoned risk batch publishes none of its valid surrounding rows |
| 52 | Model data | Redaction preserves Delta row IDs and CDF preimages |
| 53 | Model data | Unknown reader features fail closed before corpus rows escape |
| 54 | HFT | V2 checkpoint reload across commits and restore to a risk snapshot |
| 55 | HFT | Duplicate order-event delivery across partitions and exact safe offsets |
| 56 | Model data | Conflicting examples at one source offset rejected before fanout |
| 57 | Model data | Poison example mapping fails before either lakehouse sink writes |
| 58 | HFT | One lagging sink holds the safe consumer offset behind the fast sink |
| 59 | Model data | Unsafe numeric offsets and wrong-topic records rejected before writes |
| 60 | HFT | Real dual sinks persist and replay a high-offset batch exactly once |

## Run locally

Build the checked-out packages in dependency order, then run just these files:

```sh
npm --prefix ../iceberg-typescript run build
npm --prefix ../iceberg-sql run build
npm --prefix ../delta-lake-ts run build
npm --prefix ../lakehouse-kafka-ts run build
npm run build
node --test --test-concurrency=1 test/scenarios-extended/*.test.mjs
```

## Compatibility basis

Iceberg type, snapshot, partition, and row-lineage expectations follow the
[Iceberg specification][iceberg-spec]. REST namespace and table operations
follow the [REST Catalog specification][rest-spec], implemented by the
[Polaris REST API][polaris-api]. Commit retry expectations use the Java
implementation's [`SnapshotProducer`][snapshot-producer]. Spark SQL write and
overwrite behavior follows the [Iceberg Spark write guide][spark-writes].
Delta transaction, feature, deletion-vector, and checkpoint expectations use
the [Delta Transaction Protocol][delta-protocol].
These fixtures execute against the checked-out TypeScript stack. Spark, Java,
and Polaris define compatibility expectations here; they are not runtime
dependencies of this local suite.

This directory is intentionally opt-in; the local command above does not add
these cases to the existing CI job.

[iceberg-spec]: https://iceberg.apache.org/spec/
[rest-spec]: https://iceberg.apache.org/rest-catalog-spec/
[polaris-api]: https://github.com/apache/polaris/blob/main/spec/iceberg-rest-catalog-open-api.yaml
[snapshot-producer]: https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/SnapshotProducer.java
[spark-writes]: https://iceberg.apache.org/docs/latest/spark-writes/
[delta-protocol]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md
