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
| 31 | HFT | Nullable book depth and hostile feed tags |
| 32 | HFT | Pre-epoch nanoseconds, 64-bit event IDs, and 38-digit notionals |
| 33 | Model data | Training variants and nested annotation bytes |
| 34 | Model data | Nested field re-add with fresh IDs |
| 35 | HFT | Failed batch leaves the snapshot head unchanged |
| 36 | Model data | Delete and rewrite preserve a pinned snapshot |
| 37 | HFT | Namespace path attacks and encoded venue/feed identities |
| 38 | Model data | Same table names isolated across warehouse tenants |
| 39 | HFT | Sixteen writers preserve 2,048 unique events |
| 40 | Model data | Fresh-client recovery after a lost commit acknowledgement |
| 41 | Model data | Reject duplicate schema IDs before table registration |
| 42 | HFT | REST clients preserve 64-bit event and snapshot IDs |
| 43 | Model data | Missing, empty, and null tokens through outer `UNNEST` |
| 44 | HFT | Venue rollups distinguish source NULLs from generated totals |
| 45 | HFT | Reject duplicate corrections without a partial `MERGE` |
| 46 | Model data | One poison row aborts an 80-row training ingest atomically |
| 47 | Model data | Exact token-cost decimal aggregation |
| 48 | HFT | Late trade busts preserve state and emit auditable change records |
| 49 | Model data | Column-mapped rename preserves historical schema |
| 50 | HFT | Independent producer transaction IDs and stale replay |
| 51 | HFT | Poison risk row aborts the batch atomically |
| 52 | Model data | Redaction preserves Delta row IDs and CDF preimages |
| 53 | Model data | Unknown reader features fail closed |
| 54 | HFT | Checkpoint restore to a pinned risk snapshot |
| 55 | HFT | Duplicate event delivery writes once per offset |
| 56 | Model data | Reject conflicting source offsets before fanout |
| 57 | Model data | Poison mapping fails before either sink writes |
| 58 | HFT | Lagging sink holds the safe consumer offset |
| 59 | Model data | Reject unsafe offsets and wrong-topic records |
| 60 | HFT | Dual sinks persist and replay a high offset once |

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
[Polaris REST API][polaris-api]. Commit retry expectations follow Java snapshot
producer behavior. Spark SQL write and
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
[polaris-api]: https://github.com/apache/polaris/tree/main/spec
[spark-writes]: https://iceberg.apache.org/docs/latest/spark-writes/
[delta-protocol]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md
