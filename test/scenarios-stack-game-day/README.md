# TypeScript lakehouse migration game day

Thirty local workflows (351–380) follow an engineer moving from Polaris,
Lakekeeper, Spark, Iceberg Java, and Kafka Connect to the TypeScript stack.
They use a SQLite-backed Iceberg REST catalog, the Iceberg TypeScript client,
HTTP and in-process Iceberg SQL, and the Lakehouse Kafka Iceberg sink. Kafka
inputs and broker behavior are deterministic fixtures. The REST server, SQL
execution, catalog database, and Iceberg data files are real.

- **351–356** cover archive commit outage, mapping failure before publication,
  durable quarantine, checkpoint read outage, crossed destination progress,
  and a lost archive ACK.
- **357–362** cover blue-green KafkaJS group cutover, topic names shared across
  clusters, approved topic recreation, sparse offsets after partition
  expansion, mixed-topic input, and epoch fencing.
- **363–368** cover column rename with time travel, drop and re-add with fresh
  field IDs, rolling optional-column rollout, required field validation,
  partition spec evolution, and unsafe narrowing.
- **369–374** cover NULL versus empty groups, exact large-integer refund
  reconciliation, latest sparse records, deletion across redelivery, a live
  invoice view, and silver MERGE replay.
- **375–380** cover catalog restarts, UUID-preserving rename, replacement table
  fencing, settlement tags, tag write protection, and branch projections.

The schema and snapshot expectations follow the Apache Iceberg specification
and Java branching semantics. [Iceberg spec][spec] · [Java branching][branches]

[spec]: https://github.com/apache/iceberg/blob/main/format/spec.md
[branches]: https://iceberg.apache.org/docs/latest/branching/

From the catalog root, build the current working trees and run the suite.

```sh
bash test/scenarios-bulletproof/build-private.sh
bash test/scenarios-stack-game-day/run.sh
```

Pass a test file to run its six workflows. Set `CONCURRENCY` to choose the
number of files to run in parallel. The runner uses the existing private build
cache for this catalog and its sibling packages, so rebuild after source edits.
Invoke it directly for local verification.
