# Twelve all-TypeScript streaming workflows

These opt-in cases (309–320) follow the JVM edge cases in
`../scenarios-jvm-edge/`. The same data engineer now replaces the whole Java
streaming platform:

- a real `kafka-typescript` KRaft broker instead of Confluent Kafka;
- `lakehouse-kafka` instead of Kafka Connect;
- `flink-typescript` jobs instead of Flink;
- this catalog instead of Polaris.

Each file starts one in-process broker on free loopback ports and shares it
across its cases. Every case starts its own SQLite-backed catalog server and
checks Iceberg against what the broker holds or against an oracle computed
in plain JavaScript.

They are not part of `npm test`, any `package.json` script, or CI.

## Cases

### A real broker into Iceberg (`309-314`)

The real `lakehouse-kafka` runner (`runKafkaJsSink`) reads the broker
through a KafkaJS-shaped adapter over Fetch and ListOffsets
(`realKafkaJsConsumer` in `streaming.mjs`).

- **309 — Two crashes**
  - A pod dies mid-stream and its replacement starts from stale group
    offsets; the runner seeks to the Iceberg checkpoint. Iceberg ends
    exactly at the broker's end offsets.
- **310 — Transactional producers**
  - `read_committed` lands committed and non-transactional records only,
    with no false alarm from marker gaps. `read_uncommitted` lands aborted
    money.
- **311 — Retention outruns a lagging sink**
  - `DeleteRecords` removes unread offsets; the runner fails with
    `OFFSET_RETENTION_GAP`, and a new source ID resumes after the gap that
    SQL can list.
- **312 — Broker restart mid-stream**
  - Acknowledged records survive and the sink resumes exactly once.
- **313 — Large documents**
  - 600 KB JSON values arrive byte for byte.
- **314 — The real wire format**
  - NULL versus empty keys and values, binary keys, repeated and NULL
    headers, and a 10,000-byte key round-trip into Iceberg.

### Flink jobs into Iceberg (`315-320`)

Jobs read Kafka through a checkpointed source (`flinkKafkaSource`) and write
through `restIcebergCheckpointedAppendSink` to this catalog.

- **315 — Crash and restart**
  - A restart strategy restores the source from its checkpoint; only the
    tail replays, and the summaries carry Flink's commit markers in order.
- **316 — Resume from file checkpoints**
  - A killed job resumes from `FileCheckpointStorage`. A stateless rerun
    with the same sink identity is refused instead of doubling the table.
- **317 — Event-time windows and a late-data DLQ**
  - Per-minute counts in an `hours()`-partitioned table and late clicks in
    a DLQ table match the oracle exactly (todo for a bounded job's last
    windows).
- **318 — Flink tails an Iceberg table**
  - A continuous append source keeps going through compaction, manifest
    rewrites, and a delete, without duplicates.
- **319 — Two writers on one table**
  - `lakehouse-kafka` and a Flink job commit concurrently and restart on
    heads written by the other, exactly once.
- **320 — Savepoint upgrade**
  - A v2 graph with a new filter restores v1's keyed balances by UID and
    keeps the Iceberg sink identity.

## Open issues

- **309–314 startup**: a single-node broker takes about 40 s to start; it
  waits on the KRaft metadata high watermark.
- **309–314 group consumer**: `KafkaConsumer.poll()` fails because the
  client sends `OffsetFetch` v9 with a non-flexible request header and the
  broker drops the connection.
- **317b**: a bounded job with event-time windows fails with "Iceberg sink
  finished with rows outside a checkpoint": the final checkpoint runs
  before the end-of-input watermark fires the last windows. Case 317
  closes the windows with a far-future sentinel event instead.

The kafka-typescript working tree also needs two fixes before a broker
starts at all. Apply them to a private build until they land:

- `loadKafkaStorageIdentity` returns no `path`, so
  `KafkaLogManager.open` reports that the primary log directory
  "conflicts with a static controller voter". Compare against the first
  configured directory instead.
- The KRaft `LeaderChange` control batch goes through the client append
  path, which refuses control batches (`flink-kafka-workloads` finding K0).
  Append it through a broker-internal path.

## Run locally

Compile the siblings from their working trees into private folders, as for
the JVM edge cases, and point the dist variables at them:

```sh
TMPDIR=$HOME/.cache/iceberg-scenario-tmp \
ICEBERG_CATALOG_DIST=node_modules/.cache/jvm-edge-dist \
KAFKA_TS_DIST=<kafka-typescript build>/dist \
FLINK_TS_DIST=<flink-typescript build>/dist \
  node --test --test-concurrency=2 "test/scenarios-streaming-ts/*.test.mjs"
```

`LAKEHOUSE_KAFKA_TS_DIST`, `DELTA_LAKE_TS_DIST`, and `PARQUET_TS_DIST` select
the other sibling builds.
