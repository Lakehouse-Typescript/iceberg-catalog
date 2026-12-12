# Adversarial lakehouse workflows

Cases 381–410 use exact Kafka coordinates, independent SQL result oracles,
and catalog pointers to check that apparently successful recovery still
publishes the right rows. They build on the migration and game-day suites.

- **381–386** exercise asymmetric fan-out watermarks, broker commit failure,
  retention gaps, tombstone-only checkpoints, conflicting deliveries, and
  malformed replay coordinates.
- **387–392** exercise partial cherry-picks, replay after promotion, topic
  incarnation rollback, snapshot expiration, branch name reuse, and rollback
  of a checkpoint-only snapshot.
- **393–398** exercise atomic commit requirements, a repeated table change,
  a parked checkpoint commit, replacement UUIDs, namespace aliasing, and
  idempotency keys reused with different bound parameters.
- **399–404** use exact SQL answers for large integers, decimal cancellation,
  NULL anti joins, multiset differences, window peers, and NULL-safe MERGE.
- **405–407** check mixed partition specs before and after physical rewrite,
  v3 deletion vectors, and byte-order range pruning.
- **408–410** exercise a real SQLite catalog process killed with SIGKILL and
  a live single-node TypeScript Kafka broker. The live tests use Kafka wire
  fetches and broker offsets through the streaming suite's KafkaJS-shaped
  adapter, which stores consumer-group commits in a test-owned map.

Run from the catalog root. The private build uses current working-tree files.

```sh
bash test/scenarios-bulletproof/build-private.sh
bash test/scenarios-stack-adversarial/run.sh
```

Pass one or more test files to run a subset. Node test flags may precede
the file arguments. The live broker file also uses the sibling
`kafka-platform` and `flink-typescript` builds. Set `KAFKA_PLATFORM_DIST` and
`FLINK_TS_DIST` to select alternate build directories.
