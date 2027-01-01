# Catalog performance workloads

This suite compares common Iceberg REST catalog behavior across
`iceberg-catalog`, Apache Polaris, and Lakekeeper. It uses the same HTTP
client, PostgreSQL profile, local S3-compatible storage, fixture metadata,
request rate, and concurrency for each service. SQL service workloads can be
measured in a complementary profile.

## Workload matrix

| ID | Workload | Fixture and measured operation |
| --- | --- | --- |
| 01 | Config lookup | Repeated authenticated `GET /v1/config` after startup warmup. |
| 02 | Empty namespace listing | `GET /v1/namespaces?pageToken=&pageSize=100` against an empty catalog. |
| 03 | Small namespace listing | First page of 100 namespaces from the 201-namespace pilot fixture. |
| 04 | Large namespace first page | First page of 100 namespaces from a catalog with 100,000 namespaces. |
| 05 | Large namespace continuation | A middle page of 100 namespaces from the same 100,000-namespace fixture. |
| 06 | Deep namespace listing | First page below a four-level namespace path with 10,000 descendants. |
| 07 | Namespace creation | Create a fresh one-level namespace with two properties. |
| 08 | Namespace lookup | Repeated load of an existing namespace with eight properties. |
| 09 | Namespace property update | Update two properties on an existing namespace. |
| 10 | Empty namespace deletion | Delete a fresh empty namespace. |
| 11 | Empty table listing | List tables in an existing empty namespace. |
| 12 | Large table first page | First page of 100 table identifiers from a namespace with 10,000 tables. |
| 13 | Large table middle page | A middle page of 100 identifiers from the same 10,000-table fixture. |
| 14 | Large table final page | Final page of 100 identifiers from the same fixture. |
| 15 | Full small table listing | Return all 1,000 identifiers in one response. |
| 16 | Full large table listing | Walk every page of the 100,000-table fixture at page size 1,000; record sweep time and page count. |
| 17 | Minimal table creation | Create a table with three primitive fields before the first snapshot. |
| 18 | Wide table creation | Create a table with 200 fields, 20 properties, and a partition spec. |
| 19 | Table metadata before the first snapshot | Repeated `GET` for a table with a 20-field schema and an empty snapshot list. |
| 20 | Cold single-snapshot load | First `GET` for a one-snapshot table after restarting the service and clearing its persistent validation cache. |
| 21 | Warm single-snapshot load | Repeated `GET` for that table after the first validated load. |
| 22 | Cold history load | First `GET` for a table with 100 snapshots and 100 manifest lists after restarting the service and clearing its persistent validation cache. |
| 23 | Warm history load | Repeated `GET` for the same 100-snapshot table after validation warmup. |
| 24 | Referenced snapshots load | `GET` with `snapshots=refs` for a table with 1,000 snapshots and 10 retained refs. |
| 25 | HEAD table metadata | Repeated `HEAD` for an existing table with 100 snapshots. |
| 26 | ETag revalidation | `GET` with a matching `If-None-Match` value; measure the 304 path. |
| 27 | Table registration | Register an existing metadata file under a fresh name and unregister it; report each request and the full sequence. Prepare one metadata file per client and purge it after the timed phase. |
| 28 | Metadata property commit | Commit a two-property update to an existing table; report 409 conflicts separately. |
| 29 | Rename and drop lifecycle | Prepare one table per client before timing, then rename it and drop the renamed table; report each request and the full sequence. |
| 30 | Mixed contention | 32 clients run 70% table and namespace reads, 20% hot-table property commits, and 10% table creates/drops; report 409 conflicts separately. |

## Fixture and run profile

Use the same PostgreSQL major version, connection-pool limit, CPU allocation,
memory limit, storage backend, authentication policy, and table fixtures for
all three services. Pin each service image or build revision and record its
configuration with the result. Use a local S3-compatible object store so all
services see the same network and object latency.

Create and verify fixtures before measurement. Keep fixture setup, cleanup,
and cache clearing outside timed samples. Run cold and warm table reads as
separate cases. Use the same prepared request shapes and a persistent HTTP
connection pool for every service. Randomize service order between rounds.
Run each cold case by itself after restarting all three services and clearing
persistent validation caches before starting the runner. Use the same
request-log policy for every service, and record the selected policy with the
result.

For each workload, run a 15-second warmup followed by three 60-second rounds
at concurrency 1, 8, and 32. Record request count, successful request count,
error count, p50, p95, p99, and throughput. Record CPU and resident memory
for each service during every round. Report p95 latency and throughput
together so the results show both interactive and saturated behavior.

Workloads 28 and 30 also report `conflictResponses` and `conflictSequences`;
successful throughput uses only the status codes accepted by each workload.

Store raw samples and a summary alongside the service revision, runtime,
PostgreSQL version, storage configuration, CPU model, memory limit, and
workload fixture version. Compare only successful operations with matching
response semantics and include status-code counts in each result.

## Running a comparison

The JSON profile at `bench/rest-profile.example.json` shows the service URLs
and OAuth or bearer authentication. The 30 executable request sequences live
in `bench/rest-workloads.mjs`. Provide credentials through
`ICEBERG_CATALOG_BENCH_TOKEN`,
`POLARIS_BENCH_CLIENT_SECRET`, and `LAKEKEEPER_BENCH_TOKEN`. The runner requests
the Polaris token before timing and keeps credentials out of the summaries.

Prepare the large table-list fixtures through the same REST routes used in the
comparison. For example, seed the 10,000-table namespace with:

```sh
node bench/seed-tables.mjs bench/rest-profile.example.json \
  --namespace bench-tables-10000 --count 10000
```

Use `bench-tables-1000` with `--count 1000` for workload 15, and
`bench-tables-100000` with `--count 100000` for workload 16. The seeder creates
the namespace when needed, uses stable table names, and safely resumes existing
fixtures.

Workloads 17 and 18 time table creation independently. Their tables are
removed after each timed phase with storage purge disabled. Workload 27 prepares
one metadata file per client, then measures registration and unregistration as
a sequence before purging the fixture after the phase. Workload 29 prepares
one table per client and runs one rename/drop sequence. Fixture creation and
cleanup stay outside each timed request window.

Workload 7 cleans up created namespaces after each phase. Workload 10 prepares
a batch of empty namespaces before timing and removes any unused fixtures after
the phase.

Run a short pilot with:

```sh
node bench/rest-load.mjs bench/rest-profile.example.json \
  --warmup-ms 2000 --duration-ms 5000 --rounds 2 \
  --concurrency 1,8 \
  --workload 01-config-lookup \
  --workload 03-small-namespace-first-page \
  --out /path/to/results/pilot.json
```

Use `--workload <id>` to select one workload, or pass it more than once to
select several. The result records request and sequence latency percentiles,
throughput, response sizes, status counts, and pagination page totals. Set
`includeRawSamples` in the profile when raw latency arrays are useful for later
analysis. Each workload declares its fixture and any setup and cleanup steps;
create the documented large fixtures before selecting those workloads.

The local file-version lookup used by warm snapshot validation can be measured
in isolation with `npm run build && node bench/local-file-versions.mjs 1000 7`.
The script emits JSON with the recursive-list and batched-stat medians and
confirms that both paths return matching file versions.

The remote snapshot-validation cache can be measured with
`npm run build && node bench/remote-snapshot-validation.mjs 1000 3`. This
generates 1,000 snapshots with three empty manifests each, counts object reads
and file-version checks for a cold load, a warm load, and an expired-cache load.
Its synthetic FileIO models local version checks. Use the
REST workloads above for service-level timing against a configured object store.
The output includes median and p95 latency across 15 warm validations and
counts their object reads and version checks.
