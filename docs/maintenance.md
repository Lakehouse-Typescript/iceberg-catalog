# Scheduled maintenance

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The maintenance management API is separate from the Iceberg REST API. SQLite
and PostgreSQL store maintenance policies and task state in the catalog
database. Its path starts with
`/management/v1/warehouse/{catalog-name}`. Built-in catalogs use `iceberg` by
default.

Listing or resolving policies and viewing task statistics require catalog
`read` permission. Creating, changing, or deleting a policy requires catalog
`write` permission. Also configure the management action check; CLI and Docker
deployments provide it through `ICEBERG_CONFIG_MODULE`. See
[authentication and authorization](authorization.md).

Set `ICEBERG_ACCESS_TOKEN` to an access token accepted by the configured
authenticator before sending the request below.

Create a warehouse policy for orphan-file cleanup:

```sh
curl http://127.0.0.1:8181/management/v1/warehouse/iceberg/maintenance-policies \
  -X PUT \
  -H "authorization: Bearer $ICEBERG_ACCESS_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"type":"system.orphan-file-removal","scope":{"type":"warehouse"},"content":{"version":"1","enabled":true,"config":{"dry-run":true}}}'
```

This policy starts in dry-run mode and lists candidate files while
leaving storage intact.

## Policies and actions

Policies can target a warehouse, namespace, or table. When multiple policies
apply, the most specific policy overrides the settings it defines. Omit
`content.config` to use the action's defaults. The server validates supplied
settings for the selected action before passing the policy to the backend. Use
`GET /maintenance-policies` to list policies,
`POST /maintenance-policies/resolve` to resolve one for a resource, and
`DELETE /maintenance-policies` to remove one. Delete requests include the
policy `type` and `scope` in the JSON body. Lists accept `pageSize` and
`pageToken`; `GET /tasks/stats` returns task counts by type.

Policy resolution returns a `policies` array. Each applicable policy includes
`appliedAt` to show whether the setting came from the warehouse, namespace, or
table scope, along with its effective config and policy ID.

Supported actions:

- `system.snapshot-expiry` removes old snapshots using table retention
  settings. Set `max-snapshot-age-ms` or `min-snapshots-to-keep`. Use
  `cleanup-level` values `none`, `metadata-only`, or `all` to choose cleanup.
- `system.orphan-file-removal` finds older storage files for review or cleanup.
  It waits seven days by default. Set `older-than-ms` for the minimum age and
  `dry-run: false` to remove eligible files.
- `system.data-compaction` rewrites data files to improve table layout.
- `system.manifest-rewrite` rewrites table manifests. Set `target-size-bytes`
  or choose `content` as `data`, `deletes`, or `all`. Set
  `refresh-statistics: true` to refresh statistics while rewriting native v4
  data manifests.
- `system.position-delete-rewrite` consolidates position-delete files. Use
  `min-input-files`, `max-files-to-rewrite`, `rewrite-all`, and
  `rewrite-job-order` to shape the work.
- `system.equality-delete-conversion` converts equality deletes into position
  deletes on format v3 and later tables.
- `system.dangling-delete-removal` removes delete files whose target
  data files have all left the live set.

Create an enabled policy before the worker schedules an action. Orphan-file
cleanup uses dry-run mode by default. `interval-ms` controls how often an
action runs; the default is one day and the shortest interval is one minute.
Snapshot and orphan-file age settings have a 24-hour minimum. Set
`disable-min-age-check: true` for a shorter age. Cleanup follows the table's
`gc.enabled` property.

For compaction, set `min-input-files` or `max-files-to-rewrite` to control the
work. Set `target-file-size-bytes` to override the table’s
target for this policy.

## Streaming tables

Set the Kafka sink's batch wait to match the table's freshness target. A flush
can create a table commit and small writes can leave small data files. Schedule
compaction to combine eligible files, then expire snapshots according to the
time-travel and recovery window the table needs. Compaction and snapshot
expiration address different growth: compaction rewrites data files, while
expiration prunes snapshot history.

For example, these table policies compact eligible files every 15 minutes and
retain snapshots for at least seven days, with a floor of 100 snapshots. Adjust
the interval and retention values to the table's write rate, time-travel needs,
and recovery window:

```sh
POLICIES=http://127.0.0.1:8181/management/v1/warehouse/iceberg/maintenance-policies

curl "$POLICIES" -X PUT \
  -H "authorization: Bearer $ICEBERG_ACCESS_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"type":"system.data-compaction","scope":{"type":"table","identifier":{"namespace":["bronze"],"name":"events"}},"content":{"version":"1","enabled":true,"config":{"interval-ms":900000,"min-input-files":5}}}'

curl "$POLICIES" -X PUT \
  -H "authorization: Bearer $ICEBERG_ACCESS_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"type":"system.snapshot-expiry","scope":{"type":"table","identifier":{"namespace":["bronze"],"name":"events"}},"content":{"version":"1","enabled":true,"config":{"interval-ms":86400000,"max-snapshot-age-ms":604800000,"min-snapshots-to-keep":100,"cleanup-level":"metadata-only"}}}'
```

Snapshot retention preserves history needed for time travel and recovery. Choose
`max-snapshot-age-ms` and `min-snapshots-to-keep` for that window; referenced
branches and tags are handled by Iceberg retention. This example uses
`metadata-only` cleanup. To reclaim unreferenced data files as well, review
orphan-file candidates in dry-run mode, then enable removal after confirming
the age cutoff and table garbage-collection setting. Run the worker described
below to apply the policies.

## Run a worker

Run the CLI worker in a separate process with the same database and warehouse
settings as the server. A single-warehouse worker uses catalog name `iceberg`
by default and runs locally:

```sh
ICEBERG_DATABASE=./catalog.sqlite ICEBERG_WAREHOUSE=./warehouse npm start -- worker
```

For a named warehouse, set `ICEBERG_WAREHOUSES` and select one entry with
`ICEBERG_MAINTENANCE_WAREHOUSE`. The worker uses that name for its catalog:

```sh
ICEBERG_DATABASE=./catalog.sqlite \
ICEBERG_WAREHOUSES='{"analytics":"./warehouse/analytics","finance":"./warehouse/finance"}' \
ICEBERG_MAINTENANCE_WAREHOUSE=analytics npm start -- worker
```

Start one worker per warehouse, changing `ICEBERG_MAINTENANCE_WAREHOUSE` for
each process. The worker reads queued tasks from the catalog database and stops
cleanly on `SIGINT` or `SIGTERM`. The CLI selects PostgreSQL from the
`ICEBERG_DATABASE` URL and uses the configured cloud storage adapter for the
selected warehouse. The TypeScript worker API is also available when an
application manages its own connection pool.
