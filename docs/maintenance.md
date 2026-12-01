# Scheduled maintenance

The maintenance management API is separate from the Iceberg REST API. SQLite
and PostgreSQL store maintenance policies and task state in the catalog
database. Its path starts with
`/management/v1/warehouse/{catalog-name}`. Built-in catalogs use `iceberg` by
default.

When an authorization callback is configured, listing or resolving policies
and viewing task statistics require catalog `read` permission. Creating,
changing, or deleting a policy requires catalog `write` permission.

Create a warehouse policy for orphan-file cleanup:

```sh
curl http://127.0.0.1:8181/management/v1/warehouse/iceberg/maintenance-policies \
  -X PUT \
  -H "authorization: Bearer $ICEBERG_BEARER_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"type":"system.orphan-file-removal","scope":{"type":"warehouse"},"content":{"version":"1","enabled":true,"config":{"dry-run":true}}}'
```

This policy starts in dry-run mode and reports candidate files without
changing storage.

## Policies and actions

Policies can target a warehouse, namespace, or table. When multiple policies
apply, the most specific policy overrides the settings it defines. Use
`GET /maintenance-policies` to list policies,
`POST /maintenance-policies/resolve` to resolve one for a resource, and
`DELETE /maintenance-policies` to remove one. Delete requests include the
policy `type` and `scope` in the JSON body. Lists accept `pageSize` and
`pageToken`; `GET /tasks/stats` returns task counts by type.

Supported actions:

- `system.snapshot-expiry` removes old snapshots using table retention
  settings. Set `max-snapshot-age-ms` or `min-snapshots-to-keep`. Use
  `cleanup-level` values `none`, `metadata-only`, or `all` to choose cleanup.
- `system.orphan-file-removal` finds older storage files for review or cleanup.
  It waits seven days by default. Set `older-than-ms` for the minimum age and
  `dry-run: false` to remove eligible files.
- `system.data-compaction` rewrites data files to improve table layout.

Create an enabled policy before the worker schedules an action. Orphan-file
cleanup uses dry-run mode by default. `interval-ms` controls how often an
action runs; the default is one day and the shortest interval is one minute.
Snapshot and orphan-file age settings have a 24-hour minimum. Set
`disable-min-age-check: true` for a shorter age. Cleanup follows the table's
`gc.enabled` property.

For compaction, set `min-input-files` or `max-files-to-rewrite` to control the
work. Set `target-file-size-bytes` to use a policy value instead of the
table's target.

## Run a worker

Run the CLI worker in a separate process for a single SQLite warehouse. Use
the same database and warehouse paths as the server. The worker uses catalog
name `iceberg` and does not need a bearer token:

```sh
ICEBERG_DATABASE=./catalog.sqlite ICEBERG_WAREHOUSE=./warehouse npm start -- worker
```

The worker reads queued tasks from the catalog database and stops cleanly on
`SIGINT` or `SIGTERM`. For PostgreSQL, use
`runPostgreSQLCatalogMaintenanceWorker` with a connection pool and warehouse
path for the same database and storage as the server. For multiple
warehouses, start one TypeScript worker per warehouse using the same catalog
name and storage path as the server.
