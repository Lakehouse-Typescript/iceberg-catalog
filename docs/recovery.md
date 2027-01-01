# Backup and restore

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The catalog database stores namespace and table records, metadata pointers,
authorization state, maintenance policies, and task state. The warehouse stores
Iceberg metadata, manifests, and data files. Keep backups for both layers under
one recovery plan so every restored metadata pointer can reach its warehouse
files. See the [architecture guide](../ARCHITECTURE.md) for the storage model.

Choose a recovery point that fits the freshness and recovery targets for your
workloads. Record the target recovery point objective (RPO), recovery time
objective (RTO), backup retention, and the owner of each recovery step.

## Coordinate a recovery point

1. Pause write traffic to every catalog instance.
2. Stop maintenance workers and wait for active catalog requests to drain.
3. Capture the catalog database and warehouse state in the same maintenance
   window. Keep the server configuration, authentication settings, and storage
   credentials with the recovery plan.
4. Resume the catalog instances and workers after the capture completes.

For scheduled cloud backups, use database backups and storage snapshots or
object versioning with a retention period that covers the chosen recovery
window. Retain the object versions needed by the database recovery points.
Align snapshot-expiry and orphan-file-removal policies with that retention
period; see [scheduled maintenance](maintenance.md).

## SQLite single-node catalog

Stop the catalog and its maintenance worker gracefully before creating a
filesystem snapshot. After writes are paused, a SQLite-aware backup tool can
create a consistent database backup. Preserve any active WAL files when the
backup method captures the database files directly. Capture the warehouse
directory or its storage snapshot during the same paused window.

To restore, put the database and warehouse back at their configured locations,
restore the saved environment and credentials, then start the catalog. Keep the
maintenance worker paused until the checks below are complete.

## PostgreSQL multi-instance catalog

Use PostgreSQL backup or point-in-time recovery for the catalog database, and
use the object store's snapshot, replication, or versioning features for the
warehouse. Pause writes and maintenance workers across all catalog instances
while creating a coordinated recovery point. During restore, point every
instance at the same restored PostgreSQL database and warehouse.

Restore the database and warehouse into an isolated environment first when the
recovery process permits. Include the catalog's authorization, maintenance,
idempotency, and task state from the database backup. Reapply the service
configuration and credentials from the deployment's configuration store.

## Validate the restored catalog

1. Start one catalog instance with maintenance workers paused.
2. Check `/health` and authenticated `GET /v1/config`.
3. Load representative tables through the Iceberg REST API and, when SQL is
   enabled, run a read-only query against critical tables.
4. Confirm the restored grants, maintenance policies, and task state.
5. Resume traffic and maintenance workers, then monitor request failures and
   maintenance task results.

Run this procedure against an isolated restore on a regular schedule. Record
the time to restore service and the results of the table and SQL checks. For a
logical table drop, use the [table recovery API][table-recovery] while its
recovery record and storage files are retained.

[table-recovery]: rest-api.md#recover-deleted-tables-and-views
