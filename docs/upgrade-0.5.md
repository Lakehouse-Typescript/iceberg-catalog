# Upgrade to 0.5.0

Version 0.5.0 uses the matching Iceberg table and SQL packages and routes REST
table access through the catalog backend. Install the aligned versions:

```sh
npm install iceberg-catalog@0.5.0 iceberg-typescript@0.7.0 iceberg-sql@0.6.0
```

## Use one backend for REST table access

Configure the `IcebergCatalogBackend` as the server's `catalog`. Move REST
table access from `delegatedRestCatalog` to this backend's `loadTable()`;
the returned handle supplies REST scans, storage credentials, and remote
signing. Enable server scan planning with `scanPlanning: {}` and return handles
that implement the planning methods. Configure a separate `sqlCatalog` when
SQL uses another adapter.

## Update custom table rename options

Custom backends receive `moveResourceGrants` in the `renameTable()` options.
Set `supportsAtomicResourceGrantMutations: true` when the table rename and
grant move commit in the same transaction. For a separate authorization store,
implement the authorizer's `renameResourceGrants()` callback.

## Align SQL and REST behavior

- HTTP SQL append and overwrite results report `rowsWritten`.
- Apply the configured maintenance policy to built-in and custom backends.
- Enable table registration and creation according to the backend's supported
  methods.
- Send an empty `pageToken` to request the first page; a completed listing
  returns `"next-page-token": null`.
- Configure CLI management authorization through
  `ICEBERG_CONFIG_MODULE.authorizationManagement.authorize`.

See the [server API guide](server-api.md) for custom backend contracts and the
[SQL guide](sql.md) for HTTP requests and result encodings.
