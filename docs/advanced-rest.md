# Advanced REST features

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Plan large scans](#plan-large-scans) · [Vend temporary storage credentials](#vend-temporary-storage-credentials) · [Sign storage requests](#sign-storage-requests) · [Enrich table responses](#enrich-table-responses) · [Retry REST changes safely](#retry-rest-changes-safely)

The server can plan scans, vend temporary storage credentials, sign storage
requests, enrich table responses, and replay REST responses for idempotent
retries.

## Plan large scans

The SQLite and PostgreSQL server factories advertise server-side scan
planning by default. To enable scan planning with `createIcebergServer()`,
set `scanPlanning: {}` and return table handles with `planFiles()` and
`planAppendFiles()` from your backend's `loadTable()`. Credential vending
and request signing use the same backend's table metadata. Small plans return in the request.

```ts
const server = createIcebergServer({
  catalog: backend,
  authenticate,
  scanPlanning: {},
});
```

Provide a shared store to return large plans in batches and let clients check,
cancel, or fetch parts of a plan:

```ts
const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  scanPlanning: {
    store: scanPlanStore,
    batchSize: 100,
    lifetimeMs: 30 * 60 * 1000,
  },
});
```

The app supplies an `IcebergRestScanPlanStore` from
`iceberg-typescript/server`. Share it across server instances that may handle
the same plan. The REST config advertises scan planning and says incremental
scans include the start snapshot by default. A TypeScript REST client can set
`planning: 'server'` or choose automatically from catalog capabilities.

## Vend temporary storage credentials

Set `loadStorageCredentials` to issue temporary credentials for table
storage. The callback receives the request, table identifier and metadata,
the access mode (`read-only` or `read-write`), and an optional scan plan ID.
When a client sends
`X-Iceberg-Access-Delegation: vended-credentials`, the server returns
credentials with table responses and scan plans. It also advertises a
credential refresh route.

Use an S3 provider helper:

```ts
import { createS3StorageCredentialVendor } from 'iceberg-typescript/server';

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  loadStorageCredentials: createS3StorageCredentialVendor({
    roleArn: process.env.ICEBERG_S3_ROLE_ARN!,
  }),
});
```

Provider helpers limit credentials to table storage locations. The app owns
the provider and closes it when the server stops if it has a `close()`
method. A custom backend can implement `loadStagedTableMetadata` to refresh
credentials for a staged table before publication.

## Sign storage requests

Set `signStorageRequest` to sign storage requests for table clients. The
server advertises a table `/sign` route and enables S3 remote signing in
catalog defaults. The S3 helper checks that each request stays inside the
table location:

```ts
import { createS3StorageRequestSigner } from 'iceberg-typescript/server';

const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  signStorageRequest: createS3StorageRequestSigner({
    region: 'us-east-1',
    credentials: ({ identifier }) => credentialStore.forTable(identifier),
  }),
});
```

The signer callback receives the table and storage method. Grant `table.sign`
and `table.data.read` for `GET` and `HEAD`; grant `table.data.write` for other
methods.

## Enrich table responses

Use `loadTableEnrichment` to add settings, read restrictions, or labels to a
table response. The callback receives the request, table identifier,
metadata, and optional metadata location. Enrichment values are included in
the table ETag so clients can detect changes. Return only values that are
safe to share with clients who can read the table.

```ts
const server = await createSQLiteCatalogServer({
  database: './catalog.sqlite',
  warehouse: './warehouse',
  authenticate,
  loadTableEnrichment: async ({ identifier, metadata }) => ({
    labels: { 'object-labels': { owner: ownerFor(identifier) } },
    config: { 'access-policy': 'restricted' },
    readRestrictions: await restrictionsFor(identifier, metadata),
  }),
});
```

The built-in SQL service calls the same enrichment loader before opening a
table. It returns access denied when the table has an active row or column
restriction, so SQL follows the table policy supplied to REST clients.

## Retry REST changes safely

Configure `idempotency: { store, keyLifetime, scope }` to make retries safe
when the outcome of a change is uncertain. The server accepts
UUIDv7 `Idempotency-Key` values and advertises key lifetime in `GET /v1/config`.
The store saves a response for each key, so a retry of the same request
receives that response. Give each different request a new key.

A request match uses its method, path, query, content type, and body.
Successful responses and predictable client errors can be replayed; clients
can also retry timeouts and server errors. The server checks authorization on
every retry.

For the TypeScript server API, the app owns the store and shares it across
server instances that can receive the same retry. The store returns a new
`Response` for each call. The default key lifetime is `PT30M`. The CLI
configures a durable store in its SQLite or PostgreSQL catalog database.

`POST /v1/sql` uses the same store for statements sent with
`"mode": "execute"` and an `Idempotency-Key` header, so a retried `INSERT`
or `MERGE` returns the original response and applies the write once. Queries and
NDJSON streams bypass the store and are safe to send again.
