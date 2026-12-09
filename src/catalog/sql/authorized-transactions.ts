import type { IcebergLocalCatalog } from 'iceberg-sql';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type {
  CatalogFileIO,
  CatalogLocationLock,
  CatalogLocationLockSet,
  IcebergCatalogBackend,
  ResourceAuthorizer,
} from '../types.js';
import { assertWritePathsWithin, type TableMetadataValidator } from
  '../../metadata/guard.js';
import { assertSafeIdentifier } from '../locations.js';
import { getIcebergErrorCode, HttpError } from '../../shared/http-utils.js';
import { resolveNamespaceTableLocation } from './authorized-locations.js';
import { isTableMetadata, tableResource } from './table-access.js';
import { publishAuthorizedTable } from './authorized-table-publication.js';

type TransactionCreator = NonNullable<
  IcebergLocalCatalog['createTransaction']
>;
type TransactionPublishedTable = Awaited<
  ReturnType<IcebergLocalCatalog['createTable']>
>;
type TransactionArguments = Parameters<TransactionCreator>;

async function validateExistingTransactionTable(
  catalog: IcebergLocalCatalog,
  identifier: TableIdentifier,
  signal: AbortSignal,
  validateTable: TableMetadataValidator,
): Promise<void> {
  try {
    const existingTable = await catalog.loadTable(identifier, { signal });
    if (!isTableMetadata(existingTable.metadata) ||
      typeof existingTable.metadataLocation !== 'string') {
      throw new HttpError(
        503,
        'The SQL catalog must expose complete table metadata',
        'ServiceUnavailableException',
      );
    }
    await validateTable(identifier, {
      metadata: existingTable.metadata,
      metadataLocation: existingTable.metadataLocation,
    }, { signal });
  } catch (error) {
    if (getIcebergErrorCode(error) !== 'CATALOG_NOT_FOUND') {
      throw error;
    }
  }
}

async function publishTransactionTable(
  catalog: IcebergLocalCatalog,
  createTransaction: TransactionCreator,
  backend: IcebergCatalogBackend,
  fileIO: CatalogFileIO | undefined,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
  identifier: TransactionArguments[0],
  schema: TransactionArguments[1],
  work: TransactionArguments[2],
  definition: TransactionArguments[3],
  options: TransactionArguments[4],
  signal: AbortSignal,
  location: string,
) {
  return publishAuthorizedTable({
    catalog,
    backend,
    fileIO,
    identifier,
    location,
    properties: definition?.properties,
    signal,
    validationSignal: signal,
    validateTable,
    catalogLocationLock,
    catalogLocationLockSet,
    allowAlternateLocation: definition?.location === undefined,
    publish: (selectedLocation) => createTransaction.call(
      catalog,
      identifier,
      schema,
      async (transaction) => {
        await authorize('write', tableResource(identifier));
        await work(transaction);
      },
      { ...definition, location: selectedLocation },
      options,
    ),
  });
}

export async function createAuthorizedTransaction(
  catalog: IcebergLocalCatalog,
  createTransaction: TransactionCreator,
  backend: IcebergCatalogBackend,
  fileIO: CatalogFileIO | undefined,
  authorize: ResourceAuthorizer,
  validateTable: TableMetadataValidator,
  catalogLocationLock: CatalogLocationLock | undefined,
  catalogLocationLockSet: CatalogLocationLockSet | undefined,
  defaultSignal: AbortSignal,
  identifier: TransactionArguments[0],
  schema: TransactionArguments[1],
  work: TransactionArguments[2],
  definition: TransactionArguments[3],
  options: TransactionArguments[4],
): Promise<TransactionPublishedTable> {
  assertSafeIdentifier(identifier);
  await authorize('write', {
    kind: 'namespace',
    namespace: identifier.namespace,
  });
  await authorize('write', tableResource(identifier));
  const signal = options?.signal ?? defaultSignal;
  const location = await resolveNamespaceTableLocation(
    backend,
    identifier,
    definition?.location,
    signal,
  );
  await assertWritePathsWithin(location, definition?.properties);
  await validateExistingTransactionTable(
    catalog,
    identifier,
    signal,
    validateTable,
  );
  return publishTransactionTable(
    catalog,
    createTransaction,
    backend,
    fileIO,
    authorize,
    validateTable,
    catalogLocationLock,
    catalogLocationLockSet,
    identifier,
    schema,
    work,
    definition,
    options,
    signal,
    location,
  );
}

