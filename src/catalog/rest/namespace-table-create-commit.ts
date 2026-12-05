import { stringifyIcebergJson } from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import {
  failInvalidPublication,
  withUniqueTableLocation,
} from '../security.js';
import {
  assertWritePathsWithin,
  resolveWritePathProperties,
} from '../../metadata/guard.js';
import {
  assertTableLocationWithinNamespace,
  loadNamespaceLocation,
} from '../locations.js';
import { HttpError } from '../../shared/http-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  clientMetadataValidationFailure,
  noSuchResource,
} from './route-utils.js';
import type { CatalogTableHandle } from '../types.js';
import { applyTableCreateCommit } from './create-table-commit.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';
import { assertNoDeletedTableLocationOverlap } from
  './deleted-table-location-security.js';

export async function commitCreatedTable(
  context: NamespaceRouteContext,
  id: TableIdentifier,
  requirements: Parameters<typeof applyTableCreateCommit>[0],
  updates: Parameters<typeof applyTableCreateCommit>[1],
): Promise<CatalogTableHandle> {
  const { options, signal, validateTable } = context;
  const catalog = options.catalog;
  const metadata = applyTableCreateCommit(requirements, updates);
  const stagedMetadata = await catalog.loadStagedTableMetadata?.(id);
  if (
    stagedMetadata && (
      stagedMetadata.location !== metadata.location ||
      typeof metadata['table-uuid'] !== 'string' ||
      stagedMetadata['table-uuid'] !== metadata['table-uuid']
    )
  ) {
    throw new HttpError(
      409,
      'Staged table metadata changed before commit',
      'CommitFailedException',
    );
  }
  let namespaceLocation: string;
  try {
    namespaceLocation = await loadNamespaceLocation(
      catalog,
      catalog.warehouse,
      id.namespace,
      signal,
    );
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  await assertTableLocationWithinNamespace(
    catalog.warehouse,
    namespaceLocation,
    metadata.location,
  );
  await assertWritePathsWithin(metadata.location, metadata.properties);
  const properties = resolveWritePathProperties(
    metadata.location,
    metadata.properties,
  );
  if (properties !== undefined) {
    metadata.properties = properties;
  }
  const commitTransaction = catalog.commitTableMetadataTransaction;
  if (!commitTransaction) {
    throw new HttpError(
      406,
      'Atomic table creation is not supported by this catalog backend',
      'UnsupportedOperationException',
    );
  }
  return await withUniqueTableLocation(
    catalog,
    id,
    metadata.location,
    signal,
    async (location) => {
      const currentNamespaceLocation = await loadNamespaceLocation(
        catalog,
        catalog.warehouse,
        id.namespace,
        signal,
      );
      await assertTableLocationWithinNamespace(
        catalog.warehouse,
        currentNamespaceLocation,
        location,
      );
      await assertWritePathsWithin(location, metadata.properties);
      await assertNoDeletedTableLocationOverlap(
        catalog,
        options.fileIO,
        location,
        undefined,
        signal,
      );
      await context.trackWork(Promise.resolve(commitTransaction.call(
        catalog,
        [{ identifier: id, metadata }],
        { signal },
      )));
      const published = await catalog.loadTable(id, { signal });
      const backendValidatedSameMetadata =
        backendValidatesTableMetadata(catalog) &&
        stringifyIcebergJson(published.metadata) ===
          stringifyIcebergJson(metadata);
      if (!backendValidatedSameMetadata) {
        try {
          await validateTable(id, published, { signal });
        } catch (error) {
          return await failInvalidPublication(
            catalog,
            id,
            published.metadataLocation,
            clientMetadataValidationFailure(error),
          );
        }
      }
      return published;
    },
    options.catalogLocationLock,
    false,
    metadata.location,
    options.catalogLocationLockSet,
  );
}
