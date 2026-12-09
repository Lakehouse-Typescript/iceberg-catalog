import { IcebergError } from 'iceberg-typescript';
import type { TableIdentifier, TableStoragePlacement } from
  'iceberg-typescript/catalog-sql';
import { sameIdentifier } from '../catalog/identifier-utils.js';
import type { CatalogTableLocation } from '../catalog/types.js';
import { isLocationWithin, locationsOverlap } from '../catalog/locations.js';
import { getIcebergErrorCode, HttpError } from '../shared/http-utils.js';
import type { ValidationContext } from './validation-context.js';

const maximumFallbackLocationChecks = 100_000;

export async function namespaceBoundaryForTable(
  catalog: ValidationContext['catalog'],
  identifier: TableIdentifier,
  metadata: TableStoragePlacement,
  namespaceLocation: string | undefined,
): Promise<string | undefined> {
  if (namespaceLocation !== undefined && catalog?.hasApprovedTableStorage &&
      !await isLocationWithin(namespaceLocation, metadata.location, true) &&
      await catalog.hasApprovedTableStorage(identifier, metadata)) {
    return undefined;
  }
  return namespaceLocation;
}

export async function validatedIndexedTableLocation(
  catalog: ValidationContext['catalog'],
  identifier: TableIdentifier,
  root: string,
  signal: AbortSignal | undefined,
): Promise<string | undefined> {
  let locations: readonly CatalogTableLocation[] = [];
  try {
    locations = catalog?.listTableLocations
      ? await catalog.listTableLocations({
        overlappingLocation: root,
        ...(signal !== undefined && { signal }),
      })
      : [];
  } catch (error) {
    if (getIcebergErrorCode(error) !== 'CATALOG_ALREADY_EXISTS') {
      throw error;
    }
    if (!catalog) {
      throw new HttpError(
        503,
        'Unable to verify table storage locations',
        'ServiceUnavailableException',
      );
    }
    await assertNoOverlappingTableInNamespace(
      catalog,
      identifier,
      root,
      signal,
    );
    return;
  }
  let indexedTableLocation: string | undefined;
  for (const location of locations) {
    if (sameIdentifier(location.identifier, identifier)) {
      indexedTableLocation = location.location;
      continue;
    }
    if (location.location && await locationsOverlap(root, location.location)) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Table metadata location overlaps another catalog table',
      );
    }
  }
  return indexedTableLocation;
}

async function assertNoOverlappingTableInNamespace(
  catalog: NonNullable<ValidationContext['catalog']>,
  identifier: TableIdentifier,
  root: string,
  signal: AbortSignal | undefined,
): Promise<void> {
  const tables = await catalog.listTables(
    identifier.namespace,
    signal ? { signal } : undefined,
  );
  let checked = 0;
  for (const table of tables) {
    signal?.throwIfAborted();
    if (sameIdentifier(table, identifier)) {
      continue;
    }
    checked += 1;
    if (checked > maximumFallbackLocationChecks) {
      throw new HttpError(
        503,
        'Table storage location verification limit exceeded',
        'ServiceUnavailableException',
      );
    }
    const other = await catalog.loadTable(
      table,
      signal ? { signal } : undefined,
    );
    if (typeof other.metadata.location !== 'string') {
      throw new HttpError(
        503,
        'Unable to verify table storage locations',
        'ServiceUnavailableException',
      );
    }
    if (await locationsOverlap(root, other.metadata.location)) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Table metadata location overlaps another catalog table',
      );
    }
  }
}
