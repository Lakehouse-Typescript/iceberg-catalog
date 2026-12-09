import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type { CatalogTableHandle } from '../types.js';
import type { CatalogResource } from '../auth-types.js';
import {
  canonicalStorageLocation,
} from '../locations.js';
import {
  getIcebergErrorCode,
  HttpError,
} from '../../shared/http-utils.js';
import {
  clientMetadataValidationFailure,
  noSuchResource,
} from './route-utils.js';
import type { TableRegistrationContext } from './context.js';
import { backendValidatesTableMetadata } from '../backend-validation.js';

export async function registerWithReservationRecovery(
  context: TableRegistrationContext,
  id: TableIdentifier,
  metadata: TableMetadata,
  metadataLocation: string,
  overwrite: boolean,
  requiresRecovery: boolean,
): Promise<CatalogTableHandle> {
  const { catalog } = context.options;
  const register = () => registerAndValidateTable(
    context, id, metadata, metadataLocation, overwrite,
  );
  if (requiresRecovery) {
    return register();
  }
  let registrationConflict: unknown;
  try {
    return await register();
  } catch (error) {
    if (
      getIcebergErrorCode(error) !== 'CATALOG_ALREADY_EXISTS' ||
      !(error instanceof Error) ||
      (error.message !== 'Table locations must not overlap' &&
        error.message !== 'A staged table creation is already active')
    ) {
      throw error;
    }
    registrationConflict = error;
  }
  const stagedMetadata = await catalog.loadStagedTableMetadata?.(id, {
    signal: context.signal,
  });
  if (
    !sameReservedTableLocation(stagedMetadata, metadata) ||
    await registeredTableExists(catalog, id, context.signal)
  ) {
    throw registrationConflict;
  }
  const releaseReservation = catalog.releaseTableLocationReservation;
  const reserveLocation = catalog.reserveTableLocation;
  if (!releaseReservation || !reserveLocation) {
    throw new HttpError(
      501,
      'Safe table registration requires reservation recovery support',
      'UnsupportedOperationException',
    );
  }
  try {
    await releaseReservation.call(catalog, id, stagedMetadata.location, {
      signal: context.signal,
    });
    return await register();
  } catch (error) {
    const registered = await loadMatchingRegisteredTable(
      catalog,
      id,
      metadata,
      metadataLocation,
    );
    if (registered) {
      return registered;
    }
    try {
      const currentReservation = await catalog.loadStagedTableMetadata?.(id);
      if (!sameReservedTableLocation(currentReservation, stagedMetadata)) {
        await reserveLocation.call(catalog, id, stagedMetadata);
      }
    } catch (restoreError) {
      throw new AggregateError(
        [error, restoreError],
        'Table registration failed and its storage reservation could not ' +
          'be restored',
      );
    }
    throw error;
  }
}

async function registeredTableExists(
  catalog: TableRegistrationContext['options']['catalog'],
  id: TableIdentifier,
  signal: AbortSignal,
): Promise<boolean> {
  try {
    await catalog.loadTable(id, { signal });
    return true;
  } catch (error) {
    const code = getIcebergErrorCode(error);
    if (
      code === 'CATALOG_NOT_FOUND' || code === 'FILE_NOT_FOUND' ||
      (error instanceof HttpError && error.status === 404)
    ) {
      return false;
    }
    throw error;
  }
}

function sameReservedTableLocation(
  reserved: TableMetadata | undefined,
  candidate: TableMetadata,
): reserved is TableMetadata {
  return reserved !== undefined &&
    reserved['table-uuid'] === candidate['table-uuid'] &&
    canonicalStorageLocation(reserved.location) ===
      canonicalStorageLocation(candidate.location);
}

async function loadMatchingRegisteredTable(
  catalog: TableRegistrationContext['options']['catalog'],
  id: TableIdentifier,
  metadata: TableMetadata,
  metadataLocation: string,
): Promise<CatalogTableHandle | undefined> {
  try {
    const table = await catalog.loadTable(id);
    return table.metadata['table-uuid'] === metadata['table-uuid'] &&
        canonicalStorageLocation(table.metadataLocation) ===
          canonicalStorageLocation(metadataLocation)
      ? table
      : undefined;
  } catch {
    return undefined;
  }
}

async function registerAndValidateTable(
  { options: { catalog }, signal, validateTable, authorize }:
    TableRegistrationContext,
  id: TableIdentifier,
  expected: TableMetadata,
  metadataLocation: string,
  overwrite: boolean,
): Promise<CatalogTableHandle> {
  let registered: CatalogTableHandle;
  try {
    const options = {
      signal,
      overwrite,
      async authorizeRecovery(source: TableIdentifier) {
        const resource: CatalogResource = {
          kind: 'namespace', namespace: source.namespace,
        };
        await authorize('read', resource);
        await authorize('write', resource);
      },
      async validate(metadata: TableMetadata, publishedLocation: string) {
        if (canonicalStorageLocation(metadata.location) !==
            canonicalStorageLocation(expected.location)) {
          throw new HttpError(
            409, 'Table location changed during registration',
            'CommitFailedException',
          );
        }
        if (!backendValidatesTableMetadata(catalog)) {
          try {
            await validateTable(
              id,
              { metadata, metadataLocation: publishedLocation },
              { signal },
            );
          } catch (error) {
            throw clientMetadataValidationFailure(error);
          }
        }
      },
    };
    registered = await catalog.registerTable(id, metadataLocation, options);
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
  return registered;
}
