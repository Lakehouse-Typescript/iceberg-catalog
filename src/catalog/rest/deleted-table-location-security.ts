import type {
  DeletedCatalogTabular,
  DeletedCatalogTabularPage,
} from 'iceberg-typescript/sql';
import type { FileIO } from 'iceberg-typescript/storage';
import { parseViewMetadata } from 'iceberg-typescript/catalog-metadata';
import { localFileIO } from 'iceberg-typescript/storage';
import { parseMetadata } from 'iceberg-typescript/metadata';
import { assertLocationWithin, locationsOverlap } from '../locations.js';
import { HttpError } from '../../shared/http-utils.js';
import type { IcebergCatalogBackend } from '../types.js';

const maximumDeletedTableLocationChecks = 100_000;
const maximumMetadataBytes = 64n * 1024n * 1024n;
const deletedTableCheckConcurrency = 16;

export async function assertNoDeletedTableLocationOverlap(
  catalog: IcebergCatalogBackend,
  fileIO: FileIO | undefined,
  location: string,
  metadataLocation: string | undefined,
  signal: AbortSignal,
  requireDeletionHistory = false,
): Promise<void> {
  const listPage = catalog.listDeletedTabularsPage;
  if (requireDeletionHistory && (!catalog.softDeleteTabular || !listPage)) {
    throw new HttpError(
      501,
      'Safe table registration requires dropped table location history',
      'UnsupportedOperationException',
    );
  }
  if (!listPage) {
    if (catalog.softDeleteTabular) {
      throw new HttpError(
        501,
        'Safe table publication requires deleted table location lookup',
        'UnsupportedOperationException',
      );
    }
    return;
  }

  const storage = fileIO ?? localFileIO;
  const listOverlappingLocations =
    catalog.listDeletedTabularsOverlappingLocations;
  if (listOverlappingLocations) {
    let candidates: readonly DeletedCatalogTabular[] | undefined;
    try {
      candidates = await listOverlappingLocations.call(catalog, {
        locations: metadataLocation === undefined
          ? [location]
          : [location, metadataLocation],
        signal,
      });
    } catch (error) {
      if (signal.aborted) {
        throw signal.reason ?? error;
      }
      throw new HttpError(
        503,
        'Unable to verify deleted table storage locations',
        'ServiceUnavailableException',
      );
    }
    if (candidates !== undefined) {
      const deletedTables = candidates.filter(
        (deleted) => deleted.type === 'table',
      );
      if (deletedTables.length > maximumDeletedTableLocationChecks) {
        throw new HttpError(
          503,
          'Deleted table location verification limit exceeded',
          'ServiceUnavailableException',
        );
      }
      await assertNoDeletedTableLocationMatches(
        storage,
        catalog.warehouse,
        location,
        metadataLocation,
        deletedTables,
        signal,
      );
      return;
    }
  }
  await assertNoDeletedTableLocationsInPages(
    catalog,
    listPage,
    storage,
    location,
    metadataLocation,
    signal,
  );
}

async function assertNoDeletedTableLocationsInPages(
  catalog: IcebergCatalogBackend,
  listPage: NonNullable<IcebergCatalogBackend['listDeletedTabularsPage']>,
  storage: FileIO,
  location: string,
  metadataLocation: string | undefined,
  signal: AbortSignal,
): Promise<void> {
  const seenTokens = new Set<string>();
  let pageToken = '';
  let checked = 0;
  while (true) {
    signal.throwIfAborted();
    let page: DeletedCatalogTabularPage;
    try {
      page = await listPage.call(catalog, {
        catalogName: catalog.name,
        pageToken,
        pageSize: 1000,
      });
    } catch (error) {
      if (signal.aborted) {
        throw signal.reason ?? error;
      }
      throw new HttpError(
        503,
        'Unable to verify deleted table storage locations',
        'ServiceUnavailableException',
      );
    }
    signal.throwIfAborted();
    const deletedTables = page.values.filter(
      (deleted) => deleted.type === 'table',
    );
    checked += deletedTables.length;
    if (checked > maximumDeletedTableLocationChecks) {
      throw new HttpError(
        503,
        'Deleted table location verification limit exceeded',
        'ServiceUnavailableException',
      );
    }
    await assertNoDeletedTableLocationMatches(
      storage,
      catalog.warehouse,
      location,
      metadataLocation,
      deletedTables,
      signal,
    );
    const nextPageToken = page.nextPageToken;
    if (nextPageToken === null) {
      return;
    }
    if (nextPageToken === pageToken || seenTokens.has(nextPageToken)) {
      throw new HttpError(
        503,
        'Deleted table location listing did not advance',
        'ServiceUnavailableException',
      );
    }
    seenTokens.add(nextPageToken);
    pageToken = nextPageToken;
  }
}

async function assertNoDeletedTableLocationMatches(
  storage: FileIO,
  warehouse: string,
  location: string,
  metadataLocation: string | undefined,
  deletedTables: readonly DeletedCatalogTabular[],
  signal: AbortSignal,
): Promise<void> {
  for (
    let offset = 0;
    offset < deletedTables.length;
    offset += deletedTableCheckConcurrency
  ) {
    await Promise.all(deletedTables.slice(
      offset,
      offset + deletedTableCheckConcurrency,
    ).map(async (deleted) => {
      try {
        if (await overlapsDeletedTableStorage(
          storage,
          warehouse,
          location,
          metadataLocation,
          deleted,
          signal,
        )) {
          throw new HttpError(
            400,
            'Table locations cannot overlap another catalog table',
            'BadRequestException',
            'INVALID_ARGUMENT',
          );
        }
      } catch (error) {
        if (error instanceof HttpError || signal.aborted) {
          throw error;
        }
        throw new HttpError(
          503,
          'Unable to verify deleted table storage locations',
          'ServiceUnavailableException',
        );
      }
    }));
  }
}

async function overlapsDeletedTableStorage(
  fileIO: FileIO,
  warehouse: string,
  location: string,
  metadataLocation: string | undefined,
  deleted: DeletedCatalogTabular,
  signal: AbortSignal,
): Promise<boolean> {
  const deletedLocation = await deletedTabularStorageLocation(
    fileIO,
    warehouse,
    deleted,
    signal,
  );
  return await locationsOverlap(location, deletedLocation) ||
    (metadataLocation !== undefined &&
      await locationsOverlap(metadataLocation, deletedLocation));
}

export async function deletedTabularStorageLocation(
  fileIO: FileIO,
  warehouse: string,
  deleted: DeletedCatalogTabular,
  signal: AbortSignal,
): Promise<string> {
  if (typeof deleted.location === 'string' && deleted.location.length > 0) {
    try {
      await assertLocationWithin(warehouse, deleted.location, true);
      if (typeof deleted.metadataLocation === 'string') {
        await assertLocationWithin(warehouse, deleted.metadataLocation, true);
        await assertLocationWithin(
          deleted.location,
          deleted.metadataLocation,
          true,
        );
      }
      return deleted.location;
    } catch (error) {
      if (signal.aborted) {
        throw signal.reason ?? error;
      }
      throw new HttpError(
        503,
        'Unable to verify deleted table storage locations',
        'ServiceUnavailableException',
      );
    }
  }

  const metadataLocation = deleted.metadataLocation;
  if (typeof metadataLocation !== 'string' || metadataLocation.length === 0) {
    throw new HttpError(
      501,
      'Safe table publication requires deleted table locations',
      'UnsupportedOperationException',
    );
  }
  try {
    await assertLocationWithin(warehouse, metadataLocation, true);
    if (!fileIO.size || !fileIO.readRange) {
      throw new HttpError(
        503,
        'Unable to verify deleted table storage locations',
        'ServiceUnavailableException',
      );
    }
    const metadataSize = await fileIO.size(metadataLocation, signal);
    if (
      metadataSize === undefined ||
      metadataSize < 0n ||
      metadataSize > maximumMetadataBytes
    ) {
      throw new HttpError(
        503,
        'Unable to verify deleted table storage locations',
        'ServiceUnavailableException',
      );
    }
    const bytes = await fileIO.readRange(
      metadataLocation,
      0n,
      Number(metadataSize),
      metadataSize,
      signal,
    );
    const actualSize = BigInt(bytes.byteLength);
    if (
      actualSize !== metadataSize ||
      actualSize > maximumMetadataBytes
    ) {
      throw new HttpError(
        503,
        'Unable to verify deleted table storage locations',
        'ServiceUnavailableException',
      );
    }
    const tableLocation = deleted.type === 'view'
      ? parseViewMetadata(bytes).location
      : parseMetadata(bytes).location;
    await assertLocationWithin(warehouse, tableLocation, true);
    await assertLocationWithin(tableLocation, metadataLocation, true);
    return tableLocation;
  } catch (error) {
    if (signal.aborted) {
      throw signal.reason ?? error;
    }
    throw new HttpError(
      503,
      'Unable to verify deleted table storage locations',
      'ServiceUnavailableException',
    );
  }
}
