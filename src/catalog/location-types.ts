import type {
  Namespace, TableIdentifier, TableStoragePlacement,
} from 'iceberg-typescript/catalog-sql';
import type { CatalogAwaitable } from './types.js';

export interface CatalogTableLocation {
  readonly identifier: TableIdentifier;
  readonly metadataLocation: string | undefined;
  readonly location: string | undefined;
  readonly namespaceLocation?: string | undefined;
}

export interface CatalogNamespaceLocation {
  readonly namespace: Namespace;
  readonly location: string | undefined;
}

export interface CatalogTableStorageApprovals {
  hasApprovedTableStorage(
    id: TableIdentifier,
    metadata: TableStoragePlacement,
  ): CatalogAwaitable<boolean>;
  hasApprovedDeletedTableStorage(
    deletedId: string,
    location: string,
    metadataLocation: string,
  ): CatalogAwaitable<boolean>;
}
