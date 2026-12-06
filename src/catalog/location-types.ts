import type { Namespace, TableIdentifier } from 'iceberg-typescript/sql';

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
