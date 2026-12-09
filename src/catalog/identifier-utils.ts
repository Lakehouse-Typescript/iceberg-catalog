import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';

export function sameNamespace(
  left: readonly string[],
  right: readonly string[],
): boolean {
  return left.length === right.length &&
    left.every((part, index) => part === right[index]);
}

export function sameIdentifier(
  left: TableIdentifier,
  right: TableIdentifier,
): boolean {
  return left.name === right.name &&
    sameNamespace(left.namespace, right.namespace);
}
