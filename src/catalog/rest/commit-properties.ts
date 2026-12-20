import {
  applyTableCommit,
  validateTableCommitRequirements,
} from 'iceberg-typescript/rest';
import type {
  CommitRequirement,
  TableUpdate,
} from 'iceberg-typescript/rest';
import type { DeepReadonly } from 'iceberg-typescript';
import type { TableMetadata } from 'iceberg-typescript/metadata';

export function sameProperties(
  left: Readonly<Record<string, string>> | undefined,
  right: Readonly<Record<string, string>> | undefined,
): boolean {
  const leftKeys = Object.keys(left ?? {});
  const rightKeys = Object.keys(right ?? {});
  return leftKeys.length === rightKeys.length &&
    leftKeys.every((key) =>
      right !== undefined && Object.hasOwn(right, key) &&
      left?.[key] === right[key]);
}

export function applyTableCommitIfChanged(
  base: DeepReadonly<TableMetadata>,
  requirements: readonly CommitRequirement[],
  updates: readonly TableUpdate[],
): TableMetadata | undefined {
  if (updates.every((update) =>
    update.action === 'set-properties' || update.action === 'remove-properties'
  )) {
    const properties = new Map(Object.entries(base.properties ?? {}));
    for (const update of updates) {
      if (update.action === 'set-properties') {
        for (const [key, value] of Object.entries(update.updates)) {
          properties.set(key, value);
        }
      } else if (update.action === 'remove-properties') {
        for (const key of update.removals) {
          properties.delete(key);
        }
      }
    }
    if (sameProperties(base.properties, Object.fromEntries(properties))) {
      validateTableCommitRequirements(base, requirements);
      return;
    }
  }
  return applyTableCommit(base, requirements, updates);
}
