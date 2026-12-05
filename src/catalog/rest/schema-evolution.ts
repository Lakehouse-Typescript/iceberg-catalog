import { IcebergError } from 'iceberg-typescript';
import type { DeepReadonly } from 'iceberg-typescript';
import {
  indexSchema,
  schemaFor,
  type TableMetadata,
} from 'iceberg-typescript/metadata';

export function assertNoRequiredFieldTightening(
  before: TableMetadata | DeepReadonly<TableMetadata>,
  after: TableMetadata,
): void {
  const previousFields = indexSchema(schemaFor(before));
  const currentFields = indexSchema(schemaFor(after));
  for (const [id, field] of currentFields) {
    const previous = previousFields.get(id);
    if (previous && !previous.required && field.required) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Cannot make existing field ${field.name} (ID ${id}) required ` +
          'through a REST commit',
      );
    }
  }
}
