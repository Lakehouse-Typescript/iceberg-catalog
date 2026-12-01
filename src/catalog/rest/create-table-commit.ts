import {
  createMetadata,
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { Schema } from 'iceberg-typescript/metadata';
import * as rest from 'iceberg-typescript/rest';
import { applyTableCommit } from 'iceberg-typescript/rest';
import type {
  CommitRequirement,
  TableUpdate,
} from 'iceberg-typescript/rest';
import { HttpError } from '../../shared/http-utils.js';

export function applyTableCreateCommit(
  requirements: readonly CommitRequirement[],
  updates: readonly TableUpdate[],
) {
  if (
    !requirements.length ||
    requirements.some((requirement) => requirement.type !== 'assert-create')
  ) {
    throw new HttpError(
      400,
      'Table creation only supports assert-create requirements',
    );
  }
  const libraryApplyCreateCommit: unknown = Reflect.get(
    rest,
    'applyTableCreateCommit',
  );
  if (typeof libraryApplyCreateCommit === 'function') {
    const metadata: unknown = Reflect.apply(
      libraryApplyCreateCommit,
      undefined,
      [requirements, updates],
    );
    return parseMetadata(stringifyIcebergJson(metadata));
  }
  const formatVersion = updates.find(
    (update) => update.action === 'upgrade-format-version',
  )?.['format-version'] ?? 2;
  const emptySchema: Schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [],
  };
  const base = createMetadata(
    'file:///iceberg-rest-create',
    emptySchema,
    { formatVersion },
  );
  delete base['table-uuid'];
  base.schemas = [];
  delete base.schema;
  base['current-schema-id'] = -1;
  base['default-spec-id'] = -1;
  base['last-partition-id'] = 999;
  if (formatVersion === 1) {
    delete base['partition-specs'];
    delete base['partition-spec'];
  } else {
    base['partition-specs'] = [];
    delete base['partition-spec'];
  }
  base['sort-orders'] = [];
  base['default-sort-order-id'] = -1;
  return applyTableCommit(base, [], updates);
}
