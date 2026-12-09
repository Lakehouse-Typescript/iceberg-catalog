import { validateLatestTable } from '../../metadata/latest-validation.js';
import { IcebergError } from 'iceberg-typescript';
import type {
  IcebergRestAuthorizationContext,
  IcebergRestTableAccessCatalog,
} from 'iceberg-typescript/server';
import type {
  CatalogAction,
  IcebergCatalogBackend,
  ResourceAuthorizer,
} from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { HttpError } from '../../shared/http-utils.js';
import { authorizeReadOrWrite, canAuthorize } from '../access-control.js';

export function validatedTableAccess(
  catalog: IcebergCatalogBackend,
  validateTable: TableMetadataValidator,
): IcebergRestTableAccessCatalog {
  const loadStagedTableMetadata =
    catalog.loadStagedTableMetadata?.bind(catalog);
  return {
    warehouse: catalog.warehouse,
    ...(catalog.supportsAtomicResourceGrantMutations && {
      supportsAtomicResourceGrantMutations: true,
    }),
    ...(loadStagedTableMetadata && { loadStagedTableMetadata }),
    async loadTable(identifier, options) {
      const load = async () => await catalog.loadTable(identifier, options);
      const table = await load();
      try {
        return await validateLatestTable(
          table,
          (candidate) => validateTable(
            identifier, candidate, { signal: options?.signal },
          ),
          load,
        );
      } catch (error) {
        if (error instanceof HttpError && error.status === 413) {
          throw new IcebergError('DATA_SIZE_LIMIT', error.message, {
            cause: error,
          });
        }
        throw error;
      }
    },
  };
}

export function delegatedCatalogAction(
  action: string,
): CatalogAction | undefined {
  switch (action) {
    case 'table.read':
    case 'table.data.read':
    case 'table.scan':
    case 'table.scan.read':
    case 'table.scan.fetch':
      return 'read';
    case 'table.create':
    case 'table.commit':
    case 'table.data.write':
    case 'table.scan.cancel':
    case 'table.drop':
    case 'table.purge':
    case 'table.unregister':
    case 'table.metrics.report':
    case 'table.rename':
      return 'write';
    default:
      return undefined;
  }
}

export async function delegatedAuthorization(
  authorize: ResourceAuthorizer,
  context: IcebergRestAuthorizationContext,
): Promise<boolean> {
  const identifier = context.identifier;
  if (!identifier) {
    return false;
  }
  if (context.action === 'table.sign') {
    return await authorizeReadOrWrite(
      authorize,
      identifier,
      context.action,
    );
  }
  const catalogAction = delegatedCatalogAction(context.action);
  if (!catalogAction) {
    return false;
  }
  return await canAuthorize(
    authorize,
    { kind: 'table', identifier },
    catalogAction,
    context.action,
  );
}
