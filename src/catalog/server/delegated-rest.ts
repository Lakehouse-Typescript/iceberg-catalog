import { validateLatestTable } from '../../metadata/latest-validation.js';
import {
  IcebergError,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import type {
  IcebergRestAuthorizationContext,
  IcebergRestServerCatalog,
} from 'iceberg-typescript/server';
import type {
  CatalogAction,
  CatalogDelegatedRestCatalog,
  ResourceAuthorizer,
} from '../types.js';
import type { TableMetadataValidator } from '../../metadata/guard.js';
import { HttpError } from '../../shared/http-utils.js';
import { isRecord } from '../../shared/value-utils.js';
import { authorizeReadOrWrite } from '../access-control.js';

const requiredRestCatalogMethods = [
  'listNamespaces',
  'createNamespace',
  'loadNamespace',
  'updateNamespaceProperties',
  'dropNamespace',
  'listTables',
  'tableOrViewExists',
  'loadTable',
  'createTable',
  'prepareTableMetadata',
  'commitTableMetadata',
  'commitTableMetadataTransaction',
  'renameTable',
  'dropTable',
  'registerTable',
];

const optionalRestCatalogMethods = new Set([
  'unregisterTable',
  'listViews',
  'loadView',
  'createView',
  'registerView',
  'commitViewMetadata',
  'renameView',
  'dropView',
  'listFunctions',
  'loadFunction',
]);

function hasRequiredRestCatalogMethods(
  catalog: CatalogDelegatedRestCatalog,
): catalog is IcebergRestServerCatalog {
  return requiredRestCatalogMethods.every((method) =>
    typeof Reflect.get(catalog, method) === 'function');
}

export function validatedRestCatalog(
  catalog: CatalogDelegatedRestCatalog | undefined,
  validateTable: TableMetadataValidator,
): IcebergRestServerCatalog {
  if (
    catalog === undefined ||
    typeof catalog !== 'object' ||
    catalog === null ||
    Array.isArray(catalog) ||
    !hasRequiredRestCatalogMethods(catalog)
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'A delegated REST catalog is required for the requested REST features',
    );
  }
  // Normalize catalog method signatures to the REST server contract.
  const target: IcebergRestServerCatalog = catalog;
  return new Proxy(target, {
    get(source, property): unknown {
      if (property === 'dropTable') {
        return async (
          identifier: Parameters<IcebergRestServerCatalog['dropTable']>[0],
          purge?: Parameters<IcebergRestServerCatalog['dropTable']>[1],
        ) => {
          return await catalog.dropTable(identifier, purge);
        };
      }
      if (property === 'listNamespaces') {
        return async (
          parent?: Parameters<
            IcebergRestServerCatalog['listNamespaces']
          >[0],
          listOptions?: Parameters<
            IcebergRestServerCatalog['listNamespaces']
          >[1],
        ) => {
          const namespaces = await catalog.listNamespaces(parent, listOptions);
          return namespaces.map((namespace) => [...namespace]);
        };
      }
      if (property === 'loadTable') {
        return async (
          identifier: Parameters<
            IcebergRestServerCatalog['loadTable']
          >[0],
          loadOptions?: Parameters<
            IcebergRestServerCatalog['loadTable']
          >[1],
        ) => {
          const load = () => source.loadTable(identifier, loadOptions);
          const table = await load();
          const signal = loadOptions?.signal;
          try {
            return await validateLatestTable(
              table,
              (candidate) => validateTable(identifier, candidate, { signal }),
              load,
            );
          } catch (error) {
            if (error instanceof HttpError && error.status === 413) {
              throw new IcebergError(
                'DATA_SIZE_LIMIT',
                error.message,
                { cause: error },
              );
            }
            throw error;
          }
        };
      }
      const value: unknown = Reflect.get(source, property, source);
      if (typeof value !== 'function') {
        if (
          typeof property === 'string' &&
          optionalRestCatalogMethods.has(property)
        ) {
          return () => {
            throw new IcebergError(
              'UNSUPPORTED_FEATURE',
              `The catalog does not implement REST method ${property}`,
            );
          };
        }
        return value;
      }
      const bound: unknown = value.bind(source);
      return bound;
    },
  });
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
  try {
    await authorize(catalogAction, {
      kind: 'table',
      identifier,
    }, context.action);
    return true;
  } catch (error) {
    if (error instanceof HttpError && error.status === 403) {
      return false;
    }
    throw error;
  }
}

function isTableLoadRequest(request: Request): boolean {
  if (request.method !== 'GET') {
    return false;
  }
  const segments = new URL(request.url).pathname.split('/').filter(Boolean);
  return segments.length >= 4 && segments.at(-4) === 'namespaces' &&
    segments.at(-2) === 'tables';
}

export async function enrichTableLocation(
  request: Request,
  response: Response,
): Promise<Response> {
  if (response.status !== 200 || !isTableLoadRequest(request)) {
    return response;
  }
  let payload: unknown;
  try {
    payload = parseIcebergJson(await response.clone().text());
  } catch {
    return response;
  }
  if (!isRecord(payload) || !isRecord(payload.metadata) ||
    typeof payload.metadata.location !== 'string') {
    return response;
  }
  const config = isRecord(payload.config) ? payload.config : {};
  const headers = new Headers(response.headers);
  headers.delete('content-length');
  return new Response(stringifyIcebergJson({
    ...payload,
    config: { ...config, 'table-location': payload.metadata.location },
  }), {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}
