import type { Namespace, TableIdentifier } from
  'iceberg-typescript/catalog-sql';
import { canAuthorize } from '../access-control.js';
import type {
  CatalogAwaitable,
  CatalogPage,
  CatalogPageRequest,
  CatalogResource,
} from '../types.js';
import type { NamespaceRouteContext } from './context.js';
import { identifierKey, noSuchResource } from './route-utils.js';
import { HttpError } from '../../shared/http-utils.js';
import {
  catalogServerRuntimeConfig,
} from '../server/runtime-config.js';
import {
  catalogPageContext,
  isTableIdentifier,
  paginated,
} from './pagination.js';

type NamespaceResourceKind = 'table' | 'view' | 'function';

interface NamespaceResourceListing {
  context: NamespaceRouteContext;
  namespace: Namespace;
  listing: 'tables' | 'views' | 'functions';
  resourceKind?: NamespaceResourceKind | undefined;
  loadValues: () => CatalogAwaitable<readonly TableIdentifier[]>;
  loadPage?: ((
    request: CatalogPageRequest,
  ) => CatalogAwaitable<CatalogPage<TableIdentifier>>) | undefined;
}

interface NamespaceResourcePage {
  values: TableIdentifier[];
  nextPageToken: string | null;
}

export function namespaceResourcePage({
  context,
  namespace,
  listing,
  resourceKind,
  loadValues,
  loadPage,
}: NamespaceResourceListing): Promise<NamespaceResourcePage> {
  const { options, pageSnapshots, url, authorize } = context;
  return paginated(
    pageSnapshots,
    url,
    () => loadNamespaceResources(loadValues),
    catalogPageContext(
      options.catalog,
      `${listing}:${JSON.stringify(namespace)}`,
    ),
    isTableIdentifier,
    identifierKey,
    resourceKind
      ? {
          isAllowed: (identifier) => canAuthorize(
            authorize,
            namespaceResource(resourceKind, identifier),
          ),
          onEmpty: async () => {},
        }
      : undefined,
    loadPage
      ? (request) => loadNamespaceResources(() => loadPage(request))
      : undefined,
    catalogServerRuntimeConfig(options, context.runtimeConfig).rest,
  );
}

function namespaceResource(
  kind: NamespaceResourceKind,
  identifier: TableIdentifier,
): CatalogResource {
  switch (kind) {
    case 'table':
      return { kind, identifier };
    case 'view':
      return { kind, identifier };
    case 'function':
      return { kind, identifier };
    default: {
      const exhaustive: never = kind;
      throw new HttpError(
        500,
        `Unsupported namespace resource kind: ${exhaustive}`,
        'InternalServerError',
        'INTERNAL_ERROR',
      );
    }
  }
}

async function loadNamespaceResources<Result>(
  load: () => CatalogAwaitable<Result>,
): Promise<Result> {
  try {
    return await load();
  } catch (error) {
    noSuchResource(error, 'NoSuchNamespaceException', 'Namespace');
  }
}
