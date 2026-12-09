import type {
  Namespace,
  TableIdentifier,
} from 'iceberg-typescript/catalog-sql';

export interface CatalogPrincipal {
  readonly subject: string;
  /** Identity-provider role IDs used by catalog role bindings. */
  readonly roles?: readonly string[];
  readonly attributes?: Readonly<Record<string, string>>;
  readonly claims?: Readonly<Record<string, unknown>>;
}

export interface OidcJwtAuthenticatorOptions {
  readonly issuer: string;
  readonly audience: string | readonly string[];
  readonly algorithms?: readonly string[];
  readonly clockToleranceSeconds?: number;
  readonly jwksTimeoutMs?: number;
  /** Accepted JWT `typ` values, compared without case. Defaults to RFC 9068. */
  readonly acceptedTokenTypes?: readonly string[];
  /** Maps principal attribute names to verified token claim names. */
  readonly claimMapping?: Readonly<Record<string, string>>;
  /** Maps a verified string-array claim to principal identity role IDs. */
  readonly roleClaim?: string;
}

export type CatalogAction = 'read' | 'write';

export type Authenticate = (
  request: Request,
) => CatalogPrincipal | undefined | Promise<CatalogPrincipal | undefined>;

export type CatalogResource =
  | { readonly kind: 'catalog' }
  | { readonly kind: 'namespace'; readonly namespace: Namespace }
  | { readonly kind: 'table'; readonly identifier: TableIdentifier }
  | { readonly kind: 'view'; readonly identifier: TableIdentifier }
  | { readonly kind: 'function'; readonly identifier: TableIdentifier }
  | {
      readonly kind: 'sql';
      readonly namespace: Namespace;
      readonly query: string;
      readonly mode: 'query' | 'execute';
    };

export interface CatalogAuthorizationContext {
  readonly principal: CatalogPrincipal;
  readonly action: CatalogAction;
  readonly request: Request;
  readonly resource: CatalogResource;
  /** Fine-grained operation for delegated REST authorization checks. */
  readonly grantAction?: string;
  readonly warehouseId?: string;
}

export type Authorize = (
  context: CatalogAuthorizationContext,
) => boolean | Promise<boolean>;
