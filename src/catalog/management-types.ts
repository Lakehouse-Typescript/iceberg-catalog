import type {
  IcebergRestAuthorizationAuditEvent,
  IcebergRestAuthorizationAuditStore,
  IcebergRestAuthorizationPrincipal,
  IcebergRestAuthorizationStore,
  IcebergRestCatalogRole,
  IcebergRestCatalogRoleStore,
  IcebergRestGrant,
  IcebergRestGrantManagementStore,
  IcebergRestGrantResource,
  IcebergRestGrantSubject,
  IcebergRestManagementAuthorizationContext,
  IcebergRestTableEnrichment,
  IcebergRestTableResponseContext,
} from 'iceberg-typescript/server';
import type {
  IcebergCatalogProject,
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
} from 'iceberg-typescript/catalog-sql';
import type { CatalogPrincipal } from './types.js';

export interface CatalogRegistryProject extends IcebergCatalogProject {}

export interface CatalogRegistryWarehouse extends IcebergCatalogWarehouse {}

export interface CatalogRegistry extends IcebergCatalogRegistry {}

export interface CatalogAuthorizationPrincipal
  extends IcebergRestAuthorizationPrincipal {}

export type CatalogGrantSubject = IcebergRestGrantSubject;

export type CatalogGrantResource = IcebergRestGrantResource;

export interface CatalogGrant extends IcebergRestGrant {}

export interface CatalogGrantStore extends IcebergRestAuthorizationStore {}

export interface CatalogGrantManagementStore
  extends IcebergRestGrantManagementStore {}

export interface CatalogRole extends IcebergRestCatalogRole {}

export interface CatalogRoleStore extends IcebergRestCatalogRoleStore {}

export interface CatalogAuthorizationAuditEvent
  extends IcebergRestAuthorizationAuditEvent {}

export interface CatalogAuthorizationAuditStore
  extends IcebergRestAuthorizationAuditStore {}

export type CatalogManagementAction =
  IcebergRestManagementAuthorizationContext['action'];

export interface CatalogManagementAuthorizationContext
  extends IcebergRestManagementAuthorizationContext {
  principal: CatalogPrincipal;
}

export type CatalogManagementAuthorizer = (
  context: CatalogManagementAuthorizationContext,
) => boolean | Promise<boolean>;

export type CatalogAuditPrincipalResolver = (
  request: Request,
) => CatalogAuthorizationPrincipal | undefined |
  Promise<CatalogAuthorizationPrincipal | undefined>;

export interface CatalogAuthorizationManagementOptions {
  /** Registry used by the shared management handler. */
  registry?: CatalogRegistry;
  /** Persists catalog grant changes. */
  grantStore?: CatalogGrantManagementStore;
  /** Persists catalog roles and identity role bindings. */
  catalogRoleStore?: CatalogRoleStore;
  /** Persists and lists authorization decision events. */
  auditStore?: CatalogAuthorizationAuditStore;
  /** Apply stored grants to REST and SQL resource authorization. */
  enforceResourceGrants?: boolean;
  /** Adds action-level checks after catalog read/write authorization. */
  authorize?: CatalogManagementAuthorizer;
  /** Resolves the principal recorded in management audit events. */
  resolveAuditPrincipal?: CatalogAuditPrincipalResolver;
}

export type CatalogTableResponseContext = IcebergRestTableResponseContext;

export type CatalogTableEnrichment = IcebergRestTableEnrichment;

export type CatalogTableEnrichmentLoader = (
  context: CatalogTableResponseContext,
) => CatalogTableEnrichment | Promise<CatalogTableEnrichment>;

