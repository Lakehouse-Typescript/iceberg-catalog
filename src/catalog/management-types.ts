import type {
  IcebergRestTableEnrichment,
  IcebergRestTableResponseContext,
} from 'iceberg-typescript/server';
import type {
  Namespace,
  TableIdentifier,
} from 'iceberg-typescript/sql';
import type { CatalogPrincipal } from './types.js';

export interface CatalogRegistryProject {
  id: string;
  name: string;
  createdAt: number;
}

export interface CatalogRegistryWarehouse {
  id: string;
  projectId: string;
  name: string;
  status: 'active' | 'inactive';
  storageLocation: string;
  credentialRef?: string;
  catalogName: string;
  createdAt: number;
}

export interface CatalogRegistry {
  createProject(project: { id?: string; name: string }):
    Promise<CatalogRegistryProject>;
  renameProject(id: string, name: string): Promise<CatalogRegistryProject>;
  listProjects(): Promise<CatalogRegistryProject[]>;
  getProject(id: string): Promise<CatalogRegistryProject | undefined>;
  getProjectByName(name: string):
    Promise<CatalogRegistryProject | undefined>;
  createWarehouse(warehouse: {
    id?: string;
    projectId: string;
    name: string;
    storageLocation: string | URL;
    credentialRef?: string;
  }): Promise<CatalogRegistryWarehouse>;
  renameWarehouse(id: string, name: string):
    Promise<CatalogRegistryWarehouse>;
  setWarehouseStatus(
    id: string,
    status: CatalogRegistryWarehouse['status'],
  ): Promise<CatalogRegistryWarehouse>;
  listWarehouses(projectId: string): Promise<CatalogRegistryWarehouse[]>;
  getWarehouse(id: string):
    Promise<CatalogRegistryWarehouse | undefined>;
  resolveWarehouse(reference?: string):
    Promise<CatalogRegistryWarehouse | undefined>;
}

export interface CatalogAuthorizationPrincipal {
  id: string;
  roles?: readonly string[];
}

export type CatalogGrantSubject =
  | { type: 'principal'; id: string }
  | { type: 'role'; id: string }
  | { type: 'catalog-role'; id: string };

export type CatalogGrantResource =
  | { type: 'catalog' }
  | { type: 'namespace'; namespace: Namespace }
  | {
      type: 'table' | 'view' | 'function';
      identifier: TableIdentifier;
    };

export interface CatalogGrant {
  catalogId: string;
  subject: CatalogGrantSubject;
  resource: CatalogGrantResource;
  action: string;
}

export interface CatalogGrantStore {
  grant(grant: CatalogGrant): Promise<void>;
  revoke(grant: CatalogGrant): Promise<boolean>;
  list(catalogId: string): Promise<CatalogGrant[]>;
  /** Remove all grants bound to a resource after it is dropped or detached. */
  removeResourceGrants?(
    catalogId: string,
    resource: CatalogGrantResource,
  ): Promise<void>;
  /** Move grants after a resource is renamed. */
  renameResourceGrants?(
    catalogId: string,
    from: CatalogGrantResource,
    to: CatalogGrantResource,
  ): Promise<void>;
  isAllowed(check: {
    catalogId: string;
    principal: CatalogAuthorizationPrincipal;
    catalogRoleIds?: readonly string[];
    resources: readonly CatalogGrantResource[];
    action: string;
  }): Promise<boolean>;
  isAllowedWithCatalogRoles?(
    check: {
      catalogId: string;
      principal: CatalogAuthorizationPrincipal;
      catalogRoleIds?: readonly string[];
      resources: readonly CatalogGrantResource[];
      action: string;
    },
    identityRoleIds: readonly string[],
  ): Promise<boolean>;
}

export interface CatalogGrantManagementStore extends CatalogGrantStore {
  apply(changes: {
    catalogId: string;
    writes: readonly CatalogGrant[];
    deletes: readonly CatalogGrant[];
  }): Promise<void>;
  listResource(query: {
    catalogId: string;
    resource: CatalogGrantResource;
    pageToken: string;
    pageSize: number;
  }): Promise<{
    grants: readonly CatalogGrant[];
    nextPageToken: string | null;
  }>;
}

export interface CatalogRole {
  catalogId: string;
  id: string;
  properties: Readonly<Record<string, string>>;
  createdAt: number;
  lastUpdatedAt: number;
  entityVersion: number;
}

export interface CatalogRoleStore {
  createCatalogRole(input: {
    catalogId: string;
    id: string;
    properties?: Readonly<Record<string, string>>;
  }): Promise<CatalogRole>;
  listCatalogRoles(catalogId: string): Promise<CatalogRole[]>;
  getCatalogRole(
    catalogId: string,
    roleId: string,
  ): Promise<CatalogRole | undefined>;
  updateCatalogRole(input: {
    catalogId: string;
    id: string;
    currentVersion: number;
    properties: Readonly<Record<string, string>>;
  }): Promise<CatalogRole>;
  deleteCatalogRole(catalogId: string, roleId: string): Promise<boolean>;
  bindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<void>;
  unbindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<boolean>;
  listIdentityRoles(catalogId: string, roleId: string): Promise<string[]>;
  resolveCatalogRoleIds(
    catalogId: string,
    identityRoleIds: readonly string[],
  ): Promise<string[]>;
}

export interface CatalogAuthorizationAuditEvent {
  id: string;
  occurredAt: number;
  catalogId: string;
  principal: CatalogAuthorizationPrincipal;
  action: string;
  resources: readonly CatalogGrantResource[];
  outcome: 'allowed' | 'denied' | 'error';
}

export interface CatalogAuthorizationAuditStore {
  record(event: CatalogAuthorizationAuditEvent): Promise<void>;
  list(query: {
    catalogId: string;
    pageToken: string;
    pageSize: number;
    principalId?: string;
    action?: string;
    outcome?: CatalogAuthorizationAuditEvent['outcome'];
  }): Promise<{
    events: readonly CatalogAuthorizationAuditEvent[];
    nextPageToken: string | null;
  }>;
}

export type CatalogManagementAction =
  | 'project.list'
  | 'project.create'
  | 'project.read'
  | 'project.rename'
  | 'warehouse.list'
  | 'warehouse.create'
  | 'warehouse.read'
  | 'warehouse.rename'
  | 'warehouse.activate'
  | 'warehouse.deactivate'
  | 'deleted-tabular.list'
  | 'deleted-tabular.undrop'
  | 'deleted-tabular.purge'
  | 'task.create'
  | 'task.list'
  | 'task.read'
  | 'task.cancel'
  | 'task.stats'
  | 'maintenance-policy.list'
  | 'maintenance-policy.put'
  | 'maintenance-policy.delete'
  | 'maintenance-policy.resolve'
  | 'grant.list'
  | 'grant.apply'
  | 'role.list'
  | 'role.create'
  | 'role.read'
  | 'role.update'
  | 'role.delete'
  | 'role.binding.list'
  | 'role.binding.add'
  | 'role.binding.remove'
  | 'catalog-change.list'
  | 'audit.list';

export interface CatalogManagementAuthorizationContext {
  request: Request;
  principal: CatalogPrincipal;
  action: CatalogManagementAction;
  projectId?: string;
  warehouseId?: string;
  catalogId?: string;
  roleId?: string;
  identityRoleId?: string;
  principalId?: string;
  resource?: CatalogGrantResource;
  grants?: readonly CatalogGrant[];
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

