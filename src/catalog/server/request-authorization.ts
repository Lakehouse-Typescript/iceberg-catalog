import { randomUUID } from 'node:crypto';
import type {
  CatalogAction,
  CatalogPrincipal,
  CatalogResource,
  IcebergServerOptions,
  ResourceAuthorizer,
} from '../types.js';
import type {
  CatalogAuthorizationAuditStore,
  CatalogAuthorizationManagementOptions,
  CatalogGrantResource,
  CatalogGrantStore,
} from '../management-types.js';
import { HttpError } from '../../shared/http-utils.js';
import { hasSharedBearerAuthorization } from '../auth-policy.js';
import { isResourceGrantAuthorizationEnabled } from '../access-control.js';
import { awaitWithSignal } from '../../shared/async-utils.js';

const noCatalogGrantResources: readonly CatalogGrantResource[] = [];

export function isPromiseLike<Value>(
  value: Value | Promise<Value>,
): value is Promise<Value> {
  return typeof value === 'object' && value !== null &&
    typeof Reflect.get(value, 'then') === 'function';
}

export function createResourceAuthorizer(
  options: IcebergServerOptions,
  identity: CatalogPrincipal,
  request: Request,
  signal: AbortSignal,
  warehouseId: string,
): ResourceAuthorizer {
  const configuredManagement = options.authorizationManagement === false
    ? undefined
    : options.authorizationManagement;
  const management = isManagementRequest(request)
    ? undefined
    : configuredManagement;
  const resourceGrantAuthorizationEnabled =
    isResourceGrantAuthorizationEnabled(management);
  const configuredGrantStore = management?.grantStore;
  const grantStore = resourceGrantAuthorizationEnabled
    ? configuredGrantStore
    : undefined;
  const auditStore = resourceGrantAuthorizationEnabled
    ? management?.auditStore
    : undefined;
  let catalogRoleIds: Promise<readonly string[]> | undefined;
  const resolveCatalogRoleIds = (): Promise<readonly string[]> => {
    if (!catalogRoleIds) {
      const roleStore = management?.catalogRoleStore;
      catalogRoleIds = identity.roles?.length && roleStore
        ? roleStore.resolveCatalogRoleIds(
          options.catalog.name,
          identity.roles,
        )
        : Promise.resolve([]);
    }
    return catalogRoleIds;
  };
  const authorize = requestAuthorizer({
    options,
    identity,
    request,
    signal,
    warehouseId,
    management,
    grantStore,
    auditStore,
    resolveCatalogRoleIds,
  });
  return Object.assign(authorize, resourceAuthorizerDecorations(
    options,
    identity,
  ));
}

export function createAllowAllResourceAuthorizer(
  options: IcebergServerOptions,
  identity: CatalogPrincipal,
): ResourceAuthorizer {
  const authorize: ResourceAuthorizer = async () => {};
  return Object.assign(authorize, resourceAuthorizerDecorations(
    options,
    identity,
  ));
}

function resourceAuthorizerDecorations(
  options: IcebergServerOptions,
  identity: CatalogPrincipal,
): Pick<
  ResourceAuthorizer,
  'principal' | 'removeResourceGrants' | 'renameResourceGrants'
> {
  const configuredManagement = options.authorizationManagement === false
    ? undefined
    : options.authorizationManagement;
  const configuredGrantStore = configuredManagement?.grantStore;
  return {
    principal: identity,
    ...(configuredGrantStore && {
      removeResourceGrants: (resource: CatalogGrantResource) =>
        removeCatalogResourceGrants(
          configuredGrantStore,
          options.catalog.name,
          resource,
        ),
      renameResourceGrants: (
        from: CatalogGrantResource,
        to: CatalogGrantResource,
      ) => renameCatalogResourceGrants(
        configuredGrantStore,
        options.catalog.name,
        from,
        to,
      ),
    }),
  };
}

interface RequestAuthorizerOptions {
  options: IcebergServerOptions;
  identity: CatalogPrincipal;
  request: Request;
  signal: AbortSignal;
  warehouseId: string;
  management: CatalogAuthorizationManagementOptions | undefined;
  grantStore: CatalogGrantStore | undefined;
  auditStore: CatalogAuthorizationAuditStore | undefined;
  resolveCatalogRoleIds: () => Promise<readonly string[]>;
}

function requestAuthorizer({
  options,
  identity,
  request,
  signal,
  warehouseId,
  management,
  grantStore,
  auditStore,
  resolveCatalogRoleIds,
}: RequestAuthorizerOptions): ResourceAuthorizer {
  return async (action, resource, explicitGrantAction) => {
    const effectiveGrantAction = grantAuthorizationAction(
      action,
      resource,
      explicitGrantAction,
    );
    const resources = grantStore || auditStore
      ? grantResources(resource)
      : noCatalogGrantResources;
    const auditAction = auditStore
      ? effectiveGrantAction ?? resourceAuthorizationAction(action, resource)
      : undefined;
    let allowed: boolean;
    try {
      const grantAllowed = grantStore && effectiveGrantAction
        ? await awaitWithSignal(
          checkCatalogGrant(
            management,
            grantStore,
            options.catalog.name,
            identity,
            resources,
            effectiveGrantAction,
            resolveCatalogRoleIds,
          ),
          signal,
        )
        : true;
      let callbackAllowed: boolean;
      if (!grantAllowed) {
        callbackAllowed = false;
      } else if (options.authorize) {
        signal.throwIfAborted();
        const authorization = options.authorize({
          principal: identity,
          action,
          request,
          resource,
          ...(effectiveGrantAction && {
            grantAction: effectiveGrantAction,
          }),
          warehouseId,
        });
        callbackAllowed = isPromiseLike(authorization)
          ? await awaitWithSignal(Promise.resolve(authorization), signal)
          : authorization;
        signal.throwIfAborted();
      } else {
        callbackAllowed = grantStore !== undefined ||
          hasSharedBearerAuthorization(options.authenticate);
      }
      allowed = grantAllowed && callbackAllowed;
    } catch (error) {
      if (auditStore && auditAction !== undefined) {
        await recordResourceAuthorization(
          auditStore,
          options.catalog.name,
          identity,
          auditAction,
          resources,
          'error',
        );
      }
      throw error;
    }
    if (auditStore && auditAction !== undefined) {
      await recordResourceAuthorization(
        auditStore,
        options.catalog.name,
        identity,
        auditAction,
        resources,
        allowed ? 'allowed' : 'denied',
      );
    }
    if (!allowed) {
      throw new HttpError(
        403,
        'This request is not allowed',
        'ForbiddenException',
      );
    }
  };
}

function isManagementRequest(request: Request): boolean {
  return new URL(request.url).pathname.startsWith('/management/v1/');
}

function grantAuthorizationAction(
  action: CatalogAction,
  resource: CatalogResource,
  explicitAction?: string,
): string | undefined {
  if (explicitAction !== undefined) {
    return explicitAction;
  }
  switch (resource.kind) {
    case 'catalog':
      return `catalog.${action}`;
    case 'namespace':
      return action === 'read' ? 'table.read' : 'namespace.write';
    case 'table':
      return `table.data.${action}`;
    case 'view':
    case 'function':
      return `${resource.kind}.${action}`;
    case 'sql':
      return undefined;
  }
}

function resourceAuthorizationAction(
  action: CatalogAction,
  resource: CatalogResource,
): string {
  if (resource.kind === 'sql') {
    return `sql.${resource.mode}`;
  }
  return `${resource.kind}.${action}`;
}

function grantResources(resource: CatalogResource): CatalogGrantResource[] {
  const resources: CatalogGrantResource[] = [{ type: 'catalog' }];
  let namespace: readonly string[] | undefined;
  if (resource.kind === 'namespace' || resource.kind === 'sql') {
    namespace = resource.namespace;
  } else if (resource.kind !== 'catalog') {
    namespace = resource.identifier.namespace;
  }
  if (namespace) {
    for (let length = 1; length <= namespace.length; length += 1) {
      resources.push({
        type: 'namespace',
        namespace: namespace.slice(0, length),
      });
    }
  }
  if (
    resource.kind === 'table' || resource.kind === 'view' ||
    resource.kind === 'function'
  ) {
    resources.push({
      type: resource.kind,
      identifier: resource.identifier,
    });
  }
  return resources;
}

async function checkCatalogGrant(
  management: CatalogAuthorizationManagementOptions | undefined,
  grantStore: CatalogGrantStore | undefined,
  catalogId: string,
  identity: CatalogPrincipal,
  resources: readonly CatalogGrantResource[],
  action: string,
  resolveCatalogRoleIds: () => Promise<readonly string[]>,
): Promise<boolean> {
  if (!grantStore) {
    return true;
  }
  const identityRoles = identity.roles ?? [];
  let legacyAction: string | undefined;
  if (action === 'table.data.read') {
    legacyAction = 'table.read';
  } else if (action === 'table.data.write') {
    legacyAction = 'table.write';
  }
  const principal = {
    id: identity.subject,
    ...(identityRoles.length > 0 && { roles: identityRoles }),
  };
  const check = { catalogId, principal, resources, action };
  if (
    grantStore.isAllowedWithCatalogRoles &&
    Object.is(management?.catalogRoleStore, grantStore)
  ) {
    const allowed = await grantStore.isAllowedWithCatalogRoles(
      check,
      identityRoles,
    );
    return allowed || (legacyAction !== undefined &&
      await grantStore.isAllowedWithCatalogRoles(
        { ...check, action: legacyAction },
        identityRoles,
      ));
  }
  const catalogRoleIds = await resolveCatalogRoleIds();
  const authorizationCheck = {
    ...check,
    ...(catalogRoleIds.length > 0 && { catalogRoleIds }),
  };
  const allowed = await grantStore.isAllowed(authorizationCheck);
  return allowed || (legacyAction !== undefined &&
    await grantStore.isAllowed({
      ...authorizationCheck,
      action: legacyAction,
    }));
}

async function removeCatalogResourceGrants(
  store: CatalogGrantStore,
  catalogId: string,
  resource: CatalogGrantResource,
): Promise<void> {
  if (store.removeResourceGrants) {
    await store.removeResourceGrants(
      catalogId,
      copyCatalogGrantResource(resource),
    );
    return;
  }
  const resourceKey = catalogGrantResourceKey(resource);
  const grants = (await store.list(catalogId)).filter((grant) =>
    catalogGrantResourceKey(grant.resource) === resourceKey
  );
  for (const grant of grants) {
    await store.revoke(grant);
  }
}

async function renameCatalogResourceGrants(
  store: CatalogGrantStore,
  catalogId: string,
  from: CatalogGrantResource,
  to: CatalogGrantResource,
): Promise<void> {
  const fromKey = catalogGrantResourceKey(from);
  const toKey = catalogGrantResourceKey(to);
  if (fromKey === toKey) {
    return;
  }
  if (store.renameResourceGrants) {
    await store.renameResourceGrants(
      catalogId,
      copyCatalogGrantResource(from),
      copyCatalogGrantResource(to),
    );
    return;
  }
  const grants = (await store.list(catalogId)).filter((grant) =>
    catalogGrantResourceKey(grant.resource) === fromKey
  );
  await removeCatalogResourceGrants(store, catalogId, to);
  await removeCatalogResourceGrants(store, catalogId, from);
  for (const grant of grants) {
    await store.grant({
      ...grant,
      resource: copyCatalogGrantResource(to),
    });
  }
}

function copyCatalogGrantResource(
  resource: CatalogGrantResource,
): CatalogGrantResource {
  switch (resource.type) {
    case 'catalog':
      return { type: 'catalog' };
    case 'namespace':
      return { type: 'namespace', namespace: [...resource.namespace] };
    case 'table':
    case 'view':
    case 'function':
      return {
        type: resource.type,
        identifier: {
          namespace: [...resource.identifier.namespace],
          name: resource.identifier.name,
        },
      };
  }
}

function catalogGrantResourceKey(resource: CatalogGrantResource): string {
  switch (resource.type) {
    case 'catalog':
      return 'catalog';
    case 'namespace':
      return 'namespace:' + JSON.stringify(resource.namespace);
    case 'table':
    case 'view':
    case 'function':
      return resource.type + ':' + JSON.stringify([
        ...resource.identifier.namespace,
        resource.identifier.name,
      ]);
  }
}

async function recordResourceAuthorization(
  auditStore: CatalogAuthorizationAuditStore,
  catalogId: string,
  identity: CatalogPrincipal,
  action: string,
  resources: readonly CatalogGrantResource[],
  outcome: 'allowed' | 'denied' | 'error',
): Promise<void> {
  await auditStore.record({
    id: randomUUID(),
    occurredAt: Date.now(),
    catalogId,
    principal: {
      id: identity.subject,
      ...(identity.roles !== undefined && { roles: [...identity.roles] }),
    },
    action,
    resources,
    outcome,
  });
}
