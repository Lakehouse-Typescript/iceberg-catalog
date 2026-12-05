interface AuthorizationManagementStores {
  registry?: unknown;
  grantStore?: unknown;
  catalogRoleStore?: unknown;
  auditStore?: unknown;
}

const registryMethods: readonly string[] = [
  'createProject',
  'renameProject',
  'listProjects',
  'getProject',
  'getProjectByName',
  'createWarehouse',
  'renameWarehouse',
  'setWarehouseStatus',
  'listWarehouses',
  'getWarehouse',
  'resolveWarehouse',
];

const grantStoreMethods: readonly string[] = [
  'grant',
  'revoke',
  'list',
  'isAllowed',
  'apply',
  'listResource',
];

const catalogRoleStoreMethods: readonly string[] = [
  'createCatalogRole',
  'listCatalogRoles',
  'getCatalogRole',
  'updateCatalogRole',
  'deleteCatalogRole',
  'bindIdentityRole',
  'unbindIdentityRole',
  'listIdentityRoles',
  'resolveCatalogRoleIds',
];

const auditStoreMethods: readonly string[] = ['record', 'list'];
const optionalGrantStoreMethods: readonly string[] = [
  'removeResourceGrants',
  'renameResourceGrants',
  'isAllowedWithCatalogRoles',
];

export function validateAuthorizationManagementStores(
  stores: AuthorizationManagementStores,
  requireAll = false,
): void {
  validateStore(
    stores.registry,
    'registry',
    'CatalogRegistry',
    registryMethods,
    requireAll,
  );
  validateStore(
    stores.grantStore,
    'grantStore',
    'CatalogGrantManagementStore',
    grantStoreMethods,
    requireAll,
    optionalGrantStoreMethods,
  );
  validateStore(
    stores.catalogRoleStore,
    'catalogRoleStore',
    'CatalogRoleStore',
    catalogRoleStoreMethods,
    requireAll,
  );
  validateStore(
    stores.auditStore,
    'auditStore',
    'CatalogAuthorizationAuditStore',
    auditStoreMethods,
    requireAll,
  );
}

function validateStore(
  store: unknown,
  name: string,
  contract: string,
  requiredMethods: readonly string[],
  required: boolean,
  optionalMethods: readonly string[] = [],
): void {
  if (store === undefined && !required) {
    return;
  }
  if (!isObjectStore(store)) {
    throw invalidStore(name, contract);
  }
  if (
    requiredMethods.some((method) =>
      typeof readMethod(store, method) !== 'function'
    ) ||
    optionalMethods.some((method) => {
      const value = readMethod(store, method);
      return value !== undefined && typeof value !== 'function';
    })
  ) {
    throw invalidStore(name, contract);
  }
}

function isObjectStore(value: unknown): value is object {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readMethod(store: object, name: string): unknown {
  const value: unknown = Reflect.get(store, name);
  return value;
}

function invalidStore(name: string, contract: string): TypeError {
  return new TypeError(
    `authorizationManagement.${name} must implement the ${contract} interface`,
  );
}
