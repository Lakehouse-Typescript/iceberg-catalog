export function createAllowAllGrantStore() {
  return {
    async grant() {},
    async revoke() {
      return false;
    },
    async list() {
      return [];
    },
    async isAllowed() {
      return true;
    },
    async apply() {},
    async listResource() {
      return { grants: [], nextPageToken: null };
    },
  };
}

export function createAuthorizationManagementStoreFixtures() {
  return {
    registry: {
      async createProject({ id = 'project', name }) {
        return { id, name, createdAt: 0 };
      },
      async renameProject(id, name) {
        return { id, name, createdAt: 0 };
      },
      async listProjects() {
        return [];
      },
      async getProject() {
        return undefined;
      },
      async getProjectByName() {
        return undefined;
      },
      async createWarehouse(warehouse) {
        return {
          id: warehouse.id ?? 'warehouse',
          projectId: warehouse.projectId,
          name: warehouse.name,
          status: 'active',
          storageLocation: String(warehouse.storageLocation),
          catalogName: 'test-catalog',
          createdAt: 0,
        };
      },
      async renameWarehouse(id, name) {
        return {
          id,
          projectId: 'project',
          name,
          status: 'active',
          storageLocation: 'file:///warehouse',
          catalogName: 'test-catalog',
          createdAt: 0,
        };
      },
      async setWarehouseStatus(id, status) {
        return {
          id,
          projectId: 'project',
          name: 'warehouse',
          status,
          storageLocation: 'file:///warehouse',
          catalogName: 'test-catalog',
          createdAt: 0,
        };
      },
      async listWarehouses() {
        return [];
      },
      async getWarehouse() {
        return undefined;
      },
      async resolveWarehouse() {
        return undefined;
      },
    },
    grantStore: createAllowAllGrantStore(),
    catalogRoleStore: {
      async createCatalogRole({ catalogId, id, properties = {} }) {
        return {
          catalogId,
          id,
          properties,
          createdAt: 0,
          lastUpdatedAt: 0,
          entityVersion: 1,
        };
      },
      async listCatalogRoles() {
        return [];
      },
      async getCatalogRole() {
        return undefined;
      },
      async updateCatalogRole({ catalogId, id, properties }) {
        return {
          catalogId,
          id,
          properties,
          createdAt: 0,
          lastUpdatedAt: 0,
          entityVersion: 2,
        };
      },
      async deleteCatalogRole() {
        return false;
      },
      async bindIdentityRole() {},
      async unbindIdentityRole() {
        return false;
      },
      async listIdentityRoles() {
        return [];
      },
      async resolveCatalogRoleIds() {
        return [];
      },
    },
    auditStore: {
      async record() {},
      async list() {
        return { events: [], nextPageToken: null };
      },
    },
  };
}
