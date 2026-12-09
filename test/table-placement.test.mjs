import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  PostgreSQLCatalog,
  PostgreSQLRestAuthorizationStore,
  SQLiteCatalog,
  SQLiteRestAuthorizationStore,
} from 'iceberg-typescript/catalog-sql';
import { localFileIO } from 'iceberg-typescript/storage';
import { Pool } from 'pg';
import {
  bearerToken,
  createPostgreSQLCatalogServer,
  createSQLiteCatalogServer,
} from '../dist/index.js';

const token = 'table-placement-test-token-0123456789';
const connectionString = process.env.ICEBERG_TEST_POSTGRES_URL;
const schema = {
  type: 'struct', 'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const source = { namespace: ['sales'], name: 'orders' };
const recovered = { namespace: ['recovery'], name: 'orders' };
const renamed = { namespace: ['archive'], name: 'orders' };

async function setup(t, postgres) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-placement-test-'));
  const warehouse = join(directory, 'warehouse');
  const database = join(directory, 'catalog.sqlite');
  const pool = postgres ? new Pool({ connectionString }) : undefined;
  const name = 'placement-' + directory.split('-').at(-1);
  let server;
  t.after(async () => {
    await server?.close();
    await pool?.end();
    await rm(directory, { recursive: true, force: true });
  });
  async function open(options) {
    await server?.close();
    const common = {
      authenticate: bearerToken(token), name, warehouse, logger: () => {},
      ...options,
    };
    server = pool
      ? await createPostgreSQLCatalogServer({ ...common, pool })
      : await createSQLiteCatalogServer({ ...common, database });
    const { port } = await server.listen(0, '127.0.0.1');
    return RestCatalog.connect(`http://127.0.0.1:${port}`, {
      token, allowLocalFileIO: true,
    });
  }
  async function openStore() {
    const store = pool
      ? await PostgreSQLCatalog.open(pool, { warehouse, name })
      : await SQLiteCatalog.open(database, { warehouse, name });
    if (!pool) {
      t.after(() => store.close());
    }
    return store;
  }
  async function openGrants() {
    const store = pool
      ? await PostgreSQLRestAuthorizationStore.open(pool)
      : await SQLiteRestAuthorizationStore.open(database);
    if (store instanceof SQLiteRestAuthorizationStore) {
      t.after(() => store.close());
    }
    return store;
  }
  return { name, open, openStore, openGrants };
}

for (const postgres of [false, true]) {
  const backend = postgres ? 'PostgreSQL' : 'SQLite';
  const options = { skip: postgres && !connectionString, timeout: 15_000 };
  test(`${backend} preserves recovered and renamed storage across restart`,
    options, async (t) => {
      const { open, openStore, openGrants, name } = await setup(t, postgres);
      let denied = true;
      const renameOptions = {
        allowCrossNamespaceRegistration: true,
        authorize: ({ resource }) =>
          !denied || resource.kind !== 'namespace' ||
          resource.namespace[0] !== renamed.namespace[0],
      };
      let catalog = await open(renameOptions);
      await catalog.createNamespace(source.namespace);
      await catalog.createNamespace(recovered.namespace);
      const initial = await (await catalog.createTable(source, schema))
        .append([{ id: 1 }]);
      const detached = await catalog.unregisterTable(source);
      await catalog.registerTable(recovered, detached.metadataLocation);
      catalog = await open({});
      assert.equal(
        (await catalog.loadTable(recovered)).metadataLocation,
        detached.metadataLocation,
      );
      catalog = await open(renameOptions);
      const grants = await openGrants();
      const grant = {
        catalogId: name, subject: { type: 'principal', id: 'reader' },
        resource: { type: 'table', identifier: recovered }, action: 'read',
      };
      await grants.grant(grant);
      denied = false;
      await catalog.createNamespace(renamed.namespace);
      denied = true;
      await assert.rejects(catalog.renameTable(recovered, renamed), {
        status: 403,
      });
      assert.equal(await catalog.tableExists(recovered), true);
      denied = false;
      await catalog.renameTable(recovered, renamed);
      assert.equal(await catalog.tableExists(recovered), false);
      const [movedGrant] = await grants.list(name);
      assert.deepEqual(movedGrant, {
        ...grant, resource: { type: 'table', identifier: renamed },
      });
      const sameNamespaceRename = { ...renamed, name: 'orders_archive' };
      await catalog.renameTable(renamed, sameNamespaceRename);
      const [sameNamespaceGrant] = await grants.list(name);
      assert.deepEqual(sameNamespaceGrant, {
        ...grant,
        resource: { type: 'table', identifier: sameNamespaceRename },
      });
      await catalog.renameTable(sameNamespaceRename, renamed);

      catalog = await open({});
      const loaded = await catalog.loadTable(renamed);
      assert.equal(loaded.metadataLocation, initial.metadataLocation);
      assert.equal(
        loaded.metadata['table-uuid'], initial.metadata['table-uuid'],
      );
      assert.equal(loaded.metadata.location, initial.metadata.location);
      const appended = await loaded.append([{ id: 2 }]);
      const ids = await Array.fromAsync(appended.scan(), ({ id }) => id);
      assert.deepEqual(ids.sort((a, b) => a - b), [1, 2]);
      await assert.rejects(catalog.renameTable(renamed, recovered), {
        status: 406,
      });
      const store = await openStore();
      const { id: deletion } = await store.softDeleteTabular(
        renamed, 'table', Date.now() + 60_000,
      );
      assert.equal(await store.restoreDeletedTabular(deletion), true);
      assert.equal(
        (await catalog.loadTable(renamed)).metadataLocation,
        appended.metadataLocation,
      );
      assert.equal(await catalog.dropTable(renamed, { purge: true }), true);
    });

  test(`${backend} unregister retries a concurrent commit for the same table`,
    options, async (t) => {
      const { open, openStore } = await setup(t, postgres);
      const writer = await openStore();
      await writer.createNamespace(source.namespace);
      const initial = await (await writer.createTable(source, schema))
        .append([{ id: 1 }]);
      const started = Promise.withResolvers();
      const release = Promise.withResolvers();
      let pause = true;
      const catalog = await open({
        fileIO: {
          ...localFileIO,
          async read(location, signal) {
            if (pause && String(location) === initial.metadataLocation) {
              pause = false;
              started.resolve();
              await release.promise;
            }
            return localFileIO.read(location, signal);
          },
        },
      });
      const request = catalog.unregisterTable(source);
      let latest;
      try {
        await Promise.race([started.promise, request]);
        latest = await initial.append([{ id: 2 }]);
      } finally {
        release.resolve();
      }
      const detached = await request;
      assert.equal(detached.metadataLocation, latest.metadataLocation);
      assert.equal(await catalog.tableExists(source), false);
      await assert.rejects(catalog.append(source, [{ id: 3 }]), {
        status: 404,
      });
    });
}
