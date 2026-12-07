import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { bearerToken, createSQLiteCatalogServer } from 'iceberg-catalog';
import { RestCatalog } from 'iceberg-typescript/rest';

const token = 'packed-iceberg-test-token-0123456789';
const warehouse = resolve('warehouse');
const first = { namespace: ['sales'], name: 'orders' };
const recovered = { namespace: ['recovery'], name: 'orders' };
const renamed = { namespace: ['archive'], name: 'orders' };
const schema = {
  type: 'struct', 'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
let server;
let serverUrl;

async function connect(allowCrossNamespaceRegistration) {
  server = await createSQLiteCatalogServer({
    database: resolve('catalog.sqlite'),
    warehouse,
    authenticate: bearerToken(token),
    allowCrossNamespaceRegistration,
    sql: { writeEnabled: true },
    logger: () => {},
  });
  const { port } = await server.listen(0, '127.0.0.1');
  serverUrl = `http://127.0.0.1:${port}`;
  return RestCatalog.connect(serverUrl, {
    token, allowLocalFileIO: true,
  });
}

try {
  let catalog = await connect(true);
  for (const { namespace } of [first, recovered, renamed]) {
    await catalog.createNamespace(namespace);
  }
  const created = await catalog.createTable(first, schema);
  const written = await created.append([{ id: 7 }]);
  const detached = await catalog.unregisterTable(first);
  assert.equal(detached.metadataLocation, written.metadataLocation);
  const sqlResponse = await fetch(`${serverUrl}/v1/sql`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      mode: 'execute',
      namespace: recovered.namespace,
      query: "CALL iceberg.system.register_table(" +
        "table => 'orders', metadata_file => $1)",
      parameters: [detached.metadataLocation],
    }),
  });
  const sqlBody = await sqlResponse.text();
  assert.equal(sqlResponse.status, 200, sqlBody);
  const result = JSON.parse(sqlBody);
  assert.equal(result.kind, 'registration');
  assert.equal(result.metadataLocation, detached.metadataLocation);
  assert.deepEqual(result.current_snapshot_id, {
    '$type': 'bigint',
    value: String(written.metadata['current-snapshot-id']),
  });
  assert.deepEqual(result.total_records_count, {
    '$type': 'bigint', value: '1',
  });
  assert.deepEqual(result.total_data_files_count, {
    '$type': 'bigint', value: '1',
  });
  await catalog.renameTable(recovered, renamed);
  await server.close();
  server = undefined;

  catalog = await connect(false);
  const loaded = await catalog.loadTable(renamed);
  assert.equal(loaded.metadataLocation, detached.metadataLocation);
  assert.equal(loaded.metadata['table-uuid'], written.metadata['table-uuid']);
  const appended = await loaded.append([{ id: 8 }]);
  const ids = await Array.fromAsync(appended.scan(), ({ id }) => id);
  assert.deepEqual(ids.sort((a, b) => a - b), [7, 8]);
  console.log('Packed stack passed registration, rename, restart, and append');
} finally {
  await server?.close();
}
