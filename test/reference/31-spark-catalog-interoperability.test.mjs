// Workflow 31: Spark Java and the TypeScript REST catalog share table commits.
//
// Spark reads tables created by iceberg-typescript, commits data and table
// metadata through the TypeScript catalog, and creates tables the TypeScript
// client can read. The same snapshots are checked through iceberg-sql.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import {
  collect,
  decodeSqlValue,
  engineerToken,
  startLakehouse,
} from '../workflows/lakehouse.mjs';

const stackFile = process.env.ICEBERG_REFERENCE_STACK;
const stackSkip = stackFile
  ? false
  : 'Set ICEBERG_REFERENCE_STACK to the local Spark stack state file';
const sparkCatalog = 'typescript_catalog';
const namespace = ['interop'];

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'source', required: false, type: 'string' },
  ],
};

const quote = (value) => '`' + value.replaceAll('`', '``') + '`';
const sparkIdentifier = (name) =>
  [sparkCatalog, ...namespace, name].map(quote).join('.');

async function runSpark(state, lake, query, mode = 'query') {
  const response = await fetch(state.spark + '/sql', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      query,
      mode,
      catalog: sparkCatalog,
      catalogConf: {
        type: 'rest',
        uri: lake.base,
        token: engineerToken,
        'cache-enabled': 'false',
      },
      sparkConf: {},
      setup: [],
      namespace,
      parameters: [],
    }),
  });
  const body = await response.json();
  assert.equal(
    response.status,
    200,
    'Spark SQL failed: ' + query + '\n' + JSON.stringify(body),
  );
  return decodeSqlValue(body.rows ?? []);
}

function compareIds(left, right) {
  if (left.id < right.id) {
    return -1;
  }
  if (left.id > right.id) {
    return 1;
  }
  return 0;
}

function sorted(rows) {
  return rows.sort(compareIds);
}

test('31 Spark Java interoperates with the TypeScript REST catalog', {
  skip: stackSkip,
}, async (t) => {
  const state = JSON.parse(await readFile(stackFile, 'utf8'));
  assert.ok(state.spark, 'Spark shim endpoint is missing from stack state');

  const lake = await startLakehouse(t, {
    allowCrossNamespaceRegistration: true,
  });
  const catalog = await lake.connect();
  await catalog.createNamespace(namespace, { owner: 'interop-workflow' });

  const typescriptTable = { namespace, name: 'from_typescript' };
  const sparkTable = { namespace, name: 'from_spark' };

  await t.test('Spark reads a TypeScript-created table', async () => {
    await catalog.createTable(typescriptTable, schema, { formatVersion: 2 });
    await catalog.append(typescriptTable, [
      { id: 1n, source: 'iceberg-typescript' },
    ]);

    const rows = await runSpark(
      state,
      lake,
      'SELECT id, source FROM ' + sparkIdentifier(typescriptTable.name) +
        ' ORDER BY id',
    );
    assert.deepEqual(rows, [[1n, 'iceberg-typescript']]);
  });

  await t.test('Spark commits through REST and both TypeScript readers see it', async () => {
    await runSpark(
      state,
      lake,
      'INSERT INTO ' + sparkIdentifier(typescriptTable.name) +
        " VALUES (2, 'spark-java')",
      'execute',
    );

    const scanned = sorted(await collect(catalog.scan(typescriptTable)));
    assert.deepEqual(scanned, [
      { id: 1n, source: 'iceberg-typescript' },
      { id: 2n, source: 'spark-java' },
    ]);
    assert.deepEqual(
      await lake.rows(
        'SELECT id, source FROM from_typescript ORDER BY id',
        { namespace },
      ),
      [[1n, 'iceberg-typescript'], [2n, 'spark-java']],
    );
  });

  await t.test('TypeScript loads and scans a Spark-created table', async () => {
    await runSpark(
      state,
      lake,
      'CREATE TABLE ' + sparkIdentifier(sparkTable.name) +
        ' (id BIGINT, source STRING) USING iceberg PARTITIONED BY (source) ' +
        "TBLPROPERTIES ('format-version'='2')",
      'execute',
    );
    await runSpark(
      state,
      lake,
      'INSERT INTO ' + sparkIdentifier(sparkTable.name) +
        " VALUES (3, 'spark-created')",
      'execute',
    );

    const { metadata } = await catalog.loadTableMetadata(sparkTable);
    assert.deepEqual(
      metadata.schemas.at(-1).fields.map(({ id }) => id),
      [1, 2],
    );
    assert.deepEqual(
      metadata['partition-specs'].at(-1).fields.map(
        ({ 'source-id': id }) => id,
      ),
      [2],
    );
    assert.deepEqual(
      sorted(await collect(catalog.scan(sparkTable))),
      [{ id: 3n, source: 'spark-created' }],
    );
  });

  await t.test('Spark moves a live table across namespaces', async () => {
    const destination = { namespace: ['archive'], name: typescriptTable.name };
    await catalog.createNamespace(destination.namespace);
    const target = [...destination.namespace, destination.name]
      .map(quote).join('.');
    const qualifiedTarget = `${quote(sparkCatalog)}.${target}`;
    const before = await catalog.loadTableMetadata(typescriptTable);
    const source = sparkIdentifier(typescriptTable.name);
    await runSpark(state, lake, `ALTER TABLE ${source} RENAME TO ${target}`,
      'execute');
    assert.equal(await catalog.tableExists(typescriptTable), false);
    const after = await catalog.loadTableMetadata(destination);
    assert.equal(after.metadataLocation, before.metadataLocation);
    assert.equal(after.metadata['table-uuid'], before.metadata['table-uuid']);
    assert.deepEqual(await runSpark(state, lake,
      `SELECT id, source FROM ${qualifiedTarget} ORDER BY id`),
    [[1n, 'iceberg-typescript'], [2n, 'spark-java']]);
  });

  lake.assertNoServerErrors();
});
