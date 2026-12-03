// Reference workflow 25: table creation and DDL under failure, races, and
// every format version, on Apache Spark + Iceberg Java + Apache Polaris.
//
// Same CRM migration as test/workflows/25: a CREATE TABLE AS SELECT that
// fails on its last row, ten orchestrator retries racing the same CREATE
// TABLE IF NOT EXISTS, staged creates, atomic create and replace
// transactions from the TypeScript client, format versions 1 through 4,
// write defaults, constraints, sort orders, and identifier fields.
import assert from 'node:assert/strict';
import { readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import {
  collect,
  money,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const rawCount = 5_000;

const rawSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'contact_id', required: true, type: 'long' },
    { id: 2, name: 'email', required: false, type: 'string' },
    { id: 3, name: 'lifetime_value', required: false, type: 'string' },
  ],
};

const contactSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'contact_id', required: true, type: 'long' },
    { id: 2, name: 'full_name', required: false, type: 'string' },
  ],
};

function generateExport() {
  const random = seededRandom(25);
  const rows = [];
  let cents = 0n;
  for (let index = 0; index < rawCount; index += 1) {
    const value = BigInt(random.integer(0, 9_999_999));
    cents += value;
    rows.push({
      contact_id: BigInt(index + 1),
      email: `contact-${index + 1}@example.com`,
      lifetime_value: money(value),
    });
  }
  return { rows, cents };
}

async function filesUnder(directory) {
  const entries = await readdir(directory, { recursive: true })
    .catch((error) => {
      assert.equal(error.code, 'ENOENT');
      return [];
    });
  const files = [];
  for (const entry of entries) {
    if ((await stat(join(directory, entry))).isFile()) {
      files.push(entry);
    }
  }
  return files;
}

const stagedUpdates = (metadata, properties) => [
  { action: 'assign-uuid', uuid: metadata['table-uuid'] },
  {
    action: 'upgrade-format-version',
    'format-version': metadata['format-version'],
  },
  { action: 'add-schema', schema: metadata.schemas[0] },
  { action: 'set-current-schema', 'schema-id': -1 },
  { action: 'add-spec', spec: metadata['partition-specs'][0] },
  { action: 'set-default-spec', 'spec-id': -1 },
  { action: 'add-sort-order', 'sort-order': metadata['sort-orders'][0] },
  { action: 'set-default-sort-order', 'sort-order-id': -1 },
  { action: 'set-location', location: metadata.location },
  {
    action: 'set-properties',
    updates: { ...metadata.properties, ...properties },
  },
];

test('25 reference: table creation edge cases on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['crm'] };
  const exported = generateExport();
  const raw = { namespace: ['crm'], name: 'raw_contacts' };

  await t.test('land the raw CRM export with one corrupt final row', async () => {
    await catalog.createNamespace(['crm'], { owner: 'crm-data' });
    await catalog.createTable(raw, rawSchema, { formatVersion: 2 });
    await catalog.append(raw, exported.rows);
    await catalog.append(raw, [{
      contact_id: BigInt(rawCount + 1),
      email: null,
      lifetime_value: 'N/A',
    }]);
  });

  await t.test('publish no table when CTAS fails on its last row', async () => {
    const ctas = (cast) =>
      'CREATE TABLE curated_contacts AS SELECT contact_id, email, ' +
      `${cast}(lifetime_value AS DECIMAL(12,2)) AS lifetime_value ` +
      'FROM raw_contacts';
    const failure = await lake.sqlFailure(ctas('CAST'),
      { ...sql, mode: 'execute' });
    // Spark reports ANSI cast failures as a data error (SQLSTATE 22018).
    assert.equal(failure.status, 422);
    assert.equal(failure.error.code, 'CAST_INVALID_INPUT');
    const curated = { namespace: ['crm'], name: 'curated_contacts' };
    assert.equal(await catalog.tableExists(curated), false);
    assert.deepEqual(
      (await catalog.listTables(['crm'])).map(({ name }) => name),
      ['raw_contacts'],
    );
    // Polaris places tables at <namespace>/<table>. The staged CTAS never
    // published metadata, but Spark's aborted write can leave data files
    // behind; Iceberg documents these as orphans for remove_orphan_files.
    const location = join(lake.warehouse, 'crm', 'curated_contacts');
    const leftovers = await filesUnder(location);
    assert.deepEqual(
      leftovers.filter((file) => !file.startsWith('data/')),
      [],
    );

    // The name was not left reserved: the corrected job succeeds.
    await lake.execute(ctas('TRY_CAST'), sql);
    const [[count, valued, total]] = await lake.rows(
      'SELECT COUNT(*), COUNT(lifetime_value), SUM(lifetime_value) ' +
        'FROM curated_contacts',
      sql,
    );
    assert.deepEqual([count, valued, total],
      [BigInt(rawCount + 1), BigInt(rawCount), money(exported.cents)]);
  });

  await t.test('let exactly one of ten racing creates win', async () => {
    // Spark reports no applied/skipped status, so every IF NOT EXISTS
    // request succeeds; the table history shows a single creation.
    const results = await Promise.allSettled(Array.from({ length: 10 }, () =>
      lake.execute(
        'CREATE TABLE IF NOT EXISTS contact_events (contact_id BIGINT, ' +
          'event STRING)',
        sql,
      )));
    assert.deepEqual(results.map(({ status }) => status),
      Array.from({ length: 10 }, () => 'fulfilled'));
    const { metadata } = await catalog.loadTableMetadata(
      { namespace: ['crm'], name: 'contact_events' },
    );
    assert.deepEqual(metadata['metadata-log'] ?? [], []);

    const plain = await Promise.allSettled(Array.from({ length: 10 }, () =>
      catalog.createTable({ namespace: ['crm'], name: 'contact_scores' },
        contactSchema, { formatVersion: 2 })));
    const statuses = plain.map((result) =>
      result.status === 'fulfilled' ? 200 : result.reason.status);
    assert.deepEqual(statuses.sort(),
      [200, ...Array.from({ length: 9 }, () => 409)]);
  });

  await t.test('publish a staged table exactly once', async () => {
    const path = '/v1/namespaces/crm/tables';
    const body = {
      name: 'staged_segments',
      schema: contactSchema,
      'stage-create': true,
    };
    const first = await lake.rest('POST', path, body);
    assert.equal(first.status, 200);
    assert.equal(
      (await lake.rest('GET', `${path}/staged_segments`)).status,
      404,
    );
    const second = await lake.rest('POST', path, body);
    assert.equal(second.status, 200);
    assert.notEqual(second.body.metadata['table-uuid'],
      first.body.metadata['table-uuid']);

    const commit = (metadata) => lake.rest('POST', `${path}/staged_segments`, {
      requirements: [{ type: 'assert-create' }],
      updates: stagedUpdates(metadata, { owner: 'segments-job' }),
    });
    // Polaris keeps no staging reservation: whichever staged commit
    // arrives first publishes the table, and every later one conflicts.
    const winner = await commit(second.body.metadata);
    assert.equal(winner.status, 200, JSON.stringify(winner.body));
    assert.equal(winner.body.metadata['table-uuid'],
      second.body.metadata['table-uuid']);
    assert.equal(winner.body.metadata.properties.owner, 'segments-job');
    for (const metadata of [first.body.metadata, second.body.metadata]) {
      const late = await commit(metadata);
      assert.equal(late.status, 409, JSON.stringify(late.body));
    }
  });

  await t.test('create a table and its first rows in one transaction', async () => {
    const id = { namespace: ['crm'], name: 'contacts' };
    await assert.rejects(
      catalog.createTransaction(id, { schema: contactSchema },
        async (transaction) => {
          await transaction.append([{ contact_id: 1n, full_name: 'Ada' }]);
          throw new Error('source extract truncated');
        }),
      /truncated/u,
    );
    assert.equal(await catalog.tableExists(id), false);
    const created = await catalog.createTransaction(id, {
      schema: contactSchema,
      properties: { owner: 'crm-data' },
    }, async (transaction) => {
      await transaction.append([
        { contact_id: 1n, full_name: 'Ada Lovelace' },
        { contact_id: 2n, full_name: 'Grace Hopper' },
      ]);
    });
    assert.equal(created.metadata.snapshots.length, 1);
    await assert.rejects(
      catalog.createTransaction(id, { schema: contactSchema }, () => {}),
      (error) => error.status === 409,
    );
    assert.deepEqual(
      await lake.rows('SELECT contact_id, full_name FROM contacts ' +
        'ORDER BY contact_id', sql),
      [[1n, 'Ada Lovelace'], [2n, 'Grace Hopper']],
    );
  });

  await t.test('replace a table definition while keeping its history', async () => {
    const id = { namespace: ['crm'], name: 'contacts' };
    const before = await catalog.loadTableMetadata(id);
    const replacementSchema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'contact_id', required: true, type: 'long' },
        { id: 2, name: 'email', required: false, type: 'string' },
      ],
    };
    const replaced = await catalog.replaceTransaction(id,
      { schema: replacementSchema }, async (transaction) => {
        await transaction.append([{ contact_id: 9n, email: 'z@example.com' }]);
      });
    assert.equal(replaced.metadata['table-uuid'],
      before.metadata['table-uuid']);
    assert.equal(replaced.metadata.snapshots.length, 2);
    const current = replaced.metadata.schemas.find((schema) =>
      schema['schema-id'] === replaced.metadata['current-schema-id']);
    assert.deepEqual(current.fields.map(({ id: fieldId, name }) =>
      [fieldId, name]), [[1, 'contact_id'], [3, 'email']]);
    assert.deepEqual(await lake.rows('SELECT * FROM contacts', sql),
      [[9n, 'z@example.com']]);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*) FROM contacts VERSION AS OF $1',
      { ...sql, parameters: [before.metadata['current-snapshot-id']] },
    ), [[2n]]);

    // Spark's own REPLACE TABLE AS SELECT keeps the same table history.
    await lake.execute(
      'CREATE OR REPLACE TABLE contacts USING iceberg AS ' +
        "SELECT CAST(10 AS BIGINT) AS contact_id, 'y@example.com' AS email",
      sql,
    );
    const rtas = await catalog.loadTableMetadata(id);
    assert.equal(rtas.metadata['table-uuid'], before.metadata['table-uuid']);
    assert.equal(rtas.metadata.snapshots.length, 3);

    const fresh = { namespace: ['crm'], name: 'contact_merges' };
    const createdNew = await catalog.createOrReplaceTransaction(fresh,
      { schema: contactSchema }, async (transaction) => {
        await transaction.append([{ contact_id: 1n, full_name: 'a' }]);
      });
    const replacedExisting = await catalog.createOrReplaceTransaction(fresh,
      { schema: contactSchema }, async (transaction) => {
        await transaction.append([{ contact_id: 2n, full_name: 'b' }]);
      });
    assert.equal(createdNew.metadata.snapshots.length, 1);
    assert.equal(replacedExisting.metadata.snapshots.length, 2);
    assert.deepEqual(await lake.rows('SELECT contact_id FROM contact_merges',
      sql), [[2n]]);
    await assert.rejects(
      catalog.replaceTransaction({ namespace: ['crm'], name: 'missing' },
        { schema: contactSchema }, () => {}),
      (error) => error.status === 404,
    );
  });

  await t.test('create, upgrade, and refuse to downgrade format versions', async () => {
    for (const version of [1, 2, 3, 4]) {
      await lake.execute(
        `CREATE TABLE contacts_v${version} (contact_id BIGINT, note STRING) ` +
          `USING iceberg TBLPROPERTIES ('format-version' = '${version}')`,
        sql,
      );
      await lake.execute(
        `INSERT INTO contacts_v${version} VALUES (${version}, 'v${version}')`,
        sql,
      );
      const { metadata } = await catalog.loadTableMetadata(
        { namespace: ['crm'], name: `contacts_v${version}` },
      );
      assert.equal(metadata['format-version'], version);
      assert.deepEqual(await lake.rows(
        `SELECT contact_id, note FROM contacts_v${version}`, sql,
      ), [[BigInt(version), `v${version}`]]);
    }
    const legacy = { namespace: ['crm'], name: 'contacts_v1' };
    // Iceberg Spark has no upgrade_table procedure; the documented upgrade
    // path is the format-version table property.
    await lake.execute(
      "ALTER TABLE contacts_v1 SET TBLPROPERTIES ('format-version' = '2')",
      sql,
    );
    const upgraded = await catalog.upgrade(legacy, 3);
    assert.equal(upgraded.metadata['format-version'], 3);
    const downgrade = await lake.rest(
      'POST',
      '/v1/namespaces/crm/tables/contacts_v1',
      {
        requirements: [],
        updates: [{ action: 'upgrade-format-version', 'format-version': 1 }],
      },
    );
    assert.equal(downgrade.status, 400);
    await assert.rejects(catalog.upgrade(legacy, 2), /downgrade/u);
    const sparkDowngrade = await lake.sqlFailure(
      "ALTER TABLE contacts_v1 SET TBLPROPERTIES ('format-version' = '2')",
      { ...sql, mode: 'execute' },
    );
    assert.equal(sparkDowngrade.status, 400);
    assert.deepEqual(await lake.rows('SELECT note FROM contacts_v1', sql),
      [['v1']]);
  });

  await t.test('apply v3 write defaults declared in SQL DDL', {
    skip: 'UNSUPPORTED Iceberg Spark 1.12: CREATE TABLE ... DEFAULT fails ' +
      'with UNSUPPORTED_FEATURE.TABLE_OPERATION, ALTER COLUMN SET DEFAULT ' +
      'with "Cannot apply unknown table change", and ADD COLUMN ... ' +
      'DEFAULT with "setting default values in Spark is unsupported"',
  }, () => {});

  await t.test('honor v3 defaults declared by another writer', async () => {
    const id = { namespace: ['crm'], name: 'leads' };
    await catalog.createTable(id, {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'lead_id', required: true, type: 'long' },
        {
          id: 2,
          name: 'stage',
          required: false,
          type: 'string',
          'write-default': 'new',
          'initial-default': 'new',
        },
      ],
    }, { formatVersion: 3 });
    await lake.execute('INSERT INTO leads (lead_id) VALUES (1)', sql);
    await lake.execute("INSERT INTO leads VALUES (2, 'won')", sql);
    assert.deepEqual(
      await lake.rows('SELECT lead_id, stage FROM leads ORDER BY lead_id',
        sql),
      [[1n, 'new'], [2n, 'won']],
    );
  });

  await t.test('enforce v4 constraints atomically on every write path', {
    skip: 'UNSUPPORTED Iceberg Spark 1.12: CHECK, UNIQUE, and PRIMARY KEY ' +
      'table constraints fail with UNSUPPORTED_FEATURE.TABLE_OPERATION ' +
      '("does not support table constraint") on CREATE and ALTER TABLE',
  }, () => {});

  await t.test('carry TBLPROPERTIES into table metadata', async () => {
    const create = (ownerKey) =>
      'CREATE TABLE consent_log (contact_id BIGINT, granted BOOLEAN) ' +
      "USING iceberg TBLPROPERTIES ('write.format.default' = 'parquet', " +
      `'${ownerKey}' = 'privacy-eng', 'gdpr.retention-days' = '30')`;
    // Spark reserves `owner` and fills it with the submitting user.
    const reserved = await lake.sqlFailure(create('owner'),
      { ...sql, mode: 'execute' });
    assert.equal(reserved.status, 400);
    assert.equal(reserved.error.code, 'UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY');
    await lake.execute(create('data-owner'), sql);
    await lake.execute(
      "ALTER TABLE consent_log SET TBLPROPERTIES ('gdpr.retention-days' = " +
        "'45', 'gdpr.reviewed' = 'true')",
      sql,
    );
    const { metadata } = await catalog.loadTableMetadata(
      { namespace: ['crm'], name: 'consent_log' },
    );
    assert.equal(metadata.properties['data-owner'], 'privacy-eng');
    assert.equal(typeof metadata.properties.owner, 'string');
    assert.equal(metadata.properties['write.format.default'], 'parquet');
    assert.equal(metadata.properties['gdpr.retention-days'], '45');
    assert.equal(metadata.properties['gdpr.reviewed'], 'true');
  });

  await t.test('write files in the declared sort order', async () => {
    const id = { namespace: ['crm'], name: 'contact_scores' };
    const sorted = await catalog.updateSortOrder(id, [{
      'source-id': 1,
      transform: 'identity',
      direction: 'desc',
      'null-order': 'nulls-last',
    }]);
    assert.equal(sorted.metadata['default-sort-order-id'], 1);
    await catalog.append(id, [3n, 50n, 7n, 12n].map((contactId) =>
      ({ contact_id: contactId, full_name: null })));
    await lake.execute(
      "INSERT INTO contact_scores VALUES (1, 'x'), (99, 'y'), (40, 'z')",
      sql,
    );
    assert.deepEqual(
      await lake.rows('SELECT sort_order_id, record_count FROM ' +
        'crm.contact_scores.files ORDER BY record_count', sql),
      [[1, 3n], [1, 4n]],
    );
    const { metadata } = await catalog.loadTableMetadata(id);
    const [firstSnapshot, secondSnapshot] = metadata.snapshots;
    const fileOrder = async (from, to) => (await collect(
      catalog.scanAppends(id, {
        ...(from && { fromSnapshotExclusive: from['snapshot-id'] }),
        toSnapshot: to['snapshot-id'],
      }),
    )).map((row) => row.contact_id);
    assert.deepEqual(await fileOrder(undefined, firstSnapshot),
      [50n, 12n, 7n, 3n]);
    assert.deepEqual(await fileOrder(firstSnapshot, secondSnapshot),
      [99n, 40n, 1n]);
  });

  await t.test('set identifier fields on a required column', async () => {
    await lake.execute(
      'CREATE TABLE contact_keys (contact_id BIGINT NOT NULL, ' +
        'external_ref STRING) USING iceberg',
      sql,
    );
    await lake.execute(
      'ALTER TABLE contact_keys SET IDENTIFIER FIELDS contact_id',
      sql,
    );
    const { metadata } = await catalog.loadTableMetadata(
      { namespace: ['crm'], name: 'contact_keys' },
    );
    assert.deepEqual(metadata.schemas.at(-1)['identifier-field-ids'], [1]);
  });

  await t.test('reject identifier fields on a nullable column as a client error', async () => {
    const id = { namespace: ['crm'], name: 'contact_keys' };
    const before = await catalog.loadTableMetadata(id);
    const failure = await lake.sqlFailure(
      'ALTER TABLE contact_keys SET IDENTIFIER FIELDS external_ref',
      { ...sql, mode: 'execute' },
    );
    const after = await catalog.loadTableMetadata(id);
    assert.equal(after.metadataLocation, before.metadataLocation);
    assert.equal(failure.status, 400, JSON.stringify(failure));
    assert.match(failure.error.message, /not a required field/u);
    lake.assertNoServerErrors();
  });
});
