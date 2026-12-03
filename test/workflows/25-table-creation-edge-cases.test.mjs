// Workflow 25: table creation and DDL under failure, races, and every
// format version.
//
// The CRM team migrates a raw export into curated tables. Their DDL has to
// survive what production throws at it: a CREATE TABLE AS SELECT that fails
// on the very last row, ten orchestrator retries racing the same CREATE
// TABLE IF NOT EXISTS, a staged create whose reservation was taken over by a
// newer request, atomic create and replace transactions from the
// TypeScript client, tables in format versions 1 through 4, v3 write and
// initial defaults, v4 CHECK/UNIQUE/PRIMARY KEY constraints that must reject
// a whole batch atomically, sort orders, and identifier fields.
import assert from 'node:assert/strict';
import { readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import {
  collect,
  mapLimit,
  money,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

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
  const entries = await readdir(directory, { recursive: true });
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

test('25 table creation edge cases: CTAS failure, races, staging, versions, constraints', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['crm'] };
  const exported = generateExport();
  const raw = { namespace: ['crm'], name: 'raw_contacts' };

  await t.test('land the raw CRM export with one corrupt final row', async () => {
    await catalog.createNamespace(['crm'], { owner: 'crm-data' });
    await catalog.createTable(raw, rawSchema, { formatVersion: 2 });
    await catalog.append(raw, exported.rows);
    // The last record of the export has a placeholder instead of a number.
    await catalog.append(raw, [{
      contact_id: BigInt(rawCount + 1),
      email: null,
      lifetime_value: 'N/A',
    }]);
  });

  await t.test('leave nothing behind when CTAS fails on its last row', async () => {
    const ctas = (cast) =>
      'CREATE TABLE curated_contacts AS SELECT contact_id, email, ' +
      `${cast}(lifetime_value AS DECIMAL(12,2)) AS lifetime_value ` +
      'FROM raw_contacts';
    const failure = await lake.sqlFailure(ctas('CAST'),
      { ...sql, mode: 'execute' });
    assert.equal(failure.status, 400);
    const curated = { namespace: ['crm'], name: 'curated_contacts' };
    assert.equal(await catalog.tableExists(curated), false);
    assert.deepEqual(
      (await catalog.listTables(['crm'])).map(({ name }) => name),
      ['raw_contacts'],
    );
    // No data or metadata file was published for the aborted table.
    const location = join(lake.warehouse, 'crm', 'table-curated_contacts');
    const leftovers = await filesUnder(location).catch((error) => {
      assert.equal(error.code, 'ENOENT');
      return [];
    });
    assert.deepEqual(leftovers, []);

    // The name was not left reserved: the corrected job succeeds.
    const created = await lake.execute(ctas('TRY_CAST'), sql);
    assert.equal(created.status, 'applied');
    assert.equal(created.rowsWritten, BigInt(rawCount + 1));
    const [[count, valued, total]] = await lake.rows(
      'SELECT COUNT(*), COUNT(lifetime_value), SUM(lifetime_value) ' +
        'FROM curated_contacts',
      sql,
    );
    assert.deepEqual([count, valued, total],
      [BigInt(rawCount + 1), BigInt(rawCount), money(exported.cents)]);
  });

  await t.test('let exactly one of ten racing creates win', async () => {
    const results = await mapLimit(Array.from({ length: 10 }), 10, () =>
      lake.execute(
        'CREATE TABLE IF NOT EXISTS contact_events (contact_id BIGINT, ' +
          'event STRING)',
        sql,
      ));
    assert.deepEqual(
      results.map(({ status }) => status).sort(),
      ['applied', ...Array.from({ length: 9 }, () => 'skipped')],
    );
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

  await t.test('publish a staged table only from its latest reservation', async () => {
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
    const stale = await commit(first.body.metadata);
    assert.equal(stale.status, 409);
    assert.equal(stale.body.error.type, 'CommitFailedException');
    const published = await commit(second.body.metadata);
    assert.equal(published.status, 200);
    assert.equal(published.body.metadata['table-uuid'],
      second.body.metadata['table-uuid']);
    assert.equal(published.body.metadata.properties.owner, 'segments-job');
    const replay = await commit(second.body.metadata);
    assert.equal(replay.status, 409);
    assert.equal(replay.body.error.type, 'AlreadyExistsException');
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
    // A replaced column is a new column: it never reuses the old field ID.
    assert.deepEqual(current.fields.map(({ id: fieldId, name }) =>
      [fieldId, name]), [[1, 'contact_id'], [3, 'email']]);
    assert.deepEqual(await lake.rows('SELECT * FROM contacts', sql),
      [[9n, 'z@example.com']]);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*) FROM contacts VERSION AS OF $1',
      { ...sql, parameters: [before.metadata['current-snapshot-id']] },
    ), [[2n]]);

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
          `TBLPROPERTIES ('format-version' = '${version}')`,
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
    await lake.execute(
      "CALL system.upgrade_table(table => 'crm.contacts_v1', " +
        'format_version => 2)',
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
    assert.deepEqual(await lake.rows('SELECT note FROM contacts_v1', sql),
      [['v1']]);
  });

  await t.test('apply v3 write defaults and initial defaults', async () => {
    await lake.execute(
      'CREATE TABLE leads (lead_id BIGINT, stage STRING DEFAULT ' +
        "'new') TBLPROPERTIES ('format-version' = '3')",
      sql,
    );
    await lake.execute('INSERT INTO leads (lead_id) VALUES (1)', sql);
    await lake.execute(
      "ALTER TABLE leads ALTER COLUMN stage SET DEFAULT 'qualified'",
      sql,
    );
    await lake.execute('INSERT INTO leads (lead_id) VALUES (2)', sql);
    await lake.execute('ALTER TABLE leads ALTER COLUMN stage DROP DEFAULT',
      sql);
    await lake.execute('INSERT INTO leads (lead_id) VALUES (3)', sql);
    // Existing files read the new column's initial default.
    await lake.execute('ALTER TABLE leads ADD COLUMN score INT DEFAULT 50',
      sql);
    await lake.execute('INSERT INTO leads (lead_id) VALUES (4)', sql);
    await lake.execute(
      "INSERT INTO leads VALUES (5, 'won', NULL)",
      sql,
    );
    assert.deepEqual(
      await lake.rows('SELECT lead_id, stage, score FROM leads ' +
        'ORDER BY lead_id', sql),
      [[1n, 'new', 50], [2n, 'qualified', 50], [3n, null, 50],
        [4n, null, 50], [5n, 'won', null]],
    );
    const { metadata } = await catalog.loadTableMetadata(
      { namespace: ['crm'], name: 'leads' },
    );
    const score = metadata.schemas.at(-1).fields.find(({ name }) =>
      name === 'score');
    assert.equal(score['initial-default'], 50);
    assert.equal(score['write-default'], 50);
  });

  await t.test('enforce v4 constraints atomically on every write path', async () => {
    await lake.execute(
      'CREATE TABLE accounts (account_id BIGINT NOT NULL, email STRING, ' +
        'seats INT, CONSTRAINT positive_seats CHECK (seats > 0), ' +
        'CONSTRAINT unique_email UNIQUE (email), ' +
        'CONSTRAINT account_pk PRIMARY KEY (account_id)) ' +
        "TBLPROPERTIES ('format-version' = '4')",
      sql,
    );
    await lake.execute(
      "INSERT INTO accounts VALUES (1, 'a@x.io', 5), (2, 'b@x.io', 3), " +
        '(3, NULL, 1), (4, NULL, NULL)',
      sql,
    );
    const id = { namespace: ['crm'], name: 'accounts' };
    const before = await catalog.loadTableMetadata(id);
    for (const statement of [
      // One bad row anywhere rejects the whole batch.
      "INSERT INTO accounts VALUES (5, 'e@x.io', 2), (6, 'f@x.io', 0)",
      "INSERT INTO accounts VALUES (7, 'a@x.io', 2)",
      "INSERT INTO accounts VALUES (1, 'z@x.io', 2)",
      "INSERT INTO accounts VALUES (8, 'g@x.io', 1), (8, 'h@x.io', 1)",
      'UPDATE accounts SET seats = -1 WHERE account_id = 1',
      "UPDATE accounts SET email = 'b@x.io' WHERE account_id = 1",
      'MERGE INTO accounts t USING (SELECT 2 AS account_id, 0 AS seats) s ' +
        'ON t.account_id = s.account_id ' +
        'WHEN MATCHED THEN UPDATE SET seats = s.seats',
    ]) {
      const failure = await lake.sqlFailure(statement,
        { ...sql, mode: 'execute' });
      assert.equal(failure.status, 400, statement);
      const after = await catalog.loadTableMetadata(id);
      assert.equal(after.metadataLocation, before.metadataLocation,
        statement);
    }
    // The TypeScript writer refuses rather than bypassing the constraints.
    await assert.rejects(
      catalog.append(id, [{ account_id: 9n, email: 'q@x.io', seats: -5 }]),
      /enforced constraints/u,
    );
    await lake.execute('UPDATE accounts SET seats = seats + 1', sql);
    assert.deepEqual(
      await lake.rows('SELECT account_id, email, seats FROM accounts ' +
        'ORDER BY account_id', sql),
      [[1n, 'a@x.io', 6], [2n, 'b@x.io', 4], [3n, null, 2], [4n, null, null]],
    );
  });

  await t.test('carry TBLPROPERTIES into table metadata', async () => {
    await lake.execute(
      'CREATE TABLE consent_log (contact_id BIGINT, granted BOOLEAN) ' +
        "TBLPROPERTIES ('write.format.default' = 'parquet', " +
        "'owner' = 'privacy-eng', 'gdpr.retention-days' = '30')",
      sql,
    );
    await lake.execute(
      "ALTER TABLE consent_log SET TBLPROPERTIES ('gdpr.retention-days' = " +
        "'45', 'gdpr.reviewed' = 'true')",
      sql,
    );
    const { metadata } = await catalog.loadTableMetadata(
      { namespace: ['crm'], name: 'consent_log' },
    );
    assert.equal(metadata.properties.owner, 'privacy-eng');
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
        'contact_scores.files ORDER BY record_count', sql),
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
        'external_ref STRING)',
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
    lake.assertNoServerErrors();
  });

  await t.test('reject identifier fields on a nullable column as a client error', async () => {
    const id = { namespace: ['crm'], name: 'contact_keys' };
    const before = await catalog.loadTableMetadata(id);
    const failure = await lake.sqlFailure(
      'ALTER TABLE contact_keys SET IDENTIFIER FIELDS external_ref',
      { ...sql, mode: 'execute' },
    );
    lake.takeServerErrors();
    const after = await catalog.loadTableMetadata(id);
    assert.equal(after.metadataLocation, before.metadataLocation);
    assert.equal(failure.status, 400, JSON.stringify(failure));
  });
});
