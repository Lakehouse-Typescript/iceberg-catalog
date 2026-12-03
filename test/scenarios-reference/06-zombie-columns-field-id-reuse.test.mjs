// Reference scenario 06: zombie columns and field-ID reuse in a CRM table
// on Apache Spark + Iceberg Java + Apache Polaris.
//
// The reference port of test/scenarios/06-zombie-columns-field-id-reuse.
// A CRM team evolves its `contacts` table through a year of schema
// mistakes: `email` is dropped and re-added, a migration swaps the first and
// last name columns in one schema change, `score` is dropped and re-added as
// a string, the partition source `region` is renamed, a nested
// `address.zip` is dropped and re-added, and the column order is shuffled.
// The GDPR team also erased contacts with equality deletes keyed on `phone`,
// a column that is later renamed and dropped. Every read must follow field
// IDs, never names: old files read NULL for re-added columns, deleted
// contacts never come back, tags keep their snapshot schema while branches
// use the current schema, and schema changes that orphan a partition source
// or identifier are refused.
//
// What differs from the catalog trio: Spark SQL replaces the catalog's SQL
// (Spark type names such as `bigint`, `.files` qualified with the namespace,
// `equality_ids` as an array), raw REST commits go to Polaris, and the
// TypeScript client plans scans locally because Polaris has no REST scan
// planning. The catalog's EXPLAIN ANALYZE file counts become the row count
// that Iceberg's scan reports to Spark's EXPLAIN COST, which only covers
// the files left after pruning.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const regions = ['EMEA', 'APAC', 'AMER'];
const firstNames = ['Ann', 'Bob', 'Chen', 'Dara', 'Eve', 'Femi', 'Gus'];
const lastNames = ['Lee', 'Kim', 'Okafor', 'Novak', 'Silva', 'Ito'];

/** Generates contacts with deterministic, partly colliding attributes. */
function generateContacts(firstId, count, random) {
  return Array.from({ length: count }, (_, index) => {
    const id = firstId + index;
    return {
      id: BigInt(id),
      email: `user${id}@crm.example`,
      phone: `+1-555-${String(id).padStart(4, '0')}`,
      firstName: random.pick(firstNames),
      lastName: random.pick(lastNames),
      score: random.integer(-50, 500),
      region: regions[id % regions.length],
      street: `${random.integer(1, 999)} Main St`,
      city: random.pick(['Berlin', 'Osaka', 'Lagos', 'Austin']),
      zip: String(random.integer(10_000, 99_999)),
    };
  });
}

const byId = (left, right) => (left.id < right.id ? -1 : 1);
const ids = (contacts) => contacts.map(({ id }) => id).sort((left, right) =>
  (left < right ? -1 : Number(left > right)));

async function tableMetadata(lake) {
  const response = await lake.rest(
    'GET', '/v1/namespaces/crm/tables/contacts');
  assert.equal(response.status, 200);
  return response.body;
}

/** Returns the `name:id` pairs of the two name columns in schema order. */
function namePair(schema) {
  return schema.fields
    .filter(({ name }) => name === 'first_name' || name === 'last_name')
    .map(({ id, name }) => `${name}:${id}`);
}

function currentSchema(metadata) {
  return metadata.schemas.find((schema) =>
    schema['schema-id'] === metadata['current-schema-id']);
}

/** Flattens a schema into `path:id:type` strings for exact comparison. */
function fieldIds(schema) {
  const walk = (fields, prefix) => fields.flatMap((field) => {
    const path = `${prefix}${field.name}`;
    const own = `${path}:${field.id}:${typeof field.type === 'string'
      ? field.type
      : field.type.type}`;
    return typeof field.type === 'object' && field.type.type === 'struct'
      ? [own, ...walk(field.type.fields, `${path}.`)]
      : [own];
  });
  return walk(schema.fields, '');
}

/**
 * Rows the Iceberg scan plans to read, from Spark's EXPLAIN COST: Iceberg
 * reports the record count of the data files left after pruning.
 */
async function plannedRows(lake, query, options) {
  const [[plan]] = await lake.rows(`EXPLAIN COST ${query}`, options);
  const match = new RegExp(
    'RelationV2\\[[^\\]]*\\] \\S+, Statistics\\(sizeInBytes=[^,)]+, ' +
      'rowCount=(\\d+)\\)',
    'u',
  ).exec(plan);
  assert.ok(match, plan);
  return BigInt(match[1]);
}

test('06 zombie columns, field-ID reuse, and evolution mistakes in a CRM table', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['crm'] };
  const contacts = { namespace: ['crm'], name: 'contacts' };
  const random = seededRandom(606);
  const generationOne = generateContacts(1, 60, random);
  // Contacts erased for GDPR by phone number, chosen across all regions.
  const erasedPhones = generationOne
    .filter(({ id }) => id % 7n === 3n)
    .map(({ phone, region }) => ({ phone, region }));
  const erased = new Set(erasedPhones.map(({ phone }) => phone));
  let live = generationOne.filter(({ phone }) => !erased.has(phone));
  let tagSnapshot;
  let preSwapSchemaId;

  await t.test('onboard contacts with an identifier and a region partition', async () => {
    await catalog.createNamespace(['crm'], { owner: 'crm-platform' });
    await lake.execute(
      'CREATE TABLE contacts (id BIGINT NOT NULL, email STRING, ' +
        'phone STRING, first_name STRING, last_name STRING, score INT, ' +
        'region STRING, address STRUCT<street: STRING, city: STRING, ' +
        "zip: STRING>) PARTITIONED BY (region) TBLPROPERTIES " +
        "('format-version' = '2')",
      sql,
    );
    await lake.execute('ALTER TABLE contacts SET IDENTIFIER FIELDS id', sql);
    await catalog.append(contacts, generationOne.map((contact) => ({
      id: contact.id,
      email: contact.email,
      phone: contact.phone,
      first_name: contact.firstName,
      last_name: contact.lastName,
      score: contact.score,
      region: contact.region,
      address: {
        street: contact.street, city: contact.city, zip: contact.zip,
      },
    })));
    const { metadata } = await tableMetadata(lake);
    assert.equal(metadata['last-column-id'], 11);
    assert.deepEqual(fieldIds(currentSchema(metadata)), [
      'id:1:long', 'email:2:string', 'phone:3:string',
      'first_name:4:string', 'last_name:5:string', 'score:6:int',
      'region:7:string', 'address:8:struct', 'address.street:9:string',
      'address.city:10:string', 'address.zip:11:string',
    ]);
    assert.deepEqual(currentSchema(metadata)['identifier-field-ids'], [1]);
    const [[files]] = await lake.rows(
      'SELECT COUNT(*) FROM crm.contacts.files', sql);
    assert.equal(files, BigInt(regions.length));
  });

  await t.test('erase opted-out contacts with phone-keyed equality deletes', async () => {
    await catalog.deleteEqual(contacts, ['phone'], erasedPhones, {
      partitionSpec: 'current',
      payloadColumns: ['region'],
    });
    const rows = await lake.rows('SELECT id FROM contacts ORDER BY id', sql);
    assert.deepEqual(rows.map(([id]) => id), ids(live));
    const deletes = await lake.rows(
      'SELECT equality_ids, record_count FROM crm.contacts.files ' +
        'WHERE content = 2 ORDER BY record_count',
      sql,
    );
    assert.equal(deletes.length, regions.length);
    // Spark returns equality_ids as an array<int>.
    assert.ok(deletes.every(([equalityIds]) =>
      JSON.stringify(equalityIds.elements) === '[3]'));
    assert.equal(
      deletes.reduce((sum, [, count]) => sum + count, 0n),
      BigInt(erasedPhones.length),
    );
    const { metadata } = await tableMetadata(lake);
    tagSnapshot = metadata['current-snapshot-id'];
    await lake.execute(
      'ALTER TABLE contacts CREATE TAG crm_v1 AS OF VERSION $1',
      { ...sql, parameters: [tagSnapshot] },
    );
    await lake.execute('ALTER TABLE contacts CREATE BRANCH audit', sql);
  });

  const generationTwo = generateContacts(101, 30, random).map((contact, i) =>
    // Every third new contact reuses an email from a generation-one row.
    (i % 3 === 0 ? { ...contact, email: generationOne[i].email } : contact));

  await t.test('drop and re-add email without resurrecting old addresses', async () => {
    await lake.execute('ALTER TABLE contacts DROP COLUMN email', sql);
    await lake.execute('ALTER TABLE contacts ADD COLUMN email STRING', sql);
    const { metadata } = await tableMetadata(lake);
    assert.equal(metadata['last-column-id'], 12);
    const email = currentSchema(metadata).fields.find(({ name }) =>
      name === 'email');
    assert.equal(email.id, 12);
    const probe = generationOne[0].email;
    assert.deepEqual(
      await lake.rows(
        'SELECT COUNT(*), COUNT(email) FROM contacts', sql),
      [[BigInt(live.length), 0n]],
    );
    assert.deepEqual(
      await lake.rows('SELECT id FROM contacts WHERE email = $1',
        { ...sql, parameters: [probe] }),
      [],
    );
    // Polaris has no REST scan planning, so only client planning applies.
    const scanned = await collect(catalog.scan(contacts, {
      planning: 'client',
      where: { column: 'email', op: 'eq', value: probe },
    }));
    assert.deepEqual(scanned, [], 'client planning');
    await catalog.append(contacts, generationTwo.map((contact) => ({
      id: contact.id,
      email: contact.email,
      phone: contact.phone,
      first_name: contact.firstName,
      last_name: contact.lastName,
      score: contact.score,
      region: contact.region,
      address: {
        street: contact.street, city: contact.city, zip: contact.zip,
      },
    })));
    live = [...live, ...generationTwo];
    const reused = generationTwo.filter(({ email: value }) =>
      generationOne.some((old) => old.email === value));
    assert.ok(reused.length >= 5);
    for (const contact of reused.slice(0, 5)) {
      const rows = await lake.rows(
        'SELECT id FROM contacts WHERE email = $1',
        { ...sql, parameters: [contact.email] },
      );
      assert.deepEqual(rows, [[contact.id]], contact.email);
      const scannedEmail = await collect(catalog.scan(contacts, {
        planning: 'client',
        columns: ['id'],
        where: { column: 'email', op: 'eq', value: contact.email },
      }));
      assert.deepEqual(scannedEmail, [{ id: contact.id }], contact.email);
    }
    const [[withEmail]] = await lake.rows(
      'SELECT COUNT(*) FROM contacts WHERE email IS NOT NULL', sql);
    assert.equal(withEmail, BigInt(generationTwo.length));
  });

  await t.test('find a re-added column through server-side scan planning', {
    skip: 'UNSUPPORTED Polaris: no REST scan-planning endpoints ' +
      '(planTableScan is not advertised in /v1/config)',
  }, () => {});

  await t.test('swap first and last name over REST and back with the client', async () => {
    const { metadata } = await tableMetadata(lake);
    const schema = currentSchema(metadata);
    preSwapSchemaId = schema['schema-id'];
    const swapped = {
      ...structuredClone(schema),
      'schema-id': Math.max(...metadata.schemas.map((item) =>
        item['schema-id'])) + 1,
      fields: schema.fields.map((field) => {
        if (field.name === 'first_name') {
          return { ...field, name: 'last_name' };
        }
        if (field.name === 'last_name') {
          return { ...field, name: 'first_name' };
        }
        return field;
      }),
    };
    const committed = await lake.rest(
      'POST', '/v1/namespaces/crm/tables/contacts', {
        requirements: [{
          type: 'assert-current-schema-id',
          'current-schema-id': metadata['current-schema-id'],
        }],
        updates: [
          { action: 'add-schema', schema: swapped },
          { action: 'set-current-schema', 'schema-id': -1 },
        ],
      });
    assert.equal(committed.status, 200);
    const after = committed.body.metadata;
    assert.equal(after.schemas.length, metadata.schemas.length + 1);
    assert.equal(after['last-column-id'], metadata['last-column-id']);
    assert.deepEqual(namePair(currentSchema(after)), [
      'last_name:4', 'first_name:5',
    ]);
    // Values follow field IDs: first_name now holds the old last names.
    const rows = await lake.rows(
      'SELECT id, first_name, last_name FROM contacts ORDER BY id', sql);
    assert.deepEqual(
      rows,
      [...live].sort(byId).map((contact) =>
        [contact.id, contact.lastName, contact.firstName]),
    );
    const target = live.find(({ lastName }) => lastName === 'Okafor');
    const [[count]] = await lake.rows(
      "SELECT COUNT(*) FROM contacts WHERE first_name = 'Okafor'", sql);
    assert.equal(
      count,
      BigInt(live.filter(({ lastName }) => lastName === 'Okafor').length),
    );
    const scanned = await collect(catalog.scan(contacts, {
      planning: 'client',
      columns: ['id', 'first_name'],
      where: { column: 'first_name', op: 'eq', value: target.lastName },
    }));
    assert.equal(BigInt(scanned.length), count);
    assert.ok(scanned.every(({ first_name: name }) => name === 'Okafor'));
    // Swap back through the TypeScript client, again in one schema change.
    const before = await tableMetadata(lake);
    await catalog.updateSchema(contacts, (update) => update
      .renameColumn('first_name', 'swap_tmp')
      .renameColumn('last_name', 'first_name')
      .renameColumn('swap_tmp', 'last_name'));
    const restored = (await tableMetadata(lake)).metadata;
    // The restored schema equals the pre-swap one, so its ID is reused.
    assert.equal(restored.schemas.length, before.metadata.schemas.length);
    assert.equal(restored['current-schema-id'], preSwapSchemaId);
    assert.deepEqual(namePair(currentSchema(restored)), [
      'first_name:4', 'last_name:5',
    ]);
    const session = lake.clientSql(catalog, ['crm']);
    const result = await session.query(
      'SELECT id, first_name, last_name FROM contacts ORDER BY id');
    assert.deepEqual(
      normalizeSqlRows(result.rows),
      [...live].sort(byId).map((contact) =>
        [contact.id, contact.firstName, contact.lastName]),
    );
  });

  await t.test('drop and re-add score as a string in one commit', async () => {
    await catalog.updateSchema(contacts, (update) => update
      .deleteColumn('score')
      .addColumn('score', 'string'));
    const { metadata } = await tableMetadata(lake);
    const score = currentSchema(metadata).fields.find(({ name }) =>
      name === 'score');
    assert.deepEqual([score.id, score.type], [13, 'string']);
    const result = await lake.query(
      'SELECT COUNT(*), COUNT(score) FROM contacts', sql);
    assert.deepEqual(result.rows, [[BigInt(live.length), 0n]]);
    const oldScore = String(live[0].score);
    assert.deepEqual(
      await lake.rows('SELECT id FROM contacts WHERE score = $1',
        { ...sql, parameters: [oldScore] }),
      [],
    );
    await lake.execute(
      "INSERT INTO contacts (id, first_name, region, score) VALUES " +
        `(201, 'Late', 'EMEA', '${oldScore}'), ` +
        "(202, 'Later', 'APAC', 'n/a')",
      sql,
    );
    live = [
      ...live,
      { id: 201n, firstName: 'Late', region: 'EMEA', score: oldScore },
      { id: 202n, firstName: 'Later', region: 'APAC', score: 'n/a' },
    ];
    // Spark names the Iceberg long type `bigint`.
    assert.deepEqual(
      await lake.query('SELECT id, score FROM contacts WHERE score = $1',
        { ...sql, parameters: [oldScore] }),
      { columns: ['id', 'score'], types: ['bigint', 'string'],
        rows: [[201n, oldScore]] },
    );
  });

  await t.test('rename the partition source and keep pruning by field ID', async () => {
    await lake.execute(
      'ALTER TABLE contacts RENAME COLUMN region TO territory', sql);
    const { metadata } = await tableMetadata(lake);
    // The partition field keeps its name and still points at field 7.
    assert.deepEqual(metadata['partition-specs'], [{
      'spec-id': 0,
      fields: [{
        'source-id': 7, 'field-id': 1000, name: 'region',
        transform: 'identity',
      }],
    }]);
    await lake.execute(
      "INSERT INTO contacts (id, first_name, territory) VALUES " +
        "(203, 'Newest', 'EMEA')",
      sql,
    );
    live = [...live, { id: 203n, firstName: 'Newest', region: 'EMEA' }];
    const emea = live.filter(({ region }) => region === 'EMEA');
    assert.deepEqual(
      await lake.rows(
        "SELECT id FROM contacts WHERE territory = 'EMEA' ORDER BY id", sql),
      ids(emea).map((id) => [id]),
    );
    const partitions = await lake.rows(
      "SELECT DISTINCT _partition FROM contacts WHERE territory = 'EMEA'",
      sql,
    );
    assert.deepEqual(
      partitions.map(([partition]) => partition.fields),
      [{ region: 'EMEA' }],
    );
    const plan = await catalog.planTableFiles(contacts, {
      planning: 'client',
      where: { column: 'territory', op: 'eq', value: 'EMEA' },
    });
    const planned = plan.tasks.map(({ file }) => file.partition.region);
    assert.ok(planned.length > 0);
    assert.ok(planned.every((region) => region === 'EMEA'), planned.join());
    // Some files are pruned: the scan plans fewer rows than the table has.
    const [[total]] = await lake.rows(
      'SELECT SUM(record_count) FROM crm.contacts.files WHERE content = 0',
      sql,
    );
    const apac = await plannedRows(lake,
      "SELECT id FROM contacts WHERE territory = 'APAC'", sql);
    assert.ok(apac < total, `planned ${apac} of ${total} rows`);
  });

  await t.test('refuse to drop the partition source column', async () => {
    const before = await tableMetadata(lake);
    const failure = await lake.sqlFailure(
      'ALTER TABLE contacts DROP COLUMN territory',
      { ...sql, mode: 'execute' },
    );
    assert.equal(failure.status, 400);
    await assert.rejects(
      catalog.updateSchema(contacts, (update) =>
        update.deleteColumn('territory')),
      /partition source/u,
    );
    const after = await tableMetadata(lake);
    assert.equal(after['metadata-location'], before['metadata-location']);
  });

  await t.test('drop and re-add address.zip, then reorder the columns', async () => {
    await catalog.updateSchema(contacts, (update) =>
      update.deleteColumn('address.zip'));
    await catalog.updateSchema(contacts, (update) =>
      update.addColumn('zip', 'string', { parent: 'address' }));
    const { metadata } = await tableMetadata(lake);
    const address = currentSchema(metadata).fields.find(({ name }) =>
      name === 'address');
    assert.deepEqual(
      address.type.fields.map(({ id, name }) => `${name}:${id}`),
      ['street:9', 'city:10', 'zip:14'],
    );
    await catalog.append(contacts, [{
      id: 204n, first_name: 'Zip', territory: 'AMER',
      address: { street: '1 New Rd', city: 'Austin', zip: live[0].zip },
    }]);
    live = [...live, {
      id: 204n, firstName: 'Zip', region: 'AMER', street: '1 New Rd',
      city: 'Austin', zip: live[0].zip,
    }];
    const rows = await lake.rows(
      'SELECT id, address.street, address.city, address.zip ' +
        'FROM contacts WHERE address IS NOT NULL ORDER BY id',
      sql,
    );
    assert.deepEqual(
      rows,
      [...live].filter(({ street }) => street !== undefined).sort(byId)
        .map((contact) => [
          contact.id, contact.street, contact.city,
          contact.id === 204n ? contact.zip : null,
        ]),
    );
    assert.deepEqual(
      await lake.rows('SELECT id FROM contacts WHERE address.zip = $1',
        { ...sql, parameters: [live[0].zip] }),
      [[204n]],
    );
    const scanned = await collect(catalog.scan(contacts, {
      planning: 'client',
      columns: ['id', 'address.zip'],
      where: { column: 'address.zip', op: 'is-null' },
    }));
    assert.equal(scanned.length, live.length - 1);
    // Reordering moves no data: SELECT * follows the new schema order.
    await catalog.updateSchema(contacts, (update) => update
      .moveFirst('email')
      .moveAfter('id', 'score')
      .moveBefore('territory', 'first_name'));
    const reordered = (await tableMetadata(lake)).metadata;
    const order = currentSchema(reordered).fields.map(({ name }) => name);
    assert.deepEqual(order, [
      'email', 'phone', 'territory', 'first_name', 'last_name', 'address',
      'score', 'id',
    ]);
    const result = await lake.query(
      'SELECT * FROM contacts WHERE id = 201', sql);
    assert.deepEqual(result.columns, order);
    assert.deepEqual(result.rows, [[
      null, null, 'EMEA', 'Late', null, null, live[0].score.toString(), 201n,
    ]]);
    const [late] = await collect(catalog.scan(contacts, {
      where: { column: 'id', op: 'eq', value: 201n },
    }));
    assert.deepEqual(Object.keys(late), order);
  });

  await t.test('rename and drop the equality-delete key without resurrecting rows', async () => {
    const expected = ids(live);
    await lake.execute(
      'ALTER TABLE contacts RENAME COLUMN phone TO mobile', sql);
    assert.deepEqual(
      (await lake.rows('SELECT id FROM contacts ORDER BY id', sql))
        .map(([id]) => id),
      expected,
    );
    await lake.execute('ALTER TABLE contacts DROP COLUMN mobile', sql);
    await lake.execute('ALTER TABLE contacts ADD COLUMN phone STRING', sql);
    assert.deepEqual(
      (await lake.rows('SELECT id FROM contacts ORDER BY id', sql))
        .map(([id]) => id),
      expected,
    );
    const scanned = await collect(catalog.scan(contacts, {
      planning: 'client', columns: ['id', 'phone'],
    }));
    assert.deepEqual(ids(scanned), expected);
    assert.ok(scanned.every(({ phone }) => phone === null));
    const [[resurrected]] = await lake.rows(
      'SELECT COUNT(*) FROM contacts WHERE id IN (' +
        generationOne.filter(({ phone }) => erased.has(phone))
          .map(({ id }) => id).join(', ') + ')',
      sql,
    );
    assert.equal(resurrected, 0n);
    const { metadata } = await tableMetadata(lake);
    assert.equal(metadata['last-column-id'], 15);
  });

  await t.test('read the tag with its snapshot schema and the branch with the current one', async () => {
    const tagged = await lake.query(
      "SELECT * FROM contacts VERSION AS OF 'crm_v1' ORDER BY id", sql);
    assert.deepEqual(tagged.columns, [
      'id', 'email', 'phone', 'first_name', 'last_name', 'score', 'region',
      'address',
    ]);
    const original = generationOne.filter(({ phone }) => !erased.has(phone));
    assert.deepEqual(
      tagged.rows.map((row) => row.slice(0, 7)),
      original.map((contact) => [
        contact.id, contact.email, contact.phone, contact.firstName,
        contact.lastName, contact.score, contact.region,
      ]),
    );
    const bySnapshot = await lake.rows(
      'SELECT email FROM contacts VERSION AS OF $1 WHERE id = $2',
      { ...sql, parameters: [tagSnapshot, original[0].id] },
    );
    assert.deepEqual(bySnapshot, [[original[0].email]]);
    const branch = await lake.query(
      "SELECT * FROM contacts VERSION AS OF 'audit' ORDER BY id", sql);
    const { metadata } = await tableMetadata(lake);
    assert.deepEqual(
      branch.columns,
      currentSchema(metadata).fields.map(({ name }) => name),
    );
    assert.equal(branch.rows.length, original.length);
    const email = branch.columns.indexOf('email');
    const score = branch.columns.indexOf('score');
    const phone = branch.columns.indexOf('phone');
    assert.ok(branch.rows.every((row) =>
      row[email] === null && row[score] === null && row[phone] === null));
    const tagScan = await collect(catalog.scan(contacts, {
      ref: 'crm_v1', columns: ['id', 'email'],
    }));
    assert.deepEqual(
      tagScan.sort(byId),
      original.map(({ id, email: value }) => ({ id, email: value })),
    );
    lake.assertNoServerErrors();
  });

  await t.test('reject dropping the identifier field over SQL as a client error', async () => {
    const before = await tableMetadata(lake);
    const response = await lake.sqlRequest(
      'ALTER TABLE contacts DROP COLUMN id',
      { ...sql, mode: 'execute' },
    );
    const errors = lake.takeServerErrors();
    const after = await tableMetadata(lake);
    assert.equal(after['metadata-location'], before['metadata-location']);
    assert.equal(response.status, 400);
    assert.deepEqual(errors, []);
  });

  await t.test('reject a raw REST schema that orphans the partition source', async () => {
    const before = await tableMetadata(lake);
    const schema = currentSchema(before.metadata);
    const orphaned = {
      ...structuredClone(schema),
      'schema-id': Math.max(...before.metadata.schemas.map((item) =>
        item['schema-id'])) + 1,
      fields: schema.fields.filter(({ id }) => id !== 7),
    };
    const response = await lake.rest(
      'POST', '/v1/namespaces/crm/tables/contacts', {
        requirements: [{
          type: 'assert-current-schema-id',
          'current-schema-id': before.metadata['current-schema-id'],
        }],
        updates: [
          { action: 'add-schema', schema: orphaned },
          { action: 'set-current-schema', 'schema-id': -1 },
        ],
      });
    const after = await tableMetadata(lake);
    assert.equal(response.status, 400);
    assert.equal(after['metadata-location'], before['metadata-location']);
  });
});
