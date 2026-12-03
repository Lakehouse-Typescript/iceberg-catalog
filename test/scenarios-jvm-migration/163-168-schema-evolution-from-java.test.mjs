import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  collect,
  icebergSink,
  metadataOf,
  pointer,
  rejectsWithoutSideEffects,
  sinkErrors,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

function currentSchema(metadata) {
  return metadata.schemas.find((schema) =>
    schema['schema-id'] === metadata['current-schema-id']);
}

test(
  '163-168 schema evolution habits from Iceberg Java UpdateSchema',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['evolve'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);

    await t.test(
      '163 nested fields evolve through the client when SQL cannot',
      async () => {
        const id = table('profiles');
        await lake.execute(
          'CREATE TABLE evolve.profiles (id INT, ' +
            'address STRUCT<city: STRING, zip: STRING>, ' +
            'items ARRAY<STRUCT<sku: STRING, qty: INT>>)',
          sql,
        );
        await catalog.append(id, [{
          id: 1, address: { city: 'Lyon', zip: '69001' },
          items: [{ sku: 'a', qty: 1 }],
        }]);
        const original = (await metadataOf(catalog, id))
          ['current-snapshot-id'];
        // Spark's dotted ALTER forms are not parsed here.
        await rejectsWithoutSideEffects(lake, catalog, id, [
          'ALTER TABLE profiles ADD COLUMN address.country STRING',
          'ALTER TABLE profiles RENAME COLUMN address.zip TO postal_code',
          'ALTER TABLE profiles DROP COLUMN address.city',
        ], { status: 400, code: 'SYNTAX_ERROR' }, sql);
        // Java's UpdateSchema, field for field.
        await catalog.updateSchema(id, (update) => update
          .addColumn('country', 'string', { parent: 'address' })
          .addColumn('price', 'decimal(10,2)', { parent: 'items.element' })
          .renameColumn('address.zip', 'postal_code')
          .deleteColumn('address.city')
          .moveFirst('address'));
        const schema = currentSchema(await metadataOf(catalog, id));
        assert.deepEqual(schema.fields.map(({ name }) => name),
          ['address', 'id', 'items']);
        assert.deepEqual(
          schema.fields[0].type.fields.map(({ id: fieldId, name }) =>
            [fieldId, name]),
          [[4, 'postal_code'], [9, 'country']],
        );
        await catalog.append(id, [{
          id: 2, address: { postal_code: '75001', country: 'FR' },
          items: [{ sku: 'b', qty: 2, price: '3.50' }],
        }]);
        assert.deepEqual(
          await lake.rows(
            'SELECT id, address.postal_code, address.country, ' +
              'items[0].price FROM profiles ORDER BY id',
            sql,
          ),
          [[1, '69001', null, null], [2, '75001', 'FR', '3.50']],
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT address.city, address.zip FROM profiles VERSION AS OF $1',
            { ...sql, parameters: [original] },
          ),
          [['Lyon', '69001']],
        );
      },
    );

    await t.test(
      '164 nullability and type promotion follow Java compatibility rules',
      async (t) => {
        const id = table('contacts');
        await lake.execute(
          'CREATE TABLE evolve.contacts (id INT NOT NULL, score FLOAT, ' +
            'credit DECIMAL(9,2), email STRING, phone STRING)',
          sql,
        );
        await lake.execute(
          "INSERT INTO contacts VALUES (7, 1.5, 12.50, 'a@x.test', NULL)",
          sql,
        );
        for (const statement of [
          'ALTER TABLE contacts ALTER COLUMN id DROP NOT NULL',
          'ALTER TABLE contacts ALTER COLUMN id TYPE BIGINT',
          'ALTER TABLE contacts ALTER COLUMN score TYPE DOUBLE',
          'ALTER TABLE contacts ALTER COLUMN credit TYPE DECIMAL(12,2)',
        ]) {
          await lake.execute(statement, sql);
        }
        await rejectsWithoutSideEffects(lake, catalog, id, [
          // A NULL is already stored, so no engine may require the column.
          'ALTER TABLE contacts ALTER COLUMN phone SET NOT NULL',
          'ALTER TABLE contacts ALTER COLUMN credit TYPE DECIMAL(12,3)',
          'ALTER TABLE contacts ALTER COLUMN id TYPE INT',
          'ALTER TABLE contacts ALTER COLUMN email TYPE INT',
          'ALTER TABLE contacts ALTER COLUMN score TYPE FLOAT',
          'ALTER TABLE contacts RENAME COLUMN phone TO email',
        ], { status: 400, code: 'INVALID_ARGUMENT' }, sql);
        // Old files read through the promoted types.
        const { types, rows } = await lake.query(
          'SELECT id, score, credit FROM contacts', sql,
        );
        assert.deepEqual(types, ['long', 'double', 'decimal(12,2)']);
        assert.deepEqual(rows, [[7n, 1.5, '12.50']]);

        // Java needs allowIncompatibleChanges() to require a column.
        await assert.rejects(
          catalog.updateSchema(id, (update) => update.requireColumn('email')),
          /allowIncompatibleChanges/u,
        );

        await t.test(
          '164b allowIncompatibleChanges().requireColumn() can commit',
          {
            todo: 'the schema builder accepts the call, but the commit-time ' +
              'compatibility check rejects every optional-to-required ' +
              'change, so the Java UpdateSchema recipe can never succeed',
          },
          async () => {
            await catalog.updateSchema(id, (update) =>
              update.allowIncompatibleChanges().requireColumn('email'));
            assert.equal(
              currentSchema(await metadataOf(catalog, id)).fields
                .find(({ name }) => name === 'email').required,
              true,
            );
            const before = await pointer(catalog, id);
            await assert.rejects(
              catalog.append(id, [{ id: 9n, email: null }]),
            );
            assert.equal(await pointer(catalog, id), before);
          },
        );
      },
    );

    await t.test(
      '165 reordering columns silently changes what positional INSERTs mean',
      async () => {
        const id = table('people');
        await lake.execute(
          'CREATE TABLE evolve.people (id INT, first_name STRING, ' +
            'last_name STRING)',
          sql,
        );
        await lake.execute("INSERT INTO people VALUES (1, 'An', 'Tran')", sql);
        const original = (await metadataOf(catalog, id))
          ['current-snapshot-id'];
        // A teammate runs Java's moveAfter to match the warehouse model.
        await catalog.updateSchema(id, (update) =>
          update.moveAfter('first_name', 'last_name'));
        // The nightly job still inserts positionally, as Spark does.
        await lake.execute("INSERT INTO people SELECT 2, 'Bo', 'Silva'", sql);
        await lake.execute(
          'INSERT INTO people (id, first_name, last_name) ' +
            "VALUES (3, 'Cy', 'Ng')",
          sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT id, first_name, last_name FROM people ORDER BY id', sql,
          ),
          [[1, 'An', 'Tran'], [2, 'Silva', 'Bo'], [3, 'Cy', 'Ng']],
        );
        assert.deepEqual(
          (await lake.query('SELECT * FROM people', sql)).columns,
          ['id', 'last_name', 'first_name'],
        );
        assert.deepEqual(
          (await lake.query('SELECT * FROM people VERSION AS OF $1',
            { ...sql, parameters: [original] })).columns,
          ['id', 'first_name', 'last_name'],
        );
        // A data-quality rule written by name catches the swap.
        assert.deepEqual(
          await lake.rows(
            "SELECT id FROM people WHERE first_name IN ('Silva', 'Tran', " +
              "'Ng')",
            sql,
          ),
          [[2]],
        );
      },
    );

    await t.test(
      '166 identifier fields drive upserts and guard their columns',
      async () => {
        const id = table('accounts');
        await lake.execute(
          'CREATE TABLE evolve.accounts (account_id BIGINT NOT NULL, ' +
            "region STRING, balance DECIMAL(12,2)) TBLPROPERTIES " +
            "('format-version'='2')",
          sql,
        );
        await rejectsWithoutSideEffects(lake, catalog, id, [
          'ALTER TABLE accounts SET IDENTIFIER FIELDS region',
          'ALTER TABLE accounts SET IDENTIFIER FIELDS missing_column',
        ], { status: 400, code: 'INVALID_ARGUMENT' }, sql);
        await lake.execute(
          'ALTER TABLE accounts SET IDENTIFIER FIELDS account_id', sql,
        );
        // Java: "Cannot delete identifier field".
        await rejectsWithoutSideEffects(lake, catalog, id, [
          'ALTER TABLE accounts DROP COLUMN account_id',
        ], { status: 400, code: 'INVALID_OPERATION' }, sql);
        const optional = await lake.sqlFailure(
          'ALTER TABLE accounts ALTER COLUMN account_id DROP NOT NULL',
          { ...sql, mode: 'execute' },
        );
        assert.equal(optional.status, 400);
        await lake.execute(
          'ALTER TABLE accounts RENAME COLUMN account_id TO id', sql,
        );
        const schema = currentSchema(await metadataOf(catalog, id));
        assert.deepEqual(schema['identifier-field-ids'], [1]);
        assert.equal(schema.fields[0].name, 'id');
        // The Flink upsert pattern, written as a MERGE on the identifier.
        const upsert = (values) => lake.execute(
          `MERGE INTO accounts t USING (SELECT * FROM VALUES ${values} ` +
            'AS s(id, region, balance)) s ON t.id = s.id ' +
            'WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *',
          sql,
        );
        await upsert("(1, 'eu', 10.00), (2, 'us', 5.00)");
        await upsert("(2, 'us', 7.50), (3, 'apac', 1.00)");
        await upsert("(2, 'us', 7.50), (3, 'apac', 1.00)");
        assert.deepEqual(
          await lake.rows('SELECT * FROM accounts ORDER BY id', sql),
          [[1n, 'eu', '10.00'], [2n, 'us', '7.50'], [3n, 'apac', '1.00']],
        );
      },
    );

    await t.test(
      '167 Java-legal column names survive Parquet, ORC, and Avro files',
      async () => {
        const names = ['order id', 'a.b', '#tag', '2fa', 'naïve', 'UPPER'];
        const values = [{
          'order id': 1n, 'a.b': 'dot', '#tag': 'hash', '2fa': true,
          naïve: 'café', UPPER: 3,
        }, {
          'order id': 2n, 'a.b': null, '#tag': 'x', '2fa': false,
          naïve: null, UPPER: 4,
        }];
        for (const format of ['parquet', 'orc', 'avro']) {
          const id = table(`odd_names_${format}`);
          await catalog.createTable(id, {
            type: 'struct',
            'schema-id': 0,
            fields: names.map((name, index) => ({
              id: index + 1, name, required: false,
              type: ['long', 'string', 'string', 'boolean', 'string',
                'int'][index],
            })),
          }, {
            formatVersion: 2,
            properties: { 'write.format.default': format },
          });
          await catalog.append(id, values);
          await lake.execute(
            `INSERT INTO odd_names_${format} ` +
              '(`order id`, `a.b`, `#tag`, `2fa`, `naïve`, `UPPER`) ' +
              "VALUES (3, 'sql', 't', NULL, 'öl', 5)",
            sql,
          );
          assert.deepEqual(
            await lake.rows(
              'SELECT `order id`, `a.b`, `#tag`, `2fa`, `NAÏVE`, upper ' +
                `FROM odd_names_${format} ORDER BY \`order id\``,
              sql,
            ),
            [[1n, 'dot', 'hash', true, 'café', 3],
              [2n, null, 'x', false, null, 4],
              [3n, 'sql', 't', null, 'öl', 5]],
            format,
          );
          assert.deepEqual(
            await lake.rows(
              `SELECT DISTINCT file_format FROM odd_names_${format}.files`,
              sql,
            ),
            [[format.toUpperCase()]],
          );
          const scanned = (await collect(catalog.scan(id)))
            .sort((left, right) => Number(left['order id'] -
              right['order id']));
          assert.deepEqual(scanned.slice(0, 2), values, format);
        }
      },
    );

    await t.test(
      '168 v4 CHECK constraints hold for SQL and fail closed for the sink',
      async () => {
        const id = table('wallets');
        await lake.execute(
          'CREATE TABLE evolve.wallets (topic_identity STRING NOT NULL, ' +
            'kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, ' +
            'wallet_id BIGINT NOT NULL, balance DECIMAL(12,2), ' +
            'CONSTRAINT non_negative CHECK (balance >= 0), ' +
            'CONSTRAINT wallet_pk PRIMARY KEY (wallet_id) NOT ENFORCED) ' +
            "TBLPROPERTIES ('format-version'='4')",
          sql,
        );
        await lake.execute(
          "INSERT INTO wallets VALUES ('seed', 0, 0, 1, 10.00)", sql,
        );
        await rejectsWithoutSideEffects(lake, catalog, id, [
          "INSERT INTO wallets VALUES ('seed', 0, 1, 2, -1.00)",
          'UPDATE wallets SET balance = balance - 100 WHERE wallet_id = 1',
          'MERGE INTO wallets t USING (SELECT 1 AS wallet_id, -5.00 AS b) ' +
            's ON t.wallet_id = s.wallet_id ' +
            'WHEN MATCHED THEN UPDATE SET balance = s.b',
        ], { status: 400, code: 'INVALID_OPERATION' }, sql);
        // NOT ENFORCED keys document intent; duplicates still land.
        await lake.execute(
          "INSERT INTO wallets VALUES ('seed', 0, 2, 1, 4.00)", sql,
        );
        assert.deepEqual(
          await lake.rows(
            'SELECT wallet_id, COUNT(*) FROM wallets GROUP BY wallet_id', sql,
          ),
          [[1n, 2n]],
        );
        // Writers that cannot evaluate constraints must not bypass them.
        const before = await pointer(catalog, id);
        await assert.rejects(
          catalog.append(id, [{
            topic_identity: 'x', kafka_partition: 0, kafka_offset: 9n,
            wallet_id: 3n, balance: '5.00',
          }]),
          /enforced constraints/u,
        );
        const topic = new Topic('wallets', 'wallets-1', 1);
        const map = withEnvelope((record) => ({
          wallet_id: BigInt(record.value), balance: '1.00',
        }));
        await assert.rejects(
          icebergSink(catalog, id, topic.source(), map, {
            initialization: 'allow-existing',
          }).sink.processBatch([topic.produce(0, 4)]),
          (error) => {
            assert.match(String(sinkErrors(error)), /enforced constraints/u);
            return true;
          },
        );
        assert.equal(await pointer(catalog, id), before);
        // Constraints are a v4 feature; older tables refuse them.
        const v2 = await lake.sqlFailure(
          'CREATE TABLE evolve.v2_wallets (b INT, ' +
            'CONSTRAINT positive CHECK (b > 0))',
          { ...sql, mode: 'execute' },
        );
        assert.equal(v2.status, 400);
      },
    );
  },
);
