import assert from 'node:assert/strict';
import test from 'node:test';
import { collect, startLakehouse } from '../scenarios/lakehouse.mjs';

test(
  '31-36 Iceberg market-data and model-corpus stress',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['brutal'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace, { owner: 'data-platform' });

    await t.test(
      '31 HFT book updates preserve nullable depth and hostile feed tags',
      async () => {
        const id = table('book_updates');
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'event_id', required: true, type: 'long' },
            { id: 2, name: 'venue', required: true, type: 'string' },
            {
              id: 3,
              name: 'attributes',
              required: false,
              type: {
                type: 'map', 'key-id': 4, key: 'string', 'value-id': 5,
                'value-required': false, value: 'string',
              },
            },
            {
              id: 6,
              name: 'depth_sizes',
              required: false,
              type: {
                type: 'list', 'element-id': 7, 'element-required': false,
                element: 'double',
              },
            },
          ],
        });
        const expected = [
          {
            event_id: 1n,
            venue: 'XNAS',
            attributes: new Map([
              ['__proto__', 'raw-feed'], ['symbol', 'ACME'],
            ]),
            depth_sizes: [125.25, null, 0],
          },
          {
            event_id: 2n, venue: 'XNAS', attributes: new Map(), depth_sizes: [],
          },
          { event_id: 3n, venue: 'XNYS', attributes: null, depth_sizes: null },
          {
            event_id: 4n,
            venue: 'XNAS',
            attributes: new Map([['symbol', 'BRK.B']]),
            depth_sizes: [0.00000001],
          },
        ];
        await catalog.append(id, expected);
        const actual = await collect(catalog.scan(id));
        assert.deepEqual(actual, expected);
        const count = await lake.rows(
          "SELECT COUNT(*), COUNT(attributes['__proto__']), " +
            'COUNT_IF(CARDINALITY(depth_sizes) = 0) FROM book_updates',
          sql,
        );
        assert.deepEqual(count, [[4n, 1n, 1n]]);
    });

    await t.test(
      '32 HFT event time and notional retain nanosecond and decimal precision',
      async () => {
        const id = table('exact_types');
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', required: true, type: 'long' },
            { id: 2, name: 'instrument_id', required: true, type: 'uuid' },
            {
              id: 3, name: 'event_time', required: true,
              type: 'timestamptz_ns',
            },
            { id: 4, name: 'notional', required: true, type: 'decimal(38,2)' },
            { id: 5, name: 'exchange_flags', required: false, type: 'binary' },
          ],
        }, { formatVersion: 3 });
        const expected = [
          {
            id: 2n ** 60n + 3n,
            instrument_id: 'f79c3e09-677c-4bbd-a479-3f349cb785e7',
            event_time: -1n,
            notional: '999999999999999999999999999999999999.99',
            exchange_flags: Uint8Array.of(0, 255, 0, 128),
          },
          {
            id: 2n ** 60n + 4n,
            instrument_id: 'f79c3e09-677c-4bbd-a479-3f349cb785e8',
            event_time: 0n,
            notional: '-999999999999999999999999999999999999.99',
            exchange_flags: Uint8Array.of(128, 0, 255, 0),
          },
          {
            id: 2n ** 60n + 5n,
            instrument_id: 'f79c3e09-677c-4bbd-a479-3f349cb785e9',
            event_time: 1n,
            notional: '0.01',
            exchange_flags: Uint8Array.of(1),
          },
        ];
        await catalog.append(id, expected);
        const actual = await collect(catalog.scan(id));
        actual.sort((left, right) => left.id < right.id ? -1 : 1);
        assert.deepEqual(actual, expected);
    });

    await t.test(
      '33 model training traces preserve heterogeneous Iceberg v3 variant bytes',
      async () => {
        const id = table('variant_payloads');
        const metadata = Uint8Array.of(1, 0, 0);
        const variantNull = { metadata, value: Uint8Array.of(0) };
        const variantLong = {
          metadata,
          value: Uint8Array.of(24, 1, 0, 0, 0, 0, 0, 32, 0),
        };
        const expected = [
        {
          id: 1n,
          payload: variantLong,
          samples: [variantNull, null, variantLong],
        },
          { id: 2n, payload: null, samples: [] },
        ];
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', required: true, type: 'long' },
            { id: 2, name: 'payload', required: false, type: 'variant' },
            {
              id: 3,
              name: 'samples',
              required: false,
              type: {
                type: 'list', 'element-id': 4, 'element-required': false,
                element: 'variant',
              },
            },
          ],
        }, { formatVersion: 3 });
        await catalog.append(id, expected);
        assert.deepEqual(await collect(catalog.scan(id)), expected);
    });

    await t.test(
      '34 corpus schema re-add allocates a fresh nested field ID without reviving labels',
      async () => {
        const id = table('corpus_identity_history');
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', required: true, type: 'long' },
            {
              id: 2, name: 'training_metadata', required: false,
              type: {
                type: 'struct', fields: [
                  {
                    id: 3, name: 'human_rating', required: false,
                    type: 'string',
                  },
                ],
              },
            },
          ],
        });
        await catalog.append(id, [{
          id: 1n,
          training_metadata: { human_rating: 'approved' },
        }]);
        await catalog.updateSchema(id, (update) => update
          .deleteColumn('training_metadata.human_rating')
          .addColumn('human_rating', 'long', { parent: 'training_metadata' }));
        const { metadata } = await catalog.loadTableMetadata(id);
        const current = metadata.schemas.find((schema) =>
          schema['schema-id'] === metadata['current-schema-id']);
        assert.equal(current.fields[1].type.fields[0].id, 4);
        await catalog.append(id, [{
          id: 2n,
          training_metadata: { human_rating: 5 },
        }]);
        assert.deepEqual(
          await lake.rows(
            'SELECT id, training_metadata.human_rating ' +
              'FROM corpus_identity_history ORDER BY id',
            sql,
          ),
          [[1n, null], [2n, 5n]],
        );
    });

    await t.test(
      '35 failed HFT batch validation leaves the snapshot head unchanged',
      async () => {
        const id = table('rolled_back_batch');
        await catalog.createTable(id, {
          type: 'struct', 'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
        });
        await catalog.append(id, [{ id: 1n }]);
        const before = await catalog.loadTableMetadata(id);
        await assert.rejects(catalog.transaction(id, async (transaction) => {
          await transaction.append([{ id: 2n }, { id: 3n }]);
          throw new Error('late validation failure');
        }), /late validation failure/u);
        const after = await catalog.loadTableMetadata(id);
        assert.equal(after.metadataLocation, before.metadataLocation);
      assert.equal(
        after.metadata['current-snapshot-id'],
        before.metadata['current-snapshot-id'],
      );
        assert.deepEqual(
          await lake.rows('SELECT id FROM rolled_back_batch ORDER BY id', sql),
          [[1n]],
        );
    });

    await t.test(
      '36 model training snapshot stays reproducible through delete and compaction',
      async () => {
        const id = table('training_lineage');
        await catalog.createTable(id, {
          type: 'struct', 'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
        }, { formatVersion: 3 });
        await catalog.append(id, [{ id: 1n }, { id: 2n }]);
        await catalog.append(id, [{ id: 3n }, { id: 4n }]);
        const { metadata } = await catalog.loadTableMetadata(id);
        const pinned = metadata['current-snapshot-id'];
        await lake.execute('DELETE FROM training_lineage WHERE id = 2', sql);
        await lake.execute(
        "CALL system.rewrite_data_files(" +
          "table => 'brutal.training_lineage', rewrite_all => TRUE)",
          sql,
        );
        assert.deepEqual(
          await lake.rows('SELECT id FROM training_lineage ORDER BY id', sql),
          [[1n], [3n], [4n]],
        );
        assert.deepEqual(
        await lake.rows(
          'SELECT id FROM training_lineage VERSION AS OF $1 ' +
            'ORDER BY id',
          { ...sql, parameters: [pinned] },
        ),
          [[1n], [2n], [3n], [4n]],
        );
    });
});
