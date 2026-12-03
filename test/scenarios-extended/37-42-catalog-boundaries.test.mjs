import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  createSQLiteMultiWarehouseServer,
  engineerToken,
  startLakehouse,
} from '../scenarios/lakehouse.mjs';

const schema = {
  type: 'struct', 'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'payload', required: false, type: 'string' },
  ],
};

function multiWarehouseServer(options) {
  const { warehouse, database, ...rest } = options;
  return createSQLiteMultiWarehouseServer({
    ...rest,
    database,
    defaultWarehouse: 'blue',
    warehouses: {
      blue: { warehouse: join(warehouse, 'blue') },
      green: { warehouse: join(warehouse, 'green') },
    },
    authorizationManagement: { authorize: async () => true },
  });
}

test(
  '37-42 catalog isolation and recovery for market and model pipelines',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    await catalog.createNamespace(['brutal']);

    await t.test(
      '37 venue namespace path attacks fail while encoded feed identities round-trip',
      async () => {
        await assert.rejects(
          catalog.createNamespace(['tenant/eu-west', 'archive-blue']),
          /safe path segments/u,
        );
        const namespace = ['tenant-eu-west', 'archive%1Fblue', '🧪'];
        await catalog.createNamespace(
          namespace,
          { owner: 'telemetry-platform' },
        );
        const identifier = { namespace, name: 'samples' };
        await catalog.createTable(identifier, schema);
        await catalog.append(identifier, [{ id: 1n, payload: 'sealed' }]);
        assert.deepEqual(
          await catalog.listTables(namespace),
          [{ name: 'samples', namespace }],
        );
        assert.deepEqual(
          await Array.fromAsync(catalog.scan(identifier)),
          [{ id: 1n, payload: 'sealed' }],
        );
    });

    await t.test(
      '38 identical market and training table names stay isolated across warehouses',
      async (t) => {
        const tenantLake = await startLakehouse(t, {
          createServer: multiWarehouseServer,
        });
        const blue = await tenantLake.connect({ warehouse: 'blue' });
        const green = await tenantLake.connect({ warehouse: 'green' });
        const namespace = ['sales'];
        const identifier = { namespace, name: 'orders' };
        await Promise.all([
          blue.createNamespace(namespace, { owner: 'blue-team' }),
          green.createNamespace(namespace, { owner: 'green-team' }),
        ]);
        await Promise.all([
          blue.createTable(identifier, schema),
          green.createTable(identifier, schema),
        ]);
        await Promise.all([
          blue.append(identifier, [{ id: 1n, payload: 'blue' }]),
          green.append(identifier, [{ id: 1n, payload: 'green' }]),
        ]);
        const [blueRow, greenRow] = await Promise.all([
          Array.fromAsync(blue.scan(identifier)),
          Array.fromAsync(green.scan(identifier)),
        ]);
        assert.deepEqual(blueRow, [{ id: 1n, payload: 'blue' }]);
        assert.deepEqual(greenRow, [{ id: 1n, payload: 'green' }]);
        assert.notEqual(
          (await blue.loadTableMetadata(identifier)).metadata['table-uuid'],
          (await green.loadTableMetadata(identifier)).metadata['table-uuid'],
        );
    });

    await t.test(
      '39 sixteen HFT feed writers preserve every event in overlapping bursts',
      async () => {
        const identifier = {
          namespace: ['brutal'], name: 'concurrent_batches',
        };
        await catalog.createTable(identifier, schema, { formatVersion: 2 });
        const writerCount = 16;
        const rowsPerWriter = 128;
        const writers = await Promise.all(
          Array.from({ length: writerCount }, () => lake.connect()),
        );
        await Promise.all(writers.map((writer, index) =>
          writer.append(
            identifier,
            Array.from({ length: rowsPerWriter }, (_, row) => ({
              id: BigInt(index * rowsPerWriter + row),
              payload: `writer-${index}`,
            })),
          ),
        ));
        const rows = await Array.fromAsync(catalog.scan(identifier));
        const total = writerCount * rowsPerWriter;
        assert.equal(rows.length, total);
        assert.equal(new Set(rows.map(({ id }) => id.toString())).size, total);
        assert.deepEqual(
        await lake.rows(
          'SELECT COUNT(*), COUNT(DISTINCT id) FROM concurrent_batches',
          { namespace: ['brutal'] },
        ),
          [[BigInt(total), BigInt(total)]],
        );
        const counts = await lake.rows(
        'SELECT payload, COUNT(*) FROM concurrent_batches ' +
          'GROUP BY payload ORDER BY payload',
          { namespace: ['brutal'] },
        );
        assert.deepEqual(
          counts,
          Array.from({ length: writerCount }, (_, index) =>
            [`writer-${index}`, BigInt(rowsPerWriter)],
          ).sort(([left], [right]) => left.localeCompare(right)),
        );
    });

    await t.test(
      '40 model ingest recovers a lost commit acknowledgement from a fresh client',
      async () => {
        const identifier = { namespace: ['brutal'], name: 'lost_ack' };
        await catalog.createTable(identifier, schema);
        const path = '/v1/namespaces/brutal/tables/lost_ack';
        let dropOnce = true;
        const failAfterCommit = async (input, init) => {
          const response = await fetch(input, init);
        if (dropOnce && init?.method === 'POST' &&
            new URL(input).pathname === path && response.ok) {
            dropOnce = false;
            await response.arrayBuffer();
            throw new TypeError(
              'simulated connection loss after durable commit',
            );
          }
          return response;
        };
        const uncertain = await lake.connect({ fetch: failAfterCommit });
        await uncertain.append(
          identifier,
          [{ id: 9007199254740999n, payload: 'one' }],
        )
          .catch(() => undefined);
        const independent = await lake.connect();
        const rows = await Array.fromAsync(independent.scan(identifier));
        assert.deepEqual(rows, [{ id: 9007199254740999n, payload: 'one' }]);
        const { metadata } = await independent.loadTableMetadata(identifier);
        assert.equal(metadata.snapshots.length, 1);
        assert.equal(dropOnce, false);
    });

    await t.test(
      '41 malformed model schema registers no table or catalog pointer',
      async () => {
        const invalid = {
          type: 'struct', 'schema-id': 0,
          fields: [
            { id: 1, name: 'left', required: true, type: 'long' },
            { id: 1, name: 'right', required: true, type: 'long' },
          ],
        };
        const identifier = { namespace: ['brutal'], name: 'bad_schema' };
        await assert.rejects(catalog.createTable(identifier, invalid));
        const response = await lake.rest(
          'GET', '/v1/namespaces/brutal/tables/bad_schema',
        );
        assert.equal(response.status, 404);
        assert.equal((await catalog.listTables(['brutal'])).some(({ name }) =>
          name === 'bad_schema'), false);
    });

    await t.test(
      '42 HFT recovery across independent clients preserves 64-bit event and snapshot IDs',
      async () => {
        const identifier = { namespace: ['brutal'], name: 'second_client' };
        await catalog.createTable(identifier, schema);
        const independent = await RestCatalog.connect(lake.base, {
          token: engineerToken,
          allowLocalFileIO: true,
        });
        const expected = Array.from({ length: 4 }, (_, index) => ({
          id: 2n ** 60n + BigInt(index) + 1n,
          payload: `event-${index}`,
        }));
        for (const row of expected) {
          await independent.append(identifier, [row]);
        }
        const loaded = await catalog.loadTableMetadata(identifier);
        const snapshotId = loaded.metadata['current-snapshot-id'];
        assert.equal(typeof snapshotId, 'bigint');
        assert.ok(snapshotId > BigInt(Number.MAX_SAFE_INTEGER));
        const recovered = await Array.fromAsync(catalog.scan(identifier));
        recovered.sort((left, right) => left.id < right.id ? -1 : 1);
        assert.deepEqual(recovered, expected);
    });
});
