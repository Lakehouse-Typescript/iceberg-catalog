import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  connect,
  execute,
  listObjects,
  rows,
  skip,
  sqlSession,
  uniqueNamespace,
} from './lakekeeper.mjs';

const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });
const keyed = schema([
  { id: 1, name: 'id', required: true, type: 'long' },
  { id: 2, name: 'label', required: false, type: 'string' },
]);

function pathOf(input) {
  return new URL(String(input instanceof Request ? input.url : input))
    .pathname;
}

/**
 * A fetch that parks the first POST whose path matches until `release()`,
 * so a test can land another commit while this one is in flight.
 */
function gate(matches) {
  let release;
  let markHeld;
  const released = new Promise((resolve) => { release = resolve; });
  const held = new Promise((resolve, reject) => {
    markHeld = resolve;
    setTimeout(() => reject(new Error('the gated request never arrived')),
      30_000).unref();
  });
  let used = false;
  return {
    held,
    release: () => release(),
    fetch: async (input, init) => {
      if (!used && init?.method === 'POST' && matches(pathOf(input))) {
        used = true;
        markHeld();
        await released;
      }
      return fetch(input, init);
    },
  };
}

const settle = (promise) => promise.then(
  (value) => ({ ok: true, value }),
  (error) => ({ ok: false, error }),
);

test(
  '103-108 concurrency and failure handling against Lakekeeper',
  { skip },
  async (t) => {
    const catalog = await connect();

    await t.test(
      '103 twelve writers storm one table and every row lands once',
      async () => {
        const namespace = uniqueNamespace('storm');
        await catalog.createNamespace(namespace);
        const id = { namespace, name: 'ticks' };
        await catalog.createTable(id, keyed, { formatVersion: 2 });
        const writers = await Promise.all(
          Array.from({ length: 12 }, () => connect()),
        );
        await Promise.all(writers.map(async (writer, index) => {
          for (let round = 0; round < 3; round += 1) {
            await writer.append(id, Array.from({ length: 50 }, (_, row) => ({
              id: BigInt((index * 3 + round) * 50 + row),
              label: `w${index}`,
            })));
          }
        }));
        const session = sqlSession([['lk', catalog, namespace]]);
        assert.deepEqual(
          await rows(session,
            'SELECT COUNT(*), COUNT(DISTINCT id), MIN(id), MAX(id), ' +
              'COUNT(DISTINCT label) FROM ticks'),
          [[1_800n, 1_800n, 0n, 1_799n, 12n]],
        );
        const { metadata } = await catalog.loadTableMetadata(id);
        assert.equal(metadata.snapshots.length, 36);
        const ids = new Set(metadata.snapshots.map((s) => s['snapshot-id']));
        const roots = metadata.snapshots.filter((s) =>
          s['parent-snapshot-id'] === undefined ||
          s['parent-snapshot-id'] === null);
        assert.equal(roots.length, 1);
        assert.ok(metadata.snapshots.every((s) => s === roots[0] ||
          ids.has(s['parent-snapshot-id'])));
      },
    );

    await t.test(
      '104 an upsert racing a blind append never duplicates the key',
      async () => {
        const namespace = uniqueNamespace('upsert');
        await catalog.createNamespace(namespace);
        const id = { namespace, name: 'customers' };
        await catalog.createTable(id, keyed, { formatVersion: 2 });
        await catalog.append(id, [{ id: 1n, label: 'old' }]);
        const held = gate((path) => path.endsWith('/tables/customers'));
        const merger = sqlSession([['lk', await connect({ fetch: held.fetch }),
          namespace]]);
        const merging = settle(execute(merger,
          'MERGE INTO customers t USING (VALUES (1, \'new\'), ' +
          '(100, \'merge\')) ' +
            's(id, label) ON t.id = s.id WHEN MATCHED THEN UPDATE SET ' +
            'label = s.label WHEN NOT MATCHED THEN INSERT ' +
            'VALUES (s.id, s.label)'));
        await held.held;
        // The blind append lands while MERGE waits to commit.
        await catalog.append(id, [{ id: 100n, label: 'stream' }]);
        held.release();
        const outcome = await merging;
        const session = sqlSession([['lk', catalog, namespace]]);
        const keys = await rows(session,
          'SELECT id, label FROM customers ORDER BY id, label');
        const hundred = keys.filter(([key]) => key === 100n);
        assert.equal(hundred.length, 1,
          `key 100 duplicated: ${hundred.map(String).join(' / ')}`);
        if (outcome.ok) {
          assert.deepEqual(keys, [[1n, 'new'], [100n, 'merge']]);
        } else {
          assert.deepEqual(keys, [[1n, 'old'], [100n, 'stream']]);
        }
      },
    );

    await t.test(
      '105 a lost commit reply is detected and the retry is idempotent',
      async () => {
        const namespace = uniqueNamespace('ack');
        await catalog.createNamespace(namespace);
        const id = { namespace, name: 'payments' };
        await catalog.createTable(id, keyed, { formatVersion: 2 });
        let dropped = 0;
        const flaky = await connect({
          fetch: async (input, init) => {
            const response = await fetch(input, init);
            if (dropped === 0 && init?.method === 'POST' &&
              pathOf(input).endsWith('/tables/payments') && response.ok) {
              dropped += 1;
              await response.arrayBuffer();
              throw new TypeError('connection reset after the commit landed');
            }
            return response;
          },
        });
        const batch = Array.from({ length: 5 }, (_, index) => ({
          id: BigInt(index), label: 'batch-0042',
        }));
        const writeOnce = async (client) => {
          const { metadata } = await client.loadTableMetadata(id);
          if ((metadata.snapshots ?? []).some((snapshot) =>
            snapshot.summary?.['app.batch-id'] === 'batch-0042')) {
            return 'skipped';
          }
          await client.append(id, batch,
            { snapshotSummary: { 'app.batch-id': 'batch-0042' } });
          return 'written';
        };
        const first = await settle(writeOnce(flaky));
        assert.equal(dropped, 1);
        if (!first.ok) {
          assert.equal(first.error.icebergCode ?? first.error.code,
            'COMMIT_STATE_UNKNOWN',
            `a network failure after commit must be reported as unknown, ` +
              `got ${first.error.name}: ${first.error.message}`);
        }
        assert.equal(await writeOnce(await connect()), 'skipped');
        assert.equal((await collect(catalog.scan(id))).length, 5);
        const { metadata } = await catalog.loadTableMetadata(id);
        assert.equal(metadata.snapshots.length, 1);
      },
    );

    await t.test(
      '106 a two-table commit is all-or-nothing, even when a peer interferes',
      async () => {
        const namespace = uniqueNamespace('orders');
        await catalog.createNamespace(namespace);
        const orders = { namespace, name: 'orders' };
        const lines = { namespace, name: 'order_lines' };
        await catalog.createTable(orders, keyed, { formatVersion: 2 });
        await catalog.createTable(lines, keyed, { formatVersion: 2 });
        const location = async (id) =>
          (await catalog.loadTableMetadata(id)).metadataLocation;
        const place = (client, order, fail) => client.transaction(
          [orders, lines],
          async (transaction) => {
            await transaction.table(orders).append([
              { id: order, label: 'placed' },
            ]);
            await transaction.table(lines).append([
              { id: order * 10n, label: `line-of-${order}` },
              { id: order * 10n + 1n, label: `line-of-${order}` },
            ]);
            if (fail) {
              throw new Error('credit check failed');
            }
          },
        );
        await place(catalog, 1n, false);
        const before = [await location(orders), await location(lines)];
        await assert.rejects(place(catalog, 2n, true), /credit check failed/u);
        assert.deepEqual([await location(orders), await location(lines)],
          before);

        const held = gate((path) => path.endsWith('/transactions/commit'));
        const racing = settle(place(await connect({ fetch: held.fetch }), 3n,
          false));
        await held.held;
        await catalog.append(lines, [{ id: 999n, label: 'manual-fix' }]);
        held.release();
        const outcome = await racing;
        const session = sqlSession([['lk', catalog, namespace]]);
        const placed = await rows(session,
          'SELECT COUNT_IF(id = 3) FROM orders');
        const placedLines = await rows(session,
          "SELECT COUNT_IF(label = 'line-of-3'), COUNT_IF(id = 999) " +
            'FROM order_lines');
        assert.deepEqual(placed, [[outcome.ok ? 1n : 0n]]);
        assert.deepEqual(placedLines, [[outcome.ok ? 2n : 0n, 1n]]);
      },
    );

    await t.test(
      '107 a writer holding a renamed table never lands in its replacement',
      async () => {
        const namespace = uniqueNamespace('stale');
        await catalog.createNamespace(namespace);
        const id = { namespace, name: 'dim_customer' };
        const archived = { namespace, name: 'dim_customer_old' };
        await catalog.createTable(id, keyed, { formatVersion: 2 });
        await catalog.append(id, [{ id: 1n, label: 'v1' }]);
        const held = gate((path) => path.endsWith('/tables/dim_customer'));
        const stale = await connect({ fetch: held.fetch });
        const writing = settle(stale.transaction(id, async (transaction) => {
          await transaction.append([{ id: 99n, label: 'stale-writer' }]);
        }));
        await held.held;
        // Ops archive the table and publish a rebuilt one under its name.
        await catalog.renameTable(id, archived);
        await catalog.createTable(id, keyed, { formatVersion: 2 });
        await catalog.append(id, [{ id: 1n, label: 'rebuilt' }]);
        held.release();
        const outcome = await writing;
        assert.equal(outcome.ok, false, 'the stale write was accepted');
        assert.deepEqual(await collect(catalog.scan(id)),
          [{ id: 1n, label: 'rebuilt' }]);
        assert.deepEqual(await collect(catalog.scan(archived)),
          [{ id: 1n, label: 'v1' }]);
      },
    );

    await t.test(
      '108 a signer that starts refusing mid-write commits nothing, leaks orphans',
      async () => {
        const namespace = uniqueNamespace('outage');
        await catalog.createNamespace(namespace);
        const id = { namespace, name: 'events' };
        await catalog.createTable(id, schema([
          { id: 1, name: 'id', required: true, type: 'long' },
          { id: 2, name: 'region', required: true, type: 'string' },
        ]), {
          formatVersion: 2,
          partitionSpec: {
            'spec-id': 0,
            fields: [{
              'source-id': 2, 'field-id': 1000, name: 'region',
              transform: 'identity',
            }],
          },
        });
        let signs = 0;
        let failAfter = Infinity;
        const fragile = await connect({
          fetch: async (input, init) => {
            if (pathOf(input).includes('/signer/')) {
              signs += 1;
              if (signs > failAfter) {
                // Permissions revoked mid-write: refuse, do not invite retries.
                return new Response(JSON.stringify({
                  error: { message: 'signing permission revoked',
                    type: 'ForbiddenException', code: 403 },
                }), {
                  status: 403,
                  headers: { 'content-type': 'application/json' },
                });
              }
            }
            return fetch(input, init);
          },
        });
        const regions = ['eu', 'us', 'apac', 'latam'];
        const batch = (offset) => regions.flatMap((region, index) =>
          [0, 1].map((row) => ({
            id: BigInt(offset + index * 2 + row), region,
          })));
        await fragile.append(id, batch(0));
        const head = (await catalog.loadTableMetadata(id)).metadataLocation;
        const referenced = async () => new Set((await rows(
          sqlSession([['lk', catalog, namespace]]),
          'SELECT file_path FROM events.all_files')).map(([path]) => path));
        const liveBefore = await referenced();

        // The signer refuses after two more signatures: some partition
        // files are already uploaded when the write fails.
        signs = 0;
        failAfter = 2;
        await assert.rejects(fragile.append(id, batch(100)));
        assert.equal((await catalog.loadTableMetadata(id)).metadataLocation,
          head);
        await assert.rejects(collect(fragile.scan(id)));
        const { metadata } = await catalog.loadTableMetadata(id);
        const dataKeys = (await listObjects(`${metadata.location}/data`))
          .map((key) => `s3://${metadata.location.split('/')[2]}/${key}`);
        const leaked = dataKeys.filter((path) => !liveBefore.has(path));
        assert.ok(leaked.length >= 1,
          'expected uploaded but uncommitted files');
        const preview = await catalog.removeOrphanFiles(id,
          { olderThan: new Date() });
        for (const path of leaked) {
          assert.ok(preview.candidates.includes(path), `${path} not found`);
        }

        failAfter = Infinity;
        await fragile.append(id, batch(100));
        assert.deepEqual(
          await rows(sqlSession([['lk', fragile, namespace]]),
            'SELECT region, COUNT(*) FROM events GROUP BY region ' +
              'ORDER BY region'),
          [['apac', 4n], ['eu', 4n], ['latam', 4n], ['us', 4n]],
        );
      },
    );
  },
);
