import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import {
  createDeltaTable, openDeltaTable, startLakehouse,
} from '../scenarios/lakehouse.mjs';

const schema = {
  type: 'struct',
  fields: [
    { name: 'id', type: 'long', nullable: false, metadata: {} },
    { name: 'label', type: 'string', nullable: true, metadata: {} },
  ],
};

test(
  '49-54 Delta protocol and recovery for market and training data',
  async (t) => {
    const lake = await startLakehouse(t);
    const path = (name) => join(lake.directory, 'delta', name);

    await t.test(
      '49 model corpus column rename preserves old files and historical schema',
      async () => {
        const corpusSchema = {
          type: 'struct',
          fields: [
            { name: 'example_id', type: 'long', nullable: false, metadata: {} },
            {
              name: 'completion_hash', type: 'string', nullable: true,
              metadata: {},
            },
          ],
        };
        let table = await createDeltaTable(
          path('mapped_corpus'),
          corpusSchema,
          { columnMapping: 'name', changeDataFeed: true },
        );
        table = await table.append([{
          example_id: 1n,
          completion_hash: 'sha256:legacy-completion',
        }]);
        const oldVersion = table.version;
        table = await table.renameColumn(
          'completion_hash', 'response_fingerprint',
        );
        table = await table.append([{
          example_id: 2n,
          response_fingerprint: 'sha256:new-completion',
        }]);
        assert.deepEqual(await table.read(), [
          { example_id: 1n, response_fingerprint: 'sha256:legacy-completion' },
          { example_id: 2n, response_fingerprint: 'sha256:new-completion' },
        ]);
        assert.deepEqual(await (await table.atVersion(oldVersion)).read(), [
          { example_id: 1n, completion_hash: 'sha256:legacy-completion' },
        ]);
    });

    await t.test(
      '50 HFT producer transaction IDs replay independently and write each version once',
      async () => {
        const root = path('transactions');
        let table = await createDeltaTable(root, schema);
        const append = (current, appId, version, id) => current.append(
          [{ id: BigInt(id), label: appId }],
          { transaction: { appId, version: BigInt(version) } },
        );
        table = await append(table, 'loader-a', 9, 1);
        table = await append(table, 'loader-b', 4, 2);
        const beforeReplay = table.version;
        table = await append(await openDeltaTable(root), 'loader-a', 9, 999);
        assert.equal(table.version, beforeReplay);
        assert.equal(table.transactionVersion('loader-a'), 9n);
        assert.equal(table.transactionVersion('loader-b'), 4n);
        table = await append(table, 'loader-a', 10, 3);
        table = await append(table, 'loader-a', 8, 888);
        assert.deepEqual(
          (await table.read()).map(({ id }) => id), [1n, 2n, 3n],
        );
    });

    await t.test(
      '51 an invalid HFT risk batch publishes none of its otherwise-valid rows',
      async () => {
        let table = await createDeltaTable(path('constraints'), schema);
        table = await table.addConstraint('positive_id', 'id > 0');
        table = await table.append([{ id: 1n, label: 'valid' }]);
        const version = table.version;
        await assert.rejects(
          table.append([
            { id: 2n, label: 'valid-before-poison' },
            { id: 0n, label: 'invalid' },
            { id: 3n, label: 'valid-after-poison' },
          ]),
          /CHECK constraint failed/u,
        );
        const latest = await table.latest();
        assert.equal(latest.version, version);
        assert.deepEqual(await latest.read(), [{ id: 1n, label: 'valid' }]);
    });

    await t.test(
      '52 model data redaction keeps row IDs and CDF preimages coherent',
      async () => {
        let table = await createDeltaTable(path('tracked'), schema, {
          rowTracking: true,
          changeDataFeed: true,
        });
        table = await table.append([
          { id: 1n, label: 'raw-prompt-secret' },
          { id: 2n, label: 'raw-prompt-to-delete' },
        ]);
        const firstMutation = table.version + 1n;
        table = await table.update({
          where: { op: 'eq', column: 'id', value: 1n },
          values: { label: 'redacted' },
        });
        table = await table.delete({
          where: { op: 'eq', column: 'id', value: 2n },
        });
        const visible = await table.read({ includeRowTracking: true });
        assert.deepEqual(
          visible.map(({ id, label }) => [id, label]),
          [[1n, 'redacted']],
        );
        assert.equal(typeof visible[0]._metadata.row_id, 'bigint');
        assert.equal(visible[0]._metadata.row_id, 0n);
        const changes = await Array.fromAsync(table.changes(firstMutation));
        const byChangeKey = (left, right) =>
          `${left[0]}:${left[2]}`.localeCompare(`${right[0]}:${right[2]}`);
        assert.deepEqual(
          changes.map(({ id, label, _change_type: changeType }) =>
            [id, label, changeType],
          ).sort(byChangeKey),
          [
            [1n, 'raw-prompt-secret', 'update_preimage'],
            [1n, 'redacted', 'update_postimage'],
            [2n, 'raw-prompt-to-delete', 'delete'],
          ].sort(byChangeKey),
        );
        const reopened = await openDeltaTable(path('tracked'));
        assert.deepEqual(
          await reopened.read(), [{ id: 1n, label: 'redacted' }],
        );
    });

    await t.test(
      '53 unknown model-corpus reader features fail closed before rows escape',
      async () => {
        const root = path('future_feature');
        const table = await createDeltaTable(root, schema);
        await table.append([{ id: 1n, label: 'must-not-leak' }]);
        const commit = join(root, '_delta_log', '00000000000000000000.json');
        const actions = (await readFile(commit, 'utf8')).trim().split('\n')
          .map((line) => JSON.parse(line));
        const protocol = actions.find(({ protocol: value }) => value)?.protocol;
        assert.ok(protocol);
        protocol.minReaderVersion = 3;
        protocol.minWriterVersion = 7;
        protocol.readerFeatures = ['futureReaderFeature'];
        protocol.writerFeatures = ['futureReaderFeature'];
        await writeFile(
          commit,
          `${actions.map((action) => JSON.stringify(action)).join('\n')}\n`,
        );
        await assert.rejects(openDeltaTable(root), /unsupported|feature/iu);
    });

    await t.test(
      '54 HFT checkpoint reload across many commits restores the exact risk snapshot',
      async () => {
        const root = path('checkpoint_restore');
        let table = await createDeltaTable(root, schema, {
          checkpointPolicy: 'v2',
        });
        table = await table.append([{ id: 1n, label: 'kept' }]);
        const restoreTarget = table.version;
        for (let id = 2n; id <= 8n; id += 1n) {
          table = await table.append([{ id, label: `post-snapshot-${id}` }]);
        }
        await table.checkpoint();
        const checkpointReload = await openDeltaTable(root);
        assert.deepEqual(
          (await checkpointReload.read()).map(({ id }) => id),
          [1n, 2n, 3n, 4n, 5n, 6n, 7n, 8n],
        );
        table = await checkpointReload.restore(restoreTarget);
        const reopened = await openDeltaTable(root);
        assert.deepEqual(await reopened.read(), [{ id: 1n, label: 'kept' }]);
        assert.equal(reopened.version, table.version);
    });
});
