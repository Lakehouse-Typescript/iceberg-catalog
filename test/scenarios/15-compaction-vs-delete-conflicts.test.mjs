// Scenario 15: compaction racing row-level deletes.
//
// An accounts table receives GDPR erasures and CDC upserts as merge-on-read
// deletes while a maintenance job compacts the same files. Iceberg keeps the
// two safe with sequence numbers: an equality delete applies only to data
// with a lower data sequence number, a position delete or deletion vector
// names one data file, and a rewrite must either apply every delete that
// targets its inputs or fail validation. The classic failure is
// resurrection: a compaction that read its inputs before a delete committed
// publishes rewritten files the delete no longer points at, and the erased
// row comes back. The scenario runs on format v2 (position delete files)
// and v3 (deletion vectors) and uses two TypeScript clients, one of whose
// storage writes can be paused, to place each commit exactly inside the
// other's window. Every snapshot is later re-read against the model.
import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';
import { localFileIO } from 'iceberg-typescript/storage';
import { createDeltaTable, startLakehouse } from './lakehouse.mjs';

const sql = { namespace: ['ledger'] };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'k', required: false, type: 'long' },
    { id: 2, name: 'v', required: false, type: 'string' },
  ],
};
const versions = [2, 3];
const mergeOnRead = {
  'write.delete.mode': 'merge-on-read',
  'write.update.mode': 'merge-on-read',
  'write.merge.mode': 'merge-on-read',
};

/**
 * Local storage whose next matching write waits until released, so a
 * commit by another client can land inside this client's write window.
 */
function pausableStorage() {
  let armed;
  const io = new Proxy(localFileIO, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if ((property === 'write' || property === 'createWriter') &&
        typeof value === 'function') {
        return async (location, ...rest) => {
          const pause = armed;
          if (pause && pause.matches(String(location))) {
            armed = undefined;
            pause.reached(String(location));
            await pause.released;
          }
          return value.call(target, location, ...rest);
        };
      }
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  const arm = (matches) => {
    let reached;
    let release;
    const pause = {
      matches,
      reached: undefined,
      released: new Promise((resolve) => {
        release = resolve;
      }),
    };
    const hit = new Promise((resolve) => {
      reached = resolve;
    });
    pause.reached = reached;
    armed = pause;
    return { hit, release };
  };
  return { io, arm };
}

const dataFile = (location) => /\/data\/[^/]*\.parquet$/u.test(location) &&
  !/-(?:pos|eq)\.parquet$/u.test(location);
const deleteFile = (location) => /-(?:pos|eq)\.parquet$|\.puffin$/u
  .test(location);

const canonical = (rows) => rows
  .map(({ k, v }) => `${k}:${v}`)
  .sort();

test('15 compaction never resurrects rows deleted around it', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const eraser = await lake.connect();
  const storage = pausableStorage();
  const maintenance = await lake.connect({ fileIO: () => storage.io });
  const models = new Map();
  const history = new Map();
  // How each race ended, reported as a diagnostic at the end.
  const races = [];

  const id = (name) => ({ namespace: ['ledger'], name });
  const read = async (name, version) => (await lake.rows(
    `SELECT k, v FROM ${name}` +
      (version === undefined ? '' : ' VERSION AS OF $1'),
    { ...sql, parameters: version === undefined ? [] : [version] },
  )).map(([k, v]) => ({ k, v }));

  const currentSnapshot = async (name) => (await catalog.loadTableMetadata(
    id(name))).metadata['current-snapshot-id'];

  /** Checks a table against its model and records the snapshot. */
  const reconcile = async (name, message = name) => {
    assert.deepEqual(canonical(await read(name)),
      canonical(models.get(name)), message);
    history.get(name).set(await currentSnapshot(name),
      canonical(models.get(name)));
  };

  const files = async (name, version) => (await lake.rows(
    'SELECT content, file_path, file_format, record_count, ' +
      `referenced_data_file FROM ${name}.files` +
      (version === undefined ? '' : ' VERSION AS OF $1'),
    { ...sql, parameters: version === undefined ? [] : [version] },
  )).map(([content, path, format, records, referenced]) =>
    ({ content, path, format, records, referenced }));

  const dataFiles = async (name) => (await files(name))
    .filter(({ content }) => content === 0)
    .sort((left, right) => Number(right.records - left.records));

  /** Manifest entries; `latest` keeps those written by the head commit. */
  const entries = async (name, latest = false) => {
    const head = await currentSnapshot(name);
    return (await lake.rows(
      `SELECT status, snapshot_id, sequence_number, data_file FROM ${name}` +
        '.entries',
      sql,
    )).map(([status, snapshot, sequence, file]) => ({
      status,
      snapshot,
      sequence,
      ...JSON.parse(file),
    })).filter(({ snapshot }) => !latest || snapshot === head);
  };

  /** Creates a merge-on-read table holding two data files. */
  const createAccounts = async (name, formatVersion) => {
    await catalog.createTable(id(name), schema, {
      formatVersion,
      properties: mergeOnRead,
    });
    const first = [1n, 2n, 3n, 4n, 5n, 6n].map((k) => ({ k, v: `a${k}` }));
    const second = [7n, 8n, 9n].map((k) => ({ k, v: `b${k}` }));
    await catalog.append(id(name), first);
    await catalog.append(id(name), second);
    models.set(name, [...first, ...second]);
    history.set(name, new Map());
    await reconcile(name);
  };

  const erase = (name, keys) => {
    models.set(name, models.get(name).filter(({ k }) => !keys.includes(k)));
  };

  await t.test('hide only older rows behind an equality delete', async () => {
    await catalog.createNamespace(['ledger']);
    for (const version of versions) {
      const name = `sequence_v${version}`;
      await createAccounts(name, version);
      await catalog.deleteEqual(id(name), ['k'], [{ k: 3n }, { k: 8n }]);
      erase(name, [3n, 8n]);
      await reconcile(name);
      // A re-inserted key has a higher data sequence number than the
      // delete, so the delete does not apply to it.
      await catalog.append(id(name), [{ k: 3n, v: 'again' }]);
      models.get(name).push({ k: 3n, v: 'again' });
      await reconcile(name);
      const live = await entries(name);
      const [equality] = live.filter(({ content }) => content === 2);
      const reinserted = live.find(({ content, record_count: records }) =>
        content === 0 && records === '1');
      assert.deepEqual(equality.equality_ids, [1]);
      assert.ok(BigInt(equality.sequence) < BigInt(reinserted.sequence));
      assert.ok(live.filter(({ content }) => content === 0)
        .some(({ sequence }) => BigInt(sequence) < BigInt(equality.sequence)));
    }
  });

  await t.test('keep a row inserted in the same snapshot as its equality delete', async () => {
    for (const version of versions) {
      const name = `sequence_v${version}`;
      // Stage the files on a branch, then publish them on main in a single
      // row delta, the way a CDC upsert writer commits insert + delete.
      await lake.execute(`ALTER TABLE ${name} CREATE BRANCH stage`, sql);
      await catalog.append(id(name), [{ k: 9n, v: 'upserted' }],
        { branch: 'stage' });
      await catalog.deleteEqual(id(name), ['k'], [{ k: 9n }],
        { branch: 'stage' });
      const onMain = new Set((await files(name)).map(({ path }) => path));
      const staged = (await files(name, 'stage'))
        .filter(({ path }) => !onMain.has(path));
      assert.deepEqual(staged.map(({ content }) => content).sort(), [0, 2]);
      const sizes = new Map((await lake.rows(
        `SELECT file_path, file_size_in_bytes FROM ${name}.files ` +
          "VERSION AS OF 'stage'", sql)));
      const describe = ({ path, records }) => ({
        path,
        format: 'PARQUET',
        recordCount: records,
        fileSize: sizes.get(path),
      });
      const before = await currentSnapshot(name);
      await catalog.rowDelta(id(name), {
        addDataFiles: staged.filter(({ content }) => content === 0)
          .map(describe),
        addDeleteFiles: staged.filter(({ content }) => content === 2)
          .map((file) => ({ ...describe(file), content: 2,
            equalityIds: [1] })),
      });
      // The old k=9 row is older than the delete and disappears; the new
      // one shares the delete's sequence number and stays.
      erase(name, [9n]);
      models.get(name).push({ k: 9n, v: 'upserted' });
      await reconcile(name);
      const added = (await entries(name, true)).filter(({ status }) =>
        status === 1);
      assert.deepEqual(added.map(({ content }) => content).sort(), [0, 2]);
      assert.equal(new Set(added.map(({ sequence }) => sequence)).size, 1);
      assert.notEqual(await currentSnapshot(name), before);
    }
  });

  await t.test('apply deletes when compaction rewrites their data file', async () => {
    for (const version of versions) {
      const name = `rewrite_v${version}`;
      await createAccounts(name, version);
      const [big, small] = await dataFiles(name);
      // One request spanning both files, then a second on the big file.
      await catalog.deletePositions(id(name), [
        { path: big.path, position: 0n },
        { path: small.path, position: 0n },
      ]);
      await catalog.deletePositions(id(name),
        [{ path: big.path, position: 1n }]);
      erase(name, [1n, 2n, 7n]);
      await reconcile(name);
      const deletes = (await files(name)).filter(({ content }) =>
        content === 1);
      if (version === 2) {
        assert.deepEqual(deletes.map(({ format, records }) =>
          [format, records]).sort(), [['PARQUET', 1n], ['PARQUET', 2n]]);
      } else {
        // The second delete merged into the big file's existing vector.
        assert.deepEqual(deletes.map(({ format, records, referenced }) =>
          [format, records, referenced]).sort(), [
          ['PUFFIN', 1n, small.path],
          ['PUFFIN', 2n, big.path],
        ].sort());
        const replaced = (await entries(name, true)).filter(
          ({ status, content }) => status === 2 && content === 1);
        assert.equal(replaced.length, 1, 'the superseded vector is removed');
      }
      // Rewriting only the big file must apply both deletes against it.
      await catalog.compact(id(name), { paths: [big.path] });
      await reconcile(name);
      const after = await files(name);
      assert.ok(!after.some(({ path }) => path === big.path));
      assert.ok(after.some(({ path }) => path === small.path));
      await lake.execute(
        "CALL system.rewrite_data_files(table => 'ledger." + name +
          "', rewrite_all => TRUE)",
        sql,
      );
      await reconcile(name);
      assert.deepEqual((await files(name)).map(({ content }) => content),
        [0]);
      // The rewrite commit removes every file it replaced, data and delete
      // alike, and adds only data.
      const written = await entries(name, true);
      assert.deepEqual(
        written.filter(({ status }) => status === 2)
          .map(({ file_path: path }) => path).sort(),
        after.map(({ path }) => path).sort(),
      );
      assert.deepEqual(written.filter(({ status }) => status === 1)
        .map(({ content }) => content), [0]);
    }
  });

  await t.test('refuse a planned compaction after a concurrent delete', async () => {
    for (const version of versions) {
      const name = `planned_v${version}`;
      await createAccounts(name, version);
      const plan = await maintenance.planCompaction(id(name),
        { selection: { rewriteAll: true } });
      const [big] = await dataFiles(name);
      await eraser.deletePositions(id(name),
        [{ path: big.path, position: 4n }]);
      erase(name, [5n]);
      const before = await currentSnapshot(name);
      await assert.rejects(maintenance.compact(id(name), {
        expectedSnapshotId: plan.snapshotId,
        paths: plan.groups.flatMap(({ paths }) => paths),
      }), (error) => error.name === 'CommitConflictError');
      assert.equal(await currentSnapshot(name), before);
      await reconcile(name);
    }
  });

  /**
   * Starts a compaction whose output write pauses, runs `concurrent` in the
   * pause, then lets the compaction try to commit.
   */
  const racedCompaction = async (name, options, concurrent) => {
    const { hit, release } = storage.arm(dataFile);
    const outcome = maintenance.compact(id(name), options)
      .then(() => 'committed', (error) => error);
    await hit;
    await concurrent();
    release();
    return outcome;
  };

  await t.test('never resurrect rows deleted while a compaction runs', async () => {
    for (const version of versions) {
      const writers = {
        'a position delete': async (name, target) => {
          await eraser.deletePositions(id(name),
            [{ path: target.path, position: 2n }]);
          erase(name, [3n]);
        },
        'an equality delete': async (name) => {
          await eraser.deleteEqual(id(name), ['k'], [{ k: 4n }]);
          erase(name, [4n]);
        },
        'a SQL DELETE': async (name) => {
          await lake.execute(`DELETE FROM ${name} WHERE k = 6`, sql);
          erase(name, [6n]);
        },
      };
      for (const [label, write] of Object.entries(writers)) {
        for (const retries of [0, 3]) {
          const name = `race_v${version}_` +
            `${label.split(' ').at(-2).toLowerCase()}_${retries}`;
          await createAccounts(name, version);
          const [big] = await dataFiles(name);
          const outcome = await racedCompaction(name,
            { selection: { rewriteAll: true }, retries },
            () => write(name, big));
          // Whether the compaction failed validation or rebased, the
          // delete holds.
          await reconcile(name, `${name}: ${outcome}`);
          races.push(`${name}: ${outcome}`);
          if (outcome instanceof Error) {
            assert.match(outcome.message,
              /Concurrent file change|Snapshot reference changed/u);
          }
          // A clean retry compacts with the delete applied.
          await catalog.compact(id(name), { selection: { rewriteAll: true } });
          await reconcile(name);
        }
      }
    }
  });

  await t.test('rebase a compaction past a delete on a file it skipped', async () => {
    for (const version of versions) {
      const name = `skip_v${version}`;
      await createAccounts(name, version);
      const [big, small] = await dataFiles(name);
      const outcome = await racedCompaction(name,
        { paths: [big.path], retries: 3 },
        async () => {
          await eraser.deletePositions(id(name),
            [{ path: small.path, position: 1n }]);
          erase(name, [8n]);
        });
      assert.equal(outcome, 'committed');
      await reconcile(name);
      const after = await files(name);
      assert.ok(!after.some(({ path }) => path === big.path));
      assert.ok(after.some(({ content, referenced, records }) =>
        content === 1 && records === 1n &&
        (version === 2 || referenced === small.path)));
    }
  });

  await t.test('never lose a delete planned against a file compaction replaced', async () => {
    for (const version of versions) {
      const name = `stale_v${version}`;
      await createAccounts(name, version);
      const [big] = await dataFiles(name);
      // The eraser's delete-file write pauses while compaction commits.
      const pausing = await lake.connect({ fileIO: () => storage.io });
      const { hit, release } = storage.arm((location) =>
        deleteFile(location) || dataFile(location));
      const outcome = pausing.deleteWhere(id(name),
        { op: 'eq', column: 'k', value: 2n })
        .then(() => 'committed', (error) => error);
      await hit;
      await catalog.compact(id(name), { selection: { rewriteAll: true } });
      release();
      const result = await outcome;
      if (result === 'committed') {
        erase(name, [2n]);
      }
      await reconcile(name, `${name}: delete ${result}`);
      races.push(`${name}: delete ${result}`);
      // A position delete naming the replaced file must be refused
      // rather than committed as a dangling delete.
      const before = await currentSnapshot(name);
      await assert.rejects(eraser.deletePositions(id(name),
        [{ path: big.path, position: 0n }]));
      assert.equal(await currentSnapshot(name), before);
      await reconcile(name);
    }
  });

  await t.test('drop delete files left dangling by partial compactions', async () => {
    for (const version of versions) {
      const name = `dangling_v${version}`;
      await createAccounts(name, version);
      const [big, small] = await dataFiles(name);
      await catalog.deleteEqual(id(name), ['k'], [{ k: 5n }]);
      await catalog.deletePositions(id(name), [
        { path: big.path, position: 0n },
        { path: small.path, position: 2n },
      ]);
      erase(name, [1n, 5n, 9n]);
      await reconcile(name);
      await catalog.compact(id(name), { paths: [big.path] });
      await reconcile(name);
      await catalog.compact(id(name), { paths: [small.path] });
      await reconcile(name);
      const live = (await files(name)).filter(({ content }) => content !== 0);
      const before = await currentSnapshot(name);
      await catalog.removeDanglingDeletes(id(name));
      await reconcile(name);
      assert.deepEqual((await files(name)).filter(({ content }) =>
        content !== 0), [], `${name} kept delete files`);
      if (live.length) {
        assert.notEqual(await currentSnapshot(name), before);
        const removed = (await entries(name, true)).filter(
          ({ status, content }) => status === 2 && content !== 0);
        assert.deepEqual(removed.map(({ file_path: path }) => path).sort(),
          live.map(({ path }) => path).sort());
      }
    }
  });

  await t.test('Delta deletion vectors preserve CDF and visible rows through erasure and rewrite', async () => {
    const deltaPath = join(lake.directory, 'bronze', 'gdpr-erasure');
    const deltaSchema = {
      type: 'struct',
      fields: [
        { name: 'account_id', type: 'long', nullable: false, metadata: {} },
        { name: 'status', type: 'string', nullable: false, metadata: {} },
      ],
    };
    const initialRows = Array.from({ length: 12 }, (_, index) => ({
      account_id: BigInt(index + 1),
      status: 'active',
    }));
    const sortRows = (rows) => rows.sort((left, right) =>
      left.account_id < right.account_id ? -1 :
        Number(left.account_id > right.account_id));
    const delta = await createDeltaTable(deltaPath, deltaSchema, {
      changeDataFeed: true,
      deletionVectors: true,
      maxRowsPerFile: initialRows.length,
      rows: initialRows,
    });
    const [sourceFile] = delta.files();
    assert.ok(sourceFile);

    const firstErase = await delta.delete({
      where: ({ account_id: accountId }) => accountId === 2n,
    });
    const firstFile = firstErase.files().find(({ path }) =>
      path === sourceFile.path);
    assert.ok(firstFile?.deletionVector,
      'a partial erasure should retain its Parquet file behind a DV');
    const firstVector = firstFile.deletionVector;

    const secondErase = await firstErase.delete({
      where: ({ account_id: accountId }) => accountId === 9n,
    });
    const secondFile = secondErase.files().find(({ path }) =>
      path === sourceFile.path);
    assert.ok(secondFile?.deletionVector);
    assert.notDeepEqual(secondFile.deletionVector, firstVector,
      'the same data path must carry the newer logical-file identity');

    const updated = await secondErase.update({
      where: ({ account_id: accountId }) => accountId === 4n,
      values: { status: 'reviewed' },
    });
    const changes = await Array.fromAsync(updated.changes(1n, updated.version));
    assert.deepEqual(changes.filter(({ _change_type: type }) =>
      type === 'delete').map(({ _commit_version: version, account_id: id }) =>
      [version, id]), [[1n, 2n], [2n, 9n]]);
    assert.deepEqual(changes.filter(({ _change_type: type }) =>
      type.startsWith('update_')).map(({ _change_type: type, account_id: id,
        status }) => [type, id, status]).sort(([left], [right]) =>
      left.localeCompare(right)), [
      ['update_postimage', 4n, 'reviewed'],
      ['update_preimage', 4n, 'active'],
    ]);

    const expected = initialRows
      .filter(({ account_id: id }) => id !== 2n && id !== 9n)
      .map((row) => row.account_id === 4n
        ? { ...row, status: 'reviewed' } : row);
    assert.deepEqual(sortRows(await updated.read()), sortRows(expected));
    const compacted = await updated.optimize({ copyRowGroups: true });
    assert.deepEqual(sortRows(await compacted.read()), sortRows(expected));

    const mirror = 'delta_dv_projection';
    await catalog.createTable(id(mirror), schema, { formatVersion: 2 });
    await catalog.append(id(mirror), expected.map(({
      account_id: accountId,
      status,
    }) => ({ k: accountId, v: status })));
    assert.deepEqual(canonical(await read(mirror)), canonical(expected.map(
      ({ account_id: accountId, status }) => ({ k: accountId, v: status }))));
  });

  await t.test('replay every recorded snapshot without a resurrected row', async () => {
    let checked = 0;
    for (const [name, snapshots] of history) {
      for (const [snapshot, rows] of snapshots) {
        assert.deepEqual(canonical(await read(name, snapshot)), rows,
          `${name} at ${snapshot}`);
        checked += 1;
      }
    }
    assert.ok(checked > 60);
    t.diagnostic(races.join('\n'));
    lake.assertNoServerErrors();
  });
});
