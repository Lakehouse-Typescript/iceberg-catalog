// Reference port of test/scenarios/15-compaction-vs-delete-conflicts on
// Apache Polaris + Apache Spark 4 + Iceberg Java (through the Spark shim).
//
// What differs from the TypeScript-trio scenario:
// - The compactor is Iceberg Java: `CALL system.rewrite_data_files` (all
//   files, or one file chosen through a `where` filter on its key range)
//   instead of the TypeScript client's compact()/planCompaction().
// - Races are placed with a pass-through proxy in front of Polaris that
//   holds Spark's table commit (after the rewrite planned, read, and wrote
//   its files) until the concurrent writer has committed. Iceberg Java then
//   gets a 409, refreshes, and either passes or fails its conflict
//   validation. Retries are the `commit.retry.num-retries` table property.
// - Position deletes are written by Spark merge-on-read DELETEs (file-scoped
//   position deletes on v2, deletion vectors on v3). Equality deletes,
//   branch staging, and the staged row delta still come from the
//   TypeScript client, the only writer here that can produce them; Spark
//   reads every result, so Iceberg Java's sequence-number rules are what
//   is checked. Setup (two appends: keys 1-6 and 7-9) also uses the client.
// - The delete planned against a file compaction replaced is a Spark
//   DELETE held at its commit while Spark compacts. The follow-up "a
//   position delete naming the replaced file is refused" needs a writer
//   that names a data file path, which Spark SQL cannot; it is skipped.
// - Dangling deletes are removed with rewrite_data_files'
//   remove-dangling-deletes option instead of removeDanglingDeletes().
// - The entries metadata table returns data_file as a struct.
// Original description follows.
//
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
// and v3 (deletion vectors) and places each commit exactly inside the
// other's window. Every snapshot is later re-read against the model.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import test from 'node:test';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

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
// Messages of Iceberg Java's rewrite conflict validation and of a 409 that
// was not retried.
const conflictMessage = new RegExp('found new (position|equality) delete|' +
  'Cannot commit|CommitFailed|Requirement failed|has changed', 'iu');

const canonical = (rows) => rows
  .map(({ k, v }) => `${k}:${v}`)
  .sort();

/**
 * A pass-through proxy in front of Polaris for Spark's REST catalog client.
 * `hold(matches)` makes the next matching POST (a table commit) wait until
 * released, so another writer can commit inside Spark's commit window.
 */
async function commitGate(t, upstream) {
  let armed;
  const log = [];
  const proxy = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) {
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    const path = request.url.split('?')[0];
    const pause = armed;
    if (pause && request.method === 'POST' && pause.matches(path)) {
      armed = undefined;
      pause.reached();
      await pause.released;
    }
    const headers = { ...request.headers };
    delete headers.host;
    delete headers['content-length'];
    const answer = await fetch(`${upstream}${request.url}`, {
      method: request.method,
      headers,
      ...(body.length > 0 && { body }),
    });
    const payload = Buffer.from(await answer.arrayBuffer());
    if (request.method === 'POST' && !path.endsWith('/metrics')) {
      log.push(`${path.split('/').at(-1)} ${answer.status}`);
    }
    const forwarded = {};
    answer.headers.forEach((value, name) => {
      if (!['content-encoding', 'content-length', 'transfer-encoding']
        .includes(name)) {
        forwarded[name] = value;
      }
    });
    response.writeHead(answer.status, forwarded);
    response.end(payload);
  });
  await new Promise((resolve) => proxy.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => {
    proxy.closeAllConnections();
    proxy.close(resolve);
  }));
  const { port } = proxy.address();
  return {
    uri: `http://127.0.0.1:${port}/api/catalog`,
    log,
    hold(matches) {
      let reached;
      let release;
      const hit = new Promise((resolve) => {
        reached = resolve;
      });
      armed = {
        matches,
        reached,
        released: new Promise((resolve) => {
          release = resolve;
        }),
      };
      return { hit, release };
    },
  };
}

test('15 reference: compaction never resurrects rows deleted around it', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const eraser = await lake.connect();
  const gate = await commitGate(t, lake.base);
  const models = new Map();
  const history = new Map();
  // How each race ended, reported as a diagnostic at the end.
  const races = [];

  const id = (name) => ({ namespace: ['ledger'], name });
  const meta = (name, table) => `ledger.${name}.${table}`;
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
      `referenced_data_file FROM ${meta(name, 'files')}` +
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
      'SELECT status, snapshot_id, sequence_number, data_file FROM ' +
        meta(name, 'entries'),
      sql,
    )).map(([status, snapshot, sequence, file]) => ({
      status,
      snapshot,
      sequence,
      ...file.fields,
      equality_ids: file.fields.equality_ids?.elements ?? null,
    })).filter(({ snapshot }) => !latest || snapshot === head);
  };

  /** Creates a merge-on-read table holding two data files. */
  const createAccounts = async (name, formatVersion, properties = {}) => {
    await catalog.createTable(id(name), schema, {
      formatVersion,
      properties: { ...mergeOnRead, ...properties },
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

  /** A merge-on-read SQL DELETE of the given keys. */
  const sqlDelete = async (name, keys) => {
    await lake.execute(
      `DELETE FROM ${name} WHERE k IN (${keys.join(', ')})`, sql);
    erase(name, keys);
  };

  /** Spark compaction; `where` limits it to files that may match. */
  const compactStatement = (name, where) =>
    "CALL system.rewrite_data_files(table => 'ledger." + name + "', " +
      (where ? `where => '${where}', ` : '') +
      "options => map('rewrite-all', 'true'))";

  const compact = (name, where) =>
    lake.execute(compactStatement(name, where), sql);

  /**
   * Runs `statement` on Spark through the proxy, holds its commit to
   * `name`, runs `concurrent` in the pause, then lets the commit go on.
   * Returns 'committed' or an Error carrying Spark's message.
   */
  const heldStatement = async (name, statement, concurrent) => {
    const { hit, release } = gate.hold((path) =>
      path.endsWith(`/namespaces/ledger/tables/${name}`));
    const running = lake.sqlRequest(statement, {
      ...sql,
      mode: 'execute',
      catalogConf: { uri: gate.uri },
    }).then(async (response) => ({
      status: response.status,
      body: await response.json(),
    }));
    const first = await Promise.race([hit.then(() => 'held'), running]);
    assert.equal(first, 'held',
      `${statement} never reached its commit: ${JSON.stringify(first)}`);
    await concurrent();
    release();
    const { status, body } = await running;
    return status === 200
      ? 'committed'
      : new Error(`${status} ${body.error?.icebergMessage ??
        body.error?.message}`);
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
        content === 0 && records === 1n);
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
        `SELECT file_path, file_size_in_bytes FROM ${meta(name, 'files')} ` +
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
      // One DELETE spanning both files, then a second on the big file.
      await sqlDelete(name, [1n, 7n]);
      await sqlDelete(name, [2n]);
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
      await compact(name, 'k <= 6');
      await reconcile(name);
      const after = await files(name);
      assert.ok(!after.some(({ path }) => path === big.path));
      assert.ok(after.some(({ path }) => path === small.path));
      await compact(name);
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
      let before;
      const outcome = await heldStatement(name, compactStatement(name),
        async () => {
          await sqlDelete(name, [5n]);
          before = await currentSnapshot(name);
        });
      races.push(`${name}: ${outcome}`);
      assert.ok(outcome instanceof Error, `${name} compaction committed`);
      assert.match(outcome.message, conflictMessage);
      assert.equal(await currentSnapshot(name), before);
      await reconcile(name);
    }
  });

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
        'a SQL DELETE': (name) => sqlDelete(name, [6n]),
      };
      for (const [label, write] of Object.entries(writers)) {
        for (const retries of [0, 3]) {
          const name = `race_v${version}_` +
            `${label.split(' ').at(-2).toLowerCase()}_${retries}`;
          await createAccounts(name, version,
            { 'commit.retry.num-retries': String(retries) });
          const [big] = await dataFiles(name);
          const outcome = await heldStatement(name, compactStatement(name),
            () => write(name, big));
          // Whether the compaction failed validation or rebased, the
          // delete holds.
          await reconcile(name, `${name}: ${outcome}`);
          races.push(`${name}: ${outcome}`);
          if (outcome instanceof Error) {
            assert.match(outcome.message, conflictMessage);
          }
          // A clean retry compacts with the delete applied.
          await compact(name);
          await reconcile(name);
        }
      }
    }
  });

  await t.test('rebase a compaction past a delete on a file it skipped', async () => {
    for (const version of versions) {
      const name = `skip_v${version}`;
      await createAccounts(name, version,
        { 'commit.retry.num-retries': '3' });
      const [big, small] = await dataFiles(name);
      const outcome = await heldStatement(name,
        compactStatement(name, 'k <= 6'),
        () => sqlDelete(name, [8n]));
      races.push(`${name}: ${outcome}`);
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
      // The DELETE's commit waits while compaction commits.
      const result = await heldStatement(name,
        `DELETE FROM ${name} WHERE k = 2`,
        () => compact(name));
      if (result === 'committed') {
        erase(name, [2n]);
      }
      await reconcile(name, `${name}: delete ${result}`);
      races.push(`${name}: delete ${result}`);
    }
  });

  await t.test('refuse a position delete naming a file compaction replaced', {
    skip: 'HARNESS: no Java-trio writer can name a data file path in a ' +
      'position delete (Spark SQL derives positions from its own scan), ' +
      'and Polaris only checks commit requirements, so the refusal would ' +
      'be the iceberg-typescript client\'s own validation',
  }, () => {});

  await t.test('drop delete files left dangling by partial compactions', async () => {
    for (const version of versions) {
      const name = `dangling_v${version}`;
      await createAccounts(name, version);
      await catalog.deleteEqual(id(name), ['k'], [{ k: 5n }]);
      await sqlDelete(name, [1n, 9n]);
      erase(name, [5n]);
      await reconcile(name);
      await compact(name, 'k <= 6');
      await reconcile(name);
      await compact(name, 'k >= 7');
      await reconcile(name);
      const live = (await files(name)).filter(({ content }) => content !== 0);
      const before = await currentSnapshot(name);
      // A filter that selects no data file: only the dangling-delete pass
      // has work to do.
      await lake.execute(
        "CALL system.rewrite_data_files(table => 'ledger." + name + "', " +
          "where => 'k < 0', options => map('remove-dangling-deletes', " +
          "'true'))",
        sql,
      );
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

  await t.test('replay every recorded snapshot without a resurrected row', async () => {
    let checked = 0;
    for (const [name, snapshots] of history) {
      for (const [snapshot, rows] of snapshots) {
        assert.deepEqual(canonical(await read(name, snapshot)), rows,
          `${name} at ${snapshot}`);
        checked += 1;
      }
    }
    assert.ok(checked > 60, `${checked} snapshots checked`);
    t.diagnostic(races.join('\n'));
    t.diagnostic(`commits seen by the proxy: ${gate.log.join(', ')}`);
    lake.assertNoServerErrors();
  });
});
