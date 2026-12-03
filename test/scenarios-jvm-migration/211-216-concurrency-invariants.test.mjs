import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Topic,
  bronzeSchema,
  icebergSink,
  metadataOf,
  pointer,
  startLakehouse,
  withEnvelope,
} from './migration.mjs';

/** Runs a SQL statement, retrying optimistic-concurrency conflicts. */
async function withRetries(lake, statement, options, attempts = 40) {
  for (let attempt = 1; attempt <= attempts; attempt += 1) {
    const response = await lake.sqlRequest(statement,
      { ...options, mode: 'execute' });
    const body = await response.json();
    if (response.status === 200) {
      return attempt;
    }
    assert.equal(response.status, 409,
      `${statement}: ${JSON.stringify(body)}`);
  }
  throw new Error(`gave up after ${attempts} conflicts: ${statement}`);
}

const modes = ['copy-on-write', 'merge-on-read'];
const plain = (value) => JSON.stringify(value, (key, item) =>
  typeof item === 'bigint' ? `${item}` : item);
const modeProperties = (mode) => "TBLPROPERTIES ('format-version'='2', " +
  `'write.delete.mode'='${mode}', 'write.update.mode'='${mode}', ` +
  `'write.merge.mode'='${mode}')`;

test(
  '211-216 concurrency invariants that optimistic commits must keep',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['race'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);

    await t.test(
      '211 eight read-modify-write counters lose no update',
      async () => {
        for (const mode of modes) {
          const name = `counters_${mode === 'copy-on-write' ? 'cow' : 'mor'}`;
          await lake.execute(
            `CREATE TABLE race.${name} (k INT, n INT) ${modeProperties(mode)}`,
            sql,
          );
          await lake.execute(
            `INSERT INTO ${name} VALUES (1, 0), (2, 0), (3, 100)`, sql,
          );
          const statements = Array.from({ length: 8 }, (_, index) =>
            index % 2 === 0
              ? `UPDATE ${name} SET n = n + 1 WHERE k = 1`
              : `MERGE INTO ${name} t USING (SELECT 2 AS k) s ` +
                'ON t.k = s.k WHEN MATCHED THEN UPDATE SET n = t.n + 1');
          await Promise.all(statements.map((statement) =>
            withRetries(lake, statement, sql)));
          assert.deepEqual(
            await lake.rows(`SELECT k, n FROM ${name} ORDER BY k`, sql),
            [[1, 4], [2, 4], [3, 100]],
            `${mode} lost an update`,
          );
        }
      },
    );

    await t.test(
      '212 rows moving between partitions race a delete of the target',
      async () => {
        for (const mode of modes) {
          for (let round = 0; round < 3; round += 1) {
            const name = `moves_${mode === 'copy-on-write' ? 'cow' : 'mor'}_${
              round}`;
            await lake.execute(
              `CREATE TABLE race.${name} (id INT, region STRING) ` +
                `PARTITIONED BY (region) ${modeProperties(mode)}`,
              sql,
            );
            const values = Array.from({ length: 20 }, (_, index) =>
              `(${index + 1}, 'eu')`);
            await lake.execute(
              `INSERT INTO ${name} VALUES ${values.join(', ')}`, sql,
            );
            await Promise.all([
              withRetries(lake,
                `UPDATE ${name} SET region = 'us' WHERE id <= 10`, sql),
              withRetries(lake, `DELETE FROM ${name} WHERE region = 'us'`,
                sql),
            ]);
            const rows = await lake.rows(
              `SELECT region, COUNT(*), COUNT(DISTINCT id), MIN(id), MAX(id) ` +
                `FROM ${name} GROUP BY region ORDER BY region`,
              sql,
            );
            // Update-then-delete leaves 11-20 in eu; delete-then-update
            // also keeps 1-10, now in us. Nothing else is serializable.
            const updateFirst = [['eu', 10n, 10n, 11, 20]];
            const deleteFirst = [['eu', 10n, 10n, 11, 20],
              ['us', 10n, 10n, 1, 10]];
            assert.ok(
              [updateFirst, deleteFirst].some((outcome) =>
                plain(outcome) === plain(rows)),
              `${mode} round ${round}: ${plain(rows)}`,
            );
          }
        }
      },
    );

    await t.test(
      '213 an in-place dedupe MERGE races the sink appending duplicates',
      async () => {
        const id = table('events_bronze');
        await catalog.createTable(id, bronzeSchema([
          { name: 'event_id', required: true, type: 'int' },
          { name: 'seq', required: true, type: 'long' },
        ]), { formatVersion: 2 });
        const topic = new Topic('events', 'events-1', 3);
        const map = withEnvelope((record) => ({
          event_id: record.value.event, seq: BigInt(record.value.seq),
        }));
        const sink = () => icebergSink(catalog, id, topic.source(), map).sink;
        let seq = 0;
        const burst = (count) => topic.burst(count, (index) => ({
          event: index % 7, seq: (seq += 1),
        }));
        await sink().processBatch(burst(21));
        // Keep only the newest version of each event, in place.
        const dedupe = 'MERGE INTO events_bronze t USING (SELECT event_id, ' +
          'MAX(seq) AS top FROM events_bronze GROUP BY event_id) s ' +
          'ON t.event_id = s.event_id ' +
          'WHEN MATCHED AND t.seq < s.top THEN DELETE';
        for (let round = 0; round < 3; round += 1) {
          await Promise.all([
            sink().processBatch(burst(14)),
            withRetries(lake, dedupe, sql),
          ]);
        }
        await withRetries(lake, dedupe, sql);
        const newest = new Map();
        for (const { value } of topic.log) {
          newest.set(value.event, Math.max(newest.get(value.event) ?? 0,
            value.seq));
        }
        assert.deepEqual(
          await lake.rows(
            'SELECT event_id, seq FROM events_bronze ORDER BY event_id', sql,
          ),
          [...newest].sort(([left], [right]) => left - right)
            .map(([event, top]) => [event, BigInt(top)]),
        );
        const replay = await sink().processBatch(topic.log);
        assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
      },
    );

    await t.test(
      '214 a register overwrite races a writer; history never mixes',
      async () => {
        const id = table('ledger');
        await lake.execute('CREATE TABLE race.ledger (id BIGINT)', sql);
        await lake.execute('INSERT INTO ledger VALUES (1), (2)', sql);
        const older = await pointer(catalog, id);
        const olderHead = (await metadataOf(catalog, id))
          ['current-snapshot-id'];
        await lake.execute('INSERT INTO ledger VALUES (3)', sql);
        const newerHead = (await metadataOf(catalog, id))
          ['current-snapshot-id'];
        const [overwrite] = await Promise.all([
          lake.rest('POST', '/v1/namespaces/race/register', {
            name: 'ledger', 'metadata-location': older, overwrite: true,
          }),
          catalog.append(id, [{ id: 100n }, { id: 101n }]),
        ]);
        assert.equal(overwrite.status, 200);
        const ids = (await lake.rows('SELECT id FROM ledger ORDER BY id',
          sql)).map(([value]) => value);
        // Overwrite first: the append lands on the older history.
        // Append first: the overwrite discards it with entry 3.
        assert.ok([[1n, 2n, 100n, 101n], [1n, 2n]]
          .some((outcome) => plain(outcome) === plain(ids)), plain(ids));
        // Whatever won, main descends from the older head and never from
        // the discarded one.
        const metadata = await metadataOf(catalog, id);
        const byId = new Map(metadata.snapshots.map((snapshot) =>
          [snapshot['snapshot-id'], snapshot]));
        const ancestry = [];
        for (let current = byId.get(metadata['current-snapshot-id']);
          current; current = byId.get(current['parent-snapshot-id'])) {
          ancestry.push(current['snapshot-id']);
        }
        assert.ok(ancestry.includes(olderHead));
        assert.equal(ancestry.includes(newerHead), false);
        // A Java writer that still holds the newer head must be refused.
        const stale = await lake.rest(
          'POST', '/v1/namespaces/race/tables/ledger', {
            requirements: [{
              type: 'assert-ref-snapshot-id', ref: 'main',
              'snapshot-id': newerHead,
            }],
            updates: [{ action: 'set-properties', updates: { stale: 'yes' } }],
          },
        );
        assert.equal(stale.status, 409);
        assert.equal((await metadataOf(catalog, id)).properties.stale,
          undefined);
      },
    );

    await t.test(
      '215 racing ref creation: one branch, one tag, idempotent IF NOT EXISTS',
      async () => {
        const id = table('orders');
        await lake.execute('CREATE TABLE race.orders (id INT)', sql);
        await lake.execute('INSERT INTO orders VALUES (1)', sql);
        const tagged = (await metadataOf(catalog, id))['current-snapshot-id'];
        const results = await Promise.all(Array.from({ length: 6 }, () =>
          lake.sqlRequest('ALTER TABLE orders CREATE BRANCH audit',
            { ...sql, mode: 'execute' })
            .then(async (response) => {
              await response.text();
              return response.status;
            })));
        assert.equal(results.filter((status) => status === 200).length, 1,
          String(results));
        for (const status of results) {
          assert.ok(status === 200 || (status >= 400 && status < 500),
            String(results));
        }
        // Commits keep landing while every client asks for the same tag.
        await Promise.all([
          ...Array.from({ length: 6 }, () => withRetries(lake,
            `ALTER TABLE orders CREATE TAG IF NOT EXISTS eod AS OF VERSION ${
              tagged}`,
            sql)),
          withRetries(lake, 'INSERT INTO orders VALUES (2)', sql),
          withRetries(lake, 'INSERT INTO orders VALUES (3)', sql),
        ]);
        const refs = (await metadataOf(catalog, id)).refs;
        assert.deepEqual(Object.keys(refs).sort(), ['audit', 'eod', 'main']);
        assert.equal(refs.eod['snapshot-id'], tagged);
        assert.deepEqual(
          await lake.rows("SELECT COUNT(*) FROM orders VERSION AS OF 'eod'",
            sql),
          [[1n]],
        );
      },
    );

    await t.test(
      '216 racing fast-forwards never move main backwards or sideways',
      async () => {
        const id = table('catalog_items');
        await lake.execute('CREATE TABLE race.catalog_items (id INT)', sql);
        await lake.execute('INSERT INTO catalog_items VALUES (0)', sql);
        for (const branch of ['team_a', 'team_b']) {
          await lake.execute(
            `ALTER TABLE catalog_items CREATE BRANCH ${branch}`, sql,
          );
        }
        await Promise.all([
          withRetries(lake,
            'INSERT INTO race.catalog_items.branch_team_a VALUES (1)', sql),
          withRetries(lake,
            'INSERT INTO race.catalog_items.branch_team_b VALUES (2)', sql),
        ]);
        const results = await Promise.all(['team_a', 'team_b'].map((branch) =>
          lake.sqlRequest(
            `CALL system.fast_forward('race.catalog_items', 'main', ` +
              `'${branch}')`,
            { ...sql, mode: 'execute' },
          ).then(async (response) => {
            await response.text();
            return response.status;
          })));
        // The branches diverged: whichever lands second is no descendant.
        assert.deepEqual(results.filter((status) => status === 200).length, 1,
          String(results));
        const ids = (await lake.rows('SELECT id FROM catalog_items ORDER BY id',
          sql)).map(([value]) => value);
        assert.ok(JSON.stringify(ids) === '[0,1]' ||
          JSON.stringify(ids) === '[0,2]', String(ids));
        const refs = (await metadataOf(catalog, id)).refs;
        const winner = ids[1] === 1 ? 'team_a' : 'team_b';
        assert.equal(refs.main['snapshot-id'], refs[winner]['snapshot-id']);
      },
    );
  },
);
