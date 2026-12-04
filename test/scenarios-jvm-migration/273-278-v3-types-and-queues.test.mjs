import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeVariant, encodeVariant } from 'iceberg-typescript/variant';
import {
  collect,
  farFuture,
  head,
  metadataOf,
  startLakehouse,
} from './migration.mjs';

// Format v3 from the engineer's side: semi-structured events in VARIANT,
// row lineage as a change cursor, nanosecond clocks, geometry, the
// `unknown` type, and the oldest lakehouse trick of all: a table used as a
// work queue, with one tag per consumer as its offset.

/** Nanoseconds since the epoch for `YYYY-MM-DDThh:mm:ss.fffffffff`. */
function nanos(text) {
  const [, seconds, fraction] = /^(.*T\d\d:\d\d:\d\d)\.(\d{9})$/u.exec(text);
  return BigInt(Date.parse(`${seconds}Z`)) * 1_000_000n + BigInt(fraction);
}

/** WKB for POINT(x y), little-endian. */
function point(x, y) {
  const bytes = new Uint8Array(21);
  const view = new DataView(bytes.buffer);
  bytes[0] = 1;
  view.setUint32(1, 1, true);
  view.setFloat64(5, x, true);
  view.setFloat64(13, y, true);
  return bytes;
}

test(
  '273-278 format v3 types and a table used as a queue',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['exotic'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const v3 = "TBLPROPERTIES ('format-version'='3')";
    const status = async (query, options = {}) => {
      const response = await lake.sqlRequest(query, { ...sql, ...options });
      await response.text();
      return response.status;
    };

    await t.test(
      '273 VARIANT holds drifting JSON and fails loudly on strict reads',
      async () => {
        await lake.execute(
          `CREATE TABLE exotic.events (id INT, payload VARIANT) ${v3}`, sql,
        );
        const documents = [
          [1, '{"user":{"id":7,"tags":["a","b"]},"amount":12.5,' +
            '"big":9007199254740993}'],
          // The producer changed the type of user.id and amount.
          [2, '{"user":{"id":"seven"},"amount":"n/a"}'],
          [3, '[1,2,3]'],
          [4, '"just a string"'],
          [5, 'null'],
        ];
        await lake.execute(`INSERT INTO events VALUES ${documents.map(
          ([id, json]) => `(${id}, parse_json('${json}'))`,
        ).join(', ')}, (6, NULL)`, sql);

        assert.deepEqual(await lake.rows(
          "SELECT id, try_variant_get(payload, '$.user.id', 'int'), " +
            "try_variant_get(payload, '$.user.tags[1]', 'string'), " +
            "try_variant_get(payload, '$[2]', 'int') FROM events ORDER BY id",
          sql,
        ), [
          [1, 7, 'b', null], [2, null, null, null], [3, null, null, 3],
          [4, null, null, null], [5, null, null, null], [6, null, null, null],
        ]);
        // A strict read of a drifted value is an error, not a NULL.
        assert.equal(await status(
          "SELECT variant_get(payload, '$.user.id', 'int') FROM events " +
            'WHERE id = 2',
        ), 400);
        assert.deepEqual(await lake.rows(
          "SELECT variant_get(payload, '$.big', 'bigint'), " +
            "variant_get(payload, '$.amount', 'decimal(5,2)'), " +
            'to_json(payload) FROM events WHERE id = 1',
          sql,
        ), [[9007199254740993n, '12.50',
          '{"amount":12.5,"big":9007199254740993,' +
            '"user":{"id":7,"tags":["a","b"]}}']]);
        // JSON null is a value; SQL NULL is not.
        assert.deepEqual(await lake.rows(
          'SELECT id FROM events WHERE payload IS NULL', sql,
        ), [[6]]);
        // As in Spark, VARIANT cannot be compared or grouped.
        assert.equal(await status(
          'SELECT payload, COUNT(*) FROM events GROUP BY payload',
        ), 400);

        // The client writes and reads the same binary encoding.
        await catalog.append(table('events'), [{
          id: 7, payload: encodeVariant({ user: { id: 8 }, amount: 3.25 }),
        }]);
        assert.deepEqual(await lake.rows(
          "SELECT try_variant_get(payload, '$.user.id', 'int') FROM events " +
            'WHERE id = 7',
          sql,
        ), [[8]]);
        const [stored] = (await collect(catalog.scan(table('events'))))
          .filter(({ id }) => id === 7);
        const decoded = decodeVariant(stored.payload);
        assert.equal(Number(decoded.user.id), 8);
        assert.equal(Number(decoded.amount), 3.25);

        // VARIANT needs format v3.
        assert.ok(await status(
          'CREATE TABLE exotic.events_v2 (id INT, payload VARIANT)',
          { mode: 'execute' },
        ) >= 400);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '274 row lineage survives updates, merges, and compaction',
      async (t) => {
        await lake.execute(
          `CREATE TABLE exotic.accounts (id INT, balance INT) ${v3}`, sql,
        );
        await lake.execute(
          'INSERT INTO accounts VALUES (1, 100), (2, 200), (3, 300)', sql,
        );
        await lake.execute(
          'CREATE TABLE exotic.account_updates (id INT, balance INT)', sql,
        );
        await lake.execute(
          'INSERT INTO account_updates VALUES (3, 350), (4, 400)', sql,
        );
        const id = table('accounts');
        const lineage = async () => (await collect(catalog.scan(id, {
          columns: ['id', 'balance', '_row_id',
            '_last_updated_sequence_number'],
        }))).sort((left, right) => left.id - right.id).map((row) => [
          row.id, row.balance, row._row_id,
          row._last_updated_sequence_number,
        ]);
        assert.deepEqual(await lineage(), [
          [1, 100, 0n, 1n], [2, 200, 1n, 1n], [3, 300, 2n, 1n],
        ]);
        await lake.execute('UPDATE accounts SET balance = 250 WHERE id = 2',
          sql);
        await lake.execute(
          'MERGE INTO accounts t USING account_updates s ON t.id = s.id ' +
            'WHEN MATCHED THEN UPDATE SET balance = s.balance ' +
            'WHEN NOT MATCHED THEN INSERT *',
          sql,
        );
        const after = await lineage();
        // Updated rows keep their IDs and take the commit's sequence number.
        assert.deepEqual(after.slice(0, 3), [
          [1, 100, 0n, 1n], [2, 250, 1n, 2n], [3, 350, 2n, 3n],
        ]);
        const [, , newId, newSequence] = after[3];
        assert.ok(newId >= 3n, `new row reused row ID ${newId}`);
        assert.equal(newSequence, 3n);

        // Compaction moves rows, not their lineage.
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'exotic.accounts', " +
            'rewrite_all => TRUE)',
          sql,
        );
        assert.deepEqual(await lineage(), after);
        // An incremental consumer that saw sequence 1 picks up 2, 3, and 4.
        assert.deepEqual(
          after.filter(([, , , sequence]) => sequence > 1n)
            .map(([key]) => key),
          [2, 3, 4],
        );
        lake.assertNoServerErrors();

        await t.test(
          '274b SQL reads _row_id and _last_updated_sequence_number',
          async () => {
            assert.deepEqual(await lake.rows(
              'SELECT id, _row_id, _last_updated_sequence_number ' +
                'FROM accounts ORDER BY id',
              sql,
            ), after.map(([key, , rowId, sequence]) =>
              [key, rowId, sequence]));
          },
        );
      },
    );

    await t.test(
      '275 nanosecond timestamps keep every digit end to end',
      async () => {
        const id = table('ticks');
        await catalog.createTable(id, {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', required: true, type: 'int' },
            { id: 2, name: 'at', required: false, type: 'timestamp_ns' },
          ],
        }, { formatVersion: 3 });
        const values = [
          [1, '2026-01-02T03:04:05.123456789'],
          [2, '2026-01-02T03:04:05.123456788'],
          [3, '1969-12-31T23:59:59.999999999'],
          [4, '1677-09-21T00:12:43.145224192'],
          [5, '2262-04-11T23:47:16.854775807'],
          [6, '1970-01-01T00:00:00.000000001'],
        ];
        await catalog.append(id, values.map(([key, at]) => ({ id: key, at })));
        // One nanosecond past the int64 range.
        await assert.rejects(catalog.append(id,
          [{ id: 7, at: '2262-04-11T23:47:16.854775808' }]));
        const scanned = (await collect(catalog.scan(id)))
          .sort((left, right) => left.id - right.id);
        assert.deepEqual(scanned.map(({ at }) => at),
          values.map(([, at]) => nanos(at)));

        // SQL orders and distinguishes values one nanosecond apart.
        assert.deepEqual(
          await lake.rows('SELECT id FROM ticks ORDER BY at', sql),
          [[4], [3], [6], [2], [1], [5]],
        );
        assert.deepEqual(
          await lake.rows('SELECT COUNT(DISTINCT at) FROM ticks', sql),
          [[6n]],
        );
        assert.deepEqual(await lake.rows(
          'SELECT id FROM ticks WHERE ' +
            "at > TIMESTAMP '2026-01-02 03:04:05.123456788'",
          sql,
        ), [[1], [5]]);
        // Spark has no nanosecond type to declare in DDL.
        assert.ok(await status(
          'CREATE TABLE exotic.ticks_sql (at TIMESTAMP_NS) ' + v3,
          { mode: 'execute' },
        ) >= 400);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '276 geometry stays WKB and prunes files by bounding box',
      async () => {
        const id = table('places');
        const schema = {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', required: true, type: 'int' },
            { id: 2, name: 'shape', required: false, type: 'geometry' },
            { id: 3, name: 'area', required: false, type: 'geography' },
          ],
        };
        await assert.rejects(catalog.createTable(table('places_v2'), schema,
          { formatVersion: 2 }));
        await catalog.createTable(id, schema, { formatVersion: 3 });
        // Two appends, two files, far apart.
        await catalog.append(id, [{ id: 1, shape: point(10, 20),
          area: point(10.75, 59.91) }]);
        await catalog.append(id, [{ id: 2, shape: point(100, 100),
          area: point(-74, 40.7) }]);
        await catalog.append(id, [{ id: 3, shape: null, area: null }]);

        const rows = (await collect(catalog.scan(id)))
          .sort((left, right) => left.id - right.id);
        assert.ok(Buffer.from(rows[0].shape)
          .equals(Buffer.from(point(10, 20))));
        assert.ok(Buffer.from(rows[1].area).equals(
          Buffer.from(point(-74, 40.7))));
        const [[viaSql]] = await lake.rows(
          'SELECT shape FROM places WHERE id = 1', sql,
        );
        assert.equal(viaSql.$type, 'binary');
        assert.ok(Buffer.from(viaSql.base64, 'base64')
          .equals(Buffer.from(point(10, 20))));
        assert.deepEqual(await lake.rows(
          'SELECT id FROM places WHERE shape IS NULL', sql,
        ), [[3]]);

        const near = await collect(catalog.scan(id, {
          where: {
            op: 'bbox-intersects', column: 'shape',
            bounds: { xmin: 0, xmax: 20, ymin: 0, ymax: 30 },
          },
        }));
        assert.deepEqual(near.map((row) => row.id), [1]);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '277 unknown columns stay null until promoted',
      async () => {
        const id = table('signups');
        const schema = (required) => ({
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', required: true, type: 'int' },
            { id: 2, name: 'referrer', required, type: 'unknown' },
          ],
        });
        await assert.rejects(catalog.createTable(table('signups_required'),
          schema(true), { formatVersion: 3 }));
        await assert.rejects(catalog.createTable(table('signups_v2'),
          schema(false), { formatVersion: 2 }));
        await catalog.createTable(id, schema(false), { formatVersion: 3 });
        await catalog.append(id, [{ id: 1, referrer: null }, { id: 2 }]);
        await assert.rejects(catalog.append(id, [{ id: 3, referrer: 'x' }]));
        assert.deepEqual(
          await lake.rows('SELECT id, referrer FROM signups ORDER BY id', sql),
          [[1, null], [2, null]],
        );
        // v3 lets unknown become any type once the producer knows it.
        await lake.execute(
          'ALTER TABLE signups ALTER COLUMN referrer TYPE STRING', sql,
        );
        await lake.execute("INSERT INTO signups VALUES (3, 'newsletter')",
          sql);
        assert.deepEqual(
          await lake.rows('SELECT id, referrer FROM signups ORDER BY id', sql),
          [[1, null], [2, null], [3, 'newsletter']],
        );
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '278 a table as a work queue with one tag per consumer',
      async () => {
        await lake.execute(
          'CREATE TABLE exotic.jobs (job_id BIGINT, kind STRING)', sql,
        );
        const id = table('jobs');
        let next = 0;
        const produce = (count) => lake.execute(
          `INSERT INTO jobs VALUES ${Array.from({ length: count }, () => {
            next += 1;
            return `(${next}, 'resize')`;
          }).join(', ')}`,
          sql,
        );
        await produce(1);
        await lake.execute('ALTER TABLE jobs CREATE TAG cursor_a', sql);
        await lake.execute('ALTER TABLE jobs CREATE TAG cursor_b', sql);
        const processed = { cursor_a: [], cursor_b: [] };
        // Read everything appended after the cursor, then move the cursor
        // with a compare-and-set on the tag.
        const consume = async (cursor, observe = async () => {}) => {
          const metadata = await metadataOf(catalog, id);
          const from = metadata.refs[cursor]['snapshot-id'];
          const to = metadata['current-snapshot-id'];
          const jobs = (await lake.rows(
            'SELECT job_id FROM TABLE_APPENDS(jobs, $1, $2) ORDER BY job_id',
            { ...sql, parameters: [from, to] },
          )).map(([job]) => Number(job));
          await observe();
          const response = await lake.rest('POST',
            '/v1/namespaces/exotic/tables/jobs', {
              requirements: [{
                type: 'assert-ref-snapshot-id', ref: cursor,
                'snapshot-id': from,
              }],
              updates: [{
                action: 'set-snapshot-ref', 'ref-name': cursor, type: 'tag',
                'snapshot-id': to,
              }],
            });
          if (response.status === 409) {
            return false;
          }
          assert.equal(response.status, 200);
          processed[cursor].push(...jobs);
          return true;
        };

        await produce(3);
        assert.equal(await consume('cursor_a'), true);
        // Compaction is not new work for anyone.
        await lake.execute(
          "CALL system.rewrite_data_files(table => 'exotic.jobs', " +
            'rewrite_all => TRUE)',
          sql,
        );
        await produce(3);
        await consume('cursor_a');
        await consume('cursor_b');
        assert.deepEqual(processed.cursor_a, [2, 3, 4, 5, 6, 7]);
        assert.deepEqual(processed.cursor_b, [2, 3, 4, 5, 6, 7]);

        // Two workers of one consumer race: exactly one claims the batch.
        await produce(2);
        let waiting = 0;
        let release;
        const bothRead = new Promise((resolve) => {
          release = resolve;
        });
        const barrier = async () => {
          waiting += 1;
          if (waiting === 2) {
            release();
          }
          await bothRead;
        };
        const claims = await Promise.all([
          consume('cursor_a', barrier), consume('cursor_a', barrier),
        ]);
        assert.deepEqual(claims.sort(), [false, true]);
        assert.deepEqual(processed.cursor_a, [2, 3, 4, 5, 6, 7, 8, 9]);

        // Expiry keeps a lagging consumer's tagged snapshot, but not the
        // appends between it and the head. The read must fail, not skip.
        await produce(2);
        await produce(2);
        const lagging = (await metadataOf(catalog, id)).refs.cursor_b[
          'snapshot-id'];
        await lake.execute(
          "CALL system.expire_snapshots(table => 'exotic.jobs', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        const { status: failed } = await lake.sqlFailure(
          'SELECT job_id FROM TABLE_APPENDS(jobs, $1, $2)',
          { ...sql, parameters: [lagging, await head(catalog, id)] },
        );
        assert.ok(failed >= 400 && failed < 500, `answered ${failed}`);
        assert.equal((await metadataOf(catalog, id)).refs.cursor_b[
          'snapshot-id'], lagging);
        lake.assertNoServerErrors();
      },
    );
  },
);
