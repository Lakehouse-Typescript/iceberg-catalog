import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { crc32 } from 'node:zlib';
import {
  farFuture,
  head,
  seededRandom,
  startLakehouse,
} from './migration.mjs';

// Recipes data engineers copy from blog posts and Stack Overflow: the SCD2
// "NULL merge key" union, point-in-time feature joins, gaps-and-islands
// sessionization, statements that read the table they write, change feeds
// after copy-on-write, and hash-based surrogate keys.
const md5 = (text) => createHash('md5').update(text).digest('hex');
const sha256 = (text) => createHash('sha256').update(text).digest('hex');

test(
  '267-272 SQL recipes copied from blog posts',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['recipes'];
    const sql = { namespace };
    const table = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);

    await t.test(
      '267 SCD2 with the NULL merge-key union misses NULL transitions',
      async () => {
        await lake.execute(
          'CREATE TABLE recipes.dim_customer (customer_id BIGINT, ' +
            'address STRING, is_current BOOLEAN, effective_date DATE, ' +
            'end_date DATE)',
          sql,
        );
        const day = async (name, rows) => {
          await lake.execute(
            `CREATE TABLE recipes.${name} (customer_id BIGINT, ` +
              'address STRING, effective_date DATE)',
            sql,
          );
          await lake.execute(`INSERT INTO ${name} VALUES ${rows.map(
            ([id, address, date]) => `(${id}, ${address === null
              ? 'NULL' : `'${address}'`}, DATE '${date}')`,
          ).join(', ')}`, sql);
        };
        const changed = {
          classic: (left, right) => `${left}.address <> ${right}.address`,
          nullSafe: (left, right) =>
            `NOT (${left}.address <=> ${right}.address)`,
        };
        // The well-known recipe: changed rows appear twice in the source,
        // once to close the current version and once, with a NULL key that
        // never matches, to insert the new one.
        const scd2 = (source, differs) => lake.execute(
          'MERGE INTO dim_customer t USING (' +
            'SELECT s.customer_id AS merge_key, s.customer_id, s.address, ' +
            `s.effective_date FROM ${source} s ` +
            'UNION ALL ' +
            'SELECT CAST(NULL AS BIGINT) AS merge_key, s.customer_id, ' +
            `s.address, s.effective_date FROM ${source} s ` +
            'JOIN dim_customer d ON s.customer_id = d.customer_id ' +
            `WHERE d.is_current AND ${differs('d', 's')}` +
            ') u ON t.customer_id = u.merge_key ' +
            `WHEN MATCHED AND t.is_current AND ${differs('t', 'u')} THEN ` +
            'UPDATE SET is_current = FALSE, end_date = u.effective_date ' +
            'WHEN NOT MATCHED THEN INSERT (customer_id, address, ' +
            'is_current, effective_date, end_date) VALUES (u.customer_id, ' +
            'u.address, TRUE, u.effective_date, NULL)',
          sql,
        );
        const dimension = () => lake.rows(
          'SELECT customer_id, address, is_current, ' +
            'CAST(effective_date AS STRING), CAST(end_date AS STRING) ' +
            'FROM dim_customer ORDER BY customer_id, effective_date',
          sql,
        );

        await day('day_1', [[1, 'Oslo', '2026-01-01'],
          [2, 'Rome', '2026-01-01'], [3, null, '2026-01-01']]);
        await scd2('day_1', changed.classic);
        await day('day_2', [[1, 'Bergen', '2026-02-01'],
          [2, 'Rome', '2026-02-01'], [4, 'Lima', '2026-02-01']]);
        await scd2('day_2', changed.classic);
        const afterDayTwo = [
          [1n, 'Oslo', false, '2026-01-01', '2026-02-01'],
          [1n, 'Bergen', true, '2026-02-01', null],
          [2n, 'Rome', true, '2026-01-01', null],
          [3n, null, true, '2026-01-01', null],
          [4n, 'Lima', true, '2026-02-01', null],
        ];
        assert.deepEqual(await dimension(), afterDayTwo);

        // A missing address arrives, and an address is cleared. `<>` is
        // NULL for both, so the classic recipe silently drops them.
        await day('day_3', [[3, 'Paris', '2026-03-01'],
          [2, null, '2026-03-01']]);
        await scd2('day_3', changed.classic);
        assert.deepEqual(await dimension(), afterDayTwo);

        const final = [
          [1n, 'Oslo', false, '2026-01-01', '2026-02-01'],
          [1n, 'Bergen', true, '2026-02-01', null],
          [2n, 'Rome', false, '2026-01-01', '2026-03-01'],
          [2n, null, true, '2026-03-01', null],
          [3n, null, false, '2026-01-01', '2026-03-01'],
          [3n, 'Paris', true, '2026-03-01', null],
          [4n, 'Lima', true, '2026-02-01', null],
        ];
        await scd2('day_3', changed.nullSafe);
        assert.deepEqual(await dimension(), final);
        // Re-running the day is a no-op.
        await scd2('day_3', changed.nullSafe);
        assert.deepEqual(await dimension(), final);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '268 point-in-time feature joins and pinned training sets',
      async () => {
        await lake.execute(
          'CREATE TABLE recipes.features (customer_id INT, ' +
            'feature_ts TIMESTAMP, spend DECIMAL(10,2))',
          sql,
        );
        await lake.execute(
          'CREATE TABLE recipes.labels (label_id INT, customer_id INT, ' +
            'label_ts TIMESTAMP)',
          sql,
        );
        const random = seededRandom(268);
        const at = (hours) => new Date(Date.UTC(2026, 0, 1) + hours * 3_600_000)
          .toISOString().replace('T', ' ').slice(0, 19);
        const features = [];
        for (let customer = 1; customer <= 5; customer += 1) {
          for (let hour = Math.floor(random.next() * 24); hour < 24 * 30;
            hour += 24 + Math.floor(random.next() * 48)) {
            features.push([customer, hour,
              Math.floor(random.next() * 100_000)]);
          }
          // A value from the future that must never leak into training.
          features.push([customer, 24 * 365, 9_999_999]);
        }
        const labels = Array.from({ length: 25 }, (_, index) =>
          [index + 1, 1 + (index % 5), Math.floor(random.next() * 24 * 30)]);
        // One label before any feature for its customer.
        labels.push([26, 1, 0]);
        const insertFeatures = (rows) => lake.execute(
          `INSERT INTO features VALUES ${rows.map(([customer, hour, cents]) =>
            `(${customer}, TIMESTAMP '${at(hour)}', ` +
            `${(cents / 100).toFixed(2)})`).join(', ')}`,
          sql,
        );
        await insertFeatures(features);
        await lake.execute(`INSERT INTO labels VALUES ${labels.map(
          ([id, customer, hour]) =>
            `(${id}, ${customer}, TIMESTAMP '${at(hour)}')`,
        ).join(', ')}`, sql);
        const asOf = (featureVersion = '', labelVersion = '') => lake.rows(
          'SELECT label_id, spend FROM (' +
            'SELECT l.label_id, f.spend, ROW_NUMBER() OVER (' +
            'PARTITION BY l.label_id ORDER BY f.feature_ts DESC) AS rn ' +
            `FROM labels ${labelVersion} l ` +
            `LEFT JOIN features ${featureVersion} f ` +
            'ON f.customer_id = l.customer_id ' +
            'AND f.feature_ts <= l.label_ts) x ' +
            'WHERE rn = 1 ORDER BY label_id',
          sql,
        );
        const reference = labels.map(([id, customer, hour]) => {
          const latest = features
            .filter(([owner, time]) => owner === customer && time <= hour)
            .sort(([, left], [, right]) => right - left)[0];
          return [id, latest ? (latest[2] / 100).toFixed(2) : null];
        }).sort(([left], [right]) => left - right);
        const training = await asOf();
        assert.deepEqual(training, reference);
        assert.ok(training.every(([, spend]) => spend !== '99999.99'),
          'a future feature leaked into training');

        // Pin the training set with tags, then let the data move on.
        await lake.execute('ALTER TABLE features CREATE TAG train_v1', sql);
        await lake.execute('ALTER TABLE labels CREATE TAG train_v1', sql);
        await lake.execute(
          'UPDATE features SET spend = spend * 2 WHERE customer_id = 1', sql,
        );
        const corrected = await head(catalog, table('features'));
        await insertFeatures([[2, 0, 4242]]);
        assert.notDeepEqual(await asOf(), training);
        const pinned = "VERSION AS OF 'train_v1'";
        assert.deepEqual(await asOf(pinned, pinned), training);

        // Expiry keeps tagged snapshots; a bare snapshot ID does not last.
        await lake.execute(
          "CALL system.expire_snapshots(table => 'recipes.features', " +
            `older_than => ${farFuture}, retain_last => 1)`,
          sql,
        );
        assert.deepEqual(await asOf(pinned, pinned), training);
        const { status } = await lake.sqlFailure(
          `SELECT * FROM features VERSION AS OF ${corrected}`, sql,
        );
        assert.equal(status, 404);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '269 sessionization with gaps and islands, ties, and exact boundaries',
      async () => {
        await lake.execute(
          'CREATE TABLE recipes.clicks (user_id INT, ts TIMESTAMP, ' +
            'page STRING)',
          sql,
        );
        const random = seededRandom(269);
        // Gaps in minutes: ties, exactly the timeout, just past it, idle.
        const gaps = [0, 0, 1, 5, 12, 29, 30, 30, 31, 45, 240];
        const clicks = [];
        for (let user = 1; user <= 4; user += 1) {
          let minute = 0;
          for (let index = 0; index < 40; index += 1) {
            minute += gaps[Math.floor(random.next() * gaps.length)];
            clicks.push([user, minute, `p${Math.floor(random.next() * 6)}`]);
          }
        }
        const at = (minute) => new Date(Date.UTC(2026, 2, 1, 8) +
          minute * 60_000).toISOString().replace('T', ' ').slice(0, 19);
        // One statement per user keeps each under the token limit.
        for (let user = 1; user <= 4; user += 1) {
          await lake.execute(`INSERT INTO clicks VALUES ${clicks
            .filter(([owner]) => owner === user)
            .map(([owner, minute, page]) =>
              `(${owner}, TIMESTAMP '${at(minute)}', '${page}')`)
            .join(', ')}`, sql);
        }

        const sessions = await lake.rows(
          'WITH ordered AS (SELECT user_id, ts, page, LAG(ts) OVER (' +
            'PARTITION BY user_id ORDER BY ts, page) AS previous ' +
            'FROM clicks), ' +
            'marked AS (SELECT user_id, ts, page, CASE WHEN previous IS ' +
            'NULL OR ts > previous + INTERVAL 30 MINUTES THEN 1 ELSE 0 END ' +
            'AS starts FROM ordered), ' +
            'numbered AS (SELECT user_id, page, SUM(starts) OVER (' +
            'PARTITION BY user_id ORDER BY ts, page ROWS BETWEEN UNBOUNDED ' +
            'PRECEDING AND CURRENT ROW) AS session FROM marked) ' +
            'SELECT user_id, session, COUNT(*), COUNT(DISTINCT page) ' +
            'FROM numbered GROUP BY user_id, session ' +
            'ORDER BY user_id, session',
          sql,
        );
        const reference = [];
        for (let user = 1; user <= 4; user += 1) {
          const ordered = clicks.filter(([owner]) => owner === user)
            .sort(([, left, leftPage], [, right, rightPage]) =>
              left - right || (leftPage < rightPage ? -1 : 1));
          let session = 0n;
          let previous;
          let pages;
          for (const [, minute, page] of ordered) {
            if (previous === undefined || minute - previous > 30) {
              session += 1n;
              pages = new Set();
              reference.push([user, session, 0n, 0n]);
            }
            pages.add(page);
            const current = reference.at(-1);
            current[2] += 1n;
            current[3] = BigInt(pages.size);
            previous = minute;
          }
        }
        assert.deepEqual(sessions, reference);
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '270 statements that read their own target see the snapshot before',
      async (t) => {
        await lake.execute('CREATE TABLE recipes.ledger (id INT, x INT)', sql);
        await lake.execute(
          'INSERT INTO ledger VALUES (1, 1), (2, 2), (3, 3)', sql,
        );
        const rows = () => lake.rows('SELECT id, x FROM ledger ORDER BY id',
          sql);
        // The Halloween problem: each statement reads one fixed snapshot.
        await lake.execute('INSERT INTO ledger SELECT id + 100, x FROM ledger',
          sql);
        assert.deepEqual(await rows(), [[1, 1], [2, 2], [3, 3], [101, 1],
          [102, 2], [103, 3]]);
        await lake.execute('UPDATE ledger SET x = x + 10 WHERE x < 100', sql);
        assert.deepEqual(await rows(), [[1, 11], [2, 12], [3, 13], [101, 11],
          [102, 12], [103, 13]]);
        // Use a source equality key to match rows from the prior snapshot.
        await lake.execute(
          'MERGE INTO ledger t USING (SELECT id + 100 AS id, x FROM ledger ' +
            'WHERE id < 100) s ON t.id = s.id ' +
            'WHEN MATCHED THEN UPDATE SET x = s.x * 10 ' +
            'WHEN NOT MATCHED BY SOURCE AND t.id < 100 THEN ' +
            'UPDATE SET x = t.x - 10',
          sql,
        );
        assert.deepEqual(await rows(), [[1, 1], [2, 2], [3, 3], [101, 110],
          [102, 120], [103, 130]]);
        await lake.execute(
          'DELETE FROM ledger WHERE id IN (SELECT id + 100 FROM ledger ' +
            'WHERE x = 2)',
          sql,
        );
        assert.deepEqual(await rows(), [[1, 1], [2, 2], [3, 3], [101, 110],
          [103, 130]]);
        lake.assertNoServerErrors();

        // Each gap below starts from its own copy of that state.
        const copy = async (name) => {
          await lake.execute(
            `CREATE TABLE recipes.${name} AS SELECT id, x FROM ledger`, sql,
          );
          return () => lake.rows(`SELECT id, x FROM ${name} ORDER BY id`,
            sql);
        };
        await t.test(
          '270b uncorrelated scalar subqueries in DELETE and UPDATE',
          async () => {
            const read = await copy('ledger_b');
            await lake.execute(
              'DELETE FROM ledger_b WHERE x > (SELECT AVG(x) FROM ledger_b)',
              sql,
            );
            assert.deepEqual(await read(), [[1, 1], [2, 2], [3, 3]]);
          },
        );
        await t.test(
          '270c MERGE ON takes expressions and extra predicates',
          async () => {
            const read = await copy('ledger_c');
            await lake.execute(
              'MERGE INTO ledger_c t USING (SELECT id, x FROM ledger_c ' +
                'WHERE id < 100) s ON t.id = s.id + 100 AND t.x > 0 ' +
                'WHEN MATCHED THEN UPDATE SET x = s.x',
              sql,
            );
            assert.deepEqual(await read(), [[1, 1], [2, 2], [3, 3], [101, 1],
              [103, 3]]);
          },
        );
        await t.test(
          '270d INSERT OVERWRITE rewrites an unpartitioned table from itself',
          async () => {
            const read = await copy('ledger_d');
            await lake.execute(
              'INSERT OVERWRITE ledger_d SELECT DISTINCT id, x FROM ledger_d ' +
                'WHERE x <> 2',
              sql,
            );
            assert.deepEqual(await read(), [[1, 1], [3, 3], [101, 110],
              [103, 130]]);
          },
        );
      },
    );

    await t.test(
      '271 change feeds drop carry-overs from rewritten files',
      async () => {
        for (const mode of ['copy-on-write', 'merge-on-read']) {
          const name = `wide_${mode.replaceAll('-', '_')}`;
          await lake.execute(
            `CREATE TABLE recipes.${name} (id INT, v STRING) ` +
              `TBLPROPERTIES ('write.update.mode'='${mode}', ` +
              `'write.merge.mode'='${mode}')`,
            sql,
          );
          await lake.execute(`INSERT INTO ${name} VALUES ${Array.from(
            { length: 50 }, (_, id) => `(${id}, ${id === 9
              ? 'NULL' : `'v${id}'`})`,
          ).join(', ')}`, sql);
          const start = await head(catalog, table(name));
          const statements = [
            `UPDATE ${name} SET v = 'changed' WHERE id = 7`,
            // No-ops, including NULL to NULL.
            `UPDATE ${name} SET v = v WHERE id = 8`,
            `UPDATE ${name} SET v = NULL WHERE id = 9`,
            `UPDATE ${name} SET v = NULL WHERE id = 10`,
            // Ten matched rows, one real change.
            `MERGE INTO ${name} t USING (SELECT id, CASE WHEN id = 11 ` +
              `THEN 'merged' ELSE v END AS v FROM ${name} ` +
              'WHERE id BETWEEN 11 AND 20) s ON t.id = s.id ' +
              'WHEN MATCHED THEN UPDATE SET v = s.v',
          ];
          for (const statement of statements) {
            await lake.execute(statement, sql);
          }
          const end = await head(catalog, table(name));
          const { columns, rows } = await lake.query(
            `SELECT * FROM TABLE_CHANGES(${name}, $1, $2)`,
            { ...sql, parameters: [start, end] },
          );
          const changes = rows.map((row) => [
            row[columns.indexOf('id')], row[columns.indexOf('v')],
            row[columns.indexOf('_change_type')],
          ]).sort(([left, , leftType], [right, , rightType]) =>
            left - right || (leftType < rightType ? -1 : 1));
          assert.deepEqual(changes, [
            [7, 'v7', 'DELETE'], [7, 'changed', 'INSERT'],
            [10, 'v10', 'DELETE'], [10, null, 'INSERT'],
            [11, 'v11', 'DELETE'], [11, 'merged', 'INSERT'],
          ], mode);
        }
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '272 hash surrogate keys and the concat_ws NULL collision',
      async (t) => {
        await lake.execute(
          'CREATE TABLE recipes.addresses (id INT, street STRING, ' +
            'city STRING, zip STRING)',
          sql,
        );
        await lake.execute(
          "INSERT INTO addresses VALUES (1, 'Main', NULL, '0150'), " +
            "(2, 'Main', '0150', NULL), (3, 'Main', 'Oslo', '0150'), " +
            "(4, 'Main', 'Oslo', '0150')",
          sql,
        );
        // concat_ws skips NULLs, so two different rows hash alike.
        const naive = await lake.rows(
          "SELECT id, md5(concat_ws('|', street, city, zip)) FROM addresses " +
            'ORDER BY id',
          sql,
        );
        assert.deepEqual(naive, [
          [1, md5('Main|0150')], [2, md5('Main|0150')],
          [3, md5('Main|Oslo|0150')], [4, md5('Main|Oslo|0150')],
        ]);
        const keyed = await lake.rows(
          "SELECT id, sha2(concat_ws('|', coalesce(street, '~'), " +
            "coalesce(city, '~'), coalesce(zip, '~')), 256) " +
            'FROM addresses ORDER BY id',
          sql,
        );
        assert.deepEqual(keyed.map(([, key]) => key), [
          sha256('Main|~|0150'), sha256('Main|0150|~'),
          sha256('Main|Oslo|0150'), sha256('Main|Oslo|0150'),
        ]);
        // Dedupe on the key keeps one row per real address.
        assert.deepEqual(await lake.rows(
          'SELECT id FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY ' +
            "md5(concat_ws('|', coalesce(street, '-'), coalesce(city, '-'), " +
            "coalesce(zip, '-'))) ORDER BY id) AS rn FROM addresses) d " +
            'WHERE rn = 1 ORDER BY id',
          sql,
        ), [[1], [2], [3]]);
        // Spark's Murmur3 hash, seed 42.
        assert.deepEqual(await lake.rows('SELECT hash(1), hash(NULL)', sql),
          [[-559580957, 42]]);
        lake.assertNoServerErrors();

        await t.test(
          '272b sha1 and crc32 give Spark\'s answers',
          async () => {
            assert.deepEqual(
              await lake.rows("SELECT sha1('Spark'), crc32('Spark')", sql),
              [[createHash('sha1').update('Spark').digest('hex'),
                BigInt(crc32('Spark'))]],
            );
          },
        );
      },
    );
  },
);
