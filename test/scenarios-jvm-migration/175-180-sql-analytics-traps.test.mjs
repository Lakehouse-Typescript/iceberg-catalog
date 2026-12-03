import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  metadataOf,
  normalizeSqlRows,
  startLakehouse,
} from './migration.mjs';

function binary(bytes) {
  return { $type: 'binary', base64: Buffer.from(bytes).toString('base64') };
}

test(
  '175-180 SQL traps a Spark analyst walks into in the first month',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['traps'];
    const sql = { namespace };
    await catalog.createNamespace(namespace);
    const rows = (query, options = {}) =>
      lake.rows(query, { ...sql, ...options });

    await t.test(
      '175 three-valued logic: NOT IN with a NULL, null-safe joins, anti joins',
      async () => {
        await lake.execute(
          'CREATE TABLE traps.leads (id INT, campaign STRING, score INT)',
          sql,
        );
        await lake.execute(
          "INSERT INTO leads VALUES (1, 'spring', 10), (2, 'spring', 10), " +
            "(3, 'summer', NULL), (4, NULL, 5), (5, NULL, 5)",
          sql,
        );
        // The classic: one NULL in the subquery empties NOT IN.
        assert.deepEqual(
          await rows(
            'SELECT id FROM leads WHERE score NOT IN ' +
              '(SELECT score FROM leads WHERE id >= 3)',
          ),
          [],
        );
        // NOT EXISTS is the safe rewrite, and it keeps the NULL-score lead.
        assert.deepEqual(
          await rows(
            'SELECT id FROM leads l WHERE NOT EXISTS (SELECT 1 FROM leads o ' +
              'WHERE o.id >= 3 AND o.score = l.score) ORDER BY id',
          ),
          [[1], [2], [3]],
        );
        assert.deepEqual(
          await rows(
            'SELECT a.id, b.id FROM leads a JOIN leads b ' +
              'ON a.campaign = b.campaign AND a.id < b.id ORDER BY 1',
          ),
          [[1, 2]],
        );
        assert.deepEqual(
          await rows(
            'SELECT a.id, b.id FROM leads a JOIN leads b ' +
              'ON a.campaign <=> b.campaign AND a.id < b.id ORDER BY 1',
          ),
          [[1, 2], [4, 5]],
        );
        assert.deepEqual(
          await rows(
            'SELECT a.id FROM leads a LEFT ANTI JOIN leads b ' +
              'ON a.score = b.score AND a.id <> b.id ORDER BY 1',
          ),
          [[3]],
        );
        assert.deepEqual(
          await rows(
            'SELECT a.id FROM leads a LEFT SEMI JOIN leads b ' +
              'ON a.score = b.score AND a.id <> b.id ORDER BY 1',
          ),
          [[1], [2], [4], [5]],
        );
        assert.deepEqual(
          await rows(
            'SELECT campaign, COUNT(*), COUNT(score), AVG(score) ' +
              'FROM leads GROUP BY campaign ORDER BY campaign',
          ),
          [[null, 2n, 2n, 5], ['spring', 2n, 2n, 10], ['summer', 1n, 0n,
            null]],
        );
      },
    );

    await t.test(
      '176 set operations treat NULLs as equal and keep multiplicities',
      async () => {
        await lake.execute('CREATE TABLE traps.visits (page STRING)', sql);
        await lake.execute(
          "INSERT INTO visits VALUES ('home'), ('home'), (NULL), (NULL), " +
            "('cart')",
          sql,
        );
        assert.deepEqual(
          await rows(
            'SELECT page FROM visits UNION SELECT page FROM visits ' +
              'ORDER BY page',
          ),
          [[null], ['cart'], ['home']],
        );
        assert.deepEqual(
          await rows(
            "WITH removed AS (SELECT 'home' AS page UNION ALL " +
              'SELECT CAST(NULL AS STRING)) ' +
              'SELECT page FROM visits EXCEPT ALL SELECT page FROM removed ' +
              'ORDER BY page',
          ),
          [[null], ['cart'], ['home']],
        );
        // EXCEPT and UNION share one precedence level, left to right.
        assert.deepEqual(
          await rows(
            "SELECT page FROM visits EXCEPT ALL SELECT 'home' UNION ALL " +
              'SELECT CAST(NULL AS STRING) ORDER BY page',
          ),
          [[null], [null], [null], ['cart'], ['home']],
        );
        assert.deepEqual(
          await rows(
            "WITH wanted AS (SELECT 'home' AS page UNION ALL " +
              "SELECT 'home' UNION ALL SELECT 'home') " +
              'SELECT page FROM visits INTERSECT ALL ' +
              'SELECT page FROM wanted ORDER BY page',
          ),
          [['home'], ['home']],
        );
        assert.deepEqual(
          await rows(
            'SELECT page FROM visits EXCEPT SELECT page FROM visits ' +
              "WHERE page = 'cart' ORDER BY page",
          ),
          [[null], ['home']],
        );
        const mismatch = await lake.sqlFailure(
          "SELECT 1 AS x UNION ALL SELECT 'two'", sql,
        );
        assert.equal(mismatch.status, 400);
      },
    );

    await t.test(
      '177 no session time zone: local-day revenue needs a calendar table',
      async () => {
        await lake.execute(
          'CREATE TABLE traps.payments (paid_at TIMESTAMP_LTZ, ' +
            'cents BIGINT)',
          sql,
        );
        // Paris switches to summer time at 01:00 UTC on 2026-03-29.
        await lake.execute(
          'INSERT INTO payments VALUES ' +
            "(TIMESTAMP '2026-03-28T22:59:00Z', 100), " +
            "(TIMESTAMP '2026-03-28T23:30:00Z', 200), " +
            "(TIMESTAMP '2026-03-29T21:30:00Z', 400), " +
            "(TIMESTAMP '2026-03-29T22:30:00Z', 800)",
          sql,
        );
        for (const expression of [
          "from_utc_timestamp(paid_at, 'Europe/Paris')",
          "to_utc_timestamp(paid_at, 'Europe/Paris')",
          "convert_timezone('UTC', 'Europe/Paris', paid_at)",
        ]) {
          const { status } = await lake.sqlFailure(
            `SELECT ${expression} FROM payments`, sql,
          );
          assert.ok(status === 400 || status === 501, expression);
        }
        // DATE_TRUNC is always UTC here.
        assert.deepEqual(
          await rows(
            "SELECT CAST(DATE_TRUNC('DAY', paid_at) AS DATE), SUM(cents) " +
              'FROM payments GROUP BY 1 ORDER BY 1',
          ),
          [['2026-03-28', 300n], ['2026-03-29', 1200n]],
        );
        await lake.execute(
          'CREATE TABLE traps.paris_days (local_day DATE, ' +
            'utc_start TIMESTAMP_LTZ, utc_end TIMESTAMP_LTZ)',
          sql,
        );
        await lake.execute(
          'INSERT INTO paris_days VALUES ' +
            "(DATE '2026-03-28', TIMESTAMP '2026-03-27T23:00:00Z', " +
            "TIMESTAMP '2026-03-28T23:00:00Z'), " +
            "(DATE '2026-03-29', TIMESTAMP '2026-03-28T23:00:00Z', " +
            "TIMESTAMP '2026-03-29T22:00:00Z'), " +
            "(DATE '2026-03-30', TIMESTAMP '2026-03-29T22:00:00Z', " +
            "TIMESTAMP '2026-03-30T22:00:00Z')",
          sql,
        );
        // The 23-hour local day of 2026-03-29 comes from the dimension.
        assert.deepEqual(
          await rows(
            'SELECT d.local_day, SUM(p.cents) ' +
              'FROM payments p JOIN paris_days d ON p.paid_at >= d.utc_start ' +
              'AND p.paid_at < d.utc_end GROUP BY d.local_day ' +
              'ORDER BY d.local_day',
          ),
          [['2026-03-28', 100n], ['2026-03-29', 600n], ['2026-03-30', 800n]],
        );
      },
    );

    await t.test(
      '178 window frames: the default RANGE frame groups ties',
      async () => {
        await lake.execute(
          'CREATE TABLE traps.ticks (seq INT, price INT, day DATE)', sql,
        );
        await lake.execute(
          "INSERT INTO ticks VALUES (1, 10, DATE '2026-01-01'), " +
            "(2, 10, DATE '2026-01-02'), (3, 20, DATE '2026-01-04'), " +
            "(4, NULL, DATE '2026-01-05'), (5, 30, DATE '2026-01-05')",
          sql,
        );
        // With ORDER BY and no frame, Spark sums through the last peer.
        assert.deepEqual(
          await rows(
            'SELECT seq, SUM(price) OVER (ORDER BY price), ' +
              'SUM(price) OVER (ORDER BY price, seq ROWS BETWEEN ' +
              'UNBOUNDED PRECEDING AND CURRENT ROW) FROM ticks ORDER BY seq',
          ),
          [[1, 20n, 10n], [2, 20n, 20n], [3, 40n, 40n], [4, null, null],
            [5, 70n, 70n]],
        );
        // LAST_VALUE stops at the current peer group unless widened.
        assert.deepEqual(
          await rows(
            'SELECT seq, LAST_VALUE(seq) OVER (ORDER BY day), ' +
              'LAST_VALUE(seq) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED ' +
              'PRECEDING AND UNBOUNDED FOLLOWING) FROM ticks ' +
              'WHERE seq <> 4 ORDER BY seq',
          ),
          [[1, 1, 5], [2, 2, 5], [3, 3, 5], [5, 5, 5]],
        );
        assert.deepEqual(
          await rows(
            'SELECT day, COUNT(*) OVER (ORDER BY day RANGE BETWEEN ' +
              "INTERVAL '1' DAY PRECEDING AND CURRENT ROW) FROM ticks " +
              'WHERE seq <> 4 ORDER BY day',
          ),
          [['2026-01-01', 1n], ['2026-01-02', 2n], ['2026-01-04', 1n],
            ['2026-01-05', 2n]],
        );
      },
    );

    await t.test(
      '179 CTAS infers Spark types and refuses an untyped NULL column',
      async () => {
        await lake.execute(
          'CREATE TABLE traps.literals AS SELECT 1 AS i, 1.5 AS d, ' +
            "1e0 AS f, 'x' AS s, CAST(NULL AS STRING) AS n, TRUE AS b, " +
            "DATE '2026-01-01' AS dt, 3000000000 AS big, 1.50BD AS bd, " +
            '1L AS l',
          sql,
        );
        const schema = (await metadataOf(catalog,
          { namespace, name: 'literals' })).schemas.at(-1);
        assert.deepEqual(
          schema.fields.map(({ name, type, required }) =>
            [name, type, required]),
          [
            ['i', 'int', false], ['d', 'decimal(2, 1)', false],
            ['f', 'double', false], ['s', 'string', false],
            ['n', 'string', false], ['b', 'boolean', false],
            ['dt', 'date', false], ['big', 'long', false],
            ['bd', 'decimal(3, 2)', false], ['l', 'long', false],
          ],
        );
        const untyped = await lake.sqlFailure(
          'CREATE TABLE traps.untyped AS SELECT NULL AS n',
          { ...sql, mode: 'execute' },
        );
        assert.equal(untyped.status, 400);
        assert.equal(await catalog.tableExists(
          { namespace, name: 'untyped' }), false);
        await lake.execute(
          'CREATE TABLE traps.revenue PARTITIONED BY (region) AS SELECT ' +
            "region, SUM(amount) AS total FROM VALUES ('eu', " +
            "CAST(1.25 AS DECIMAL(10,2))), ('eu', CAST(2.50 AS " +
            "DECIMAL(10,2))), ('us', CAST(4.00 AS DECIMAL(10,2))) " +
            'AS s(region, amount) GROUP BY region',
          sql,
        );
        const revenue = await metadataOf(catalog,
          { namespace, name: 'revenue' });
        assert.deepEqual(
          revenue.schemas.at(-1).fields.map(({ type }) => type),
          ['string', 'decimal(20, 2)'],
        );
        assert.equal(revenue['partition-specs'].at(-1).fields[0].name,
          'region');
        assert.deepEqual(await rows('SELECT * FROM revenue ORDER BY region'),
          [['eu', '3.75'], ['us', '4.00']]);
      },
    );

    await t.test(
      '180 binary columns: typed parameters work, Spark literals do not',
      async () => {
        await lake.execute(
          'CREATE TABLE traps.blobs (id INT, digest BINARY)', sql,
        );
        const id = { namespace, name: 'blobs' };
        await lake.execute('INSERT INTO blobs VALUES (1, $1), (2, $2)', {
          ...sql, parameters: [binary([0, 1, 2, 3]), binary([255])],
        });
        await catalog.append(id, [
          { id: 3, digest: new Uint8Array([0x7f]) },
          { id: 4, digest: new Uint8Array([]) },
        ]);
        // Bytes compare unsigned, as in Spark and Java.
        assert.deepEqual(
          await rows('SELECT id FROM blobs ORDER BY digest'),
          [[4], [1], [3], [2]],
        );
        assert.deepEqual(
          await rows('SELECT id FROM blobs WHERE digest = $1', {
            parameters: [binary([255])],
          }),
          [[2]],
        );
        const wire = (await lake.query(
          'SELECT digest FROM blobs WHERE id = 1', sql,
        )).rows;
        assert.deepEqual(wire, [[{ $type: 'binary', base64: 'AAECAw==' }]]);
        const client = lake.clientSql(catalog, namespace);
        assert.deepEqual(
          normalizeSqlRows((await client.query(
            'SELECT digest FROM blobs WHERE id = 1',
          )).rows),
          wire,
        );
        const scanned = (await collect(catalog.scan(id)))
          .find((row) => row.id === 2);
        assert.deepEqual([...scanned.digest], [255]);
        for (const query of [
          "SELECT X'00010203'",
          "SELECT UNHEX('00010203')",
          'SELECT HEX(digest) FROM blobs',
          'SELECT BASE64(digest) FROM blobs',
          "SELECT CAST('abc' AS BINARY)",
        ]) {
          const { status } = await lake.sqlFailure(query, sql);
          assert.ok(status === 400 || status === 501, query);
        }
        const malformed = await lake.sqlFailure(
          'SELECT id FROM blobs WHERE digest = $1',
          { ...sql, parameters: [{ $type: 'binary', value: 'AAECAw==' }] },
        );
        assert.equal(malformed.status, 400);
      },
    );
  },
);
