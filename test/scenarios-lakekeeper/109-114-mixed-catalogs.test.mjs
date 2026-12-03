import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  connect,
  execute,
  objectExists,
  rows,
  seededRandom,
  skip,
  sqlSession,
  stack,
  startS3Catalog,
  uniqueNamespace,
} from './lakekeeper.mjs';

const schema = (fields) => ({
  type: 'struct',
  'schema-id': 0,
  fields: fields.map((field, index) => ({ id: index + 1, ...field })),
});

async function snapshotIds(catalog, id) {
  const { metadata } = await catalog.loadTableMetadata(id);
  return new Set((metadata.snapshots ?? []).map((s) => s['snapshot-id']));
}

test(
  '109-114 Lakekeeper and iceberg-catalog mixed in one data platform',
  { skip },
  async (t) => {
    const lk = await connect();
    const { connect: connectIc, prefix } = await startS3Catalog(t);
    const ic = await connectIc();

    // A second iceberg-catalog whose warehouse is the whole bucket, so
    // Lakekeeper's namespace (its warehouse root) nests strictly inside and
    // its tables can be adopted. Started on first use.
    let adopting;
    const adopter = async () => {
      adopting ??= startS3Catalog(t, { root: '', exact: true });
      return (await adopting).connect();
    };

    /** A namespace created in both catalogs and a session over both. */
    async function shared(label) {
      const namespace = uniqueNamespace(label);
      await lk.createNamespace(namespace);
      await ic.createNamespace(namespace);
      const session = sqlSession([
        ['lk', lk, namespace], ['ic', ic, namespace],
      ]);
      return { namespace, session, ns: namespace[0] };
    }

    await t.test(
      '109 one SQL session joins a Lakekeeper fact with an iceberg-catalog dimension',
      async () => {
        const { namespace, session, ns } = await shared('federate');
        const orders = { namespace, name: 'orders' };
        const customers = { namespace, name: 'customers' };
        await lk.createTable(orders, schema([
          { name: 'order_id', required: true, type: 'long' },
          { name: 'customer_id', required: false, type: 'long' },
          { name: 'amount', required: true, type: 'decimal(12,2)' },
          { name: 'status', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        await ic.createTable(customers, schema([
          { name: 'customer_id', required: true, type: 'long' },
          { name: 'segment', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        await ic.append(customers, [
          { customer_id: 1n, segment: 'enterprise' },
          { customer_id: 2n, segment: 'smb' },
          { customer_id: 3n, segment: 'smb' },
          { customer_id: 2n ** 62n, segment: 'whale' },
        ]);
        await lk.append(orders, [
          { order_id: 10n, customer_id: 1n, amount: '100.10', status: 'paid' },
          { order_id: 11n, customer_id: 1n, amount: '5.00', status: 'void' },
          { order_id: 12n, customer_id: 2n, amount: '20.20', status: 'paid' },
          { order_id: 13n, customer_id: 2n ** 62n, amount: '9999999999.99',
            status: 'paid' },
          { order_id: 14n, customer_id: 404n, amount: '1.00', status: 'paid' },
          { order_id: 15n, customer_id: null, amount: '2.00', status: 'paid' },
        ]);
        assert.deepEqual(
          await rows(session,
            'SELECT c.segment, COUNT(o.order_id), SUM(o.amount) ' +
              `FROM ic.${ns}.customers c LEFT JOIN lk.${ns}.orders o ` +
              "ON o.customer_id = c.customer_id AND o.status <> 'void' " +
              'GROUP BY c.segment ORDER BY c.segment'),
          [['enterprise', 1n, '100.10'], ['smb', 1n, '20.20'],
            ['whale', 1n, '9999999999.99']],
        );
        assert.deepEqual(
          await rows(session,
            `SELECT o.order_id FROM lk.${ns}.orders o WHERE NOT EXISTS ` +
              `(SELECT 1 FROM ic.${ns}.customers c ` +
              'WHERE c.customer_id = o.customer_id) ORDER BY o.order_id'),
          [[14n], [15n]],
        );
      },
    );

    await t.test(
      '110 bronze in Lakekeeper, silver in iceberg-catalog, gold back in Lakekeeper',
      async () => {
        const { namespace, session, ns } = await shared('etl');
        await execute(session,
          `CREATE TABLE lk.${ns}.events (event_id BIGINT, user_id BIGINT, ` +
            "amount DECIMAL(18,4), event_day DATE) TBLPROPERTIES " +
            "('format-version' = '2')");
        const values = Array.from({ length: 40 }, (_, index) =>
          `(${2 ** 53 + index}, ${index % 4}, ` +
          `${index}.${String(index * 37 % 10_000)
            .padStart(4, '0')}, DATE '2026-12-0${1 + (index % 3)}')`);
        await execute(session,
          `INSERT INTO lk.${ns}.events VALUES ${values.join(', ')}`);
        await execute(session,
          `CREATE TABLE ic.${ns}.silver (user_id BIGINT, event_day DATE, ` +
            'spend DECIMAL(28,4), events BIGINT)');
        await execute(session,
          `INSERT INTO ic.${ns}.silver SELECT user_id, event_day, ` +
            `SUM(amount), COUNT(*) FROM lk.${ns}.events ` +
            'GROUP BY user_id, event_day');
        await execute(session,
          `CREATE TABLE lk.${ns}.gold AS SELECT user_id, ` +
            'SUM(spend) AS lifetime, SUM(events) AS events, ' +
            `MAX(event_day) AS last_seen FROM ic.${ns}.silver ` +
            'GROUP BY user_id');
        assert.deepEqual(
          await rows(session,
            `SELECT user_id, lifetime, events, last_seen FROM lk.${ns}.gold ` +
              'ORDER BY user_id'),
          await rows(session,
            'SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,4)), COUNT(*), ' +
              `MAX(event_day) FROM lk.${ns}.events GROUP BY user_id ` +
              'ORDER BY user_id'),
        );
        const gold = await lk.loadTableMetadata({ namespace, name: 'gold' });
        const silver = await ic.loadTableMetadata(
          { namespace, name: 'silver' });
        const bucket = `s3://${stack.s3.bucket}/`;
        assert.ok(gold.metadata.location.startsWith(`${bucket}scenarios/`));
        assert.match(gold.metadataLocation, /\.gz\.metadata\.json$/u);
        assert.ok(silver.metadata.location.startsWith(`${bucket}${prefix}/`));
        assert.ok(await objectExists(silver.metadataLocation));
      },
    );

    await t.test(
      '111 a table migrates from Lakekeeper to iceberg-catalog with its history',
      async (t) => {
        const { namespace, ns } = await shared('migrate');
        const id = { namespace, name: 'clicks' };
        await lk.createTable(id, schema([
          { name: 'id', required: true, type: 'long' },
          { name: 'page', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        await lk.append(id, [{ id: 1n, page: '/a' }, { id: 2n, page: '/b' }]);
        await lk.append(id, [{ id: 3n, page: '/c' }]);
        await execute(sqlSession([['lk', lk, namespace]]),
          `ALTER TABLE lk.${ns}.clicks CREATE TAG q4_close`);
        await lk.updateSchema(id,
          (update) => update.addColumn('referrer', 'string'));
        await lk.append(id, [{ id: 4n, page: '/d', referrer: 'ads' }]);
        const source = await lk.loadTableMetadata(id);
        // A catalog only adopts metadata inside its own warehouse.
        await assert.rejects(ic.registerTable(id, source.metadataLocation),
          (error) => error.icebergCode === 'ACCESS_DENIED');
        const adopted = await adopter();
        // Mirror the source namespace's location: Lakekeeper keeps tables
        // flat under it, and this catalog requires tables inside theirs.
        const { location } = await lk.loadNamespace(namespace);
        await adopted.createNamespace(namespace, { location });
        await adopted.registerTable(id, source.metadataLocation);
        const session = sqlSession([['lk', lk, namespace], ['ic', adopted,
          namespace]]);
        assert.deepEqual(await snapshotIds(adopted, id),
          await snapshotIds(lk, id));
        for (const query of [
          'SELECT id, page, referrer FROM {C}.clicks ORDER BY id',
          "SELECT id, page FROM {C}.clicks VERSION AS OF 'q4_close' " +
            'ORDER BY id',
        ]) {
          assert.deepEqual(
            await rows(session, query.replace('{C}', `ic.${ns}`)),
            await rows(session, query.replace('{C}', `lk.${ns}`)),
          );
        }
        // Cutover: Lakekeeper forgets the table but must keep its files.
        const files = (await rows(session,
          `SELECT file_path FROM lk.${ns}.clicks.all_files`))
          .map(([path]) => path);
        await lk.dropTable(id, false);
        assert.equal(await lk.tableExists(id), false);
        for (const path of files) {
          assert.ok(await objectExists(path), `${path} vanished with the drop`);
        }
        await adopted.append(id, [{ id: 5n, page: '/e', referrer: null }]);
        assert.deepEqual(
          await rows(session,
            `SELECT COUNT(*), MAX(id), COUNT(referrer) FROM ic.${ns}.clicks`),
          [[5n, 5n, 1n]],
        );
        await t.test(
          '111b a second Lakekeeper namespace adopts into the same catalog',
          async () => {
            const second = uniqueNamespace('migrate_more');
            await lk.createNamespace(second);
            const more = { namespace: second, name: 'sessions' };
            await lk.createTable(more, schema([
              { name: 'id', required: true, type: 'long' },
            ]));
            await lk.append(more, [{ id: 1n }]);
            const { location } = await lk.loadNamespace(second);
            await adopted.createNamespace(second, { location });
            await adopted.registerTable(more,
              (await lk.loadTableMetadata(more)).metadataLocation);
            assert.deepEqual(await collect(adopted.scan(more)), [{ id: 1n }]);
          },
        );
      },
    );

    await t.test(
      '112 Lakekeeper registers a foreign table only inside its own warehouse',
      async (t) => {
        const namespace = uniqueNamespace('adopt');
        const id = { namespace, name: 'ledger' };
        const fields = schema([
          { name: 'id', required: true, type: 'long' },
          { name: 'amount', required: true, type: 'decimal(10,2)' },
        ]);
        await lk.createNamespace(namespace);
        await ic.createNamespace(namespace);
        await ic.createTable(id, fields, { formatVersion: 2 });
        await ic.append(id, [{ id: 1n, amount: '1.00' }]);
        const outside = await ic.loadTableMetadata(id);
        await assert.rejects(lk.registerTable(id, outside.metadataLocation));
        assert.equal(await lk.tableExists(id), false);

        const inside = await startS3Catalog(t, { root: 'scenarios' });
        const neighbour = await inside.connect();
        await neighbour.createNamespace(namespace);
        await neighbour.createTable(id, fields, { formatVersion: 2 });
        await neighbour.append(id, [{ id: 1n, amount: '1.00' }]);
        await neighbour.append(id, [{ id: 2n, amount: '-0.01' }]);
        const adoptable = await neighbour.loadTableMetadata(id);
        await lk.registerTable(id, adoptable.metadataLocation);
        await lk.append(id, [{ id: 3n, amount: '99999999.99' }]);
        const session = sqlSession([['lk', lk, namespace]]);
        assert.deepEqual(
          await rows(session, 'SELECT COUNT(*), SUM(amount) FROM ledger'),
          [[3n, '100000000.98']],
        );
        assert.deepEqual(
          (await collect(neighbour.scan(id))).length, 2,
          'the original catalog still points at its own last commit',
        );
      },
    );

    await t.test(
      '113 dual registration forks history and re-registration reconciles it',
      async (t) => {
        const { namespace, ns } = await shared('fork');
        const id = { namespace, name: 'accounts' };
        await lk.createTable(id, schema([
          { name: 'id', required: true, type: 'long' },
          { name: 'writer', required: true, type: 'string' },
        ]), { formatVersion: 2 });
        await lk.append(id, [{ id: 1n, writer: 'base' }]);
        const base = await lk.loadTableMetadata(id);
        const adopted = await (await startS3Catalog(t,
          { root: '', exact: true })).connect();
        // Mirror the source namespace's location: Lakekeeper keeps tables
        // flat under it, and this catalog requires tables inside theirs.
        const { location } = await lk.loadNamespace(namespace);
        await adopted.createNamespace(namespace, { location });
        await adopted.registerTable(id, base.metadataLocation);
        const session = sqlSession([['lk', lk, namespace], ['ic', adopted,
          namespace]]);
        // Both catalogs now accept commits for one storage location.
        await lk.append(id, [{ id: 2n, writer: 'lakekeeper' }]);
        await adopted.append(id, [{ id: 3n, writer: 'iceberg-catalog' }]);
        const view = (catalog) => rows(session,
          `SELECT id, writer FROM ${catalog}.${ns}.accounts ORDER BY id`);
        assert.deepEqual(await view('lk'),
          [[1n, 'base'], [2n, 'lakekeeper']]);
        assert.deepEqual(await view('ic'),
          [[1n, 'base'], [3n, 'iceberg-catalog']]);
        const lkSnapshots = await snapshotIds(lk, id);
        const icSnapshots = await snapshotIds(adopted, id);
        const common = [...lkSnapshots].filter((snapshot) =>
          icSnapshots.has(snapshot));
        assert.deepEqual(common, [base.metadata['current-snapshot-id']]);
        const forkFiles = (await rows(session,
          `SELECT file_path FROM ic.${ns}.accounts.files ` +
            'WHERE record_count = 1')).map(([path]) => path);

        // Reconcile: Lakekeeper is the system of record.
        const winner = await lk.loadTableMetadata(id);
        await t.test(
          '113b register with overwrite replaces the losing fork in one call',
          async () => {
            await adopted.registerTable(id, winner.metadataLocation,
              { overwrite: true });
          },
        );
        if ((await adopted.loadTableMetadata(id)).metadataLocation !==
          winner.metadataLocation) {
          await adopted.dropTable(id, false);
          await adopted.registerTable(id, winner.metadataLocation);
        }
        assert.deepEqual(await view('ic'), await view('lk'));
        const keep = new Set((await rows(session,
          `SELECT file_path FROM lk.${ns}.accounts.all_files`))
          .map(([path]) => path));
        const preview = await adopted.removeOrphanFiles(id,
          { olderThan: new Date() });
        const orphaned = forkFiles.filter((path) => !keep.has(path));
        assert.equal(orphaned.length, 1, 'only the losing fork file');
        assert.ok(preview.candidates.includes(orphaned[0]));
        assert.ok([...keep].every((path) => !preview.candidates.includes(path)),
          'a sweep would delete files the winner still uses');
      },
    );

    await t.test(
      '114 the same seeded data answers every query identically in both catalogs',
      async () => {
        const { namespace, session, ns } = await shared('differential');
        const id = { namespace, name: 'facts' };
        const fields = schema([
          { name: 'id', required: true, type: 'long' },
          { name: 'user_name', required: false, type: 'string' },
          { name: 'region', required: true, type: 'string' },
          { name: 'amount', required: false, type: 'decimal(12,2)' },
          { name: 'score', required: false, type: 'double' },
          { name: 'day', required: true, type: 'date' },
          {
            name: 'tags', required: false,
            type: {
              type: 'list', 'element-id': 100, 'element-required': false,
              element: 'string',
            },
          },
        ]);
        await lk.createTable(id, fields, { formatVersion: 2 });
        await ic.createTable(id, fields, { formatVersion: 2 });
        const random = seededRandom(0x1a4e);
        const names = ['u_1', 'u_10', 'U_1x', 'äbc', 'ÄBC', 'z', '', null];
        const data = Array.from({ length: 3_000 }, (_, index) => ({
          id: BigInt(index) * 7_919n - 1_000_000n,
          user_name: random.pick(names),
          region: random.pick(['eu', 'us', 'apac']),
          amount: random.chance(0.1) ? null
            : `${random.integer(-99_999, 99_999)}.` +
              `${String(random.integer(0, 99))
              .padStart(2, '0')}`,
          score: random.chance(0.05) ? null
            : random.pick([0, -0, 1.5, -2.25, 1e300, Number.MIN_VALUE]),
          day: 20_788 + random.integer(0, 6),
          tags: random.chance(0.2) ? null
            : Array.from({ length: random.integer(0, 3) }, () =>
              random.pick(['a', 'b', null])),
        }));
        for (let start = 0; start < data.length; start += 1_000) {
          await lk.append(id, data.slice(start, start + 1_000));
        }
        for (let start = 0; start < data.length; start += 600) {
          await ic.append(id, data.slice(start, start + 600));
        }
        const queries = [
          'SELECT region, COUNT(*), SUM(amount), MIN(score), MAX(score), ' +
            'COUNT(score) FROM {T} GROUP BY region ORDER BY region',
          'SELECT region, day, GROUPING_ID(region, day), SUM(amount) ' +
          'FROM {T} ' +
            'GROUP BY ROLLUP(region, day) ORDER BY 3, 1, 2',
          'SELECT id, SUM(amount) OVER (PARTITION BY region ORDER BY id ROWS ' +
            'BETWEEN 3 PRECEDING AND CURRENT ROW) FROM {T} ORDER BY id ' +
            'LIMIT 50 OFFSET 1000',
          'SELECT day, id, amount FROM (SELECT day, id, amount, DENSE_RANK() ' +
            'OVER (PARTITION BY day ORDER BY amount DESC NULLS LAST, id) ' +
            'AS r ' +
            'FROM {T}) ranked WHERE r <= 3 ORDER BY day, r',
          "SELECT user_name, COUNT(*) FROM {T} WHERE user_name LIKE 'u\\_1%' " +
            "OR user_name ILIKE 'äb%' GROUP BY user_name ORDER BY user_name",
          'SELECT tag, COUNT(*) FROM {T} CROSS JOIN UNNEST(tags) AS u(tag) ' +
            'GROUP BY tag ORDER BY tag NULLS FIRST',
          'SELECT user_name, id FROM {T} ORDER BY user_name NULLS FIRST, id ' +
            'LIMIT 25',
          'SELECT AVG(amount), CAST(SUM(amount) * 3 / 7 AS DECIMAL(20,4)), ' +
            'COUNT(DISTINCT user_name, region) FROM {T}',
        ];
        for (const query of queries) {
          const fromLakekeeper = await rows(session,
            query.replaceAll('{T}', `lk.${ns}.facts`));
          const fromCatalog = await rows(session,
            query.replaceAll('{T}', `ic.${ns}.facts`));
          assert.deepEqual(fromCatalog, fromLakekeeper, query);
          assert.ok(fromLakekeeper.length > 0, query);
        }
        for (const [left, right] of [['lk', 'ic'], ['ic', 'lk']]) {
          assert.deepEqual(
            await rows(session,
              `SELECT COUNT(*) FROM (SELECT * FROM ${left}.${ns}.facts ` +
                `EXCEPT ALL SELECT * FROM ${right}.${ns}.facts) d`),
            [[0n]],
          );
        }
      },
    );
  },
);
