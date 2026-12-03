import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  connect,
  listObjects,
  mapLimit,
  objectExists,
  rows,
  skip,
  sqlSession,
  stack,
  uniqueNamespace,
} from './lakekeeper.mjs';

const idSchema = (fields = []) => ({
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }, ...fields],
});

test(
  '91-96 iceberg-typescript stores and names tables through Lakekeeper',
  { skip },
  async (t) => {
    const catalog = await connect();

    await t.test(
      '91 remote-signed writes read back with static keys and gzip metadata',
      async () => {
        const namespace = uniqueNamespace('storage');
        await catalog.createNamespace(namespace, { owner: 'storage-team' });
        const id = { namespace, name: 'events' };
        await catalog.createTable(id, idSchema([
          { id: 2, name: 'payload', required: false, type: 'string' },
        ]), { formatVersion: 2 });

        // A client with no storage configuration must fail before any
        // metadata pointer moves.
        const unconfigured = await connect({ s3: undefined });
        await assert.rejects(
          unconfigured.append(id, [{ id: 0n, payload: 'lost' }]),
          /No configured REST FileIO/u,
        );
        assert.equal(
          (await catalog.loadTableMetadata(id)).metadata.snapshots?.length ?? 0,
          0,
        );

        for (let batch = 0; batch < 3; batch += 1) {
          await catalog.append(id, Array.from({ length: 4 }, (_, index) => ({
            id: BigInt(batch * 4 + index),
            payload: batch === 1 && index === 2 ? null : `b${batch}-${index}`,
          })));
        }
        const keyed = await connect({ signing: false });
        const scanned = (await collect(keyed.scan(id)))
          .sort((left, right) => (left.id < right.id ? -1 : 1));
        assert.equal(scanned.length, 12);
        assert.deepEqual(scanned[6], { id: 6n, payload: null });

        const loaded = await catalog.loadTableMetadata(id);
        assert.match(loaded.metadataLocation, /\.gz\.metadata\.json$/u);
        assert.ok(await objectExists(loaded.metadataLocation));
        const session = sqlSession([['lk', catalog, namespace]]);
        const files = await rows(session, 'SELECT file_path FROM events.files');
        assert.equal(files.length, 3);
        const tableKeys = await listObjects(loaded.metadata.location);
        for (const [path] of files) {
          assert.ok(path.startsWith(`${loaded.metadata.location}/data/`), path);
          assert.ok(await objectExists(path), `${path} is missing`);
          assert.ok(tableKeys.some((objectKey) => path.endsWith(objectKey)));
        }
        assert.deepEqual(
          await rows(session,
            'SELECT COUNT(*), COUNT(payload), MAX(id) FROM events'),
          [[12n, 11n, 11n]],
        );
      },
    );

    await t.test(
      '92 v3 types survive S3, a fresh client, and SQL without drift',
      async () => {
        const namespace = uniqueNamespace('types');
        await catalog.createNamespace(namespace);
        const id = { namespace, name: 'type_torture' };
        await catalog.createTable(id, idSchema([
          { id: 2, name: 'amount', required: false, type: 'decimal(38,10)' },
          { id: 3, name: 'trace', required: false, type: 'uuid' },
          { id: 4, name: 'blob', required: false, type: 'binary' },
          { id: 5, name: 'digest', required: false, type: 'fixed[4]' },
          { id: 6, name: 'born', required: false, type: 'date' },
          { id: 7, name: 'seen_ns', required: false, type: 'timestamptz_ns' },
          {
            id: 8, name: 'attrs', required: false,
            type: {
              type: 'map', 'key-id': 9, key: 'string', 'value-id': 10,
              'value-required': false,
              value: {
                type: 'list', 'element-id': 11, 'element-required': false,
                element: 'long',
              },
            },
          },
          {
            id: 12, name: 'geo', required: false,
            type: {
              type: 'struct',
              fields: [
                { id: 13, name: 'lat', required: true, type: 'double' },
                { id: 14, name: 'label', required: false, type: 'string' },
              ],
            },
          },
          { id: 15, name: 'extra', required: false, type: 'variant' },
        ]), { formatVersion: 3 });
        const variant = {
          metadata: Uint8Array.of(1, 0, 0),
          value: Uint8Array.of(24, 1, 0, 0, 0, 0, 0, 32, 0),
        };
        const expected = [
          {
            id: 2n ** 62n, amount: '9999999999999999999999999999.9999999999',
            trace: '00000000-0000-0000-0000-000000000000',
            blob: Uint8Array.of(), digest: Uint8Array.of(0, 0, 0, 0),
            born: -719_162, seen_ns: -1n,
            attrs: new Map([['', [null, -1n]], ['🔑', []]]),
            geo: { lat: -0, label: null }, extra: variant,
          },
          {
            id: -(2n ** 63n), amount: '-0.0000000001',
            trace: 'ffffffff-ffff-ffff-ffff-ffffffffffff',
            blob: Uint8Array.of(0, 255), digest: Uint8Array.of(255, 0, 255, 0),
            born: 2_932_896, seen_ns: 2n ** 62n,
            attrs: null, geo: null, extra: null,
          },
          {
            id: 0n, amount: null, trace: null, blob: null, digest: null,
            born: null, seen_ns: null, attrs: new Map(),
            geo: { lat: Number.MIN_VALUE, label: 'Ångström' }, extra: null,
          },
        ];
        await catalog.append(id, expected.slice(0, 2));
        await catalog.append(id, expected.slice(2));
        const fresh = await connect();
        const actual = (await collect(fresh.scan(id)))
          .sort((left, right) => (left.id < right.id ? -1 : 1));
        assert.deepEqual(actual, [expected[1], expected[2], expected[0]]);
        assert.ok(Object.is(actual[2].geo.lat, -0));
        const { metadata } = await fresh.loadTableMetadata(id);
        assert.equal(metadata['format-version'], 3);
        assert.equal(metadata['next-row-id'], 3n);
        const session = sqlSession([['lk', fresh, namespace]]);
        assert.deepEqual(
          await rows(session,
            'SELECT SUM(amount), COUNT(trace), MIN(born), MAX(born), ' +
              'COUNT(attrs), MAX(geo.label) FROM type_torture'),
          [['9999999999999999999999999999.9999999998', 2n, '0001-01-01',
            '9999-12-31', 2n, 'Ångström']],
        );
      },
    );

    await t.test(
      '93 nested Unicode namespaces, dotted names, and paged listings',
      async () => {
        const [root] = uniqueNamespace('names');
        // Lakekeeper forbids dots inside a namespace part, unlike catalogs
        // that treat the part as opaque, so dotted names do not port.
        await catalog.createNamespace([root]);
        await assert.rejects(
          catalog.createNamespace([root, 'b.c']),
          (error) => error.type === 'NamespacePartContainsDot',
        );
        const levels = [[root, 'b_c'], [root, 'b_c', 'ü 🧊']];
        for (const level of levels) {
          await catalog.createNamespace(level, { level: String(level.length) });
        }
        const deepest = levels.at(-1);
        assert.deepEqual(
          (await catalog.listNamespaces([root, 'b_c'])),
          [deepest],
        );
        const names = ['events.v2', 'Café', 'with space', '100%', 'a%1Fb'];
        for (const name of names) {
          await catalog.createTable({ namespace: deepest, name }, idSchema());
          await catalog.append({ namespace: deepest, name },
            [{ id: BigInt(name.length) }]);
        }
        const listed = (await catalog.listTables(deepest))
          .map(({ name }) => name).sort();
        assert.deepEqual(listed, [...names].sort());
        for (const name of names) {
          assert.deepEqual(
            await collect(catalog.scan({ namespace: deepest, name })),
            [{ id: BigInt(name.length) }],
          );
        }
        // More tables than Lakekeeper's page size of 100.
        const wide = [root, 'b_c'];
        await mapLimit(Array.from({ length: 130 }, (_, index) => index), 8,
          (index) => catalog.createTable(
            { namespace: wide, name: `t_${String(index).padStart(3, '0')}` },
            idSchema(),
          ));
        const paged = (await catalog.listTables(wide)).map(({ name }) => name);
        assert.equal(paged.length, 130);
        assert.equal(new Set(paged).size, 130);
        await assert.rejects(catalog.dropNamespace(deepest));
        assert.ok(await catalog.namespaceExists(deepest));
      },
    );

    await t.test(
      '94 identical names in two warehouses stay isolated end to end',
      async () => {
        const other = await connect({ warehouse: 'tenant-b' });
        const namespace = uniqueNamespace('tenant');
        const id = { namespace, name: 'orders' };
        for (const [client, label] of [[catalog, 'blue'], [other, 'green']]) {
          await client.createNamespace(namespace, { owner: label });
          await client.createTable(id, idSchema([
            { id: 2, name: 'tenant', required: true, type: 'string' },
          ]));
          await client.append(id, [{ id: 1n, tenant: label }]);
        }
        assert.deepEqual(await collect(catalog.scan(id)),
          [{ id: 1n, tenant: 'blue' }]);
        assert.deepEqual(await collect(other.scan(id)),
          [{ id: 1n, tenant: 'green' }]);
        const [blue, green] = await Promise.all([
          catalog.loadTableMetadata(id), other.loadTableMetadata(id),
        ]);
        assert.notEqual(blue.metadata['table-uuid'],
          green.metadata['table-uuid']);
        const bucket = `s3://${stack.s3.bucket}/`;
        assert.ok(blue.metadata.location.startsWith(`${bucket}scenarios/`));
        assert.ok(green.metadata.location.startsWith(`${bucket}tenant-b/`));
        await other.dropTable(id, true);
        assert.deepEqual(await collect(catalog.scan(id)),
          [{ id: 1n, tenant: 'blue' }]);
        assert.equal(await other.tableExists(id), false);
      },
    );

    await t.test(
      '95 Lakekeeper refuses overlapping or foreign table locations',
      async () => {
        const namespace = uniqueNamespace('locations');
        await catalog.createNamespace(namespace);
        const owner = { namespace, name: 'owner' };
        await catalog.createTable(owner, idSchema());
        await catalog.append(owner, [{ id: 1n }]);
        const loaded = await catalog.loadTableMetadata(owner);
        const { location } = loaded.metadata;
        await assert.rejects(catalog.createTable(
          { namespace, name: 'squatter' }, idSchema(),
          { location: `${location}/data/nested` },
        ));
        await assert.rejects(catalog.createTable(
          { namespace, name: 'parent' }, idSchema(),
          { location: location.slice(0, location.lastIndexOf('/')) },
        ));
        await assert.rejects(catalog.createTable(
          { namespace, name: 'elsewhere' }, idSchema(),
          { location: 's3://some-other-bucket/stolen' },
        ));
        // Registering the same metadata under a second name would give two
        // catalog entries one storage location.
        await assert.rejects(catalog.registerTable(
          { namespace, name: 'twin' }, loaded.metadataLocation,
        ));
        assert.deepEqual(
          (await catalog.listTables(namespace)).map(({ name }) => name),
          ['owner'],
        );
        assert.deepEqual(await collect(catalog.scan(owner)), [{ id: 1n }]);
      },
    );

    await t.test(
      '96 a table signer refuses requests for another table\'s files',
      {
        todo: 'Lakekeeper 0.15.1 with allow-all authorization signs GET, ' +
          'PUT, and DELETE for any warehouse path through any table signer; ' +
          'recheck with an authorizer before calling it a vulnerability',
      },
      async () => {
        const namespace = uniqueNamespace('signer');
        await catalog.createNamespace(namespace);
        const secret = { namespace, name: 'payroll' };
        const open = { namespace, name: 'public_events' };
        await catalog.createTable(secret, idSchema());
        await catalog.createTable(open, idSchema());
        await catalog.append(secret, [{ id: 42n }]);
        const session = sqlSession([['lk', catalog, namespace]]);
        const [[payrollFile]] = await rows(session,
          'SELECT file_path FROM payroll.files');
        const { config } = await catalog.loadTableMetadata(open);
        const signer = config['signer.uri'] + config['signer.endpoint'];
        const uri = payrollFile.replace('s3://', `${stack.s3.endpoint}/`);
        for (const method of ['GET', 'PUT', 'DELETE']) {
          const response = await fetch(signer, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({
              region: stack.s3.region, uri, method, headers: {},
            }),
          });
          await response.arrayBuffer();
          assert.ok(response.status >= 400,
            `${method} for payroll was signed by public_events' signer`);
        }
      },
    );
  },
);
