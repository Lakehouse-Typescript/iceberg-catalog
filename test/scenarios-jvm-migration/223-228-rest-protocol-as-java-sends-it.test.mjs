import assert from 'node:assert/strict';
import test from 'node:test';
import {
  metadataOf,
  pointer,
  startLakehouse,
  startRestartable,
} from './migration.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  'identifier-field-ids': [1],
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'payload', required: false, type: 'string' },
    { id: 3, name: 'ts', required: false, type: 'timestamptz' },
  ],
};

test(
  '223-228 the REST protocol exactly as Iceberg Java speaks it',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['proto'];
    const id = (name) => ({ namespace, name });
    await catalog.createNamespace(namespace);
    const tables = '/v1/namespaces/proto/tables';
    const commit = (name, body) => lake.rest('POST', `${tables}/${name}`,
      body);

    await t.test(
      '223 create requests: unbound specs, sort orders, and staged CTAS',
      async () => {
        // RESTSessionCatalog sends an unbound spec (no field IDs) and the
        // format version as a property.
        const created = await lake.rest('POST', tables, {
          name: 'events',
          schema,
          'partition-spec': {
            'spec-id': 0,
            fields: [{ name: 'ts_day', transform: 'day', 'source-id': 3 }],
          },
          'write-order': {
            'order-id': 1,
            fields: [{ transform: 'identity', 'source-id': 1,
              direction: 'asc', 'null-order': 'nulls-first' }],
          },
          properties: { 'format-version': '2', owner: 'spark' },
          'stage-create': false,
        });
        assert.equal(created.status, 200, JSON.stringify(created.body));
        const metadata = created.body.metadata;
        assert.equal(metadata['format-version'], 2);
        assert.equal(metadata.properties['format-version'], undefined);
        assert.equal(metadata.properties.owner, 'spark');
        assert.deepEqual(metadata['partition-specs'][0].fields, [{
          name: 'ts_day', transform: 'day', 'source-id': 3, 'field-id': 1000,
        }]);
        assert.equal(metadata['default-sort-order-id'], 1);
        assert.deepEqual(metadata.schemas[0]['identifier-field-ids'], [1]);

        // Spark CTAS: stage, write, then publish with assert-create.
        const staged = await lake.rest('POST', tables, {
          name: 'ctas', schema, 'stage-create': true,
          properties: { 'format-version': '2' },
        });
        assert.equal(staged.status, 200);
        const head = await lake.rest('HEAD', `${tables}/ctas`);
        assert.equal(head.status, 404);
        const base = staged.body.metadata;
        const publish = () => commit('ctas', {
          requirements: [{ type: 'assert-create' }],
          updates: [
            { action: 'assign-uuid', uuid: base['table-uuid'] },
            { action: 'upgrade-format-version', 'format-version': 2 },
            { action: 'add-schema', schema: base.schemas[0],
              'last-column-id': base['last-column-id'] },
            { action: 'set-current-schema', 'schema-id': -1 },
            { action: 'add-spec', spec: base['partition-specs'][0] },
            { action: 'set-default-spec', 'spec-id': -1 },
            { action: 'add-sort-order', 'sort-order': base['sort-orders'][0] },
            { action: 'set-default-sort-order', 'sort-order-id': -1 },
            { action: 'set-location', location: base.location },
            { action: 'set-properties', updates: { ...base.properties,
              'created-by': 'spark-ctas' } },
          ],
        });
        // Two drivers race to publish the same staged table.
        const results = await Promise.all([publish(), publish()]);
        assert.deepEqual(results.map(({ status }) => status).sort(),
          [200, 409], JSON.stringify(results.map(({ body }) => body)));
        const published = await metadataOf(catalog, id('ctas'));
        assert.equal(published['table-uuid'], base['table-uuid']);
        assert.equal(published.properties['created-by'], 'spark-ctas');
      },
    );

    await t.test(
      '224 commit actions Java emits, including "last added" (-1) ids',
      async () => {
        const before = await metadataOf(catalog, id('events'));
        const evolve = await commit('events', {
          requirements: [
            { type: 'assert-table-uuid', uuid: before['table-uuid'] },
            { type: 'assert-current-schema-id', 'current-schema-id': 0 },
            { type: 'assert-last-assigned-field-id',
              'last-assigned-field-id': 3 },
            { type: 'assert-default-spec-id', 'default-spec-id': 0 },
            { type: 'assert-last-assigned-partition-id',
              'last-assigned-partition-id': 1000 },
            { type: 'assert-default-sort-order-id',
              'default-sort-order-id': 1 },
          ],
          updates: [
            { action: 'add-schema', 'last-column-id': 4, schema: {
              type: 'struct', 'schema-id': 1, 'identifier-field-ids': [1],
              fields: [...schema.fields,
                { id: 4, name: 'channel', required: false, type: 'string' }],
            } },
            { action: 'set-current-schema', 'schema-id': -1 },
            { action: 'add-spec', spec: { 'spec-id': 1, fields: [
              { name: 'ts_day', transform: 'day', 'source-id': 3,
                'field-id': 1000 },
              { name: 'channel', transform: 'identity', 'source-id': 4,
                'field-id': 1001 },
            ] } },
            { action: 'set-default-spec', 'spec-id': -1 },
            { action: 'add-sort-order', 'sort-order': { 'order-id': 2,
              fields: [{ transform: 'identity', 'source-id': 4,
                direction: 'desc', 'null-order': 'nulls-last' }] } },
            { action: 'set-default-sort-order', 'sort-order-id': -1 },
            { action: 'set-properties', updates: { tier: 'gold' } },
            { action: 'remove-properties', removals: ['owner'] },
          ],
        });
        assert.equal(evolve.status, 200, JSON.stringify(evolve.body));
        const after = evolve.body.metadata;
        assert.equal(after['current-schema-id'], 1);
        assert.equal(after['default-spec-id'], 1);
        assert.deepEqual(after['partition-specs'][1].fields[1], {
          name: 'channel', transform: 'identity', 'source-id': 4,
          'field-id': 1001,
        });
        assert.equal(after['default-sort-order-id'], 2);
        assert.equal(after.properties.tier, 'gold');
        assert.equal(after.properties.owner, undefined);

        const unchanged = await pointer(catalog, id('events'));
        for (const updates of [
          [{ action: 'set-current-schema', 'schema-id': -1 }],
          [{ action: 'add-spec', spec: { 'spec-id': 2, fields: [
            { name: 'ghost', transform: 'identity', 'source-id': 99 }] } }],
          [{ action: 'upgrade-format-version', 'format-version': 1 }],
          [{ action: 'set-default-sort-order', 'sort-order-id': 42 }],
          [{ action: 'set-location', location: 'file:///tmp/elsewhere' }],
          [{ action: 'add-schema', schema: { type: 'struct', 'schema-id': 9,
            fields: [{ id: 2, name: 'id', required: true, type: 'string' }],
          } }, { action: 'set-current-schema', 'schema-id': -1 }],
        ]) {
          const response = await commit('events', { requirements: [],
            updates });
          assert.ok(response.status >= 400 && response.status < 500,
            `${JSON.stringify(updates)} -> ${response.status}`);
          assert.equal(typeof response.body?.error?.type, 'string');
        }
        assert.equal(await pointer(catalog, id('events')), unchanged);
      },
    );

    await t.test(
      '225 racing requirements: exactly one schema change, one branch',
      async () => {
        const base = await metadataOf(catalog, id('events'));
        const lastId = base['last-column-id'];
        const addColumn = (name) => commit('events', {
          requirements: [
            { type: 'assert-last-assigned-field-id',
              'last-assigned-field-id': lastId },
            { type: 'assert-current-schema-id',
              'current-schema-id': base['current-schema-id'] },
          ],
          updates: [
            { action: 'add-schema', 'last-column-id': lastId + 1, schema: {
              type: 'struct', 'schema-id': 7,
              'identifier-field-ids': [1],
              fields: [
                ...base.schemas.at(-1).fields,
                { id: lastId + 1, name, required: false, type: 'string' },
              ],
            } },
            { action: 'set-current-schema', 'schema-id': -1 },
          ],
        });
        const schemaRace = await Promise.all(
          ['region', 'country', 'city'].map(addColumn),
        );
        assert.deepEqual(schemaRace.map(({ status }) => status).sort(),
          [200, 409, 409]);
        const fields = (await metadataOf(catalog, id('events'))).schemas
          .at(-1).fields.map(({ name }) => name);
        assert.equal(fields.filter((name) =>
          ['region', 'country', 'city'].includes(name)).length, 1);

        await catalog.append(id('events'), [{ id: 1n }]);
        const head = (await metadataOf(catalog, id('events')))
          ['current-snapshot-id'];
        const createBranch = () => commit('events', {
          requirements: [{ type: 'assert-ref-snapshot-id', ref: 'audit',
            'snapshot-id': null }],
          updates: [{ action: 'set-snapshot-ref', 'ref-name': 'audit',
            type: 'branch', 'snapshot-id': head }],
        });
        const branchRace = await Promise.all([createBranch(), createBranch(),
          createBranch()]);
        assert.deepEqual(branchRace.map(({ status }) => status).sort(),
          [200, 409, 409]);
        const wrongTable = await commit('events', {
          requirements: [{ type: 'assert-table-uuid',
            uuid: '00000000-0000-4000-8000-000000000000' }],
          updates: [{ action: 'set-properties', updates: { x: '1' } }],
        });
        assert.equal(wrongTable.status, 409);
        assert.equal(wrongTable.body.error.type, 'CommitFailedException');
      },
    );

    await t.test(
      '226 freshness: ETags, 304s, snapshots=refs, and HEAD probes',
      async () => {
        const path = `${tables}/events`;
        const first = await lake.rest('GET', path);
        const etag = first.headers.get('etag');
        assert.ok(etag);
        const cached = await lake.rest('GET', path, undefined,
          { headers: { 'if-none-match': etag } });
        assert.equal(cached.status, 304);
        assert.equal(cached.body, undefined);
        await catalog.append(id('events'), [{ id: 2n }]);
        await catalog.append(id('events'), [{ id: 3n }]);
        const changed = await lake.rest('GET', path, undefined,
          { headers: { 'if-none-match': etag } });
        assert.equal(changed.status, 200);
        assert.notEqual(changed.headers.get('etag'), etag);
        const all = changed.body.metadata.snapshots.length;
        const refsOnly = await lake.rest('GET', `${path}?snapshots=refs`);
        const referenced = new Set(Object.values(
          refsOnly.body.metadata.refs).map((ref) => ref['snapshot-id']));
        assert.ok(refsOnly.body.metadata.snapshots.length < all);
        assert.deepEqual(
          new Set(refsOnly.body.metadata.snapshots
            .map((snapshot) => snapshot['snapshot-id'])),
          referenced,
        );
        for (const [probe, status] of [
          [`${tables}/events`, 204], [`${tables}/missing`, 404],
          ['/v1/namespaces/proto', 204], ['/v1/namespaces/missing', 404],
          ['/v1/namespaces/proto/views/missing', 404],
        ]) {
          const response = await lake.rest('HEAD', probe);
          assert.equal(response.status, status, probe);
          assert.equal(response.body, undefined, probe);
        }
      },
    );

    await t.test(
      '227 every failure answers with the envelope Java parses',
      async () => {
        const raw = async (method, path, body, headers = {}) => {
          const response = await fetch(`${lake.base}${path}`, {
            method,
            headers: { ...lake.headers(), ...headers },
            ...(body !== undefined && { body }),
          });
          return { status: response.status,
            type: response.headers.get('content-type') ?? '',
            text: await response.text() };
        };
        const cases = [
          ['POST', '/v1/namespaces', '{"namespace": [', 400],
          ['POST', '/v1/namespaces', JSON.stringify({ namespace: 'x' }), 400],
          ['GET', '/v1/namespaces/missing/tables', undefined, 404],
          ['GET', `${tables}/missing`, undefined, 404],
          ['POST', '/v1/namespaces', JSON.stringify({ namespace: ['proto'] }),
            409],
          ['POST', `${tables}/events`, JSON.stringify({
            requirements: [], updates: [{ action: 'teleport' }],
          }), 400],
          ['GET', '/v1/no/such/route/at/all', undefined, 404],
          ['GET', '/v1/namespaces', undefined, 401,
            { authorization: 'Bearer wrong' }],
        ];
        for (const [method, path, body, status, headers] of cases) {
          const response = await raw(method, path, body, headers);
          assert.equal(response.status, status, `${method} ${path}`);
          assert.match(response.type, /application\/json/u, path);
          const parsed = JSON.parse(response.text);
          assert.equal(parsed.error.code, status, path);
          assert.equal(typeof parsed.error.type, 'string', path);
          assert.equal(typeof parsed.error.message, 'string', path);
          assert.equal(parsed.error.stack, undefined, path);
          assert.doesNotMatch(response.text, /at .*\.js:\d+/u, path);
        }
        lake.assertNoServerErrors();
      },
    );

    await t.test(
      '228 page tokens: tampering, cross-listing, and replica keys',
      async (t) => {
        const keyA = 'a'.repeat(48);
        const { lake: paged, restart } = await startRestartable(t,
          { pageTokenEncryptionKey: keyA });
        const client = await paged.connect();
        await client.createNamespace(['paged']);
        for (let index = 0; index < 7; index += 1) {
          await client.createTable({ namespace: ['paged'], name: `t${index}` },
            schema);
        }
        const page = (token) => paged.rest('GET',
          `/v1/namespaces/paged/tables?pageSize=3&pageToken=${
            encodeURIComponent(token)}`);
        const first = await page('');
        const token = first.body['next-page-token'];
        assert.equal(first.body.identifiers.length, 3);
        assert.equal((await page(`${token.slice(0, -2)}xx`)).status, 400);
        const crossed = await paged.rest('GET',
          `/v1/namespaces?pageSize=3&pageToken=${encodeURIComponent(token)}`);
        assert.equal(crossed.status, 400);
        for (const size of [0, -1, 'ten']) {
          const response = await paged.rest('GET',
            `/v1/namespaces/paged/tables?pageSize=${size}&pageToken=`);
          assert.equal(response.status, 400, String(size));
        }
        // Above the documented maximum of 1,000 the size is clamped.
        const clamped = await paged.rest('GET',
          '/v1/namespaces/paged/tables?pageSize=5000&pageToken=');
        assert.equal(clamped.status, 200);
        assert.equal(clamped.body.identifiers.length, 7);
        // A table created mid-listing never duplicates earlier rows.
        await client.createTable({ namespace: ['paged'], name: 'a0' }, schema);
        // A replica restarted with the same key continues the listing.
        await restart({ pageTokenEncryptionKey: keyA });
        const second = await page(token);
        assert.equal(second.status, 200);
        const seen = [...first.body.identifiers, ...second.body.identifiers]
          .map(({ name }) => name);
        assert.equal(new Set(seen).size, seen.length);
        // A replica with a different key must refuse, not mis-decode.
        await restart({ pageTokenEncryptionKey: 'b'.repeat(48) });
        assert.equal((await page(token)).status, 400);
      },
    );
  },
);
