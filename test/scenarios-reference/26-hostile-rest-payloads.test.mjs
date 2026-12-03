// Reference port of test/scenarios/26-hostile-rest-payloads.test.mjs:
// hostile REST payloads against Apache Polaris (Quarkus, Jackson, Iceberg
// Java core) with Spark + Iceberg Java as the SQL engine.
//
// Same story, seeds, and oracle: a broken ingestion client copies
// prototype-named keys into properties and snapshot summaries while a
// pentester fuzzes the REST API. What differs on the reference stack:
// - Polaris persists two default table properties (`created-at` and
//   `write.parquet.compression-codec`); property checks ignore exactly those.
// - Polaris names table folders `<namespace>/<table>`, answers JSON errors
//   with its own `type` and message text (status codes are the oracle), and
//   its body limit is the Quarkus default of 10 MiB instead of the 512 KiB
//   the original configures, so the oversized probes send 11 MiB.
// - Spark needs an existing current namespace and fully qualified metadata
//   tables (`tenant.orders.snapshots`).
// - There is no in-process server: "logged server errors" are the 5xx
//   answers this test sees, and the abandoned upload is judged from the
//   Polaris HTTP metrics on the management port.
// - Where the original accepted only one of several behaviours that the
//   HTTP and JSON RFCs explicitly allow (BOM, sniffing an untyped body,
//   decoding a declared gzip or UTF-16 body, 405 for an unsupported method),
//   the port accepts both; see the comments at each case.
// - Four steps whose failure on Polaris would hide the rest of their
//   subtest (the namespace property rotation, the view version summary, a
//   lone surrogate in a table property, and a commit hiding its updates
//   under `__proto__`) run as their own subtests.
// - Polaris lays out a child namespace and a same-named table at the same
//   default path, so table `__proto__`.`constructor` gets an explicit
//   location next to namespace `__proto__`.`constructor`.
import assert from 'node:assert/strict';
import { connect } from 'node:net';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import {
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const tenant = { namespace: ['tenant'] };
const prototypeKeys = [
  '__proto__',
  'constructor',
  'prototype',
  'toString',
  'hasOwnProperty',
  'valueOf',
];
// Inherited members nobody stores: lookups must never find them.
const inheritedOnly = [
  'isPrototypeOf',
  'propertyIsEnumerable',
  'toLocaleString',
  '__defineGetter__',
];
// Properties Polaris and Iceberg Java add to every new table.
const tableDefaults = ['created-at', 'write.parquet.compression-codec'];
const objectPrototypeNames = Object.getOwnPropertyNames(Object.prototype)
  .sort();
const arrayPrototypeNames = Object.getOwnPropertyNames(Array.prototype)
  .sort();
const deepArray = `${'['.repeat(100_000)}${']'.repeat(100_000)}`;
// Polaris keeps the Quarkus default request body limit of 10 MiB.
const bodyLimit = 10 * 1024 * 1024;
const idSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
};
const ordersSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: false, type: 'long' },
    { id: 2, name: 'cents', required: false, type: 'long' },
    { id: 3, name: 'region', required: false, type: 'string' },
  ],
};

/** A map whose prototype-named keys are own, enumerable string entries. */
function hostileMap(tag) {
  return Object.fromEntries(
    prototypeKeys.map((key) => [key, `${tag}:${key}`]),
  );
}

/** Adds [key, value] pairs as own data properties, even `__proto__`. */
function defineOwn(target, entries) {
  for (const [key, value] of entries) {
    Object.defineProperty(target, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return target;
}

function withoutLocation(properties) {
  return Object.fromEntries(
    Object.entries(properties).filter(([key]) => key !== 'location'),
  );
}

/** Table properties without the two defaults Polaris always adds. */
function userProperties(properties) {
  return Object.fromEntries(
    Object.entries(properties).filter(([key]) => !tableDefaults.includes(key)),
  );
}

/** `file:/x` and `file:///x` name the same local path. */
const fileUri = (uri) => uri.replace(/^file:\/(?!\/)/u, 'file:///');

function orderBatches() {
  const random = seededRandom(2626);
  const regions = ['emea', 'amer', 'apac'];
  let next = 1;
  return [40, 25].map((size) => Array.from({ length: size }, () => ({
    id: BigInt(next++),
    cents: BigInt(random.integer(100, 900_000)),
    region: random.pick(regions),
  })));
}

function totals(rows) {
  return [[
    BigInt(rows.length),
    rows.reduce((sum, { cents }) => sum + cents, 0n),
  ]];
}

function assertCleanPrototypes() {
  assert.deepEqual(
    Object.getOwnPropertyNames(Object.prototype).sort(),
    objectPrototypeNames,
  );
  assert.deepEqual(
    Object.getOwnPropertyNames(Array.prototype).sort(),
    arrayPrototypeNames,
  );
  const fresh = {};
  assert.equal(Object.getPrototypeOf(fresh), Object.prototype);
  assert.equal(fresh.polluted, undefined);
  assert.equal(typeof fresh.toString, 'function');
  assert.equal(typeof fresh.hasOwnProperty, 'function');
  assert.equal(String(fresh), '[object Object]');
}

/**
 * A misbehaving REST client transport: rewrites every table commit before
 * it leaves and records the status the catalog answered.
 */
function tamperingFetch(mutate) {
  const statuses = [];
  const tampering = async (input, init = {}) => {
    const isCommit = init.method === 'POST' &&
      typeof init.body === 'string' &&
      /\/namespaces\/[^/]+\/tables\/[^/?]+$/u.test(String(input));
    if (!isCommit) {
      return fetch(input, init);
    }
    const body = parseIcebergJson(init.body);
    mutate(body);
    const response = await fetch(input, {
      ...init,
      body: stringifyIcebergJson(body),
    });
    statuses.push(response.status);
    return response;
  };
  return { fetch: tampering, statuses };
}

/** Sends a hand-written HTTP/1.1 request and returns the raw reply. */
function rawHttp(base, text) {
  const { hostname, port } = new URL(base);
  return new Promise((resolve) => {
    const socket = connect(Number(port), hostname);
    let received = '';
    socket.setEncoding('latin1');
    socket.setTimeout(10_000, () => socket.destroy());
    socket.on('data', (chunk) => {
      received += chunk;
    });
    socket.on('error', () => {});
    socket.on('close', () => resolve(received));
    socket.write(text);
  });
}

/** Polaris HTTP request counts for `POST .../namespaces`, by status. */
async function namespacePostCounts(state) {
  const response = await fetch(`${state.polarisManagement}/q/metrics`);
  const counts = {};
  for (const line of (await response.text()).split('\n')) {
    if (line.startsWith('http_server_requests_seconds_count{') &&
      line.includes('method="POST"') &&
      line.includes('uri="/api/catalog/v1/{prefix}/namespaces"')) {
      const status = /status="([^"]*)"/u.exec(line)[1];
      counts[status] = Number(line.split(' ').at(-1));
    }
  }
  return counts;
}

test('26 reference: hostile REST payloads: prototype keys, 64-bit ids, broken framing, and fuzzed commits', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const batches = orderBatches();
  const orders = { namespace: ['tenant'], name: 'orders' };
  const catalogBase = `${lake.base}/api/catalog`;
  const prefix = `/api/catalog/v1/${lake.catalogName}`;
  let ordersProperties;
  let snapshotIds;

  /** Sends a raw body; `undefined` header values are left out. */
  const send = async (method, path, body, extra = {}) => {
    const headers = Object.fromEntries(Object.entries({
      ...lake.headers(lake.adminToken),
      ...extra,
    }).filter(([, value]) => value !== undefined));
    const target = path.startsWith('/v1/')
      ? `${lake.base}${prefix}${path.slice(3)}`
      : `${lake.base}${path}`;
    let response;
    try {
      response = await fetch(target, {
        method,
        headers,
        ...(body !== undefined && { body }),
        ...(body instanceof ReadableStream && { duplex: 'half' }),
      });
    } catch (error) {
      // The server hung up without an HTTP answer.
      return { status: 0, text: String(error.cause?.code ?? error), body: {} };
    }
    const text = await response.text();
    if (response.status >= 500) {
      lake.serverErrors.push({ path, status: response.status, text });
    }
    let parsed;
    try {
      parsed = text ? parseIcebergJson(text) : undefined;
    } catch {
      parsed = undefined;
    }
    return { status: response.status, headers: response.headers, text,
      body: parsed };
  };
  const namespaceExists = async (encodedName) =>
    (await send('HEAD', `/v1/namespaces/${encodedName}`)).status === 204;
  const commit = (table, text) =>
    send('POST', `/v1/namespaces/tenant/tables/${table}`, text);
  const loadMetadata = async (table) =>
    (await send('GET', `/v1/namespaces/tenant/tables/${table}`)).body
      .metadata;
  const ordersTotals = (suffix = '') => lake.rows(
    `SELECT COUNT(*), SUM(cents) FROM orders ${suffix}`, tenant);
  const assertClientError = (failure, label) => {
    assert.ok(failure.status >= 400 && failure.status < 500,
      `${label}: ${failure.status} ${JSON.stringify(failure.error)}`);
  };
  const tenantProperties = {
    ...hostileMap('ns'),
    owner: 'ingest',
    nul: 'a\u0000b',
  };

  await t.test('store prototype-named keys verbatim on namespaces and views', async () => {
    const properties = tenantProperties;
    const created = await lake.rest('POST', '/v1/namespaces', {
      namespace: ['tenant'],
      properties,
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    assert.deepEqual(withoutLocation(created.body.properties), properties);
    const loaded = await lake.rest('GET', '/v1/namespaces/tenant');
    assert.deepEqual(withoutLocation(loaded.body.properties), properties);
    assert.ok(Object.hasOwn(loaded.body.properties, '__proto__'));
    await catalog.createNamespace(['neighbour'], { owner: 'finance' });

    const conflict = await lake.rest('POST',
      '/v1/namespaces/tenant/properties', {
        updates: { toString: 'again' },
        removals: ['toString'],
      });
    assert.equal(conflict.status, 422);
    // The original refuses `exists`: catalogs on the Iceberg JDBC schema
    // mark namespaces with that key. Polaris has no such reserved key and
    // must store it verbatim like any other.
    const reserved = await lake.rest('POST', '/v1/namespaces', {
      namespace: ['tenant_reserved'],
      properties: { exists: 'false' },
    });
    assert.equal(reserved.status, 200, JSON.stringify(reserved.body));
    assert.deepEqual(withoutLocation((await lake.rest('GET',
      '/v1/namespaces/tenant_reserved')).body.properties), { exists: 'false' });

    // Prototype names are ordinary identifiers.
    for (const namespace of [['__proto__'], ['__proto__', 'constructor']]) {
      assert.equal(
        (await lake.rest('POST', '/v1/namespaces', { namespace })).status,
        200,
      );
    }
    const children = await lake.rest('GET',
      '/v1/namespaces?parent=__proto__');
    assert.deepEqual(children.body.namespaces,
      [['__proto__', 'constructor']]);
    const ctor = { namespace: ['__proto__'], name: 'constructor' };
    // Polaris lays out namespace __proto__.constructor and table
    // __proto__.constructor at the same default path and refuses the
    // overlap (403) for any names, so the table gets the original's folder.
    const protoLocation = (await lake.rest('GET', '/v1/namespaces/__proto__'))
      .body.properties.location.replace(/\/$/u, '');
    await catalog.createTable(ctor, idSchema,
      { location: `${protoLocation}/table-constructor` });
    await catalog.append(ctor, [{ id: 7n }]);
    // Spark needs an existing current namespace; the name is qualified.
    assert.deepEqual(
      await lake.rows('SELECT id FROM `__proto__`.`constructor`', tenant),
      [[7n]]);
    for (const name of ['hasOwnProperty', 'toString', 'valueOf']) {
      assert.equal(await namespaceExists(name), false, name);
      const table = await send('GET',
        `/v1/namespaces/__proto__/tables/${name}`);
      assert.equal(table.status, 404, name);
    }
    assert.equal((await lake.sqlFailure('SELECT id FROM `toString`',
      { namespace: ['__proto__'] })).status, 404);

    const view = await lake.rest('POST', '/v1/namespaces/tenant/views', {
      name: 'v_hostile',
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'v', required: false, type: 'int' }],
      },
      'view-version': {
        'version-id': 1,
        'schema-id': 0,
        'timestamp-ms': 1_780_000_000_000,
        summary: { ...hostileMap('summary'), 'engine-name': 'pentest' },
        representations: [
          { type: 'sql', dialect: 'spark', sql: 'SELECT 1 AS v' },
        ],
        'default-namespace': ['tenant'],
      },
      properties: hostileMap('view'),
    });
    assert.equal(view.status, 200, JSON.stringify(view.body));
    const noop = await lake.rest(
      'POST',
      '/v1/namespaces/tenant/views/v_hostile', {
        requirements: [],
        updates: [
          { action: 'set-properties', updates: { toJSON: 'brief' } },
          {
            action: 'remove-properties',
            removals: ['toJSON', 'isPrototypeOf', 'propertyIsEnumerable'],
          },
        ],
      });
    assert.equal(noop.status, 200, JSON.stringify(noop.body));
    const { body } = await lake.rest('GET',
      '/v1/namespaces/tenant/views/v_hostile');
    assert.deepEqual(body.metadata.properties, hostileMap('view'));
    assertCleanPrototypes();
  });

  await t.test('keep prototype-named keys in a view version summary', {
    todo: 'BUG Iceberg Java (via Polaris): CatalogHandlers.createView() ' +
      'builds the view from schema, properties, default namespace and ' +
      'representations only, so the client\'s view-version summary ' +
      '(engine-name and every other key) is replaced by ' +
      '{"iceberg-version": ...}',
  }, async () => {
    const { body } = await lake.rest('GET',
      '/v1/namespaces/tenant/views/v_hostile');
    assert.deepEqual(body.metadata.versions[0].summary,
      { ...hostileMap('summary'), 'engine-name': 'pentest' });
  });

  await t.test('rotate prototype-named namespace properties in one request', {
    todo: 'BUG Polaris: POST /namespaces/{ns}/properties with both updates ' +
      'and removals answers 409 CommitConflictException "Concurrent ' +
      'modification of namespace: tenant" with no concurrent writer, after ' +
      'persisting the updates and dropping the removals',
  }, async () => {
    // Removing inherited names reports them missing; nothing is "found"
    // on Object.prototype.
    const rotation = [['__proto__', 'rotated'], ['toJSON', 'added']];
    const rotated = await lake.rest('POST', '/v1/namespaces/tenant/properties',
      {
        updates: Object.fromEntries(rotation),
        removals: ['constructor', 'isPrototypeOf', '__defineGetter__'],
      });
    const expected = defineOwn({ ...tenantProperties }, rotation);
    delete expected.constructor;
    const reloaded = await lake.rest('GET', '/v1/namespaces/tenant');
    assert.deepEqual(withoutLocation(reloaded.body.properties), expected);
    assert.equal(rotated.status, 200, JSON.stringify(rotated.body));
    assert.deepEqual(rotated.body.updated.toSorted(),
      ['__proto__', 'toJSON']);
    assert.deepEqual(rotated.body.removed, ['constructor']);
    assert.deepEqual(rotated.body.missing,
      ['isPrototypeOf', '__defineGetter__']);
  });

  await t.test('land orders through a client that smuggles prototype keys into summaries', async () => {
    ordersProperties = {
      ...hostileMap('table'),
      nul: 'x\u0000y',
    };
    const created = await lake.rest('POST', '/v1/namespaces/tenant/tables', {
      name: 'orders',
      schema: ordersSchema,
      properties: ordersProperties,
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    assert.deepEqual(
      Object.keys(created.body.metadata.properties)
        .filter((key) => !Object.hasOwn(ordersProperties, key)).sort(),
      tableDefaults,
    );
    const smuggler = tamperingFetch((body) => {
      for (const update of body.updates ?? []) {
        if (update.action === 'add-snapshot') {
          defineOwn(update.snapshot.summary,
            Object.entries(hostileMap('summary')));
        }
      }
    });
    const client = await lake.connect({ fetch: smuggler.fetch });
    for (const batch of batches) {
      await client.append(orders, batch);
    }
    assert.deepEqual(smuggler.statuses, [200, 200]);

    const metadata = await loadMetadata('orders');
    assert.deepEqual(userProperties(metadata.properties), ordersProperties);
    snapshotIds = metadata.snapshots.map((s) => s['snapshot-id']);
    for (const [index, snapshot] of metadata.snapshots.entries()) {
      const { summary } = snapshot;
      for (const key of prototypeKeys) {
        assert.ok(Object.hasOwn(summary, key), key);
        assert.equal(summary[key], `summary:${key}`);
      }
      assert.equal(summary.operation, 'append');
      assert.equal(summary['added-records'], String(batches[index].length));
    }
    const viaClient = await catalog.loadTableMetadata(orders);
    assert.deepEqual(userProperties(viaClient.metadata.properties),
      ordersProperties);
    const summaries = await lake.rows(
      "SELECT summary['added-records'], summary['__proto__'], " +
        "summary['constructor'], summary['toString'], " +
        "summary['isPrototypeOf'] FROM tenant.orders.snapshots",
      tenant,
    );
    assert.deepEqual(
      summaries.toSorted((a, b) => Number(b[0]) - Number(a[0])),
      batches.map((batch) => [String(batch.length), 'summary:__proto__',
        'summary:constructor', 'summary:toString', null]),
    );

    // Tags named after prototype members are ordinary refs.
    const refs = [
      ['__proto__', snapshotIds[0]],
      ['constructor', snapshotIds[0]],
      ['toString', snapshotIds[1]],
    ];
    for (const [name, id] of refs) {
      const response = await commit('orders', '{"requirements":[],' +
        '"updates":[{"action":"set-snapshot-ref","ref-name":"' + name +
        '","type":"tag","snapshot-id":' + id + '}]}');
      assert.equal(response.status, 200, response.text);
    }
    assert.deepEqual(
      (await lake.rows(
        'SELECT name FROM tenant.orders.refs ORDER BY name',
        tenant,
      )).flat(),
      ['__proto__', 'constructor', 'main', 'toString'],
    );
    assert.deepEqual(await ordersTotals("VERSION AS OF '__proto__'"),
      totals(batches[0]));
    assert.deepEqual(await ordersTotals("VERSION AS OF 'toString'"),
      totals(batches.flat()));
    // Spark has no HTTP status; the shim maps the unknown-ref error.
    assertClientError(await lake.sqlFailure(
      "SELECT COUNT(*) FROM orders VERSION AS OF 'valueOf'", tenant),
    'VERSION AS OF valueOf');
    const absent = await commit('orders', '{"requirements":[{"type":' +
      '"assert-ref-snapshot-id","ref":"hasOwnProperty","snapshot-id":null}' +
      '],"updates":[{"action":"set-properties","updates":{"audit":"ok"}}]}');
    assert.equal(absent.status, 200, absent.text);
    ordersProperties.audit = 'ok';
    const present = await commit('orders', '{"requirements":[{"type":' +
      '"assert-ref-snapshot-id","ref":"constructor","snapshot-id":null}],' +
      '"updates":[{"action":"set-properties","updates":{"audit":"no"}}]}');
    assert.equal(present.status, 409, present.text);
    assert.deepEqual(userProperties((await loadMetadata('orders')).properties),
      ordersProperties);
    assertCleanPrototypes();
  });

  await t.test('keep a lone surrogate in a table property verbatim or refuse it', {
    todo: 'BUG Iceberg Java (via Polaris): Polaris accepts the create (200), ' +
      'then TableMetadataParser.internalWrite() writes the metadata JSON ' +
      'through an OutputStreamWriter(UTF_8) whose encoder replaces the ' +
      'unpaired surrogate, so the property reads back as "a?b"',
  }, async () => {
    // A lone surrogate is not valid Unicode (I-JSON forbids it). The server
    // may refuse it with a 400 or keep it verbatim, but never rewrite it.
    const loneCreate = await lake.rest('POST',
      '/v1/namespaces/tenant/tables', {
        name: 'orders_lone',
        schema: ordersSchema,
        properties: { lone: 'a\ud800b' },
      });
    if (loneCreate.status === 200) {
      assert.equal((await loadMetadata('orders_lone')).properties.lone,
        'a\ud800b');
    } else {
      assert.equal(loneCreate.status, 400, JSON.stringify(loneCreate.body));
      assert.equal(typeof loneCreate.body.error.type, 'string');
    }
  });

  await t.test('resolve duplicate JSON keys last-wins and ignore top-level prototype payloads', async () => {
    const duplicate = await send('POST', '/v1/namespaces',
      '{"namespace":["dup_a"],"namespace":["dup_b"],' +
      '"properties":{"k":"1","k":"2"}}');
    assert.equal(duplicate.status, 200, duplicate.text);
    assert.deepEqual(duplicate.body.namespace, ['dup_b']);
    assert.equal(duplicate.body.properties.k, '2');
    assert.equal(await namespaceExists('dup_a'), false);
    // The second "action" wins, so this is a removal of an absent key.
    const action = await commit('orders', '{"requirements":[],"updates":[' +
      '{"action":"set-properties","updates":{"dup":"set"},' +
      '"action":"remove-properties","removals":["dup"]}]}');
    assert.equal(action.status, 200, action.text);
    // A proxy that reads the first "requirements" would let this through.
    const guarded = await commit('orders', '{"requirements":[],' +
      '"requirements":[{"type":"assert-table-uuid",' +
      '"uuid":"00000000-0000-0000-0000-000000000000"}],' +
      '"updates":[{"action":"set-properties","updates":{"dup":"x"}}]}');
    assert.equal(guarded.status, 409, guarded.text);
    assert.deepEqual(userProperties((await loadMetadata('orders')).properties),
      ordersProperties);

    const evil = await send('POST', '/v1/namespaces',
      '{"__proto__":{"namespace":["evil"]}}');
    assert.equal(evil.status, 400);
    assert.equal(await namespaceExists('evil'), false);
    const tenantLocation = (await lake.rest('GET', '/v1/namespaces/tenant'))
      .body.properties.location;
    const sneaky = await send('POST', '/v1/namespaces/tenant/tables',
      '{"__proto__":{"location":"file:///etc/sneaky",' +
      '"properties":{"owner":"evil"}},"name":"proto_table","schema":' +
      JSON.stringify(idSchema) + '}');
    assert.equal(sneaky.status, 200, sneaky.text);
    // Polaris places the table at <namespace location>/<table name>.
    assert.equal(fileUri(sneaky.body.metadata.location),
      `${fileUri(tenantLocation).replace(/\/$/u, '')}/proto_table`);
    assert.equal(Object.hasOwn(sneaky.body.metadata.properties, 'owner'),
      false);
    const classic = await send('POST', '/v1/namespaces',
      '{"namespace":["classic"],"constructor":{"prototype":' +
      '{"polluted":"yes"}},"properties":{"constructor":"plain"}}');
    assert.equal(classic.status, 200, classic.text);
    assert.deepEqual(withoutLocation(classic.body.properties),
      { constructor: 'plain' });
    assertCleanPrototypes();
  });

  await t.test('refuse a commit whose updates hide under __proto__', {
    todo: 'BUG Iceberg Java (via Polaris): UpdateTableRequestParser.' +
      'fromJson() reads `requirements` and `updates` only when ' +
      'hasNonNull(), so a commit without the required `updates` array is ' +
      'an empty, successful commit (200) instead of a 400; the hidden ' +
      'update itself is not applied',
  }, async () => {
    const hidden = await commit('proto_table', '{"requirements":[],' +
      '"__proto__":{"updates":[{"action":"set-properties",' +
      '"updates":{"owner":"evil"}}]}}');
    assert.equal(
      (await loadMetadata('proto_table')).properties.owner, undefined);
    assert.equal(hidden.status, 400, hidden.text.slice(0, 200));
  });

  await t.test('keep 64-bit snapshot ids exact on refs and requirements, never rounded', async () => {
    // A JavaScript client that used JSON.parse writes String(Number(id)).
    const naive = (value) => String(Number(value));
    const id = snapshotIds.find((candidate) =>
      BigInt(naive(candidate)) !== candidate);
    assert.ok(id !== undefined, 'every snapshot id survives a double');
    const raw = await send('GET', '/v1/namespaces/tenant/tables/orders');
    assert.ok(raw.text.includes(`"snapshot-id":${id}`));
    const before = await loadMetadata('orders');
    const tag = (literal) => commit('orders', '{"requirements":[],' +
      '"updates":[{"action":"set-snapshot-ref","ref-name":"audit",' +
      '"type":"tag","snapshot-id":' + literal + '}]}');
    // `missing`: parsed exactly, then refused as an unknown snapshot (the
    // message must echo every digit); `malformed`: refused while parsing.
    const rejected = [
      [naive(id), 'missing'],
      [Number(id).toExponential(), 'malformed'],
      [`${id}.0`, 'malformed'],
      ['1e19', 'malformed'],
      [`"${id}"`, 'malformed'],
      ['9007199254740993', 'missing'],
      ['9223372036854775807', 'missing'],
      ['9223372036854775808', 'malformed'],
      ['-9223372036854775809', 'malformed'],
      [String((1n << 64n) + id), 'malformed'],
      ['-1', 'missing'],
    ];
    for (const [literal, kind] of rejected) {
      const response = await tag(literal);
      assert.equal(response.status, 400, literal);
      assert.equal(typeof response.body.error.type, 'string', literal);
      if (kind === 'missing') {
        assert.ok(response.body.error.message.includes(literal),
          `${literal}: ${response.body.error.message}`);
      }
    }
    const after = await loadMetadata('orders');
    assert.deepEqual(after['metadata-log'], before['metadata-log']);
    assert.deepEqual(after.refs, before.refs);

    const exact = await tag(String(id));
    assert.equal(exact.status, 200, exact.text);
    assert.equal(exact.body.metadata.refs.audit['snapshot-id'], id);
    const guard = (literal) => commit('orders', '{"requirements":[{' +
      '"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":' +
      literal + '}],"updates":[{"action":"set-properties","updates":' +
      '{"checked":"' + literal + '"}}]}');
    const current = after['current-snapshot-id'];
    assert.equal((await guard(naive(current))).status,
      BigInt(naive(current)) === current ? 200 : 409);
    assert.equal((await guard(String(current))).status, 200);
    ordersProperties.checked = String(current);
    // Removing 2^64 + id must not wrap around to id.
    const wrapped = await commit('orders', '{"requirements":[],"updates":[' +
      '{"action":"remove-snapshots","snapshot-ids":[' +
      ((1n << 64n) + id) + ']}]}');
    assert.ok([200, 400].includes(wrapped.status), wrapped.text);
    const final = await loadMetadata('orders');
    assert.deepEqual(final.snapshots.map((s) => s['snapshot-id']),
      snapshotIds);
    assert.deepEqual(userProperties(final.properties), ordersProperties);
    const at = snapshotIds.indexOf(id);
    assert.deepEqual(await ordersTotals(`VERSION AS OF ${id}`),
      totals(batches.slice(0, at + 1).flat()));
    assertClientError(await lake.sqlFailure(
      `SELECT COUNT(*) FROM orders VERSION AS OF ${naive(id)}`, tenant),
    'VERSION AS OF a rounded id');
  });

  await t.test('reject forged snapshot ids that contradict the manifest list with a 4xx', {
    skip: 'UNSUPPORTED Polaris: the catalog never opens manifest lists, so ' +
      'an add-snapshot whose id (2^53+1, 2^63-1) contradicts its manifest ' +
      'list commits with 200; only -1 is refused (400) by Iceberg ' +
      'TableMetadata ("Current snapshot is not set, but main branch exists")',
  }, () => {});

  await t.test('refuse unpaired surrogates instead of rewriting them to U+FFFD', {
    todo: 'BUG Polaris: namespace and table names with unpaired surrogates ' +
      '(lone\\ud800, lone\\udbff, t\\udc00) are accepted (200) and stored, ' +
      'and the default location derived from them is written by Java\'s ' +
      'UTF-8 path encoding as "?", so distinct names such as t\\udc00 and ' +
      't\\udbff share the directory tenant/t?',
  }, async () => {
    await catalog.createNamespace(['unicode']);
    const responses = [
      await send('POST', '/v1/namespaces', '{"namespace":["lone\\ud800"]}'),
      await send('POST', '/v1/namespaces', '{"namespace":["lone\\udbff"]}'),
      await send('POST', '/v1/namespaces/tenant/tables',
        '{"name":"t\\udc00","schema":' + JSON.stringify(idSchema) + '}'),
    ];
    const property = await send('POST', '/v1/namespaces/unicode/properties',
      '{"updates":{"note":"a\\ud800b","\\udfff":"key"}}');
    const logged = lake.takeServerErrors();
    assert.deepEqual(logged.map(({ status }) => status), []);
    // U+FFFD is a different, legitimate name that nobody created.
    assert.equal(await namespaceExists('lone%EF%BF%BD'), false);
    assert.equal(await catalog.tableExists(
      { namespace: ['tenant'], name: 't�' }), false);
    const stored = (await lake.rest('GET', '/v1/namespaces/unicode')).body
      .properties;
    if (property.status === 200) {
      assert.equal(stored.note, 'a\ud800b');
      assert.equal(stored['\udfff'], 'key');
    } else {
      assert.equal(property.status, 400);
      assert.deepEqual(withoutLocation(stored), {});
    }
    assert.deepEqual(responses.map(({ status }) => status), [400, 400, 400]);
  });

  await t.test('enforce JSON framing: media types, BOM, codings, depth, size, and chunks', {
    todo: 'BUG Polaris: an empty body and a JSON `null` body answer 500 ' +
      'NullPointerException (CreateNamespaceRequest.validate() on null); ' +
      'a plain body labelled `Content-Encoding: gzip` makes Quarkus drop ' +
      'the connection without any HTTP answer; `[]`, an unclosed ' +
      '100,000-deep array, and a 100,000-deep value answer 400 with an ' +
      'empty body instead of an Iceberg error object; and a body over the ' +
      '10 MiB limit is cut off with an immediate close instead of a ' +
      'lingering close (RFC 9112 9.6), so the client sees a reset ' +
      '(status 0 here) rather than the 413',
  }, async () => {
    const encoder = new TextEncoder();
    const create = (name, extra = '') => `{"namespace":["${name}"]${extra}}`;
    const cases = [
      // RFC 9110 8.3: without Content-Type a recipient MAY sniff the data.
      ['f_none', encoder.encode(create('f_none')),
        { 'content-type': undefined }, [200, 415]],
      ['f_text', create('f_text'), { 'content-type': 'text/plain' }, [415]],
      ['f_form', 'namespace=f_form',
        { 'content-type': 'application/x-www-form-urlencoded' }, [415]],
      ['f_jsonx', create('f_jsonx'),
        { 'content-type': 'application/jsonx' }, [415]],
      ['f_upper', create('f_upper'),
        { 'content-type': 'APPLICATION/JSON; charset=UTF-8' }, [200]],
      // A +json vendor type may be read as JSON or refused as unsupported.
      ['f_suffix', create('f_suffix'),
        { 'content-type': 'application/vnd.tenant+json' }, [200, 415]],
      // Decoding the declared charset correctly is harmless.
      ['f_utf16', Buffer.from(create('f_utf16'), 'utf16le'),
        { 'content-type': 'application/json; charset=utf-16le' },
        [200, 400, 415]],
      // RFC 8259 8.1: parsers MAY ignore a byte order mark.
      ['f_bom', `﻿${create('f_bom')}`, {}, [200, 400]],
      // Decoding a supported content coding correctly is harmless.
      ['f_gzip', gzipSync(create('f_gzip')),
        { 'content-encoding': 'gzip' }, [200, 400, 415]],
      // The server may reject an unsupported coding (RFC 9110 8.4.1) or
      // read the identity body; it must not read anything else.
      ['f_coded', create('f_coded'), { 'content-encoding': 'gzip' },
        [200, 400, 415]],
      ['f_empty', '', {}, [400]],
      ['f_null', 'null', {}, [400]],
      ['f_array', '[]', {}, [400]],
      ['f_unclosed', '['.repeat(100_000), {}, [400]],
      ['f_deep_value', create('f_deep_value',
        `,"properties":{"k":${deepArray}}`), {}, [400]],
      // An unknown member may be skipped, or refused by a parser depth
      // limit; either way the request must not crash the server.
      ['f_deep_ignored', create('f_deep_ignored', `,"x":${deepArray}`), {},
        [200, 400]],
    ];
    // Every case runs; the differences are compared at the end.
    const problems = [];
    for (const [name, body, headers, statuses] of cases) {
      const response = await send('POST', '/v1/namespaces', body, headers);
      if (!statuses.includes(response.status)) {
        problems.push(`${name}: ${response.status} ` +
          response.text.slice(0, 120));
      } else if (response.status >= 400 &&
        typeof response.body?.error?.type !== 'string') {
        problems.push(`${name}: ${response.status} without an error object`);
      }
      if (await namespaceExists(name) !== (response.status === 200)) {
        problems.push(`${name}: exists does not match ${response.status}`);
      }
    }

    const oversized = await send('POST', '/v1/namespaces',
      create('f_huge', `,"pad":"${'x'.repeat(bodyLimit + 1024 * 1024)}"`));
    if (oversized.status !== 413) {
      problems.push(`f_huge: ${oversized.status} ${oversized.text}`);
    } else {
      assert.equal(oversized.headers.get('connection'), 'close');
    }
    let pulls = 0;
    const streamed = await send('POST', '/v1/namespaces', new ReadableStream({
      start(controller) {
        controller.enqueue(encoder.encode('{"namespace":["f_stream"],"p":"'));
      },
      pull(controller) {
        pulls += 1;
        if (pulls > bodyLimit / (128 * 1024) + 8) {
          controller.enqueue(encoder.encode('"}'));
          controller.close();
          return;
        }
        controller.enqueue(encoder.encode('x'.repeat(128 * 1024)));
      },
    }));
    if (streamed.status !== 413) {
      problems.push(`f_stream: ${streamed.status} ${streamed.text}`);
    }
    for (const name of ['f_huge', 'f_stream']) {
      assert.equal(await namespaceExists(name), false, name);
    }

    // One byte per chunk splits every multi-byte UTF-8 sequence.
    const name = 'f_chunk_ü€😀';
    const bytes = encoder.encode(JSON.stringify({
      namespace: [name],
      properties: { emoji: '😀€ü' },
    }));
    const chunked = await send('POST', '/v1/namespaces', new ReadableStream({
      start(controller) {
        for (let index = 0; index < bytes.length; index += 1) {
          controller.enqueue(bytes.slice(index, index + 1));
        }
        controller.close();
      },
    }));
    assert.equal(chunked.status, 200, chunked.text);
    assert.deepEqual(chunked.body.namespace, [name]);
    assert.equal(chunked.body.properties.emoji, '😀€ü');
    assert.equal(await namespaceExists(encodeURIComponent(name)), true);

    // Content-Length together with chunked framing is a smuggling attempt.
    const { host } = new URL(lake.base);
    const body = create('f_smuggled');
    const reply = await rawHttp(lake.base, [
      `POST ${prefix}/namespaces HTTP/1.1`,
      `Host: ${host}`,
      `Authorization: Bearer ${lake.adminToken}`,
      `Polaris-Realm: ${lake.state.realm}`,
      'Content-Type: application/json',
      'Content-Length: 4',
      'Transfer-Encoding: chunked',
      '',
      body.length.toString(16),
      body,
      '0',
      '',
      '',
    ].join('\r\n'));
    assert.match(reply, /^HTTP\/1\.1 400 /u);
    assert.equal(await namespaceExists('f_smuggled'), false);

    // A view either refuses 100k levels outright (parser depth limit) or
    // drops the unknown member; it must never store it.
    const view = await send('POST', '/v1/namespaces/tenant/views',
      '{"name":"v_deep","schema":{"type":"struct","schema-id":0,' +
      '"fields":[{"id":1,"name":"v","required":false,"type":"int"}]},' +
      '"view-version":{"version-id":1,"schema-id":0,"timestamp-ms":' +
      '1780000000000,"summary":{},"representations":[{"type":"sql",' +
      `"dialect":"spark","sql":"SELECT 1 AS v","x":${deepArray}}],` +
      '"default-namespace":["tenant"]},"properties":{}}');
    assert.ok([200, 400].includes(view.status), view.text.slice(0, 200));
    const loaded = await lake.rest('GET',
      '/v1/namespaces/tenant/views/v_deep');
    if (view.status === 200) {
      assert.deepEqual(loaded.body.metadata.versions[0].representations,
        [{ type: 'sql', dialect: 'spark', sql: 'SELECT 1 AS v' }]);
    } else {
      assert.equal(loaded.status, 404);
    }
    assert.deepEqual(problems, []);
    lake.assertNoServerErrors();
  });

  await t.test('answer deeply nested commit payloads with 400, not a stack overflow', async () => {
    lake.takeServerErrors();
    const scratch = { namespace: ['tenant'], name: 'scratch' };
    await catalog.createTable(scratch, idSchema);
    await catalog.append(scratch, [{ id: 1n }]);
    const before = await loadMetadata('scratch');
    const [snapshot] = before.snapshots;
    const extra = `,"x-extra":${deepArray}`;
    const snapshotUpdate = stringifyIcebergJson({
      action: 'add-snapshot',
      snapshot: {
        ...snapshot,
        'snapshot-id': 4242,
        'parent-snapshot-id': snapshot['snapshot-id'],
        'sequence-number': 2,
      },
    }).slice(0, -2) + `${extra}}}`;
    const updates = [
      '{"action":"add-sort-order","sort-order":{"order-id":1,' +
        `"fields":[]${extra}}}`,
      `{"action":"add-spec","spec":{"spec-id":1,"fields":[]${extra}}}`,
      '{"action":"add-schema","schema":{"type":"struct","schema-id":1,' +
        '"fields":[{"id":1,"name":"id","required":false,"type":"long"' +
        `${extra}}]}}`,
      '{"action":"add-encryption-key","encryption-key":{"key-id":"k1",' +
        `"encrypted-key-metadata":"AAAA"${extra}}}`,
      snapshotUpdate,
    ];
    const responses = [];
    for (const update of updates) {
      responses.push(await commit('scratch',
        `{"requirements":[],"updates":[${update}]}`));
    }
    responses.push(await send('POST', '/v1/transactions/commit',
      '{"table-changes":[{"identifier":{"namespace":["tenant"],' +
      `"name":"scratch"},"requirements":[],"updates":[${updates[0]}]}]}`));
    const logged = lake.takeServerErrors();
    for (const [index, response] of responses.entries()) {
      assert.ok(response.status === 400 || (response.status === 200 &&
        !response.text.includes('x-extra')),
      `payload ${index} answered ${response.status}`);
    }
    assert.deepEqual(logged.map(({ status }) => status), []);
  });

  await t.test('apply commits literally: unknown actions, absent removals, set-then-remove, overrides', async () => {
    const before = await loadMetadata('orders');
    const updates = (...list) => commit('orders',
      `{"requirements":[],"updates":[${list.join(',')}]}`);
    for (const action of ['constructor', '__proto__', 'toString',
      'drop-table', 'set-current-snapshot']) {
      const response = await updates(`{"action":"${action}"}`);
      assert.equal(response.status, 400, action);
      assert.equal(typeof response.body.error.type, 'string', action);
    }
    for (const type of ['toString', 'assert-nothing']) {
      const response = await commit('orders',
        `{"requirements":[{"type":"${type}"}],"updates":[]}`);
      assert.equal(response.status, 400, type);
    }
    assert.deepEqual((await loadMetadata('orders'))['metadata-log'],
      before['metadata-log']);

    const absent = await updates('{"action":"remove-properties",' +
      `"removals":${JSON.stringify(['nope', ...inheritedOnly])}}`);
    assert.equal(absent.status, 200, absent.text);
    assert.deepEqual(userProperties(absent.body.metadata.properties),
      ordersProperties);
    const setThenRemove = await updates(
      '{"action":"set-properties","updates":{"flip":"on"}}',
      '{"action":"remove-properties","removals":["flip"]}',
    );
    assert.equal(Object.hasOwn(setThenRemove.body.metadata.properties,
      'flip'), false);
    const removeThenSet = await updates(
      '{"action":"remove-properties","removals":["flop"]}',
      '{"action":"set-properties","updates":{"flop":"on"}}',
    );
    assert.equal(removeThenSet.body.metadata.properties.flop, 'on');
    const dropProto = await updates(
      '{"action":"remove-properties","removals":["__proto__"]}');
    ordersProperties.flop = 'on';
    delete ordersProperties.__proto__;
    assert.equal(Object.hasOwn(ordersProperties, '__proto__'), false);
    assert.deepEqual(userProperties(dropProto.body.metadata.properties),
      ordersProperties);

    // Method-override headers and parameters are not methods. An existing
    // resource without that method may answer 404 or, more precisely,
    // 405 (RFC 9110 15.5.6).
    const notAllowed = [404, 405];
    const overrides = {
      'x-http-method-override': 'DELETE',
      'x-http-method': 'DELETE',
      'x-method-override': 'DELETE',
    };
    const viaPost = await send('POST',
      '/v1/namespaces/neighbour?_method=DELETE', '{}', overrides);
    assert.ok(notAllowed.includes(viaPost.status), `${viaPost.status}`);
    const viaGet = await send('GET',
      '/v1/namespaces/neighbour?_method=DELETE', undefined, overrides);
    assert.equal(viaGet.status, 200);
    const viaCommit = await send('POST',
      '/v1/namespaces/tenant/tables/orders?_method=DELETE',
      '{"requirements":[],"updates":[]}', overrides);
    assert.equal(viaCommit.status, 200, viaCommit.text);
    for (const method of ['PUT', 'PATCH']) {
      const response = await send(method, '/v1/namespaces/neighbour', '{}');
      assert.ok(notAllowed.includes(response.status),
        `${method}: ${response.status}`);
    }
    assert.equal(await namespaceExists('neighbour'), true);
    assert.equal(await catalog.tableExists(orders), true);
    assert.deepEqual(await ordersTotals(), totals(batches.flat()));
    lake.assertNoServerErrors();
  });

  await t.test('log an upload the client abandons as a client error, not a 500', async () => {
    // Polaris counts every request by status in its HTTP metrics; a 5xx
    // there is what the original's server error log would have shown.
    const before = await namespacePostCounts(lake.state);
    const encoder = new TextEncoder();
    const controller = new AbortController();
    const upload = fetch(`${lake.base}${prefix}/namespaces`, {
      method: 'POST',
      headers: lake.headers(lake.adminToken),
      duplex: 'half',
      signal: controller.signal,
      body: new ReadableStream({
        start(stream) {
          stream.enqueue(encoder.encode(
            '{"namespace":["abandoned"],"pad":"'));
        },
      }),
    }).then(() => 'answered', (error) => error.name);
    // No active-request gauge: give the upload time to reach the server.
    await new Promise((resolve) => setTimeout(resolve, 300));
    controller.abort();
    const outcome = await upload;
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    const after = await namespacePostCounts(lake.state);
    const delta = Object.fromEntries(Object.keys(after)
      .map((status) => [status, after[status] - (before[status] ?? 0)])
      .filter(([, count]) => count > 0));
    assert.equal(outcome, 'AbortError');
    assert.equal(await namespaceExists('abandoned'), false);
    assert.deepEqual(
      Object.keys(delta).filter((status) => status.startsWith('5')), [],
      JSON.stringify(delta));
    assert.ok(Object.keys(delta).length > 0,
      `the abandoned upload was never counted: ${JSON.stringify(delta)}`);
  });

  await t.test('keep serving with clean prototypes and default properties', async () => {
    const health = await fetch(`${lake.state.polarisManagement}/q/health`);
    assert.equal(health.status, 200);
    await health.body?.cancel();
    assert.deepEqual(await ordersTotals(), totals(batches.flat()));
    assert.deepEqual(userProperties((await loadMetadata('orders')).properties),
      ordersProperties);
    const neighbour = await lake.rest('GET', '/v1/namespaces/neighbour');
    assert.deepEqual(withoutLocation(neighbour.body.properties),
      { owner: 'finance' });
    // Brand-new objects get only defaults: nothing leaked into them.
    const fresh = await lake.rest('POST', '/v1/namespaces',
      { namespace: ['fresh'] });
    assert.deepEqual(Object.keys(fresh.body.properties), ['location']);
    await lake.execute('CREATE TABLE fresh_table (id BIGINT)',
      { namespace: ['fresh'] });
    const { metadata } = await catalog.loadTableMetadata(
      { namespace: ['fresh'], name: 'fresh_table' });
    for (const key of [...prototypeKeys, 'polluted', 'audit', 'checked',
      'flop', 'lone', 'nul']) {
      assert.equal(Object.hasOwn(metadata.properties, key), false, key);
    }
    assert.equal(Object.hasOwn(metadata.refs ?? {}, '__proto__'), false);
    assertCleanPrototypes();
    // The REST client still works end to end.
    assert.equal((await fetch(`${catalogBase}/v1/config?warehouse=` +
      lake.catalogName, { headers: lake.headers(lake.adminToken) })).status,
    200);
    lake.assertNoServerErrors();
  });
});
