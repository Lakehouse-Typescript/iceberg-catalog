// Workflow 17: semi-structured product events.
//
// A mobile SDK sends events with a nested device context, a cart (a list of
// structs), free-form attributes (a map), an experiment assignment nested
// four levels deep (struct -> map -> list -> struct), and the raw JSON body
// the SDK posted. The analytics team explodes carts with UNNEST, reads map
// keys that may be missing, parses JSON with from_json, get_json_object,
// and VARIANT functions while tolerating malformed rows, and evolves the
// nested schema in place. Old files must keep reading under the new schema,
// HTTP SQL must encode nested values exactly like an in-process session, and
// nested result values must be accepted back as parameters.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  money,
  normalizeSqlRows,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const systems = ['ios', 'android', 'web'];
const countries = ['DE', 'IN', 'US', 'BR', 'JP'];
const skus = ['SKU-A', 'SKU-B', 'SKU-C', 'SKU-D', 'SKU-É'];
const sources = ['google', 'newsletter', 'tiktok'];
const emojiKey = 'emoji 🔑';

const createEvents = `
  CREATE TABLE events (
    event_id BIGINT NOT NULL,
    ctx STRUCT<device: STRUCT<os: STRING, ver: INT>, geo: STRING>,
    items ARRAY<STRUCT<sku: STRING, qty: INT>>,
    attrs MAP<STRING, STRING>,
    exp STRUCT<arms: MAP<STRING, ARRAY<STRUCT<variant: STRING,
      weight: INT>>>>,
    payload STRING
  )`;

/** Generates SDK events with every flavor of missing nested data. */
function generateEvents(count, firstId) {
  const random = seededRandom(17 + firstId);
  return Array.from({ length: count }, (_, index) => {
    const eventId = BigInt(firstId + index);
    let ctx = null;
    if (!random.chance(0.08)) {
      ctx = {
        device: random.chance(0.05)
          ? null
          : { os: random.pick(systems), ver: random.integer(1, 20) },
        geo: random.chance(0.1) ? null : random.pick(countries),
      };
    }
    let items = null;
    if (random.chance(0.15)) {
      items = [];
    } else if (!random.chance(0.1)) {
      items = Array.from({ length: random.integer(1, 4) }, () =>
        (random.chance(0.03)
          ? null
          : { sku: random.pick(skus), qty: random.integer(1, 5) }));
    }
    let attrs = null;
    if (random.chance(0.1)) {
      attrs = new Map();
    } else if (!random.chance(0.1)) {
      attrs = new Map();
      if (random.chance(0.7)) {
        attrs.set('utm_source', random.pick(sources));
      }
      if (random.chance(0.5)) {
        attrs.set('ab', random.pick(['A', 'B']));
      }
      if (random.chance(0.2)) {
        attrs.set(emojiKey, '✓');
      }
    }
    let exp = null;
    if (!random.chance(0.2)) {
      const arms = new Map();
      for (const surface of ['checkout', 'search']) {
        if (random.chance(0.6)) {
          arms.set(surface, random.chance(0.1)
            ? null
            : Array.from({ length: random.integer(1, 2) }, () => ({
              variant: random.pick(['control', 'treatment']),
              weight: random.integer(1, 100),
            })));
        }
      }
      exp = { arms };
    }
    const priceCents = BigInt(random.integer(1, 99_999));
    const userId = random.integer(1, 5_000);
    const tags = ['x', 'y', 'z'].slice(0, random.integer(0, 3));
    let payload;
    let json;
    const shape = random.next();
    if (shape < 0.7) {
      json = { priceCents, tags, userId };
      payload = `{"price": ${money(priceCents)}, "tags": ` +
        `${JSON.stringify(tags)}, "user": {"id": ${userId}}}`;
    } else if (shape < 0.8) {
      payload = '{"price": 1.00, "tags": [unterminated';
    } else if (shape < 0.9) {
      payload = null;
    } else {
      json = { tags: null };
      payload = '{"tags": "not-a-list"}';
    }
    return { eventId, ctx, items, attrs, exp, payload, json };
  });
}

function eventRow(event) {
  return {
    event_id: event.eventId,
    ctx: event.ctx,
    items: event.items,
    attrs: event.attrs,
    exp: event.exp,
    payload: event.payload,
  };
}

function tally(values) {
  const counts = new Map();
  for (const value of values) {
    counts.set(value, (counts.get(value) ?? 0n) + 1n);
  }
  return [...counts].sort(([left], [right]) => {
    if (left === right) {
      return 0;
    }
    if (left === null) {
      return -1;
    }
    if (right === null) {
      return 1;
    }
    return left < right ? -1 : 1;
  });
}

function flattenIds(type, path = []) {
  if (typeof type !== 'object') {
    return [];
  }
  if (type.type === 'struct') {
    return type.fields.flatMap((field) => [
      [field.id, [...path, field.name].join('.')],
      ...flattenIds(field.type, [...path, field.name]),
    ]);
  }
  if (type.type === 'list') {
    return [
      [type['element-id'], [...path, 'element'].join('.')],
      ...flattenIds(type.element, [...path, 'element']),
    ];
  }
  return [
    [type['key-id'], [...path, 'key'].join('.')],
    [type['value-id'], [...path, 'value'].join('.')],
    ...flattenIds(type.value, [...path, 'value']),
  ];
}

test('17 nested SDK events: UNNEST, map lookups, JSON, VARIANT, and nested evolution', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['product'] };
  const events = { namespace: ['product'], name: 'events' };
  const firstGeneration = generateEvents(240, 1);
  const backendEvent = {
    eventId: 10_000n,
    ctx: { device: { os: 'backend', ver: 1 }, geo: 'SG' },
    items: [{ sku: 'SKU-Z', qty: 9 }],
    attrs: new Map([['utm_source', 'server']]),
    exp: null,
    payload: null,
    json: undefined,
  };
  const all = [...firstGeneration, backendEvent];
  let firstSnapshot;

  await t.test('create the nested events table with SQL DDL', async () => {
    await catalog.createNamespace(['product'], { owner: 'growth-analytics' });
    await lake.execute(createEvents, sql);
    const { metadata } = await catalog.loadTableMetadata(events);
    const ids = flattenIds(metadata.schemas[0]);
    assert.deepEqual(ids.map(([id]) => id), ids.map((_, index) => index + 1));
    assert.deepEqual(ids.map(([, path]) => path).slice(0, 6), [
      'event_id', 'ctx', 'ctx.device', 'ctx.device.os', 'ctx.device.ver',
      'ctx.geo',
    ]);
    assert.equal(ids.at(-1)[1], 'payload');
  });

  await t.test('land SDK events and a backend event with nested parameters', async () => {
    await catalog.append(events, firstGeneration.map(eventRow));
    const written = await lake.execute(
      'INSERT INTO events (event_id, ctx, items, attrs) VALUES ' +
        '($1, $2, $3, $4)',
      {
        ...sql,
        parameters: [
          backendEvent.eventId,
          backendEvent.ctx,
          backendEvent.items,
          { $type: 'map', entries: [...backendEvent.attrs] },
        ],
      },
    );
    assert.equal(written.rowsAffected, 1n);
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM events', sql);
    assert.equal(count, BigInt(all.length));
    firstSnapshot = (await catalog.loadTableMetadata(events))
      .metadata['current-snapshot-id'];
  });

  await t.test('navigate structs and look up present and missing map keys', async () => {
    assert.deepEqual(
      await lake.rows(
        'SELECT ctx.device.os, COUNT(*) FROM events ' +
          'GROUP BY ctx.device.os ORDER BY 1',
        sql,
      ),
      tally(all.map(({ ctx }) => ctx?.device?.os ?? null)),
    );
    const [[google, missing, emoji, emptyMaps]] = await lake.rows(
      "SELECT COUNT_IF(attrs['utm_source'] = 'google'), " +
        "COUNT(attrs['no-such-key']), COUNT(attrs['" + emojiKey + "']), " +
        'COUNT_IF(CARDINALITY(attrs) = 0) FROM events',
      sql,
    );
    assert.equal(google, BigInt(all.filter(({ attrs }) =>
      attrs?.get('utm_source') === 'google').length));
    assert.equal(missing, 0n);
    assert.equal(emoji, BigInt(all.filter(({ attrs }) =>
      attrs?.has(emojiKey)).length));
    assert.equal(emptyMaps, BigInt(all.filter(({ attrs }) =>
      attrs?.size === 0).length));
    assert.deepEqual(
      await lake.rows(
        "SELECT exp.arms['checkout'][0].variant, COUNT(*) FROM events " +
          "WHERE CARDINALITY(exp.arms['checkout']) > 0 GROUP BY 1 ORDER BY 1",
        sql,
      ),
      tally(all.flatMap(({ exp }) => {
        const arms = exp?.arms.get('checkout');
        return arms?.length ? [arms[0].variant] : [];
      })),
    );
  });

  await t.test('explode carts with UNNEST WITH ORDINALITY', async () => {
    const totals = new Map();
    for (const { items } of all) {
      for (const item of items ?? []) {
        if (item) {
          const total = totals.get(item.sku) ?? [0n, 0n];
          totals.set(item.sku, [total[0] + BigInt(item.qty), total[1] + 1n]);
        }
      }
    }
    assert.deepEqual(
      await lake.rows(
        'SELECT u.item.sku, SUM(u.item.qty), COUNT(*) FROM events e ' +
          'CROSS JOIN UNNEST(e.items) WITH ORDINALITY AS u(item, pos) ' +
          'WHERE u.item IS NOT NULL GROUP BY u.item.sku ORDER BY 1',
        sql,
      ),
      [...totals].sort(([left], [right]) => (left < right ? -1 : 1))
        .map(([sku, [qty, lines]]) => [sku, qty, lines]),
    );
    const longest = all.reduce((max, { items }) =>
      Math.max(max, items?.length ?? 0), 0);
    const sample = all.find(({ items }) => items?.length === longest);
    assert.deepEqual(
      await lake.rows(
        'SELECT u.pos FROM events e CROSS JOIN UNNEST(e.items) ' +
          'WITH ORDINALITY AS u(item, pos) WHERE e.event_id = $1 ' +
          'ORDER BY u.pos',
        { ...sql, parameters: [sample.eventId] },
      ),
      sample.items.map((_, index) => [BigInt(index + 1)]),
    );
    const [[kept, unmatched]] = await lake.rows(
      'SELECT COUNT(*), COUNT_IF(u.pos IS NULL) FROM events e ' +
        'LEFT JOIN UNNEST(e.items) WITH ORDINALITY AS u(item, pos) ON TRUE',
      sql,
    );
    assert.equal(kept, BigInt(all.reduce((sum, { items }) =>
      sum + Math.max(items?.length ?? 0, 1), 0)));
    assert.equal(unmatched, BigInt(all.filter(({ items }) =>
      !items?.length).length));
  });

  await t.test('unnest map attributes into key and value rows', async () => {
    assert.deepEqual(
      await lake.rows(
        'SELECT m.key, COUNT(*) FROM events CROSS JOIN UNNEST(attrs) m ' +
          'GROUP BY m.key ORDER BY 1',
        sql,
      ),
      tally(all.flatMap(({ attrs }) => [...(attrs?.keys() ?? [])])),
    );
  });

  await t.test('reject an out-of-range array index instead of guessing', async () => {
    const empty = all.find(({ items }) => items?.length === 0);
    const failure = await lake.sqlFailure(
      'SELECT items[0].sku FROM events WHERE event_id = $1',
      { ...sql, parameters: [empty.eventId] },
    );
    assert.equal(failure.status, 400);
    assert.equal(failure.error.sqlCode, 'INVALID_ARRAY_INDEX');
  });

  await t.test('parse JSON payloads while tolerating malformed rows', async () => {
    const userIds = await lake.rows(
      "SELECT event_id, get_json_object(payload, '$.user.id') FROM events " +
        'ORDER BY event_id',
      sql,
    );
    assert.deepEqual(userIds, all.map(({ eventId, json }) =>
      [eventId, json?.userId === undefined ? null : String(json.userId)]));
    const valid = all.filter(({ json }) => json?.priceCents !== undefined);
    const [[revenue, parsed]] = await lake.rows(
      "SELECT SUM(from_json(payload, 'price DECIMAL(10,2), tags " +
        "ARRAY<STRING>').price), COUNT(from_json(payload, 'price " +
        "DECIMAL(10,2)')) FROM events",
      sql,
    );
    assert.equal(
      revenue,
      money(valid.reduce((sum, { json }) => sum + json.priceCents, 0n)),
    );
    assert.equal(parsed, BigInt(all.filter(({ json }) => json).length));
    const rendered = await lake.rows(
      "SELECT event_id, to_json(from_json(payload, 'price DECIMAL(10,2), " +
        "tags ARRAY<STRING>')) FROM events WHERE get_json_object(payload, " +
        "'$.user.id') IS NOT NULL ORDER BY event_id",
      sql,
    );
    assert.deepEqual(rendered, valid.map(({ eventId, json }) => [
      eventId,
      `{"price":${money(json.priceCents)},"tags":${JSON.stringify(json.tags)}}`,
    ]));
    const variants = await lake.rows(
      "SELECT event_id, try_variant_get(parse_json(payload), '$.user.id', " +
        "'bigint'), try_variant_get(parse_json(payload), '$.tags', 'int') " +
        "FROM events WHERE get_json_object(payload, '$') IS NOT NULL " +
        'ORDER BY event_id',
      sql,
    );
    assert.deepEqual(
      variants,
      all.filter(({ json }) => json).map(({ eventId, json }) => [
        eventId,
        json.userId === undefined ? null : BigInt(json.userId),
        null,
      ]),
    );
    const strict = await lake.sqlFailure(
      'SELECT parse_json(payload) FROM events WHERE event_id = $1',
      {
        ...sql,
        parameters: [all.find(({ payload }) =>
          payload?.includes('unterminated')).eventId],
      },
    );
    assert.equal(strict.status, 400);
    assert.equal(strict.error.sqlCode, 'INVALID_ARGUMENT');
  });

  await t.test('store parsed documents in a v3 VARIANT column', async () => {
    await lake.execute(
      'CREATE TABLE documents (event_id BIGINT, doc VARIANT) ' +
        "TBLPROPERTIES ('format-version' = '3')",
      sql,
    );
    const stored = await lake.execute(
      'INSERT INTO documents SELECT event_id, parse_json(payload) ' +
        "FROM events WHERE get_json_object(payload, '$') IS NOT NULL",
      sql,
    );
    const documents = all.filter(({ json }) => json);
    assert.equal(stored.rowsAffected, BigInt(documents.length));
    const [[users, prices]] = await lake.rows(
      "SELECT SUM(try_variant_get(doc, '$.user.id', 'bigint')), " +
        "COUNT(try_variant_get(doc, '$.price', 'decimal(10,2)')) " +
        'FROM documents',
      sql,
    );
    assert.equal(users, documents.reduce((sum, { json }) =>
      sum + BigInt(json.userId ?? 0), 0n));
    assert.equal(prices, BigInt(documents.filter(({ json }) =>
      json.priceCents !== undefined).length));
    const scanned = await collect(catalog.scan(
      { namespace: ['product'], name: 'documents' }));
    assert.equal(scanned.length, documents.length);
    assert.ok(scanned.every(({ doc }) =>
      doc.metadata instanceof Uint8Array && doc.value instanceof Uint8Array));
  });

  await t.test('copy a VARIANT value through its HTTP wire form', async () => {
    const documents = all.filter(({ json }) => json);
    const sample = documents.find(({ json }) => json.userId !== undefined);
    const response = await lake.sqlRequest(
      'SELECT doc FROM documents WHERE event_id = $1',
      { ...sql, parameters: [{ $type: 'bigint', value: `${sample.eventId}` }] },
    );
    const [[wireDocument]] = (await response.json()).rows;
    assert.equal(wireDocument.kind, 'variant');
    await lake.execute('INSERT INTO documents VALUES (-1, $1)', {
      ...sql,
      parameters: [wireDocument],
    });
    assert.deepEqual(
      await lake.rows(
        "SELECT variant_get(doc, '$.user.id', 'bigint') FROM documents " +
          'WHERE event_id = -1',
        sql,
      ),
      [[BigInt(sample.json.userId)]],
    );
  });

  const secondGeneration = generateEvents(60, 20_000).map((event, index) => ({
    ...event,
    ctx: event.ctx && {
      device: event.ctx.device && {
        platform: event.ctx.device.os,
        ver: 4_000_000_000n + BigInt(index),
      },
      country: event.ctx.geo,
      app_version: `7.${index % 3}`,
    },
    items: event.items?.map((item) => item && {
      sku: item.sku,
      qty: 3_000_000_000n + BigInt(item.qty),
      price: money(BigInt(index * 100 + item.qty)),
    }) ?? null,
  }));

  await t.test('evolve nested fields without rewriting old files', async () => {
    await catalog.updateSchema(events, (update) => update
      .addColumn('app_version', 'string', { parent: 'ctx' })
      .renameColumn('ctx.geo', 'country')
      .updateColumn('ctx.device.ver', 'long')
      .updateColumn('items.element.qty', 'long'));
    await catalog.updateSchema(events, (update) => update
      .addColumn('price', 'decimal(10,2)', { parent: 'items.element' })
      .renameColumn('ctx.device.os', 'platform'));
    const { metadata } = await catalog.loadTableMetadata(events);
    const current = metadata.schemas.find((schema) =>
      schema['schema-id'] === metadata['current-schema-id']);
    const ids = new Map(flattenIds(current).map(([id, path]) => [path, id]));
    assert.equal(ids.get('ctx.device.platform'), 4);
    assert.equal(ids.get('ctx.country'), 6);
    assert.equal(ids.get('ctx.app_version'), 22);
    assert.equal(ids.get('items.element.price'), 23);

    await catalog.append(events, secondGeneration.map(eventRow));
    const both = [
      ...all.map(({ ctx }) => ctx?.device?.os ?? null),
      ...secondGeneration.map(({ ctx }) => ctx?.device?.platform ?? null),
    ];
    assert.deepEqual(
      await lake.rows(
        'SELECT ctx.device.platform, COUNT(*) FROM events GROUP BY 1 ' +
          'ORDER BY 1',
        sql,
      ),
      tally(both),
    );
    const [[quantity, priced, versions, apps]] = await lake.rows(
      'SELECT SUM(u.item.qty), COUNT(u.item.price), ' +
        'COUNT(DISTINCT e.ctx.device.ver), COUNT(e.ctx.app_version) ' +
        'FROM events e LEFT JOIN UNNEST(e.items) AS u(item) ON TRUE',
      sql,
    );
    const lines = [...all, ...secondGeneration].flatMap(({ items }) =>
      (items ?? []).filter(Boolean));
    assert.equal(quantity, lines.reduce((sum, { qty }) =>
      sum + BigInt(qty), 0n));
    assert.equal(priced, BigInt(lines.filter(({ price }) => price).length));
    const allVersions = new Set([
      ...all.map(({ ctx }) => ctx?.device?.ver),
      ...secondGeneration.map(({ ctx }) => ctx?.device?.ver),
    ].filter((value) => value !== undefined && value !== null)
      .map(String));
    assert.equal(versions, BigInt(allVersions.size));
    assert.ok(apps > 0n);

    const old = await lake.query(
      'SELECT ctx.geo, ctx.device.ver FROM events VERSION AS OF $1 ' +
        'WHERE event_id = 1',
      { ...sql, parameters: [firstSnapshot] },
    );
    assert.deepEqual(old.columns, ['geo', 'ver']);
    assert.deepEqual(old.types, ['string', 'int']);
    assert.deepEqual(old.rows, [[
      firstGeneration[0].ctx?.geo ?? null,
      firstGeneration[0].ctx?.device?.ver ?? null,
    ]]);
  });

  await t.test('project nested paths with the TypeScript client', async () => {
    const projected = await collect(catalog.scan(events, {
      columns: ['event_id', 'ctx.device.platform'],
    }));
    assert.equal(projected.length, all.length + secondGeneration.length);
    const byId = new Map(projected.map((row) => [row.event_id, row]));
    for (const { eventId, ctx } of all) {
      let device = null;
      if (ctx?.device) {
        device = { platform: ctx.device.os };
      }
      assert.deepEqual(byId.get(eventId), {
        event_id: eventId,
        ctx: ctx === null ? null : { device },
      });
    }
  });

  await t.test('encode nested values over HTTP exactly like an in-process session', async () => {
    const query = 'SELECT * FROM events ORDER BY event_id';
    const server = await lake.rows(query, sql);
    const session = lake.clientSql(catalog, ['product']);
    const client = normalizeSqlRows((await session.query(query)).rows);
    assert.deepEqual(client, server);
  });

  await t.test('accept nested result values back as parameters', async () => {
    const source = all.find(({ ctx, items, attrs, exp }) =>
      ctx?.device && items?.length && attrs?.size && exp?.arms.size);
    const response = await lake.sqlRequest(
      'SELECT * FROM events WHERE event_id = $1',
      { ...sql, parameters: [source.eventId] },
    );
    const [wireRow] = (await response.json()).rows;
    await lake.execute(
      'CREATE TABLE replay AS SELECT * FROM events WHERE event_id < 0', sql);
    await lake.execute(
      'INSERT INTO replay VALUES ($1, $2, $3, $4, $5, $6)',
      { ...sql, parameters: wireRow },
    );
    assert.deepEqual(
      await lake.rows('SELECT * FROM replay', sql),
      await lake.rows('SELECT * FROM events WHERE event_id = $1', {
        ...sql,
        parameters: [source.eventId],
      }),
    );
    lake.assertNoServerErrors();
  });

  await t.test('reject map parameters with duplicate keys in every encoding', async () => {
    await lake.execute(
      'CREATE TABLE map_probe (id BIGINT, attrs MAP<STRING, STRING>)', sql);
    const entries = [['channel', 'web'], ['channel', 'mobile']];
    for (const parameter of [
      { kind: 'map', entries },
      { $type: 'map', entries },
    ]) {
      const response = await lake.sqlRequest(
        'INSERT INTO map_probe VALUES (1, $1)',
        { ...sql, mode: 'execute', parameters: [parameter] },
      );
      assert.equal(
        response.status,
        400,
        `${JSON.stringify(parameter)} answered ${response.status}`,
      );
    }
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM map_probe', sql),
      [[0n]],
    );
  });
});
