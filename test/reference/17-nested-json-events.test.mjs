// Reference workflow 17: semi-structured product events on Spark + Polaris.
//
// The scenario of test/workflows/17: a mobile SDK sends events with a nested
// device context, a cart (a list of structs), free-form attributes (a map),
// an experiment assignment nested four levels deep (struct -> map -> list ->
// struct), and the raw JSON body. Spark explodes carts and maps with
// LATERAL VIEW (Spark has no UNNEST), reads missing map keys, parses JSON
// with from_json, get_json_object, and VARIANT functions, stores VARIANT
// documents in a v3 table, and reads old files after the TypeScript client
// evolves the nested schema. Results must agree with an in-process
// iceberg-sql session reading the same Polaris tables.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  decodeSqlValue,
  money,
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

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

/**
 * Canonical form for comparing nested results: the shim tags maps as
 * `$type: 'map'` (undecoded entries) and iceberg-sql as `kind: 'map'`.
 */
function canonical(value) {
  if (Array.isArray(value)) {
    return value.map(canonical);
  }
  if (value === null || typeof value !== 'object') {
    return value;
  }
  if (value.$type === 'map' || value.kind === 'map') {
    return {
      map: value.entries.map(([key, item]) =>
        [canonical(decodeSqlValue(key)), canonical(decodeSqlValue(item))]),
    };
  }
  return Object.fromEntries(Object.entries(value).map(([key, item]) =>
    [key, canonical(item)]));
}

const sparkString = (text) =>
  `'${text.replaceAll('\\', '\\\\').replaceAll("'", "\\'")}'`;

/**
 * Renders a raw SQL wire value as a Spark SQL literal. The shim binds only
 * scalar parameters, so nested values travel back as literal SQL.
 */
function wireLiteral(value) {
  if (value === null) {
    return 'NULL';
  }
  if (typeof value === 'string') {
    return sparkString(value);
  }
  if (typeof value === 'number' || typeof value === 'boolean') {
    return String(value);
  }
  if (value.$type === 'bigint') {
    return `${value.value}L`;
  }
  if (value.$type === 'decimal') {
    return `${value.value}BD`;
  }
  if (value.$type === 'map') {
    return `map(${value.entries.flatMap(([key, item]) =>
      [wireLiteral(key), wireLiteral(item)]).join(', ')})`;
  }
  if (value.kind === 'list') {
    return `array(${value.elements.map(wireLiteral).join(', ')})`;
  }
  if (value.kind === 'struct') {
    return `named_struct(${Object.entries(value.fields).flatMap(
      ([name, item]) => [sparkString(name), wireLiteral(item)],
    ).join(', ')})`;
  }
  throw new Error(`No Spark literal for ${JSON.stringify(value)}`);
}

test('17 nested SDK events on Spark + Polaris: explode, maps, JSON, VARIANT, evolution', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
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
  let initialIds;

  await t.test('create the nested events table with SQL DDL', async () => {
    await catalog.createNamespace(['product'], { owner: 'growth-analytics' });
    await lake.execute(createEvents, sql);
    const { metadata } = await catalog.loadTableMetadata(events);
    const ids = flattenIds(metadata.schemas[0]);
    initialIds = new Map(ids.map(([id, path]) => [path, id]));
    // Iceberg Java assigns IDs breadth-first (top-level columns 1..6, then
    // nested fields); iceberg-sql assigns them depth-first. Both are dense.
    assert.deepEqual(
      ids.map(([id]) => id).sort((left, right) => left - right),
      ids.map((_, index) => index + 1),
    );
    assert.deepEqual(
      metadata.schemas[0].fields.map(({ id, name }) => [id, name]),
      [[1, 'event_id'], [2, 'ctx'], [3, 'items'], [4, 'attrs'], [5, 'exp'],
        [6, 'payload']],
    );
  });

  await t.test('land SDK events and a backend event with nested literals', async () => {
    await catalog.append(events, firstGeneration.map(eventRow));
    await lake.execute(
      'INSERT INTO events (event_id, ctx, items, attrs) VALUES (10000, ' +
        "named_struct('device', named_struct('os', 'backend', 'ver', 1), " +
        "'geo', 'SG'), array(named_struct('sku', 'SKU-Z', 'qty', 9)), " +
        "map('utm_source', 'server'))",
      sql,
    );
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

  await t.test('explode carts with LATERAL VIEW posexplode', async () => {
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
        'SELECT item.sku, SUM(item.qty), COUNT(*) FROM events e ' +
          'LATERAL VIEW posexplode(e.items) u AS pos, item ' +
          'WHERE item IS NOT NULL GROUP BY item.sku ORDER BY 1',
        sql,
      ),
      [...totals].sort(([left], [right]) => (left < right ? -1 : 1))
        .map(([sku, [qty, lines]]) => [sku, qty, lines]),
    );
    const longest = all.reduce((max, { items }) =>
      Math.max(max, items?.length ?? 0), 0);
    const sample = all.find(({ items }) => items?.length === longest);
    // posexplode numbers from 0; WITH ORDINALITY numbers from 1.
    assert.deepEqual(
      await lake.rows(
        'SELECT pos + 1 FROM events e LATERAL VIEW posexplode(e.items) ' +
          'u AS pos, item WHERE e.event_id = $1 ORDER BY pos',
        { ...sql, parameters: [sample.eventId] },
      ),
      sample.items.map((_, index) => [index + 1]),
    );
    const [[kept, unmatched]] = await lake.rows(
      'SELECT COUNT(*), COUNT_IF(pos IS NULL) FROM events e ' +
        'LATERAL VIEW OUTER posexplode(e.items) u AS pos, item',
      sql,
    );
    assert.equal(kept, BigInt(all.reduce((sum, { items }) =>
      sum + Math.max(items?.length ?? 0, 1), 0)));
    assert.equal(unmatched, BigInt(all.filter(({ items }) =>
      !items?.length).length));
  });

  await t.test('explode map attributes into key and value rows', async () => {
    assert.deepEqual(
      await lake.rows(
        'SELECT key, COUNT(*) FROM events ' +
          'LATERAL VIEW explode(attrs) m AS key, value GROUP BY key ORDER BY 1',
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
    // The shim maps Spark's SQLSTATE 22003 errors to 422.
    assert.equal(failure.status, 422);
    assert.equal(failure.error.code, 'INVALID_ARRAY_INDEX');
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
    // In PERMISSIVE mode Spark's from_json returns a struct of NULLs for a
    // malformed document (iceberg-sql returns NULL), so every non-null
    // payload counts.
    assert.equal(parsed, BigInt(all.filter(({ payload }) =>
      payload !== null).length));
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
    assert.match(strict.error.code, /^MALFORMED_RECORD_IN_PARSING/u);
  });

  await t.test('store parsed documents in a v3 VARIANT column', async () => {
    await lake.execute(
      'CREATE TABLE documents (event_id BIGINT, doc VARIANT) ' +
        "TBLPROPERTIES ('format-version' = '3')",
      sql,
    );
    await lake.execute(
      'INSERT INTO documents SELECT event_id, parse_json(payload) ' +
        "FROM events WHERE get_json_object(payload, '$') IS NOT NULL",
      sql,
    );
    const documents = all.filter(({ json }) => json);
    const [[stored, users, prices]] = await lake.rows(
      "SELECT COUNT(*), SUM(try_variant_get(doc, '$.user.id', 'bigint')), " +
        "COUNT(try_variant_get(doc, '$.price', 'decimal(10,2)')) " +
        'FROM documents',
      sql,
    );
    assert.equal(stored, BigInt(documents.length));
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

  await t.test('copy a VARIANT value through its JSON text', async () => {
    // The shim renders VARIANT results as JSON text, so a copy goes back
    // through parse_json.
    const documents = all.filter(({ json }) => json);
    const sample = documents.find(({ json }) => json.userId !== undefined);
    const [[text]] = await lake.rows(
      'SELECT to_json(doc) FROM documents WHERE event_id = $1',
      { ...sql, parameters: [sample.eventId] },
    );
    await lake.execute(
      `INSERT INTO documents VALUES (-1, parse_json(${sparkString(text)}))`,
      sql,
    );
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
    const { metadata: before } = await catalog.loadTableMetadata(events);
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
    // Renames keep field IDs; new fields take the next unused IDs.
    assert.equal(ids.get('ctx.device.platform'),
      initialIds.get('ctx.device.os'));
    assert.equal(ids.get('ctx.country'), initialIds.get('ctx.geo'));
    assert.equal(ids.get('ctx.app_version'), before['last-column-id'] + 1);
    assert.equal(ids.get('items.element.price'),
      before['last-column-id'] + 2);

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
      'SELECT SUM(item.qty), COUNT(item.price), ' +
        'COUNT(DISTINCT e.ctx.device.ver), COUNT(e.ctx.app_version) ' +
        'FROM events e LATERAL VIEW OUTER explode(e.items) u AS item',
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

  await t.test('agree with an in-process session on nested values', async () => {
    const query = 'SELECT * FROM events ORDER BY event_id';
    const spark = await lake.rows(query, sql);
    const session = lake.clientSql(catalog, ['product']);
    const client = normalizeSqlRows((await session.query(query)).rows);
    assert.deepEqual(canonical(client), canonical(spark));
  });

  await t.test('write nested result values back through SQL literals', async () => {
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
      `INSERT INTO replay VALUES (${wireRow.map(wireLiteral).join(', ')})`,
      sql,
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

  await t.test('reject maps with duplicate keys', async () => {
    await lake.execute(
      'CREATE TABLE map_probe (id BIGINT, attrs MAP<STRING, STRING>)', sql);
    // A SELECT keeps Spark's runtime error; inside VALUES Spark reports a
    // generic INVALID_INLINE_TABLE error instead.
    const failure = await lake.sqlFailure(
      "INSERT INTO map_probe SELECT 1, map('channel', 'web', " +
        "'channel', 'mobile')",
      { ...sql, mode: 'execute' },
    );
    assert.equal(failure.status, 400);
    assert.equal(failure.error.code, 'DUPLICATED_MAP_KEY');
    assert.deepEqual(
      await lake.rows('SELECT COUNT(*) FROM map_probe', sql),
      [[0n]],
    );
  });
});
