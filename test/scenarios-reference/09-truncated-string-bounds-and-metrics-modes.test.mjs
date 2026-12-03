// Reference scenario 09: truncated string bounds and metrics-mode torture
// on Apache Spark + Iceberg Java + Apache Polaris.
//
// The reference port of test/scenarios/09-truncated-string-bounds-and-
// metrics-modes.
// A global marketplace indexes product listings whose titles mix ASCII with
// long shared prefixes, accented Latin, high BMP characters, emoji built
// from surrogate pairs, and strings made only of U+10FFFF, next to raw byte
// blobs full of 0xFF. The same six shards are written under five metrics
// configurations: the default, `truncate(4)`, `counts`, `none` with
// per-column overrides, and `full`. Truncated lower bounds must cut on code
// points, upper bounds must be bumped past every value (skipping the
// surrogate gap and carrying past U+10FFFF and 0xFF, or be dropped when no
// bound exists), and every equality, range, prefix, and IN predicate must
// return exactly the oracle rows through SQL and the TypeScript client, no
// matter which bounds a file carries. Modes then change mid-life, column
// overrides follow renames, and equality deletes match truncated keys.
//
// What differs from the catalog trio: the TypeScript client still writes
// the six shards (so their bounds come from iceberg-typescript, read back
// through Spark's `.files` table), while the mid-life writes go through
// Spark, so Iceberg Java's own truncation is checked there. Spark returns
// `.files` metrics as maps and `readable_metrics` as structs, and the table
// is namespace-qualified. Polaris has no REST scan planning, so client
// scans plan locally. The catalog's EXPLAIN ANALYZE file counts become the
// row count that Iceberg's scan reports to Spark's EXPLAIN COST: every
// shard file has known rows, so the planned rows show which files survive
// pruning.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const top = '\u{10FFFF}';
const bytes = (...values) => Uint8Array.from(values);
const ff = (count) => new Uint8Array(count).fill(0xff);

/** Six shards; each lands in its own data file through an identity spec. */
const shards = [
  [
    ['abcdefghijklmnopqrstuvwxyz', bytes(1, ...ff(20)), bytes(1, 2, 3, 4),
      'Zürich-Oerlikon', '8050'],
    ['abcdefghijklmnopqrstuvwxz0', bytes(1, 2), bytes(1, 2, 3, 5),
      'Zürich', '8001'],
  ],
  [
    ['�'.repeat(5), new Uint8Array(0), bytes(0, 0xff, 0xff, 0xff),
      'São Paulo', '01000'],
    ['ｚ'.repeat(5), bytes(0), bytes(0, 0, 0, 0), 'Kraków', '30-001'],
  ],
  [
    ['😀😀😀😀😀', bytes(0x7f, ...ff(4), 0), bytes(0x7f, 0, 0, 0),
      '東京都千代田区', '100-0001'],
    ['😀😀😀😀😁', bytes(0x7f, ...ff(5)), ff(4), '東京都', '100-0002'],
    ['👩‍👩‍👧‍👦 family', bytes(0x80), bytes(0x80, 0, 0, 1), null, null],
  ],
  [
    [top.repeat(6), ff(20), ff(4), `${top}${top}${top}`, '99999'],
    [top.repeat(5), ff(17), ff(4), top, '99998'],
  ],
  [
    [`éééé${top}`, bytes(0xc3, 0xa9), bytes(0xc3, 0xa9, 0xc3, 0xa9),
      'Évry', '91000'],
    ['ééééé', bytes(0xc3), bytes(0xc3, 0, 0, 0), 'Ébène', null],
    ['ab퟿zz', bytes(0x61, 0x62), bytes(0x61, 0x62, 0, 0), 'ab', '1'],
  ],
  [
    [`abc${top}${top}xyz`, bytes(0x61, 0x62, 0x63, 0xff, 0xff, 0x01),
      bytes(0x61, 0x62, 0x63, 0xff), 'Abc', '2'],
    ['abcdéééé', bytes(0x61, 0x62, 0x63, 0x64, 0xc3), bytes(0x61, 0, 0, 0),
      'abcd', '3'],
    ['ab￿zz', bytes(0x61, 0x62, 0xef, 0xbf, 0xbf),
      bytes(0x61, 0x62, 0xef, 0xbf), 'abc', '4'],
    [null, null, null, null, null],
  ],
];

let nextId = 0n;
const listings = shards.flatMap((rows, shard) =>
  rows.map(([title, blob, tag, city, zip]) => {
    nextId += 1n;
    return {
      id: nextId,
      shard,
      title,
      blob,
      tag,
      meta: city === null && zip === null ? null : { city, zip },
    };
  }));

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'shard', required: true, type: 'int' },
    { id: 3, name: 'title', required: false, type: 'string' },
    { id: 4, name: 'blob', required: false, type: 'binary' },
    { id: 5, name: 'tag', required: false, type: 'fixed[4]' },
    {
      id: 6,
      name: 'meta',
      required: false,
      type: {
        type: 'struct',
        fields: [
          { id: 7, name: 'city', required: false, type: 'string' },
          { id: 8, name: 'zip', required: false, type: 'string' },
        ],
      },
    },
  ],
};

const metric = 'write.metadata.metrics';
const tables = {
  listings_default: {},
  listings_trunc4: { [`${metric}.default`]: 'truncate(4)' },
  listings_counts: { [`${metric}.default`]: 'counts' },
  listings_none: {
    [`${metric}.default`]: 'none',
    [`${metric}.column.title`]: 'truncate(2)',
    [`${metric}.column.meta.city`]: 'full',
  },
  listings_full: { [`${metric}.default`]: 'full' },
};

/** The metrics mode a table applies to one column, as the spec defines. */
function modeFor(properties, column) {
  const text = properties[`${metric}.column.${column}`] ??
    properties[`${metric}.default`] ?? 'truncate(16)';
  const truncate = /^truncate\((\d+)\)$/u.exec(text);
  return truncate
    ? { kind: 'truncate', length: Number(truncate[1]) }
    : { kind: text };
}

const utf8 = (text) => Buffer.from(text, 'utf8');
const compareUtf8 = (left, right) => Buffer.compare(utf8(left), utf8(right));

function truncateStringUpper(value, length) {
  const points = [...value].map((char) => char.codePointAt(0));
  if (points.length <= length) {
    return value;
  }
  const kept = points.slice(0, length);
  while (kept.length) {
    let next = kept.pop() + 1;
    if (next >= 0xd800 && next <= 0xdfff) {
      next = 0xe000;
    }
    if (next <= 0x10ffff) {
      return String.fromCodePoint(...kept, next);
    }
  }
  return undefined;
}

function truncateBinaryUpper(value, length) {
  if (value.length <= length) {
    return value;
  }
  const kept = [...value.subarray(0, length)];
  while (kept.length) {
    const last = kept.pop();
    if (last < 0xff) {
      return Uint8Array.from([...kept, last + 1]);
    }
  }
  return undefined;
}

/** Expected [lower, upper] hex bounds for one column of one data file. */
function expectedBounds(values, type, mode) {
  const present = values.filter((value) => value !== null);
  if (!present.length || mode.kind === 'counts' || mode.kind === 'none') {
    return [undefined, undefined];
  }
  const encode = (value) => (type === 'string' ? utf8(value) : value);
  const sorted = [...present].sort((left, right) =>
    Buffer.compare(encode(left), encode(right)));
  let [lower, upper] = [sorted[0], sorted.at(-1)];
  if (mode.kind === 'truncate') {
    lower = type === 'string'
      ? [...lower].slice(0, mode.length).join('')
      : lower.subarray(0, mode.length);
    upper = type === 'string'
      ? truncateStringUpper(upper, mode.length)
      : truncateBinaryUpper(upper, mode.length);
  }
  const hex = (value) => (value === undefined
    ? undefined
    : Buffer.from(encode(value)).toString('hex'));
  return [hex(lower), hex(upper)];
}

const titlePredicates = [
  [`title = '${top.repeat(6)}'`, (s) => s === top.repeat(6)],
  ["title = 'ééééé'", (s) => s === 'ééééé'],
  ["title = 'abcd'", (s) => s === 'abcd'],
  ["title > '￿'", (s) => compareUtf8(s, '￿') > 0],
  ["title < '😀'", (s) => compareUtf8(s, '😀') < 0],
  ["title >= 'ｚ'", (s) => compareUtf8(s, 'ｚ') >= 0],
  [`title > '${top.repeat(4)}'`, (s) => compareUtf8(s, top.repeat(4)) > 0],
  ["title < 'abcdefghijklmnopqrstuvwxz'",
    (s) => compareUtf8(s, 'abcdefghijklmnopqrstuvwxz') < 0],
  [`title BETWEEN 'éééé' AND 'éééé${top}'`,
    (s) => compareUtf8(s, 'éééé') >= 0 && compareUtf8(s, `éééé${top}`) <= 0],
  ["title >= 'ab\u{10000}'", (s) => compareUtf8(s, 'ab\u{10000}') >= 0],
  ["title < 'ab'", (s) => compareUtf8(s, 'ab') < 0],
  ["title LIKE 'abc%'", (s) => s.startsWith('abc')],
  ["title LIKE 'abcdefghijklmnopqrstuvwxz%'",
    (s) => s.startsWith('abcdefghijklmnopqrstuvwxz')],
  ["title LIKE 'ab_d%'", (s) => /^ab.d/su.test(s)],
  [`STARTSWITH(title, 'éééé${top}')`, (s) => s.startsWith(`éééé${top}`)],
  ["STARTSWITH(title, '😀😀😀😀😁')", (s) => s.startsWith('😀😀😀😀😁')],
  [`title LIKE '${top.repeat(5)}%'`, (s) => s.startsWith(top.repeat(5))],
  ["title NOT LIKE 'abc%'", (s) => !s.startsWith('abc')],
  ["title ILIKE 'ABC%'", (s) => s.toLowerCase().startsWith('abc')],
  ["title IN ('abcdéééé', '😀😀😀😀😁', 'zzz')",
    (s) => ['abcdéééé', '😀😀😀😀😁'].includes(s)],
  ["title NOT IN ('ééééé')", (s) => s !== 'ééééé'],
];

/**
 * Spark returns `.files` metrics as wire maps. Converts one into the shape
 * the catalog's JSON text has: counts as decimal strings, bounds as hex.
 */
function metricMap(value) {
  return Object.fromEntries((value?.entries ?? []).map(([id, item]) => {
    if (item === null) {
      return [id, undefined];
    }
    return [id, item.$type === 'binary'
      ? Buffer.from(item.base64, 'base64').toString('hex')
      : item.value];
  }));
}

/** Flattens Spark's `readable_metrics` struct of structs. */
function readableMetrics(value) {
  return Object.fromEntries(Object.entries(value?.fields ?? {})
    .map(([column, metrics]) => [column, metrics?.fields ?? null]));
}

/**
 * Rows the Iceberg scan plans to read, from Spark's EXPLAIN COST: Iceberg
 * reports the record count of the data files left after pruning.
 */
async function plannedRows(lake, query, options) {
  const [[plan]] = await lake.rows(`EXPLAIN COST ${query}`, options);
  const rowCountPattern = [
    'RelationV2\\[[^\\]]*\\] \\S+,',
    ' Statistics\\(sizeInBytes=[^,)]+, rowCount=(\\d+)\\)',
  ].join('');
  const match = new RegExp(rowCountPattern, 'u').exec(plan);
  assert.ok(match, plan);
  return BigInt(match[1]);
}

function expectedIds(rows, matches) {
  return rows.filter(({ title }) => title !== null && matches(title))
    .map(({ id }) => id);
}

test('09 truncated string bounds and metrics modes in a marketplace index', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const sql = { namespace: ['market'] };
  const identifier = (name) => ({ namespace: ['market'], name });
  let current = listings;

  const fileBounds = async (table) => {
    const owners = new Map(await lake.rows(
      `SELECT DISTINCT _file, shard FROM ${table}`, sql));
    const files = await lake.rows(
      'SELECT file_path, value_counts, null_value_counts, lower_bounds, ' +
        `upper_bounds, readable_metrics FROM market.${table}.files`,
      sql,
    );
    return files.map(([path, ...metrics]) => {
      const [values, nulls, lower, upper] = metrics.slice(0, 4)
        .map(metricMap);
      const readable = readableMetrics(metrics[4]);
      return { path, shard: owners.get(path), values, nulls, lower, upper,
        readable };
    });
  };

  await t.test('write the same six shards under five metrics modes', async () => {
    await catalog.createNamespace(['market'], { owner: 'search-index' });
    for (const [name, properties] of Object.entries(tables)) {
      await catalog.createTable(identifier(name), schema, {
        formatVersion: 2,
        properties,
        partitionSpec: {
          'spec-id': 0,
          fields: [{
            'source-id': 2, 'field-id': 1000, name: 'shard',
            transform: 'identity',
          }],
        },
      });
      await catalog.append(identifier(name), listings);
      const [[rows, files]] = await lake.rows(
        `SELECT COUNT(*), COUNT(DISTINCT _file) FROM ${name}`, sql);
      assert.deepEqual([rows, files], [BigInt(listings.length), 6n], name);
    }
  });

  await t.test('cut string bounds on code points and bump the upper bound', async () => {
    for (const [name, properties] of Object.entries(tables)) {
      for (const file of await fileBounds(name)) {
        const rows = listings.filter(({ shard }) => shard === file.shard);
        for (const [id, column, values] of [
          [3, 'title', rows.map(({ title }) => title)],
          [7, 'meta.city', rows.map(({ meta }) => meta?.city ?? null)],
          [8, 'meta.zip', rows.map(({ meta }) => meta?.zip ?? null)],
        ]) {
          const mode = modeFor(properties, column);
          const [lower, upper] = expectedBounds(values, 'string', mode);
          const label = `${name} shard ${file.shard} ${column}`;
          assert.equal(file.lower[id], lower, `${label} lower`);
          assert.equal(file.upper[id], upper, `${label} upper`);
          if (mode.kind === 'none') {
            assert.equal(file.values[id], undefined, `${label} counts`);
          } else {
            assert.equal(file.values[id], String(values.length), label);
            assert.equal(file.nulls[id], String(values.filter((value) =>
              value === null).length), label);
          }
          if (column === 'title' && upper !== undefined) {
            const readable = file.readable.title;
            assert.equal(
              utf8(readable.upper_bound).toString('hex'), upper, label);
          }
        }
      }
    }
  });

  await t.test('carry 0xFF bytes when truncating binary bounds', async () => {
    for (const [name, properties] of Object.entries(tables)) {
      const mode = modeFor(properties, 'blob');
      for (const file of await fileBounds(name)) {
        const rows = listings.filter(({ shard }) => shard === file.shard);
        const [lower, upper] = expectedBounds(
          rows.map(({ blob }) => blob), 'binary', mode);
        const label = `${name} shard ${file.shard} blob`;
        assert.equal(file.lower[4], lower, `${label} lower`);
        assert.equal(file.upper[4], upper, `${label} upper`);
        // fixed[4] bounds must stay sound whether or not they are cut.
        const tags = rows.map(({ tag }) => tag).filter(Boolean)
          .map((tag) => Buffer.from(tag));
        if (file.lower[5] !== undefined) {
          const low = Buffer.from(file.lower[5], 'hex');
          assert.ok(tags.every((tag) => Buffer.compare(low, tag) <= 0), label);
        }
        if (file.upper[5] !== undefined) {
          const high = Buffer.from(file.upper[5], 'hex');
          assert.ok(tags.every((tag) => Buffer.compare(tag, high) <= 0),
            label);
        }
      }
    }
    const [shard3] = (await fileBounds('listings_trunc4'))
      .filter(({ shard }) => shard === 3);
    assert.equal(shard3.lower[3], utf8(top.repeat(4)).toString('hex'));
    assert.equal(shard3.upper[3], undefined);
    assert.equal(shard3.upper[4], undefined);
  });

  await t.test('answer string predicates exactly under every metrics mode', async () => {
    for (const name of Object.keys(tables)) {
      for (const [predicate, matches] of titlePredicates) {
        const rows = await lake.rows(
          `SELECT id FROM ${name} WHERE ${predicate} ORDER BY id`, sql);
        assert.deepEqual(
          rows.map(([id]) => id), expectedIds(listings, matches),
          `${name}: ${predicate}`);
      }
      const [[nulls]] = await lake.rows(
        `SELECT COUNT(*) FROM ${name} WHERE title IS NULL`, sql);
      assert.equal(nulls, 1n, name);
    }
  });

  await t.test('filter truncated bounds with the TypeScript client', async () => {
    const filters = [
      [{ column: 'title', op: 'eq', value: top.repeat(6) },
        (s) => s === top.repeat(6)],
      [{ column: 'title', op: 'gt', value: '￿' },
        (s) => compareUtf8(s, '￿') > 0],
      [{ column: 'title', op: 'lt', value: '😀' },
        (s) => compareUtf8(s, '😀') < 0],
      [{ column: 'title', op: 'starts-with', value: `éééé${top}` },
        (s) => s.startsWith(`éééé${top}`)],
      [{ column: 'title', op: 'starts-with', value: 'abcdefghijklmnopq' },
        (s) => s.startsWith('abcdefghijklmnopq')],
      // Iceberg's notStartsWith negates startsWith, so NULL titles match.
      [{ column: 'title', op: 'not-starts-with', value: 'abc' },
        undefined, ({ title }) => title === null || !title.startsWith('abc')],
      [{ column: 'title', op: 'in', values: ['abcdéééé', '😀😀😀😀😁'] },
        (s) => ['abcdéééé', '😀😀😀😀😁'].includes(s)],
      [{ column: 'meta.city', op: 'eq', value: 'Zürich-Oerlikon' },
        undefined, (row) => row.meta?.city === 'Zürich-Oerlikon'],
    ];
    for (const name of [
      'listings_trunc4',
      'listings_none',
      'listings_counts',
    ]) {
      for (const [where, matches, rowMatches] of filters) {
        const expected = rowMatches
          ? listings.filter(rowMatches).map(({ id }) => id)
          : expectedIds(listings, matches);
        // Polaris has no REST scan planning, so only client planning applies.
        for (const planning of ['client']) {
          const scanned = await collect(catalog.scan(identifier(name), {
            planning, columns: ['id'], where,
          }));
          assert.deepEqual(
            scanned.map(({ id }) => id).sort((a, b) => (a < b ? -1 : 1)),
            expected,
            `${name} ${planning} ${JSON.stringify(where)}`,
          );
        }
      }
    }
  });

  await t.test('filter truncated bounds through server-side scan planning', {
    skip: 'UNSUPPORTED Polaris: no REST scan-planning endpoints ' +
      '(planTableScan is not advertised in /v1/config)',
  }, () => {});

  await t.test('prune with truncated bounds and read everything without them', async () => {
    // Each shard is one file, so the rows Iceberg plans to read name the
    // files that survive pruning.
    const planned = (name, predicate) => plannedRows(lake,
      `SELECT id FROM ${name} WHERE ${predicate}`, sql);
    // A shard can be skipped only when the oracle bounds exclude the value.
    const excludedShards = (properties, literal) => [...shards.keys()]
      .filter((shard) => {
        const values = listings.filter((row) => row.shard === shard)
          .map(({ title }) => title);
        const [lower, upper] = expectedBounds(
          values, 'string', modeFor(properties, 'title'));
        const value = utf8(literal);
        return (lower !== undefined &&
          Buffer.compare(value, Buffer.from(lower, 'hex')) < 0) ||
          (upper !== undefined &&
            Buffer.compare(value, Buffer.from(upper, 'hex')) > 0);
      });
    const excluded = (properties, literal) =>
      excludedShards(properties, literal).length;
    for (const literal of ['😀😀😀😀😁', 'abcdefghijklmnopqrstuvwxyz']) {
      for (const [name, properties] of Object.entries(tables)) {
        const skipped = excludedShards(properties, literal);
        assert.equal(
          await planned(name, `title = '${literal}'`),
          BigInt(listings.filter(({ shard }) =>
            !skipped.includes(shard)).length),
          `${name} ${literal}`,
        );
      }
    }
    assert.equal(excluded(tables.listings_counts, '😀😀😀😀😁'), 0);
    assert.equal(excluded(tables.listings_trunc4, '😀😀😀😀😁'), 5);
  });

  await t.test('match binary and fixed values whose bounds were cut', async () => {
    const binary = (value) => ({
      $type: 'binary', base64: Buffer.from(value).toString('base64'),
    });
    const probes = [
      ['blob = $1', ff(20), (row) => row.blob !== null &&
        Buffer.from(ff(20)).equals(row.blob)],
      ['blob = $1', ff(17), (row) => row.blob !== null &&
        Buffer.from(ff(17)).equals(row.blob)],
      ['blob > $1', bytes(0x7f, ...ff(4)), (row) => row.blob !== null &&
        Buffer.compare(row.blob, bytes(0x7f, ...ff(4))) > 0],
      ['blob < $1', bytes(0, 0), (row) => row.blob !== null &&
        Buffer.compare(row.blob, bytes(0, 0)) < 0],
      ['tag = $1', ff(4), (row) => row.tag !== null &&
        Buffer.from(ff(4)).equals(row.tag)],
    ];
    for (const name of ['listings_default', 'listings_trunc4']) {
      for (const [predicate, value, matches] of probes) {
        const rows = await lake.rows(
          `SELECT id FROM ${name} WHERE ${predicate} ORDER BY id`,
          { ...sql, parameters: [binary(value)] },
        );
        assert.deepEqual(
          rows.map(([id]) => id),
          listings.filter(matches).map(({ id }) => id),
          `${name} ${predicate} ${Buffer.from(value).toString('hex')}`,
        );
      }
      const scanned = await collect(catalog.scan(identifier(name), {
        planning: 'client',
        columns: ['id'],
        where: { column: 'blob', op: 'eq', value: ff(20) },
      }));
      assert.deepEqual(scanned.map(({ id }) => id),
        listings.filter((row) => row.blob !== null &&
          Buffer.from(ff(20)).equals(row.blob))
          .map(({ id }) => id));
    }
  });

  await t.test('switch metrics modes mid-life without losing rows', async () => {
    const name = 'listings_trunc4';
    const late = [
      ['zzzzzz', `${top}${top}${top}${top}${top}a`],
      ['abcdefghijklmnopqrstuvwxyz', 'ééééé'],
    ];
    for (const [index, mode] of ['counts', 'full'].entries()) {
      await lake.execute(
        `ALTER TABLE ${name} SET TBLPROPERTIES ` +
          `('${metric}.default' = '${mode}')`,
        sql,
      );
      const titles = late[index];
      const shard = 10 + index;
      const ids = titles.map((_, offset) => 100n + BigInt(index * 10 + offset));
      await lake.execute(
        `INSERT INTO ${name} (id, shard, title) VALUES ` +
          titles.map((_, offset) => `($${offset * 2 + 1}, ${shard}, ` +
            `$${offset * 2 + 2})`).join(', '),
        { ...sql, parameters: titles.flatMap((title, offset) =>
          [ids[offset], title]) },
      );
      current = [...current, ...titles.map((title, offset) => ({
        id: ids[offset], shard, title, blob: null, tag: null, meta: null,
      }))];
      const [file] = (await fileBounds(name))
        .filter((item) => item.shard === shard);
      const [lower, upper] = expectedBounds(titles, 'string', { kind: mode });
      assert.equal(file.lower[3], lower, mode);
      assert.equal(file.upper[3], upper, mode);
    }
    for (const [predicate, matches] of titlePredicates) {
      const rows = await lake.rows(
        `SELECT id FROM ${name} WHERE ${predicate} ORDER BY id`, sql);
      assert.deepEqual(
        rows.map(([id]) => id), expectedIds(current, matches), predicate);
    }
  });

  await t.test('carry per-column metrics modes across renames and drops', async () => {
    const name = 'listings_none';
    await lake.execute(
      `ALTER TABLE ${name} RENAME COLUMN title TO headline`, sql);
    await catalog.updateSchema(identifier(name), (update) =>
      update.renameColumn('meta.city', 'town'));
    const properties = (await catalog.loadTableMetadata(identifier(name)))
      .metadata.properties;
    assert.deepEqual(
      Object.keys(properties).filter((key) => key.startsWith(metric)).sort(),
      [
        `${metric}.column.headline`, `${metric}.column.meta.town`,
        `${metric}.default`,
      ],
    );
    await catalog.append(identifier(name), [{
      id: 500n, shard: 20, headline: '😀😀😀😀😀', blob: null, tag: null,
      meta: { town: 'Ünterägeri', zip: '6314' },
    }]);
    const [file] = (await fileBounds(name)).filter(({ shard }) =>
      shard === 20);
    assert.equal(file.lower[3], utf8('😀😀').toString('hex'));
    assert.equal(file.upper[3], utf8('😀😁').toString('hex'));
    assert.equal(file.lower[7], utf8('Ünterägeri').toString('hex'));
    assert.equal(file.lower[8], undefined);
    await lake.execute(`ALTER TABLE ${name} DROP COLUMN headline`, sql);
    const after = (await catalog.loadTableMetadata(identifier(name)))
      .metadata.properties;
    assert.equal(after[`${metric}.column.headline`], undefined);
  });

  await t.test('apply equality deletes whose key bounds are truncated', async () => {
    const name = 'listings_trunc4';
    const doomed = [top.repeat(5), '😀😀😀😀😁', 'abcdefghijklmnopqrstuvwxz0',
      'ab￿zz'];
    // Partition-scoped deletes carry the shard so each key lands with it.
    await catalog.deleteEqual(identifier(name), ['title'],
      doomed.map((title) => ({
        title,
        shard: current.find((row) => row.title === title).shard,
      })),
      { partitionSpec: 'current', payloadColumns: ['shard'] });
    current = current.filter(({ title }) => !doomed.includes(title));
    const rows = await lake.rows(
      `SELECT id FROM ${name} ORDER BY id`, sql);
    assert.deepEqual(rows.map(([id]) => id), current.map(({ id }) => id));
    for (const [predicate, matches] of titlePredicates.slice(0, 8)) {
      const filtered = await lake.rows(
        `SELECT id FROM ${name} WHERE ${predicate} ORDER BY id`, sql);
      assert.deepEqual(
        filtered.map(([id]) => id), expectedIds(current, matches), predicate);
    }
    const scanned = await collect(catalog.scan(identifier(name), {
      planning: 'client', columns: ['id'],
    }));
    assert.equal(scanned.length, current.length);
    lake.assertNoServerErrors();
  });
});
