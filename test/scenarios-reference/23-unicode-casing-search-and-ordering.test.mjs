// Reference port of test/scenarios/23-unicode-casing-search-and-
// ordering.test.mjs on Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs: Spark SQL runs every query (`$n` parameters are inlined
// as string literals by the shim). Tables created by Spark DDL get Iceberg
// Java's partition field names, so `truncate(2, name)` is `name_trunc`
// (iceberg-sql names it `name_truncate`); metadata tables need the
// namespace-qualified name. Spark has no EXPLAIN ANALYZE, so pruning is
// read from the row count Spark's EXPLAIN COST reports for the planned
// Iceberg scan (every products file holds one row). The in-process
// iceberg-sql session replays the Spark results on the Polaris tables.
//
// A marketplace serves shoppers in Turkey, Germany, Greece, France, and
// Japan from one product catalog. Search runs LOWER/UPPER, LIKE/ILIKE, and
// regular expressions over names that break naive string code: the Turkish
// dotted and dotless i, German sharp s, Greek final sigma, the fi ligature,
// NFC and NFD spellings that render identically but must stay different
// values, ZWJ emoji sequences, flags, and combining marks. Every string
// function must count Unicode code points (not bytes or UTF-16 units) the
// way Spark does, ordering must follow UTF-8 bytes (where U+FFFD sorts
// before U+1F600, unlike UTF-16), and keyset pagination with
// `WHERE name > $1` must neither skip nor repeat a row while the scan prunes
// truncate[N] partitions. Identity partitions keep NFC and NFD brands in
// separate directories on disk.
import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const shop = { namespace: ['shop'] };
const nfc = 'Café';
const nfd = 'Cafe\u0301';
const family = '\u{1F469}\u200D\u{1F469}\u200D\u{1F467}\u200D\u{1F466}';
const flag = '\u{1F1F9}\u{1F1F7}';

const products = [
  ['TR-001', 'İstanbul Kebap', 'Öz', 'tr'],
  ['TR-002', 'ıslak mendil', 'Öz', 'tr'],
  ['TR-003', 'ISPARTA gülü', 'Öz', 'tr'],
  ['DE-001', 'Straße Atlas', 'Weiß', 'de'],
  ['DE-002', 'STRASSE ATLAS', 'Weiß', 'de'],
  ['GR-001', 'ΟΔΥΣΣΕΥΣ', 'ΔΕΛΤΑ', 'el'],
  ['GR-002', 'οδυσσευς', 'ΔΕΛΤΑ', 'el'],
  ['FR-001', `${nfc} Noir`, nfc, 'fr'],
  ['FR-002', `${nfd} Noir`, nfd, 'fr'],
  ['FR-003', '\uFB01ligrane', 'Ligature', 'fr'],
  ['EM-001', `${family} Family Pack`, '\u{1F600}', 'und'],
  ['EM-002', '\u{1F600} Smile Mug', '\u{1F600}', 'und'],
  ['EM-003', `${flag} Flag Pin`, '\u{1F600}', 'und'],
  ['XX-001', '\uFFFD Replacement Tee', null, 'und'],
  ['JP-001', '\uFF5A\uFF45\uFF4E Tea', '日本', 'ja'],
  ['JP-002', '日本茶セット', '日本', 'ja'],
].map(([sku, name, brand, locale]) => ({ sku, name, brand, locale }));

const codePoints = (text) => [...text];
const utf8Compare = (left, right) =>
  Buffer.compare(Buffer.from(left, 'utf8'), Buffer.from(right, 'utf8'));

/** java.net.URLEncoder, which Iceberg uses for partition path values. */
const javaUrlEncode = (text) => [...Buffer.from(text, 'utf8')]
  .map((byte) => {
    const character = String.fromCharCode(byte);
    if (/^[A-Za-z0-9.*_-]$/u.test(character)) {
      return character;
    }
    if (byte === 0x20) {
      return '+';
    }
    return `%${byte.toString(16).toUpperCase().padStart(2, '0')}`;
  })
  .join('');

/** Unique names whose first code points straddle the UTF-16 surrogates. */
function generateNames() {
  const random = seededRandom(2_300);
  const heads = ['a', 'Z', 'é', 'ß', 'İ', 'ı', '日', '\uE000', '\uFF5A',
    '\uFFFD', '\u{1F600}', '\u{1D518}', '\u{10FFFD}', '\u0301'];
  const tails = ['a', 'b', 'é', '\uFFFD', '\u{1F600}', '\uFF5A', '\u0301',
    ' '];
  const names = new Set();
  while (names.size < 120) {
    const length = random.integer(0, 3);
    let name = random.pick(heads);
    for (let index = 0; index < length; index += 1) {
      name += random.pick(tails);
    }
    names.add(name);
  }
  return [...names];
}

const pageQuery = (after, descending) =>
  'SELECT name FROM catalog_names' +
  (after === undefined ? '' : ` WHERE name ${descending ? '<' : '>'} $1`) +
  ` ORDER BY name${descending ? ' DESC' : ''} LIMIT 11`;

/**
 * Rows in the data files Iceberg planned for a query after pruning, from
 * the statistics of the scan relation in Spark's EXPLAIN COST.
 */
async function plannedRows(lake, query, options) {
  const [[plan]] = await lake.rows(`EXPLAIN COST ${query}`, options);
  const match = /RelationV2\[.*Statistics\(.*rowCount=(\d+)/u.exec(plan);
  assert.ok(match, plan);
  return BigInt(match[1]);
}

test('23 multilingual search: casing, code points, UTF-8 order, and keyset pages', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const names = generateNames();
  const crossChecks = [];
  const report = async (query, parameters = []) => {
    const rows = await lake.rows(query, { ...shop, parameters });
    crossChecks.push({ query, parameters, rows });
    return rows;
  };
  const skus = (rows) => rows.map(([sku]) => sku);

  await t.test('load the catalog and keep NFC and NFD twins apart', async () => {
    await catalog.createNamespace(['shop'], { owner: 'search-relevance' });
    await lake.execute(
      'CREATE TABLE products (sku STRING NOT NULL, name STRING NOT NULL, ' +
        'brand STRING, locale STRING NOT NULL) ' +
        'PARTITIONED BY (truncate(2, name), brand)',
      shop,
    );
    await catalog.append({ namespace: ['shop'], name: 'products' }, products);
    assert.notEqual(nfc, nfd);
    assert.equal(nfc.normalize('NFC'), nfd.normalize('NFC'));
    assert.deepEqual(
      await report(
        'SELECT sku, LENGTH(name), LENGTH(brand) FROM products ' +
          "WHERE locale = 'fr' ORDER BY sku"),
      [['FR-001', 9, 4], ['FR-002', 10, 5], ['FR-003', 8, 8]],
    );
    // No implicit normalization: each spelling only finds itself.
    assert.deepEqual(
      skus(await report('SELECT sku FROM products WHERE brand = $1', [nfc])),
      ['FR-001']);
    assert.deepEqual(
      skus(await report('SELECT sku FROM products WHERE name LIKE $1',
        [`${nfd}%`])),
      ['FR-002']);
    assert.deepEqual(
      await report(
        'SELECT COUNT(DISTINCT brand), COUNT(DISTINCT LOWER(brand)) ' +
          "FROM products WHERE locale = 'fr'"),
      [[3n, 3n]]);
    const brands = await report(
      'SELECT brand, COUNT(*) FROM products GROUP BY brand ORDER BY brand');
    const expected = new Map();
    for (const { brand } of products) {
      expected.set(brand, (expected.get(brand) ?? 0n) + 1n);
    }
    assert.deepEqual(brands, [...expected.entries()].sort(([left], [right]) => {
      if (left === null && right === null) {
        return 0;
      }
      if (left === null) {
        return -1;
      }
      if (right === null) {
        return 1;
      }
      return utf8Compare(left, right);
    }));
  });

  await t.test('fold case the way Spark does for Turkish, German, and Greek', async () => {
    const samples = ['İSTANBUL', 'ıslak', 'ISPARTA', 'straße', 'ΟΔΥΣΣΕΥΣ',
      'ΑΣ.', 'Σ', '\uFB01ligrane', '\u0149', '\u01C5', nfd, family];
    const rows = await lake.rows(
      `SELECT ${samples.map((_, index) =>
        `LOWER($${index + 1}), UPPER($${index + 1}), ` +
        `LENGTH(LOWER($${index + 1})), LENGTH(UPPER($${index + 1}))`)
        .join(', ')}`,
      { ...shop, parameters: samples },
    );
    assert.deepEqual(rows, [samples.flatMap((sample) => [
      sample.toLowerCase(),
      sample.toUpperCase(),
      codePoints(sample.toLowerCase()).length,
      codePoints(sample.toUpperCase()).length,
    ])]);
    // Spelled out: İ lowers to i + U+0307, ß and the fi ligature
    // grow, and a word-final Σ lowers to ς.
    assert.deepEqual(rows[0].slice(0, 4),
      ['i\u0307stanbul', 'İSTANBUL', 9, 8]);
    assert.deepEqual(rows[0].slice(4, 8), ['ıslak', 'ISLAK', 5, 5]);
    assert.deepEqual(rows[0].slice(12, 14), ['straße', 'STRASSE']);
    assert.equal(rows[0][16], 'οδυσσευς');
    assert.equal(rows[0][20], 'ας.');
    assert.equal(rows[0][24], 'σ');
    assert.equal(rows[0][29], 'FILIGRANE');

    // A shopper types "istanbul": plain LOWER and ILIKE miss the dotted
    // capital, a Turkish-aware TRANSLATE before LOWER finds it.
    assert.deepEqual(
      await report("SELECT sku FROM products WHERE LOWER(name) LIKE " +
        "'istanbul%'"),
      []);
    assert.deepEqual(
      await report("SELECT sku FROM products WHERE name ILIKE 'istanbul%'"),
      []);
    assert.deepEqual(
      skus(await report(
        "SELECT sku FROM products WHERE LOWER(TRANSLATE(name, 'İI', " +
          "'iı')) LIKE $1 ORDER BY sku", ['%s%']))
        .filter((sku) => sku.startsWith('TR')),
      ['TR-001', 'TR-002', 'TR-003']);
    assert.deepEqual(
      skus(await report(
        "SELECT sku FROM products WHERE LOWER(TRANSLATE(name, 'İI', " +
          "'iı')) IN ('istanbul kebap', 'ısparta gülü') ORDER BY sku")),
      ['TR-001', 'TR-003']);
    // ILIKE lowers both sides, so German and Greek finds are asymmetric.
    assert.deepEqual(
      skus(await report(
        "SELECT sku FROM products WHERE name ILIKE 'strasse%' ORDER BY sku")),
      ['DE-002']);
    assert.deepEqual(
      skus(await report(
        "SELECT sku FROM products WHERE name ILIKE 'οδυσσευς' ORDER BY sku")),
      ['GR-001', 'GR-002']);
    assert.deepEqual(
      skus(await report(
        "SELECT sku FROM products WHERE UPPER(name) LIKE 'STRASSE%' " +
          'ORDER BY sku')),
      ['DE-001', 'DE-002']);
    assert.deepEqual(
      skus(await report(
        "SELECT sku FROM products WHERE UPPER(name) = 'FILIGRANE'")),
      ['FR-003']);
  });

  await t.test('match one code point per LIKE underscore', async () => {
    const cases = [
      ['\u{1F600}', '_', true],
      ['\u{1F600}', '__', false],
      [family, '_', false],
      [family, '_______', true],
      [flag, '__', true],
      [nfd, '____', false],
      [nfd, '_____', true],
      ['a\u{1F600}b', 'a_b', true],
      ['\u{1F600}x', '\u{1F600}_', true],
      ['x\u{10FFFD}', '_\u{10FFFD}', true],
      ['a\u{1F600}\u{1F600}b', 'a%\u{1F600}b', true],
      ['A\u{1F600}B', 'a_b', true, 'ILIKE'],
      ['Ä\u{1F600}', 'ä_', true, 'ILIKE'],
      // LOWER('İ') is two code points, so one underscore cannot match it.
      ['İ', '_', false, 'ILIKE'],
      ['İ', '__', true, 'ILIKE'],
    ];
    const rows = await lake.rows(
      `SELECT ${cases.map(([, , , operator = 'LIKE'], index) =>
        `$${2 * index + 1} ${operator} $${2 * index + 2}`).join(', ')}`,
      { ...shop, parameters: cases.flatMap(([value, pattern]) =>
        [value, pattern]) },
    );
    assert.deepEqual(rows, [cases.map(([, , expected]) => expected)]);
    assert.deepEqual(
      skus(await report(
        "SELECT sku FROM products WHERE name LIKE '_ %' ORDER BY sku")),
      ['EM-002', 'XX-001']);
    assert.deepEqual(
      skus(await report(
        "SELECT sku FROM products WHERE name LIKE '__ Flag%' ORDER BY sku")),
      ['EM-003']);
  });

  await t.test('count, cut, reverse, and pad by code points', async () => {
    const probes = [
      ['LENGTH($1)', [family], 7],
      ['LENGTH($1)', [flag], 2],
      ['SUBSTRING($1, 1, 1)', [family], '\u{1F469}'],
      ['SUBSTRING($1, 2, 1)', [family], '\u200D'],
      ['SUBSTRING($1, -1)', [family], '\u{1F466}'],
      ['SUBSTR($1, -3, 2)', [family], '\u{1F467}\u200D'],
      ['REVERSE($1)', [family], codePoints(family).reverse().join('')],
      ['REVERSE($1)', [nfd], codePoints(nfd).reverse().join('')],
      ['REVERSE($1)', [flag], '\u{1F1F7}\u{1F1F9}'],
      ['LPAD($1, 4, $2)', ['x', family], `${codePoints(family).slice(0, 3)
        .join('')}x`],
      ['RPAD($1, 3)', [family], codePoints(family).slice(0, 3).join('')],
      ['LPAD($1, 3, $2)', ['\u{1F600}', '\u{1F9CA}'],
        '\u{1F9CA}\u{1F9CA}\u{1F600}'],
      ['RPAD($1, 6, $2)', [nfd, '\u{1F600}'], `${nfd}\u{1F600}`],
      ['INSTR($1, $2)', [`a${family}b`, 'b'], 9],
      ['INSTR($1, $2)', [`${nfd} Noir`, 'N'], 7],
      ['SPLIT_PART($1, $2, 3)', ['İstanbul→Ankara→İzmir', '→'], 'İzmir'],
      ['TRANSLATE($1, $2, $3)', ['\u{1F600}\u{1F601}', '\u{1F600}',
        '\u{1F642}'], '\u{1F642}\u{1F601}'],
      ['CONCAT_WS($1, $2, $3)', ['\u{1F9CA}', nfc, nfd],
        `${nfc}\u{1F9CA}${nfd}`],
    ];
    for (const [expression, parameters, expected] of probes) {
      assert.deepEqual(
        await lake.rows(`SELECT ${expression}`, { ...shop, parameters }),
        [[expected]],
        `${expression} ${JSON.stringify(parameters)}`,
      );
    }
    const lengths = await report(
      'SELECT sku, LENGTH(name), LENGTH(SUBSTRING(name, 1, 2)) ' +
        'FROM products ORDER BY sku');
    assert.deepEqual(lengths, [...products]
      .sort((left, right) => (left.sku < right.sku ? -1 : 1))
      .map(({ sku, name }) => [sku, codePoints(name).length,
        Math.min(2, codePoints(name).length)]));
  });

  await t.test('run regular expressions over non-ASCII text', async () => {
    const probes = [
      ['REGEXP_REPLACE($1, $2, \'_\')', ['Ünïcödé', '[^a-zA-Z]'],
        '_n_c_d_'],
      ['REGEXP_REPLACE($1, $2, \'_\')', ['Ünïcödé'.normalize('NFD'),
        '[^a-zA-Z]'], 'Ünïcödé'.normalize('NFD').replace(/[^a-zA-Z]/gu, '_')],
      ['REGEXP_REPLACE($1, $2, \'\')', [`${nfd} Noir`, '\\p{M}'], 'Cafe Noir'],
      ['REGEXP_EXTRACT($1, $2, 1)', ['Fiyat: 12,50 ₺', '(\\d+),(\\d+) ₺'],
        '12'],
      ['REGEXP_COUNT($1, $2)', [family, '.'], 7],
      ['REGEXP_COUNT($1, $2)', ['日本茶セット', '\\p{L}'], 6],
      ['$1 RLIKE $2', ['ΟΔΥΣΣΕΥΣ', '^\\p{Lu}+$'], true],
      ['$1 RLIKE $2', ['οδυσσευς', '^\\p{Ll}+$'], true],
      // (?i) alone folds ASCII only, as in Java; (?iu) folds Unicode.
      ['$1 RLIKE $2', ['É', '(?i)^é$'], false],
      ['$1 RLIKE $2', ['É', '(?iu)^é$'], true],
      ['$1 RLIKE $2', ['STRASSE', '(?iu)^straße$'], false],
    ];
    for (const [expression, parameters, expected] of probes) {
      assert.deepEqual(
        await lake.rows(`SELECT ${expression}`, { ...shop, parameters }),
        [[expected]],
        `${expression} ${JSON.stringify(parameters)}`,
      );
    }
    assert.deepEqual(
      await lake.rows("SELECT SPLIT($1, $2)",
        { ...shop, parameters: ['a\u{1F600}b\u{1F600}c', '\u{1F600}'] }),
      [[{ kind: 'list', elements: ['a', 'b', 'c'] }]],
    );
    assert.deepEqual(
      skus(await report(
        'SELECT sku FROM products WHERE name RLIKE $1 ORDER BY sku',
        ['^\\p{So}'])),
      ['EM-001', 'EM-002', 'EM-003', 'XX-001']);
  });

  await t.test('fold case in (?iu) regular expressions the way Java does', async () => {
    // Expected values verified against java.util.regex on OpenJDK.
    const probes = [
      ['İSTANBUL', '(?iu)^istanbul$', true],
      ['ıslak', '(?iu)^islak$', true],
      ['ISPARTA', '(?iu)^ısparta$', true],
      ['\u017F', '(?iu)^s$', true],
      ['\u212A', '(?iu)^k$', true],
      ['οδυσσευς', '(?iu)^ΟΔΥΣΣΕΥΣ$', true],
      ['\u01C5', '(?iu)^\u01C6$', true],
      ['\u017F', '(?iu)^[a-z]$', true],
    ];
    const rows = await lake.rows(
      `SELECT ${probes.map((_, index) =>
        `$${2 * index + 1} RLIKE $${2 * index + 2}`).join(', ')}`,
      { ...shop, parameters: probes.flatMap(([value, pattern]) =>
        [value, pattern]) },
    );
    assert.deepEqual(rows, [probes.map(([, , expected]) => expected)]);
    assert.deepEqual(
      skus(await lake.rows(
        'SELECT sku FROM products WHERE name RLIKE $1 ORDER BY sku',
        { ...shop, parameters: ['(?iu)^istanbul'] })),
      ['TR-001'],
    );
  });

  await t.test('order by UTF-8 bytes and keyset-paginate across truncate partitions', async () => {
    await lake.execute(
      'CREATE TABLE catalog_names (name STRING NOT NULL, ' +
        'batch INT NOT NULL) PARTITIONED BY (truncate(1, name))',
      shop,
    );
    // Three batches so every first code point has several files to prune.
    for (let batch = 0; batch < 3; batch += 1) {
      await catalog.append({ namespace: ['shop'], name: 'catalog_names' },
        names.filter((_, index) => index % 3 === batch)
          .map((name) => ({ name, batch })));
    }
    const sorted = [...names].sort(utf8Compare);
    // UTF-16 order would put the astral names before U+E000..U+FFFD.
    assert.notDeepEqual(sorted, [...names].sort());
    assert.deepEqual(
      (await lake.rows('SELECT name FROM catalog_names ORDER BY name', shop))
        .map(([name]) => name),
      sorted,
    );
    for (const descending of [false, true]) {
      const seen = [];
      let after;
      for (let page = 0; page < 100; page += 1) {
        const rows = await lake.rows(pageQuery(after, descending), {
          ...shop,
          parameters: after === undefined ? [] : [after],
        });
        if (rows.length === 0) {
          break;
        }
        seen.push(...rows.map(([name]) => name));
        after = rows.at(-1)[0];
      }
      assert.deepEqual(seen,
        descending ? [...sorted].reverse() : sorted,
        descending ? 'descending pages' : 'ascending pages');
    }
    // Range filters on every boundary agree with the byte order.
    for (const boundary of ['\uE000', '\uFF5A', '\uFFFD', '\u{1F600}',
      '\u{10000}', 'z', '\u0301']) {
      const [[above, below]] = await lake.rows(
        'SELECT COUNT_IF(name > $1), COUNT_IF(name < $1) FROM catalog_names',
        { ...shop, parameters: [boundary] },
      );
      const [[pruned]] = await lake.rows(
        'SELECT COUNT(*) FROM catalog_names WHERE name >= $1',
        { ...shop, parameters: [boundary] },
      );
      assert.equal(above, BigInt(names.filter((name) =>
        utf8Compare(name, boundary) > 0).length), `> ${boundary}`);
      assert.equal(below, BigInt(names.filter((name) =>
        utf8Compare(name, boundary) < 0).length), `< ${boundary}`);
      assert.equal(pruned, BigInt(names.filter((name) =>
        utf8Compare(name, boundary) >= 0).length), `>= ${boundary}`);
    }
    assert.deepEqual(
      await lake.rows('SELECT MIN(name), MAX(name) FROM catalog_names', shop),
      [[sorted[0], sorted.at(-1)]],
    );
  });

  await t.test('truncate by code points and keep NFC and NFD brands apart on disk', async () => {
    const files = await lake.rows(
      'SELECT file_path, partition FROM shop.products.files', shop);
    const rows = await lake.rows('SELECT _file, name, brand FROM products',
      shop);
    const partitionOf = new Map(files.map(([path, partition]) =>
      [path, partition.fields]));
    for (const [path, name, brand] of rows) {
      const truncated = codePoints(name).slice(0, 2).join('');
      assert.deepEqual(partitionOf.get(path),
        { name_trunc: truncated, brand }, name);
      const segments = path.split('/').slice(-3, -1);
      assert.deepEqual(segments, [
        `name_trunc=${javaUrlEncode(truncated)}`,
        `brand=${brand === null ? 'null' : javaUrlEncode(brand)}`,
      ], name);
    }
    assert.equal(partitionOf.size, products.length);

    const { metadata } = await catalog.loadTableMetadata(
      { namespace: ['shop'], name: 'products' });
    const dataRoot = join(fileURLToPath(metadata.location), 'data');
    const brandDirectories = await readdir(join(dataRoot, 'name_trunc=Ca'));
    assert.deepEqual(brandDirectories.sort(),
      [`brand=${javaUrlEncode(nfc)}`, `brand=${javaUrlEncode(nfd)}`].sort());
    assert.deepEqual(brandDirectories.sort(),
      ['brand=Caf%C3%A9', 'brand=Cafe%CC%81']);

    // Equality on the NFC brand reads only that partition's file; with
    // one row per file the planned rows are the files read.
    const filesRead = await plannedRows(lake,
      'SELECT sku FROM products WHERE brand = $1',
      { ...shop, parameters: [nfc] });
    const allFiles = await plannedRows(lake, 'SELECT sku FROM products',
      shop);
    assert.equal(filesRead, 1n);
    assert.equal(allFiles, BigInt(products.length));
    assert.ok(allFiles - filesRead > 0n);
    lake.assertNoServerErrors();
  });

  await t.test('reproduce the search results in an in-process SQL session', async () => {
    const session = lake.clientSql(catalog, ['shop']);
    for (const { query, parameters, rows } of crossChecks) {
      const result = await session.query(query, { parameters });
      assert.deepEqual(normalizeSqlRows(result.rows), rows, query);
    }
    lake.assertNoServerErrors();
  });
});
