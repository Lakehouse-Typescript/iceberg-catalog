// Workflow 19: identifier and namespace chaos.
//
// A self-service lakehouse lets every team name its own namespaces and
// tables, so the catalog sees spaces, percent signs, a literal "%1F",
// reserved SQL words, Japanese and emoji names, case-only variants, quotes
// and backticks, 200-character names, and a twelve-level hierarchy. Each
// name must round-trip through REST URL encoding, the TypeScript client,
// and SQL backtick quoting; names that cannot be safe path segments must be
// rejected cleanly. A catalog browser pages through 1,200 namespaces and a
// table list that changes between pages, and page tokens must stay bound
// to the listing that issued them.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  mapLimit,
  namespacePath,
  startLakehouse,
} from './lakehouse.mjs';

const valueSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'v', required: false, type: 'long' }],
};

const hostileNamespaces = [
  'my space', 'per%cent', 'unit%1Fsep', '日本語', '📦 crates', 'select',
  'order', 'table', 'back`tick', "quo'te", 'x'.repeat(200),
];

const median = (values) => {
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)];
};

const quote = (name) => `\`${name.replaceAll('`', '``')}\``;
const tablePath = (namespace, name) =>
  `/v1/namespaces/${namespacePath(namespace)}/tables/` +
  encodeURIComponent(name);

test('19 hostile identifiers, deep namespaces, and paginated catalog browsing', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const topLevel = new Set();

  async function pageAll(path, key, pageSize) {
    const items = [];
    let token = '';
    let pages = 0;
    do {
      const separator = path.includes('?') ? '&' : '?';
      const response = await lake.rest(
        'GET',
        `${path}${separator}pageToken=${encodeURIComponent(token)}` +
          `&pageSize=${pageSize}`,
      );
      assert.equal(response.status, 200, JSON.stringify(response.body));
      items.push(...response.body[key]);
      token = response.body['next-page-token'];
      pages += 1;
    } while (token);
    return { items, pages };
  }

  await t.test('create namespaces with hostile but legal names', async () => {
    for (const name of hostileNamespaces) {
      const created = await lake.rest('POST', '/v1/namespaces', {
        namespace: [name],
        properties: { owner: 'self-service' },
      });
      assert.equal(created.status, 200, name);
      topLevel.add(name);
    }
    const listed = await lake.rest('GET', '/v1/namespaces');
    assert.deepEqual(
      listed.body.namespaces.map(([name]) => name).sort(),
      [...topLevel].sort(),
    );
    for (const name of hostileNamespaces) {
      const path = `/v1/namespaces/${namespacePath([name])}`;
      assert.equal((await lake.rest('GET', path)).status, 200, name);
      assert.equal((await lake.rest('HEAD', path)).status, 204, name);
      const properties = await catalog.loadNamespace([name]);
      assert.equal(properties.owner, 'self-service');
    }
    // A literal "%1F" in a name must not be read as a level separator.
    assert.equal(
      (await lake.rest('HEAD', `/v1/namespaces/${namespacePath(
        ['unit', 'sep'])}`)).status,
      404,
    );
  });

  await t.test('reject names that cannot be safe path segments', async () => {
    for (const name of [
      '', ' ', 'sl/ash', 'back\\slash', '.', '..', 'new\nline', 'nul\u0000',
      'unit\u001Fsep', 'dot.ted',
    ]) {
      const response = await lake.rest('POST', '/v1/namespaces', {
        namespace: [name],
      });
      assert.equal(response.status, 400, JSON.stringify(name));
    }
    await assert.rejects(catalog.createTable(
      { namespace: ['my space'], name: 'a/b' }, valueSchema));
    const listed = await lake.rest('GET', '/v1/namespaces');
    assert.equal(listed.body.namespaces.length, topLevel.size);
    lake.assertNoServerErrors();
  });

  const growthLatencies = [];

  await t.test('provision 45 tables for one team', async () => {
    await catalog.createNamespace(['growth']);
    for (let index = 0; index < 45; index += 1) {
      const started = performance.now();
      const response = await lake.rest(
        'POST', '/v1/namespaces/growth/tables',
        { name: `t_${String(index).padStart(3, '0')}`, schema: valueSchema },
      );
      growthLatencies.push(performance.now() - started);
      assert.equal(response.status, 200);
    }
    assert.equal((await catalog.listTables(['growth'])).length, 45);
  });

  await t.test('create tables at a constant cost as the warehouse grows', () => {
    const early = median(growthLatencies.slice(2, 12));
    const late = median(growthLatencies.slice(-10));
    assert.ok(
      late < early * 2,
      `table creation slowed from ${early.toFixed(1)} ms to ` +
        `${late.toFixed(1)} ms after 45 tables`,
    );
  });

  await t.test('reject names longer than a filesystem path component', async () => {
    try {
      for (const name of ['y'.repeat(300), '日'.repeat(90)]) {
        const response = await lake.rest('POST', '/v1/namespaces', {
          namespace: [name],
        });
        assert.equal(response.status, 400, `${name.length}-char namespace`);
      }
      const table = await lake.rest(
        'POST',
        `/v1/namespaces/${namespacePath(['my space'])}/tables`,
        { name: 'z'.repeat(300), schema: valueSchema },
      );
      assert.equal(table.status, 400, '300-char table name');
      assert.deepEqual(lake.takeServerErrors(), []);
    } finally {
      lake.takeServerErrors();
    }
  });

  await t.test('create, load, rename, and drop tables with hostile names', async () => {
    const cases = [
      [['my space'], 'my table'],
      [['select'], 'from'],
      [['日本語'], '表 テーブル'],
      [['📦 crates'], '🚚'],
      [['per%cent'], 'per%20cent'],
      [["quo'te"], "it's"],
    ];
    for (const [namespace, name] of cases) {
      const created = await lake.rest(
        'POST',
        `/v1/namespaces/${namespacePath(namespace)}/tables`,
        { name, schema: valueSchema },
      );
      assert.equal(created.status, 200, name);
      const path = tablePath(namespace, name);
      assert.equal((await lake.rest('GET', path)).status, 200, name);
      assert.equal((await lake.rest('HEAD', path)).status, 204, name);
      await catalog.append({ namespace, name }, [{ v: 1n }, { v: 2n }]);
      assert.equal(await catalog.countRows({ namespace, name }), 2n);
    }
    const listed = await catalog.listTables(['日本語']);
    assert.deepEqual(listed, [{ namespace: ['日本語'], name: '表 テーブル' }]);

    const renamed = await lake.rest('POST', '/v1/tables/rename', {
      source: { namespace: ['my space'], name: 'my table' },
      destination: { namespace: ['my space'], name: 'my table (v2) ✓' },
    });
    assert.equal(renamed.status, 204, JSON.stringify(renamed.body));
    assert.equal(
      (await lake.rest('GET', tablePath(['my space'], 'my table'))).status,
      404,
    );
    assert.equal(await catalog.countRows(
      { namespace: ['my space'], name: 'my table (v2) ✓' }), 2n);

    // Renames keep storage, so a move across namespaces is refused.
    const moved = await lake.rest('POST', '/v1/tables/rename', {
      source: { namespace: ['select'], name: 'from' },
      destination: { namespace: ['order'], name: 'from' },
    });
    assert.equal(moved.status, 406);
    assert.equal(await catalog.countRows(
      { namespace: ['select'], name: 'from' }), 2n);

    const dropped = await lake.rest(
      'DELETE', `${tablePath(['📦 crates'], '🚚')}?purgeRequested=true`);
    assert.equal(dropped.status, 204);
    assert.equal(await catalog.tableExists(
      { namespace: ['📦 crates'], name: '🚚' }), false);
  });

  await t.test('query hostile identifiers from SQL with backtick quoting', async () => {
    await lake.execute(
      `CREATE TABLE ${quote('back`tick')}.${quote('order')} ` +
        `(${quote('select')} BIGINT, ${quote('my col')} STRING, ` +
        `${quote('back`tick col')} STRING)`,
      { namespace: ['default'] },
    );
    await lake.execute(
      `INSERT INTO ${quote('back`tick')}.${quote('order')} VALUES ` +
        "(1, 'a', 'x'), (2, 'b', NULL)",
      { namespace: ['default'] },
    );
    assert.deepEqual(
      await lake.rows(
        `SELECT ${quote('select')}, ${quote('my col')}, ` +
          `${quote('back`tick col')} FROM ${quote('back`tick')}.` +
          `${quote('order')} ORDER BY 1`,
        { namespace: ['default'] },
      ),
      [[1n, 'a', 'x'], [2n, 'b', null]],
    );
    for (const [namespace, name] of [
      [['my space'], 'my table (v2) ✓'],
      [['日本語'], '表 テーブル'],
      [['per%cent'], 'per%20cent'],
      [["quo'te"], "it's"],
    ]) {
      assert.deepEqual(
        await lake.rows(
          `SELECT SUM(v) FROM ${quote(namespace[0])}.${quote(name)}`,
          { namespace: ['default'] },
        ),
        [[3n]],
        name,
      );
      assert.deepEqual(
        await lake.rows(`SELECT COUNT(*) FROM ${quote(name)}`, { namespace }),
        [[2n]],
        name,
      );
    }
    const unquoted = await lake.sqlFailure(
      'SELECT * FROM select.from', { namespace: ['default'] });
    assert.equal(unquoted.status, 400);
    assert.equal(unquoted.error.sqlCode, 'SYNTAX_ERROR');
  });

  await t.test('keep case-only namespace variants apart', async () => {
    for (const [namespace, name, count] of [
      ['Sales', 'Orders', 3], ['sales', 'orders', 5],
    ]) {
      await catalog.createNamespace([namespace]);
      topLevel.add(namespace);
      await catalog.createTable({ namespace: [namespace], name }, valueSchema);
      await catalog.append(
        { namespace: [namespace], name },
        Array.from({ length: count }, (_, index) => ({ v: BigInt(index) })),
      );
    }
    assert.deepEqual(
      await catalog.listTables(['Sales']),
      [{ namespace: ['Sales'], name: 'Orders' }],
    );
    const locations = new Set();
    for (const [namespace, name, count] of [
      ['Sales', 'Orders', 3], ['sales', 'orders', 5],
    ]) {
      const identifier = { namespace: [namespace], name };
      assert.equal(await catalog.countRows(identifier), BigInt(count));
      const loaded = await catalog.loadTableMetadata(identifier);
      locations.add(loaded.metadataLocation);
      assert.deepEqual(
        await lake.rows(`SELECT COUNT(*) FROM ${quote(name)}`, {
          namespace: [namespace],
        }),
        [[BigInt(count)]],
      );
    }
    assert.equal(locations.size, 2, 'case variants have distinct storage');
  });

  await t.test('store namespace properties with awkward keys and values', async () => {
    const properties = {
      'key with space': 'v',
      'emoji 🔑': '✓',
      'dots.in.key': 'a.b',
      'quote"': "it's",
      long: 'v'.repeat(10_000),
      newline: 'a\nb',
    };
    await catalog.createNamespace(['props'], properties);
    topLevel.add('props');
    const loaded = await catalog.loadNamespace(['props']);
    for (const [key, value] of Object.entries(properties)) {
      assert.equal(loaded[key], value, key);
    }
    const updated = await lake.rest(
      'POST', '/v1/namespaces/props/properties',
      { removals: ['newline', 'nope'], updates: { 'emoji 🔑': '✗', added: '' } },
    );
    assert.equal(updated.status, 200);
    assert.deepEqual(
      {
        updated: [...updated.body.updated].sort(),
        removed: updated.body.removed,
        missing: updated.body.missing,
      },
      { updated: ['added', 'emoji 🔑'], removed: ['newline'],
        missing: ['nope'] },
    );
    const conflicting = await lake.rest(
      'POST', '/v1/namespaces/props/properties',
      { removals: ['added'], updates: { added: 'x' } },
    );
    assert.equal(conflicting.status, 422);
    const after = await catalog.loadNamespace(['props']);
    assert.equal(after['emoji 🔑'], '✗');
    assert.equal(after.added, '');
    assert.equal(after.newline, undefined);
  });

  await t.test('nest namespaces twelve levels deep and drop them in order', async () => {
    const levels = Array.from({ length: 12 }, (_, index) => `level${index}`);
    for (let depth = 1; depth <= levels.length; depth += 1) {
      await catalog.createNamespace(levels.slice(0, depth));
    }
    topLevel.add('level0');
    const leaf = { namespace: levels, name: 'leaf' };
    await catalog.createTable(leaf, valueSchema);
    await catalog.append(leaf, [{ v: 7n }]);
    assert.deepEqual(
      await lake.rows(
        `SELECT v FROM ${levels.join('.')}.leaf`, { namespace: ['default'] }),
      [[7n]],
    );
    assert.deepEqual(
      await lake.rows('SELECT v FROM leaf', { namespace: levels }), [[7n]]);
    assert.deepEqual(
      await catalog.listNamespaces(levels.slice(0, 11)), [levels]);
    for (const depth of [12, 11]) {
      const refused = await lake.rest(
        'DELETE',
        `/v1/namespaces/${namespacePath(levels.slice(0, depth))}`,
      );
      assert.equal(refused.status, 409);
      assert.equal(refused.body.error.type, 'NamespaceNotEmptyException');
    }
    assert.equal(
      (await lake.rest(
        'DELETE', `${tablePath(levels, 'leaf')}?purgeRequested=true`,
      )).status,
      204,
    );
    assert.deepEqual(await catalog.listTables(levels), []);
    const leafPath = `/v1/namespaces/${namespacePath(levels)}`;
    assert.equal((await lake.rest('DELETE', leafPath)).status, 204);
    const retained = await lake.rest(
      'GET', '/management/v1/warehouse/iceberg/deleted-tabulars');
    assert.deepEqual(retained.body['deleted-tabulars'], []);
    for (let depth = levels.length - 1; depth >= 1; depth -= 1) {
      const response = await lake.rest(
        'DELETE',
        `/v1/namespaces/${namespacePath(levels.slice(0, depth))}`,
      );
      assert.equal(response.status, 204, `depth ${depth}`);
    }
    topLevel.delete('level0');
    assert.equal(await catalog.namespaceExists(['level0']), false);
  });

  const children = Array.from({ length: 1_200 }, (_, index) =>
    ['bulk', `ns_${String(index).padStart(4, '0')}`]);

  await t.test('page through 1,200 namespaces without gaps or duplicates', async () => {
    await catalog.createNamespace(['bulk']);
    topLevel.add('bulk');
    await mapLimit(children, 16, async (namespace) => {
      const response = await lake.rest('POST', '/v1/namespaces', {
        namespace,
      });
      assert.equal(response.status, 200);
    });
    const expected = children.map((namespace) => namespace.join('.'));
    for (const [pageSize, pages] of [[100, 12], [1_000, 2], [5_000, 2]]) {
      const listed = await pageAll(
        '/v1/namespaces?parent=bulk', 'namespaces', pageSize);
      assert.equal(listed.pages, pages, `pageSize ${pageSize}`);
      assert.deepEqual(
        listed.items.map((namespace) => namespace.join('.')).sort(),
        expected,
      );
    }
    let token = '';
    const singles = [];
    for (let page = 0; page < 5; page += 1) {
      const response = await lake.rest(
        'GET',
        '/v1/namespaces?parent=bulk&pageSize=1&pageToken=' +
          encodeURIComponent(token),
      );
      singles.push(...response.body.namespaces);
      token = response.body['next-page-token'];
    }
    assert.deepEqual(singles, children.slice(0, 5));
    const zero = await lake.rest(
      'GET', '/v1/namespaces?parent=bulk&pageToken=&pageSize=0');
    assert.equal(zero.status, 400);
    const iterated = [];
    for await (const namespace of catalog.iterateNamespaces(['bulk'], {
      pageSize: 250,
    })) {
      iterated.push(namespace.join('.'));
    }
    assert.deepEqual(iterated.sort(), expected);
  });

  await t.test('bind page tokens to the listing that issued them', async () => {
    const namespaces = await lake.rest(
      'GET', '/v1/namespaces?parent=bulk&pageToken=&pageSize=10');
    const tables = await lake.rest(
      'GET', '/v1/namespaces/growth/tables?pageToken=&pageSize=10');
    const namespaceToken = namespaces.body['next-page-token'];
    const tableToken = tables.body['next-page-token'];
    assert.ok(namespaceToken && tableToken);
    const tampered = tableToken.slice(0, 12) +
      (tableToken[12] === 'A' ? 'B' : 'A') + tableToken.slice(13);
    for (const [path, token] of [
      ['/v1/namespaces/growth/tables', namespaceToken],
      ['/v1/namespaces/select/tables', tableToken],
      ['/v1/namespaces?parent=growth', namespaceToken],
      ['/v1/namespaces?parent=bulk', tableToken],
      ['/v1/namespaces/growth/tables', tampered],
      ['/v1/namespaces/growth/tables', 'not-a-token'],
    ]) {
      const separator = path.includes('?') ? '&' : '?';
      const response = await lake.rest(
        'GET',
        `${path}${separator}pageSize=10&pageToken=` +
          encodeURIComponent(token),
      );
      assert.equal(response.status, 400, `${path} with a foreign token`);
    }
  });

  await t.test('stay consistent when tables change between pages', async () => {
    const first = await lake.rest(
      'GET', '/v1/namespaces/growth/tables?pageToken=&pageSize=7');
    const seen = first.body.identifiers.map(({ name }) => name);
    assert.deepEqual(seen, Array.from({ length: 7 }, (_, index) =>
      `t_${String(index).padStart(3, '0')}`));
    for (const name of ['t_003', 't_020']) {
      assert.equal(
        (await lake.rest('DELETE', tablePath(['growth'], name))).status, 204);
    }
    for (const name of ['t_0005', 't_100']) {
      await catalog.createTable({ namespace: ['growth'], name }, valueSchema);
    }
    let token = first.body['next-page-token'];
    while (token) {
      const response = await lake.rest(
        'GET',
        '/v1/namespaces/growth/tables?pageSize=7&pageToken=' +
          encodeURIComponent(token),
      );
      assert.equal(response.status, 200);
      seen.push(...response.body.identifiers.map(({ name }) => name));
      token = response.body['next-page-token'];
    }
    assert.equal(new Set(seen).size, seen.length, 'duplicate table listed');
    const stable = Array.from({ length: 45 }, (_, index) =>
      `t_${String(index).padStart(3, '0')}`).filter((name) =>
      name !== 't_020');
    for (const name of stable) {
      assert.ok(seen.includes(name), `${name} was skipped`);
    }
    assert.ok(!seen.includes('t_020'), 'a dropped table was listed');
    assert.ok(seen.includes('t_100'), 'a table after the cursor was skipped');
    lake.assertNoServerErrors();
  });

  await t.test('read and write tables in namespaces named with ? and #', async () => {
    try {
      const cases = [['q?mark', 'ledger'], ['ha#sh', 'a#b']];
      for (const [namespace, name] of cases) {
        await catalog.createNamespace([namespace]);
        const properties = await catalog.loadNamespace([namespace]);
        const location = new URL(properties.location);
        assert.equal(location.search, '', namespace);
        assert.equal(location.hash, '', namespace);
        const id = { namespace: [namespace], name };
        await catalog.createTable(id, valueSchema);
        await catalog.append(id, [{ v: 1n }]);
        assert.deepEqual(
          await lake.rows(`SELECT COUNT(*) FROM ${quote(name)}`,
            { namespace: [namespace] }),
          [[1n]],
        );
      }
    } finally {
      lake.takeServerErrors();
    }
  });

  await t.test('keep a "%25" namespace apart from its "%" look-alike', async () => {
    try {
      const response = await lake.rest('POST', '/v1/namespaces', {
        namespace: ['per%25cent'],
      });
      assert.equal(response.status, 200, JSON.stringify(response.body));
      const location = new URL(response.body.properties.location);
      assert.equal(
        decodeURIComponent(location.pathname.split('/').at(-1)),
        'per~2525cent',
      );
      const id = { namespace: ['per%25cent'], name: 'per%20cent' };
      await catalog.createTable(id, valueSchema);
      await catalog.append(id, [{ v: 40n }]);
      assert.deepEqual(
        (await collect(catalog.scan(id))).map(({ v }) => v), [40n]);
      assert.equal(await catalog.countRows(
        { namespace: ['per%cent'], name: 'per%20cent' }), 2n);
    } finally {
      lake.takeServerErrors();
    }
  });
});
