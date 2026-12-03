// Reference workflow 19: identifier and namespace chaos on Spark + Polaris.
//
// The same self-service naming scenario as test/workflows/19, run against
// Apache Polaris (Iceberg REST catalog) and Spark SQL with the Iceberg Java
// runtime. Teams create namespaces and tables with spaces, percent signs, a
// literal "%1F", reserved SQL words, Japanese and emoji names, case-only
// variants, quotes, 200-character names, and a twelve-level hierarchy. Each
// name must round-trip through REST URL encoding, the TypeScript client, and
// Spark backtick quoting, or be rejected cleanly. A catalog browser pages
// through namespaces and a table list that changes between pages.
//
// Differences from the catalog trio that are by design are adapted inline:
// Polaris rejects backticks, "?", and "#" in entity names up front, accepts
// dots inside one level, does not cap page sizes, and has no soft delete.
// Fewer bulk namespaces (600 instead of 1,200) keep the shared stack fast.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  mapLimit,
  namespacePath,
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const valueSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'v', required: false, type: 'long' }],
};

// Legal Iceberg names that Polaris accepts.
const hostileNamespaces = [
  'per%cent', 'unit%1Fsep', '日本語', 'select', 'order', 'table', "quo'te",
  'x'.repeat(200), 'crates',
];

const median = (values) => {
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)];
};

const quote = (name) => `\`${name.replaceAll('`', '``')}\``;
const tablePath = (namespace, name) =>
  `/v1/namespaces/${namespacePath(namespace)}/tables/` +
  encodeURIComponent(name);

test('19 reference: hostile identifiers, deep namespaces, and pagination', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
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
    // Polaris forbids backticks in entity names (a clean 400 by design).
    const backtick = await lake.rest('POST', '/v1/namespaces', {
      namespace: ['back`tick'],
    });
    assert.equal(backtick.status, 400);
    lake.assertNoServerErrors();
  });

  await t.test('accept legal names that contain spaces', {
    todo: 'BUG Polaris: the default namespace/table location is built by ' +
      'string concatenation and parsed as java.net.URI without encoding, ' +
      'so any name with a space fails with 400 "Illegal character in path"',
  }, async () => {
    for (const name of ['my space', '📦 crates']) {
      const created = await lake.rest('POST', '/v1/namespaces', {
        namespace: [name],
      });
      assert.equal(created.status, 200, JSON.stringify(created.body));
    }
    const table = await lake.rest(
      'POST', `/v1/namespaces/${namespacePath(['日本語'])}/tables`,
      { name: '表 テーブル', schema: valueSchema },
    );
    assert.equal(table.status, 200, JSON.stringify(table.body));
  });

  await t.test('reject names that cannot be safe path segments', async () => {
    // Polaris allows a dot inside one level ("dot.ted"), unlike the trio.
    for (const name of [
      '', ' ', 'sl/ash', 'back\\slash', '.', '..', 'new\nline', 'nul\u0000',
      'unit\u001Fsep', 'q?mark', 'ha#sh',
    ]) {
      const response = await lake.rest('POST', '/v1/namespaces', {
        namespace: [name],
      });
      assert.equal(response.status, 400, JSON.stringify(name));
    }
    await assert.rejects(catalog.createTable(
      { namespace: ['select'], name: 'a/b' }, valueSchema));
    const listed = await lake.rest('GET', '/v1/namespaces');
    assert.equal(listed.body.namespaces.length, topLevel.size);
    lake.assertNoServerErrors();
  });

  const growthLatencies = [];

  await t.test('provision 45 tables for one team', async () => {
    await catalog.createNamespace(['growth']);
    topLevel.add('growth');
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

  await t.test('create tables at a constant cost as the warehouse grows',
    () => {
      const early = median(growthLatencies.slice(2, 12));
      const late = median(growthLatencies.slice(-10));
      assert.ok(
        late < early * 2,
        `table creation slowed from ${early.toFixed(1)} ms to ` +
          `${late.toFixed(1)} ms after 45 tables`,
      );
    });

  await t.test('reject names longer than a filesystem path component', {
    todo: 'BUG Polaris: 300-byte namespace names are accepted (200) because ' +
      'namespaces create no directory, then every table create in them and ' +
      'any 300-char table name fails with 503 "Failed to create file" ' +
      '(ENAMETOOLONG surfaced as ServiceUnavailable)',
  }, async () => {
    try {
      for (const name of ['y'.repeat(300), '日'.repeat(90)]) {
        const response = await lake.rest('POST', '/v1/namespaces', {
          namespace: [name],
        });
        assert.equal(response.status, 400, `${name.length}-char namespace`);
      }
      const table = await lake.rest(
        'POST',
        `/v1/namespaces/${namespacePath(['select'])}/tables`,
        { name: 'z'.repeat(300), schema: valueSchema },
      );
      assert.equal(table.status, 400, '300-char table name');
      assert.deepEqual(lake.takeServerErrors(), []);
    } finally {
      lake.takeServerErrors();
    }
  });

  await t.test('create, load, rename, and drop tables with hostile names',
    async () => {
      const cases = [
        [['select'], 'from'],
        [['日本語'], 'テーブル'],
        [['crates'], '🚚'],
        [["quo'te"], "it's"],
        [['order'], 'staging'],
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
      assert.deepEqual(listed, [{ namespace: ['日本語'], name: 'テーブル' }]);

      const renamed = await lake.rest('POST', '/v1/tables/rename', {
        source: { namespace: ['order'], name: 'staging' },
        destination: { namespace: ['order'], name: 'staging_(v2)_✓' },
      });
      assert.equal(renamed.status, 204, JSON.stringify(renamed.body));
      assert.equal(
        (await lake.rest('GET', tablePath(['order'], 'staging'))).status,
        404,
      );
      assert.equal(await catalog.countRows(
        { namespace: ['order'], name: 'staging_(v2)_✓' }), 2n);

      // Like the trio, Polaris refuses a move that would leave the table's
      // files outside the destination namespace location.
      const moved = await lake.rest('POST', '/v1/tables/rename', {
        source: { namespace: ['select'], name: 'from' },
        destination: { namespace: ['order'], name: 'from' },
      });
      assert.equal(moved.status, 403);
      assert.equal(await catalog.countRows(
        { namespace: ['select'], name: 'from' }), 2n);

      const dropped = await lake.rest('DELETE', tablePath(['crates'], '🚚'));
      assert.equal(dropped.status, 204);
      assert.equal(await catalog.tableExists(
        { namespace: ['crates'], name: '🚚' }), false);
      lake.assertNoServerErrors();
    });

  await t.test('append from TypeScript to tables whose location has "%"',
    async () => {
      const id = { namespace: ['per%cent'], name: 'per%20cent' };
      await catalog.createTable(id, valueSchema);
      await catalog.append(id, [{ v: 1n }, { v: 2n }]);
      assert.equal(await catalog.countRows(id), 2n);
  });

  await t.test('query hostile identifiers from Spark with backtick quoting',
    async () => {
      await lake.execute(
        `CREATE TABLE ${quote('select')}.${quote('order')} ` +
          `(${quote('select')} BIGINT, ${quote('my col')} STRING, ` +
          `${quote('back`tick col')} STRING) USING iceberg`,
        { namespace: ['select'] },
      );
      await lake.execute(
        `INSERT INTO ${quote('select')}.${quote('order')} VALUES ` +
          "(1, 'a', 'x'), (2, 'b', NULL)",
        { namespace: ['select'] },
      );
      assert.deepEqual(
        await lake.rows(
          `SELECT ${quote('select')}, ${quote('my col')}, ` +
            `${quote('back`tick col')} FROM ${quote('select')}.` +
            `${quote('order')} ORDER BY 1`,
          { namespace: ['select'] },
        ),
        [[1n, 'a', 'x'], [2n, 'b', null]],
      );
      // Spark reads the same "%" table that the TypeScript append cannot
      // write: it treats the location as a literal Hadoop path.
      await lake.execute(
        `CREATE TABLE ${quote('per%cent')}.${quote('per%41cent')} ` +
          '(v BIGINT) USING iceberg',
        { namespace: ['select'] },
      );
      await lake.execute(
        `INSERT INTO ${quote('per%cent')}.${quote('per%41cent')} ` +
          'VALUES (1), (2)',
        { namespace: ['select'] },
      );
      for (const [namespace, name] of [
        [['order'], 'staging_(v2)_✓'],
        [['日本語'], 'テーブル'],
        [['per%cent'], 'per%41cent'],
        [["quo'te"], "it's"],
      ]) {
        assert.deepEqual(
          await lake.rows(
            `SELECT SUM(v) FROM ${quote(namespace[0])}.${quote(name)}`,
            { namespace: ['select'] },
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
      assert.equal(await catalog.countRows(
        { namespace: ['per%cent'], name: 'per%41cent' }), 2n);
      // Spark treats SELECT and FROM as non-reserved identifiers outside
      // spark.sql.ansi.enforceReservedKeywords, so this parses and runs.
      assert.deepEqual(
        await lake.rows('SELECT COUNT(*) FROM select.from',
          { namespace: ['select'] }),
        [[2n]],
      );
      const broken = await lake.sqlFailure(
        'SELECT * FROM `select`.`from', { namespace: ['select'] });
      assert.equal(broken.status, 400);
      assert.equal(broken.error.code, 'PARSE_SYNTAX_ERROR');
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

  await t.test('store namespace properties with awkward keys and values',
    async () => {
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
      const conflicting = await lake.rest(
        'POST', '/v1/namespaces/props/properties',
        { removals: ['added'], updates: { added: 'x' } },
      );
      assert.equal(conflicting.status, 422);
      const removed = await lake.rest(
        'POST', '/v1/namespaces/props/properties',
        { removals: ['newline', 'nope'] },
      );
      assert.equal(removed.status, 200);
      assert.deepEqual(removed.body.missing, ['nope']);
      const after = await catalog.loadNamespace(['props']);
      assert.equal(after.newline, undefined);
    });

  await t.test('update and remove namespace properties in one request', {
    todo: 'BUG Polaris: POST /namespaces/{ns}/properties with both updates ' +
      'and removals returns 409 CommitConflictException "Concurrent ' +
      'modification of namespace" with no concurrent writer, after ' +
      'applying the updates but not the removals',
  }, async () => {
    await catalog.createNamespace(['props2'], { a: '1', b: '2' });
    topLevel.add('props2');
    const updated = await lake.rest(
      'POST', '/v1/namespaces/props2/properties',
      { removals: ['a', 'nope'], updates: { b: 'y', added: '' } },
    );
    try {
      assert.equal(updated.status, 200, JSON.stringify(updated.body));
      assert.deepEqual(
        {
          updated: [...updated.body.updated].sort(),
          removed: updated.body.removed,
          missing: updated.body.missing,
        },
        { updated: ['added', 'b'], removed: ['a'], missing: ['nope'] },
      );
    } finally {
      const after = await catalog.loadNamespace(['props2']);
      // Whatever the status, the change must be all-or-nothing.
      assert.ok(
        (after.a === undefined && after.b === 'y') ||
          (after.a === '1' && after.b === '2'),
        `partially applied: ${JSON.stringify(after)}`,
      );
    }
  });

  await t.test('nest namespaces twelve levels deep and drop them in order',
    async () => {
      const levels = Array.from({ length: 12 }, (_, index) =>
        `level${index}`);
      for (let depth = 1; depth <= levels.length; depth += 1) {
        await catalog.createNamespace(levels.slice(0, depth));
      }
      const leaf = { namespace: levels, name: 'leaf' };
      await catalog.createTable(leaf, valueSchema);
      await catalog.append(leaf, [{ v: 7n }]);
      assert.deepEqual(
        await lake.rows(
          `SELECT v FROM ${levels.join('.')}.leaf`, { namespace: ['select'] }),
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
        (await lake.rest('DELETE', tablePath(levels, 'leaf'))).status, 204);
      assert.deepEqual(await catalog.listTables(levels), []);
      for (let depth = levels.length; depth >= 1; depth -= 1) {
        const response = await lake.rest(
          'DELETE',
          `/v1/namespaces/${namespacePath(levels.slice(0, depth))}`,
        );
        assert.equal(response.status, 204, `depth ${depth}`);
      }
      assert.equal(await catalog.namespaceExists(['level0']), false);
    });

  await t.test('restore the dropped leaf table from a soft-delete bin', {
    skip: 'UNSUPPORTED Polaris: no soft delete or undrop for tables; a ' +
      'dropped table is gone and does not block dropping its namespace',
  }, () => {});

  const children = Array.from({ length: 600 }, (_, index) =>
    ['bulk', `ns_${String(index).padStart(4, '0')}`]);

  await t.test('page through 600 namespaces without gaps or duplicates',
    async () => {
      await catalog.createNamespace(['bulk']);
      topLevel.add('bulk');
      await mapLimit(children, 16, async (namespace) => {
        const response = await lake.rest('POST', '/v1/namespaces', {
          namespace,
        });
        assert.equal(response.status, 200);
      });
      const expected = children.map((namespace) => namespace.join('.'));
      // Polaris does not cap pageSize, so 5,000 returns a single page.
      for (const [pageSize, pages] of [[100, 6], [1_000, 1], [5_000, 1]]) {
        const listed = await pageAll(
          '/v1/namespaces?parent=bulk', 'namespaces', pageSize);
        assert.equal(listed.pages, pages, `pageSize ${pageSize}`);
        assert.deepEqual(
          listed.items.map((namespace) => namespace.join('.')).sort(),
          expected,
        );
      }
      // Pages follow Polaris's internal order, not name order.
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
      assert.equal(new Set(singles.map((item) => item.join('.'))).size, 5);
      const iterated = [];
      for await (const namespace of catalog.iterateNamespaces(['bulk'], {
        pageSize: 250,
      })) {
        iterated.push(namespace.join('.'));
      }
      assert.deepEqual(iterated.sort(), expected);
    });

  await t.test('reject a zero page size', {
    todo: 'BUG Polaris: GET /namespaces?pageToken=&pageSize=0 returns 200 ' +
      'with an empty page and a null next-page-token, so a client sees an ' +
      'empty catalog instead of a 400 (pageSize=-1 is rejected)',
  }, async () => {
    const zero = await lake.rest(
      'GET', '/v1/namespaces?parent=bulk&pageToken=&pageSize=0');
    assert.equal(zero.status, 400);
  });

  await t.test('bind page tokens to the listing that issued them', {
    skip: 'UNSUPPORTED Polaris: page tokens are unsigned cursors that are ' +
      'not bound to a listing; foreign and tampered tokens return 200 ' +
      '(only unparseable tokens get 400)',
  }, () => {});

  await t.test('reject an unparseable page token', async () => {
    const response = await lake.rest(
      'GET', '/v1/namespaces/growth/tables?pageSize=10&pageToken=not-a-token');
    assert.equal(response.status, 400);
  });

  await t.test('stay consistent when tables change between pages',
    async () => {
      const first = await lake.rest(
        'GET', '/v1/namespaces/growth/tables?pageToken=&pageSize=7');
      const seen = first.body.identifiers.map(({ name }) => name);
      assert.equal(seen.length, 7);
      const dropped = Array.from({ length: 45 }, (_, index) =>
        `t_${String(index).padStart(3, '0')}`).find((name) =>
        !seen.includes(name));
      for (const name of [seen[3], dropped]) {
        assert.equal(
          (await lake.rest('DELETE', tablePath(['growth'], name))).status,
          204);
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
        name !== dropped);
      for (const name of stable) {
        assert.ok(seen.includes(name), `${name} was skipped`);
      }
      assert.ok(!seen.includes(dropped), 'a dropped table was listed');
      assert.ok(seen.includes('t_100'), 'a newly created table was skipped');
      lake.assertNoServerErrors();
    });

  await t.test('scan a table read by every client', async () => {
    const id = { namespace: ['select'], name: 'from' };
    assert.deepEqual(
      (await collect(catalog.scan(id))).map(({ v }) => v).sort(),
      [1n, 2n],
    );
  });
});
