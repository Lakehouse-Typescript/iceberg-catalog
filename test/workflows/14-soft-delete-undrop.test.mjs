// Workflow 14: on-call recovery of dropped tables and views.
//
// A cleanup script on the finance platform drops the wrong tables. The
// on-call data engineer lists recoverable objects through the warehouse
// management API, pages through them, and restores the general ledger with
// its data, snapshot history, tags, and properties intact. Meanwhile the
// catalog makes dropped names available for new tables while retaining the
// original data and metadata for recovery. The workflow also covers
// purge-on-drop, recovering a dropped view, racing restores of the same
// object, and the retention clock that eventually makes a dropped table
// unrecoverable.
import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test from 'node:test';
import {
  mapLimit,
  money,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const deletedPath = '/management/v1/warehouse/iceberg/deleted-tabulars';
const accounts = ['1000-cash', '1200-receivables', '2000-payables',
  '4000-revenue', '5000-cogs', '6100-payroll'];
const sql = { namespace: ['finance'] };

const viewSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'account', required: false, type: 'string' },
    { id: 2, name: 'balance', required: false, type: 'decimal(18,2)' },
  ],
};

function journal(seed, count) {
  const random = seededRandom(seed);
  return Array.from({ length: count }, (_, index) => ({
    entryId: BigInt(index + 1),
    account: random.pick(accounts),
    cents: BigInt(random.integer(-500_000, 500_000)),
  }));
}

function insertStatement(table, entries) {
  return `INSERT INTO ${table} VALUES ` + entries.map(({
    entryId, account, cents,
  }) => `(${entryId}, '${account}', ${money(cents)})`).join(', ');
}

async function filesUnder(location) {
  const entries = await readdir(fileURLToPath(location), {
    recursive: true,
    withFileTypes: true,
  });
  return entries.filter((entry) => entry.isFile()).length;
}

async function listAll(lake, pageSize) {
  const pages = [];
  let token = '';
  do {
    const query = `?pageSize=${pageSize}` +
      (token ? `&pageToken=${encodeURIComponent(token)}` : '');
    const page = await lake.rest('GET', `${deletedPath}${query}`);
    assert.equal(page.status, 200, JSON.stringify(page.body));
    assert.ok(page.body['deleted-tabulars'].length <= pageSize);
    pages.push(page.body['deleted-tabulars']);
    token = page.body['next-page-token'];
  } while (token);
  return pages;
}

async function createLedger(lake, name, entries) {
  await lake.execute(
    `CREATE TABLE ${name} (entry_id BIGINT, account STRING, ` +
      'amount DECIMAL(18,2))',
    sql,
  );
  // Two loads, so the table has history worth restoring.
  const half = Math.ceil(entries.length / 2);
  await lake.execute(insertStatement(name, entries.slice(0, half)), sql);
  await lake.execute(insertStatement(name, entries.slice(half)), sql);
}

test('14 soft-deleted table and view recovery for on-call engineers', async (t) => {
  const lake = await startLakehouse(t, {
    softDelete: { retentionMs: 7 * 86_400_000 },
  });
  const catalog = await lake.connect();
  const ledgerEntries = journal(1401, 240);
  const ledger = { namespace: ['finance'], name: 'general_ledger' };
  const scratchNames = ['fx_rates', 'budget_2026', 'tmp_recon_a',
    'tmp_recon_b', 'tmp_recon_c', 'tmp_recon_d'];
  let ledgerBefore;

  const ledgerTotals = async () => lake.rows(
    'SELECT account, COUNT(*), SUM(amount) FROM general_ledger ' +
      'GROUP BY account ORDER BY account',
    sql,
  );

  const expectedTotals = () => {
    const totals = new Map();
    for (const { account, cents } of ledgerEntries) {
      const [count, sum] = totals.get(account) ?? [0n, 0n];
      totals.set(account, [count + 1n, sum + cents]);
    }
    return [...totals.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([account, [count, sum]]) => [account, count, money(sum)]);
  };

  const deletedEntry = async (name, type = 'table') => {
    const pages = await listAll(lake, 1_000);
    return pages.flat().find((entry) =>
      entry.name === name && entry.type === type);
  };

  await t.test('build the ledger, a tag, a view, and scratch tables', async () => {
    await catalog.createNamespace(['finance'], { owner: 'fp-and-a' });
    await createLedger(lake, 'general_ledger', ledgerEntries);
    await lake.execute('ALTER TABLE general_ledger CREATE TAG fy26_q3_close',
      sql);
    await catalog.updateProperties(ledger, {
      'sox.control-id': 'GL-114',
    });
    await catalog.createView({ namespace: ['finance'], name: 'balances' }, {
      schema: viewSchema,
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT account, SUM(amount) AS balance ' +
          'FROM finance.general_ledger GROUP BY account',
      }],
      defaultNamespace: ['finance'],
    });
    for (const [index, name] of scratchNames.entries()) {
      await createLedger(lake, name, journal(1410 + index, 6));
    }
    ledgerBefore = await catalog.loadTableMetadata(ledger);
    assert.deepEqual(await ledgerTotals(), expectedTotals());
  });

  await t.test('drop the wrong objects by accident', async () => {
    const dropped = await lake.rest('DELETE',
      '/v1/namespaces/finance/tables/general_ledger');
    assert.equal(dropped.status, 204);
    await catalog.dropView({ namespace: ['finance'], name: 'balances' });
    for (const name of scratchNames) {
      await catalog.dropTable({ namespace: ['finance'], name });
    }
    assert.equal(await catalog.tableExists(ledger), false);
    const head = await lake.rest('HEAD',
      '/v1/namespaces/finance/tables/general_ledger');
    assert.equal(head.status, 404);
    assert.deepEqual(await catalog.listTables(['finance']), []);
    assert.deepEqual(await catalog.listViews(['finance']), []);
    const missing = await lake.sqlFailure(
      'SELECT COUNT(*) FROM general_ledger', sql);
    assert.equal(missing.status, 404);
    // Soft delete keeps every file so the table can come back.
    assert.ok(await filesUnder(ledgerBefore.metadata.location) > 0);
  });

  await t.test('page through recoverable objects', async () => {
    const pages = await listAll(lake, 3);
    assert.ok(pages.length >= 3);
    const entries = pages.flat();
    const ids = entries.map((entry) => entry['deleted-id']);
    assert.equal(new Set(ids).size, ids.length, 'pages must not overlap');
    assert.deepEqual(
      entries.map(({ type, name }) => `${type}:${name}`).sort(),
      [
        'table:general_ledger',
        ...scratchNames.map((name) => `table:${name}`),
        'view:balances',
      ].sort(),
    );
    for (const entry of entries) {
      assert.deepEqual(entry.namespace, ['finance']);
      const retention = Date.parse(entry['expiration-date']) -
        Date.parse(entry['deleted-at']);
      assert.ok(Math.abs(retention - 7 * 86_400_000) <= 1_000,
        `configured seven day retention; got ${retention}ms`);
    }
    for (const query of ['?pageSize=0', '?pageSize=1001',
      '?pageSize=ten']) {
      const rejected = await lake.rest('GET', `${deletedPath}${query}`);
      assert.equal(rejected.status, 400, query);
    }
    const otherWarehouse = await lake.rest('GET',
      '/management/v1/warehouse/elsewhere/deleted-tabulars');
    assert.equal(otherWarehouse.status, 404);
  });

  await t.test('reuse a dropped name while keeping its recovery record', async () => {
    const created = await lake.rest('POST', '/v1/namespaces/finance/tables', {
      name: 'general_ledger',
      location: pathToFileURL(join(
        lake.warehouse,
        'finance',
        'collision-probe',
      )).href,
      schema: ledgerBefore.metadata.schemas[0],
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const replacement = await catalog.loadTableMetadata(ledger);
    assert.notEqual(replacement.metadata['table-uuid'],
      ledgerBefore.metadata['table-uuid']);
    assert.notEqual(replacement.metadata.location,
      ledgerBefore.metadata.location);
    const originalDeletion = await deletedEntry('general_ledger');
    assert.ok(originalDeletion);
    const restoreWhileReused = await lake.rest('POST',
      `${deletedPath}/${originalDeletion['deleted-id']}/undrop`);
    assert.equal(restoreWhileReused.status, 409);
    assert.equal((await deletedEntry('general_ledger'))['deleted-id'],
      originalDeletion['deleted-id']);

    const sqlCreate = await lake.sqlFailure(
      'CREATE TABLE general_ledger (entry_id BIGINT)',
      { ...sql, mode: 'execute' },
    );
    assert.ok(sqlCreate.status >= 400 && sqlCreate.status < 500,
      JSON.stringify(sqlCreate));
    await lake.execute('CREATE TABLE gl_rebuild (entry_id BIGINT)', sql);
    const renamed = await lake.rest('POST', '/v1/tables/rename', {
      source: { namespace: ['finance'], name: 'gl_rebuild' },
      destination: ledger,
    });
    assert.equal(renamed.status, 409);
    const view = await lake.rest('POST', '/v1/namespaces/finance/views', {
      name: 'general_ledger',
      schema: viewSchema,
      'view-version': {
        'version-id': 1,
        'schema-id': 0,
        'timestamp-ms': Date.now(),
        summary: {},
        representations: [{ type: 'sql', dialect: 'spark', sql: 'SELECT 1' }],
        'default-namespace': ['finance'],
      },
      properties: {},
    });
    assert.equal(view.status, 409);
    assert.deepEqual(
      (await catalog.listTables(['finance'])).map(({ name }) => name).sort(),
      ['general_ledger', 'gl_rebuild'],
    );
    await catalog.dropTable(ledger, { purge: true });
    assert.equal(await catalog.tableExists(ledger), false);
    assert.equal((await deletedEntry('general_ledger'))['deleted-id'],
      originalDeletion['deleted-id']);
  });

  await t.test('refuse to drop a namespace with recoverable objects', async () => {
    await catalog.dropTable({ namespace: ['finance'], name: 'gl_rebuild' },
      { purge: true });
    const response = await lake.rest('DELETE', '/v1/namespaces/finance');
    assert.equal(response.status, 409);
    assert.equal(response.body.error.type, 'NamespaceNotEmptyException');
    assert.equal(await catalog.namespaceExists(['finance']), true);
  });

  await t.test('restore the ledger with history, tags, and properties', async () => {
    const entry = await deletedEntry('general_ledger');
    const restored = await lake.rest('POST',
      `${deletedPath}/${entry['deleted-id']}/undrop`);
    assert.equal(restored.status, 204);
    const after = await catalog.loadTableMetadata(ledger);
    assert.equal(after.metadata['table-uuid'],
      ledgerBefore.metadata['table-uuid']);
    assert.equal(after.metadataLocation, ledgerBefore.metadataLocation);
    assert.equal(after.metadata.properties['sox.control-id'], 'GL-114');
    assert.deepEqual(await ledgerTotals(), expectedTotals());
    const history = await lake.rows(
      'SELECT snapshot_id FROM general_ledger.snapshots ' +
        'ORDER BY committed_at',
      sql,
    );
    assert.deepEqual(history.flat(),
      ledgerBefore.metadata.snapshots.map((snapshot) =>
        snapshot['snapshot-id']));
    const [[closed]] = await lake.rows(
      "SELECT COUNT(*) FROM general_ledger VERSION AS OF 'fy26_q3_close'",
      sql,
    );
    assert.equal(closed, BigInt(ledgerEntries.length));

    // The restored table accepts new writes straight away.
    await lake.execute(
      "INSERT INTO general_ledger VALUES (9999, '1000-cash', 0.01)", sql);
    const [[rows]] = await lake.rows(
      'SELECT COUNT(*) FROM general_ledger', sql);
    assert.equal(rows, BigInt(ledgerEntries.length + 1));
    const again = await lake.rest('POST',
      `${deletedPath}/${entry['deleted-id']}/undrop`);
    assert.equal(again.status, 404);
    assert.equal(await deletedEntry('general_ledger'), undefined);
  });

  await t.test('restore a dropped view definition', async () => {
    const entry = await deletedEntry('balances', 'view');
    const restored = await lake.rest('POST',
      `${deletedPath}/${entry['deleted-id']}/undrop`);
    assert.equal(restored.status, 204);
    const view = await catalog.loadView({
      namespace: ['finance'],
      name: 'balances',
    });
    const version = view.metadata.versions.find((candidate) =>
      candidate['version-id'] === view.metadata['current-version-id']);
    assert.match(version.representations[0].sql, /GROUP BY account$/u);
  });

  await t.test('let only one of many racing restores win', async () => {
    const entry = await deletedEntry('fx_rates');
    const statuses = await mapLimit(Array.from({ length: 8 }), 8, () =>
      lake.rest('POST', `${deletedPath}/${entry['deleted-id']}/undrop`)
        .then(({ status }) => status));
    assert.deepEqual(statuses.filter((status) => status === 204), [204],
      `statuses: ${statuses}`);
    assert.ok(statuses.every((status) => status === 204 || status === 404 ||
      status === 409), `statuses: ${statuses}`);
    const [[rows]] = await lake.rows('SELECT COUNT(*) FROM fx_rates', sql);
    assert.equal(rows, 6n);
  });

  await t.test('purge on drop leaves nothing to recover', async () => {
    const entry = await deletedEntry('budget_2026');
    await lake.rest('POST', `${deletedPath}/${entry['deleted-id']}/undrop`);
    const budget = await catalog.loadTableMetadata({
      namespace: ['finance'],
      name: 'budget_2026',
    });
    const purged = await lake.rest('DELETE',
      '/v1/namespaces/finance/tables/budget_2026?purgeRequested=true');
    assert.equal(purged.status, 204);
    assert.equal(await deletedEntry('budget_2026'), undefined);
    assert.equal(await filesUnder(budget.metadata.location), 0);
    const recreated = await lake.execute(
      'CREATE TABLE budget_2026 (entry_id BIGINT)', sql);
    assert.equal(recreated.status, 'applied');
    lake.assertNoServerErrors();
  });
});

test('14 expired soft deletes cannot be restored and are purged', async (t) => {
  const lake = await startLakehouse(t, { softDelete: { retentionMs: 200 } });
  const catalog = await lake.connect();
  await catalog.createNamespace(['finance']);
  const names = ['stale_a', 'stale_b', 'stale_c'];
  const locations = [];
  for (const [index, name] of names.entries()) {
    await createLedger(lake, name, journal(1420 + index, 4));
    const { metadata } = await catalog.loadTableMetadata({
      namespace: ['finance'],
      name,
    });
    locations.push(metadata.location);
    await catalog.dropTable({ namespace: ['finance'], name });
  }
  const [entries] = await listAll(lake, 10);
  assert.equal(entries.length, names.length);

  await t.test('refuse to restore objects past their retention', async () => {
    await new Promise((resolve) => setTimeout(resolve, 300));
    const restored = await lake.rest('POST',
      `${deletedPath}/${entries[0]['deleted-id']}/undrop`);
    assert.equal(restored.status, 404);
    assert.equal(await catalog.tableExists({
      namespace: ['finance'],
      name: entries[0].name,
    }), false);
    // Expired entries stay listed, visibly expired, until they are purged.
    const listed = (await listAll(lake, 10)).flat();
    assert.equal(listed.length, names.length);
    assert.ok(listed.every((entry) =>
      Date.parse(entry['expiration-date']) < Date.now()));
  });

  await t.test('purge expired objects in bounded batches', async () => {
    for (const limit of [0, 1001, 'all']) {
      const rejected = await lake.rest('POST',
        `${deletedPath}/purge-expired`, { limit });
      assert.equal(rejected.status, 400, String(limit));
    }
    const first = await lake.rest('POST', `${deletedPath}/purge-expired`,
      { limit: 2 });
    assert.deepEqual(first.body, { purged: 2, failed: 0 });
    const rest = await lake.rest('POST', `${deletedPath}/purge-expired`, {});
    assert.deepEqual(rest.body, { purged: 1, failed: 0 });
    const idle = await lake.rest('POST', `${deletedPath}/purge-expired`, {});
    assert.deepEqual(idle.body, { purged: 0, failed: 0 });
    assert.deepEqual((await listAll(lake, 10)).flat(), []);
    for (const location of locations) {
      assert.equal(await filesUnder(location), 0, location);
    }
    // Once purged, the names are free again.
    await lake.execute('CREATE TABLE stale_a (entry_id BIGINT)', sql);
    assert.equal(await catalog.tableExists({
      namespace: ['finance'],
      name: 'stale_a',
    }), true);
    lake.assertNoServerErrors();
  });
});
