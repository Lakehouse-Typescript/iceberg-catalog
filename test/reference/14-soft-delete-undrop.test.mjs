// Reference workflow 14: on-call recovery of dropped tables on Polaris.
//
// The scenario of test/workflows/14: a cleanup script on the finance
// platform drops the wrong tables and a view. Polaris has no soft delete,
// no recoverable-object listing, and no undrop, so the on-call engineer
// recovers the way Iceberg operators do on such catalogs: find the newest
// metadata file the dropped table left in storage and register it again.
// The workflow checks what that recovers (history, tags, properties, data),
// that racing re-registrations let exactly one win, that purge-on-drop
// really deletes files, and what happens to a dropped view, whose metadata
// Polaris deletes on drop.
import assert from 'node:assert/strict';
import { readdir, readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { gunzipSync } from 'node:zlib';
import test from 'node:test';
import {
  mapLimit,
  money,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const accounts = ['1000-cash', '1200-receivables', '2000-payables',
  '4000-revenue', '5000-cogs', '6100-payroll'];
const sql = { namespace: ['finance'] };

const viewSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'account', required: false, type: 'string' },
    { id: 2, name: 'balance', required: false, type: 'decimal(28,2)' },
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
  try {
    const entries = await readdir(fileURLToPath(location), {
      recursive: true,
      withFileTypes: true,
    });
    return entries.filter((entry) => entry.isFile()).length;
  } catch (error) {
    if (error.code === 'ENOENT') {
      return 0;
    }
    throw error;
  }
}

/**
 * Finds the newest metadata file a dropped table left in storage. A table
 * recreated under the same name writes into the same directory, so the
 * search keeps only files that carry the dropped table's UUID.
 */
async function newestMetadataFile(location, tableUuid) {
  const directory = `${fileURLToPath(location)}/metadata`;
  const names = (await readdir(directory))
    .filter((name) => name.endsWith('.metadata.json'))
    .sort();
  const matching = [];
  for (const name of names) {
    const bytes = await readFile(`${directory}/${name}`);
    const text = (name.endsWith('.gz.metadata.json')
      ? gunzipSync(bytes)
      : bytes).toString('utf8');
    if (JSON.parse(text)['table-uuid'] === tableUuid) {
      matching.push(name);
    }
  }
  assert.ok(matching.length > 0, `no metadata for ${tableUuid}`);
  return `file:${directory}/${matching.at(-1)}`;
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

test('14 recovering dropped tables and views on Polaris', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t, {
    catalogProperties: { 'polaris.config.drop-with-purge.enabled': 'true' },
  });
  const catalog = await lake.connect();
  const ledgerEntries = journal(1401, 240);
  const ledger = { namespace: ['finance'], name: 'general_ledger' };
  const scratchNames = ['fx_rates', 'budget_2026', 'tmp_recon_a',
    'tmp_recon_b', 'tmp_recon_c', 'tmp_recon_d'];
  const before = new Map();
  let balancesLocation;
  let balancesMetadata;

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

  await t.test('build the ledger, a tag, a view, and scratch tables', async () => {
    await catalog.createNamespace(['finance'], { owner: 'fp-and-a' });
    await createLedger(lake, 'general_ledger', ledgerEntries);
    await lake.execute('ALTER TABLE general_ledger CREATE TAG fy26_q3_close',
      sql);
    await catalog.updateProperties(ledger, {
      'sox.control-id': 'GL-114',
    });
    const view = await catalog.createView(
      { namespace: ['finance'], name: 'balances' },
      {
        schema: viewSchema,
        representations: [{
          type: 'sql',
          dialect: 'spark',
          sql: 'SELECT account, SUM(amount) AS balance ' +
            'FROM finance.general_ledger GROUP BY account',
        }],
        defaultNamespace: ['finance'],
      },
    );
    balancesLocation = view.metadata.location;
    balancesMetadata = (await lake.rest('GET',
      '/v1/namespaces/finance/views/balances')).body['metadata-location'];
    for (const [index, name] of scratchNames.entries()) {
      await createLedger(lake, name, journal(1410 + index, 6));
    }
    for (const name of ['general_ledger', ...scratchNames]) {
      before.set(name, await catalog.loadTableMetadata({
        namespace: ['finance'],
        name,
      }));
    }
    assert.deepEqual(await ledgerTotals(), expectedTotals());
    // Spark reads the catalog view natively.
    assert.deepEqual(
      await lake.rows('SELECT account FROM finance.balances ORDER BY 1', sql),
      expectedTotals().map(([account]) => [account]),
    );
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
    // A plain drop keeps table files, so the table can come back.
    const location = before.get('general_ledger').metadata.location;
    assert.ok(await filesUnder(location) > 0);
  });

  await t.test('page through recoverable objects', {
    skip: 'UNSUPPORTED Polaris: no soft delete and no listing of dropped ' +
      'tables or views',
  }, () => {});

  await t.test('keep a dropped name reserved until it is restored', {
    skip: 'UNSUPPORTED Polaris: a dropped name is free immediately; ' +
      'nothing is pending recovery',
  }, () => {});

  await t.test('reuse a dropped name immediately', async () => {
    await lake.execute('CREATE TABLE general_ledger (entry_id BIGINT)', sql);
    await lake.execute('CREATE TABLE gl_rebuild (entry_id BIGINT)', sql);
    assert.deepEqual(
      (await catalog.listTables(['finance'])).map(({ name }) => name).sort(),
      ['general_ledger', 'gl_rebuild'],
    );
    // The new table lands in the dropped table's directory, next to the
    // files the dropped table left behind.
    const reused = await catalog.loadTableMetadata(ledger);
    assert.equal(reused.metadata.location,
      before.get('general_ledger').metadata.location);
    // Clear the way for re-registration, like an engineer would.
    await catalog.dropTable(ledger);
    await catalog.dropTable({ namespace: ['finance'], name: 'gl_rebuild' });
  });

  await t.test('refuse to drop a namespace with recoverable objects', {
    skip: 'UNSUPPORTED Polaris: dropped tables do not hold their namespace',
  }, () => {});

  await t.test('restore the ledger from its newest metadata file', async () => {
    const ledgerBefore = before.get('general_ledger');
    const metadataLocation = await newestMetadataFile(
      ledgerBefore.metadata.location, ledgerBefore.metadata['table-uuid']);
    assert.equal(
      metadataLocation.replace(/^file:\/*/u, '/'),
      ledgerBefore.metadataLocation.replace(/^file:\/*/u, '/'),
    );
    const restored = await lake.rest('POST', '/v1/namespaces/finance/register',
      { name: 'general_ledger', 'metadata-location': metadataLocation });
    assert.equal(restored.status, 200, restored.body?.error?.message);
    const after = await catalog.loadTableMetadata(ledger);
    assert.equal(after.metadata['table-uuid'],
      ledgerBefore.metadata['table-uuid']);
    assert.equal(after.metadata.properties['sox.control-id'], 'GL-114');
    assert.deepEqual(await ledgerTotals(), expectedTotals());
    const history = await lake.rows(
      'SELECT snapshot_id FROM finance.general_ledger.snapshots ' +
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
    const again = await lake.rest('POST', '/v1/namespaces/finance/register',
      { name: 'general_ledger', 'metadata-location': metadataLocation });
    assert.equal(again.status, 409);
  });

  await t.test('restore a dropped view definition', {
    skip: 'UNSUPPORTED Polaris: dropping a view deletes its metadata ' +
      'files (Iceberg Java dropView behavior), so it cannot be restored',
  }, () => {});

  await t.test('lose a dropped view together with its metadata', async () => {
    assert.equal(await filesUnder(balancesLocation), 0);
    const registered = await lake.rest('POST',
      '/v1/namespaces/finance/register-view', {
        name: 'balances',
        'metadata-location': balancesMetadata,
      });
    assert.equal(registered.status, 404);
    assert.equal(
      await catalog.viewExists({ namespace: ['finance'], name: 'balances' }),
      false,
    );
  });

  await t.test('let only one of many racing restores win', async () => {
    const fx = before.get('fx_rates');
    const location = await newestMetadataFile(
      fx.metadata.location, fx.metadata['table-uuid']);
    const statuses = await mapLimit(Array.from({ length: 8 }), 8, () =>
      lake.rest('POST', '/v1/namespaces/finance/register', {
        name: 'fx_rates',
        'metadata-location': location,
      }).then(({ status }) => status));
    assert.deepEqual(statuses.filter((status) => status === 200), [200],
      `statuses: ${statuses}`);
    assert.ok(statuses.every((status) => status === 200 || status === 409),
      `statuses: ${statuses}`);
    const [[rows]] = await lake.rows('SELECT COUNT(*) FROM fx_rates', sql);
    assert.equal(rows, 6n);
  });

  await t.test('purge on drop leaves nothing to recover', async () => {
    const budget = before.get('budget_2026');
    const location = await newestMetadataFile(
      budget.metadata.location, budget.metadata['table-uuid']);
    const restored = await lake.rest('POST',
      '/v1/namespaces/finance/register',
      { name: 'budget_2026', 'metadata-location': location });
    assert.equal(restored.status, 200);
    const path = '/v1/namespaces/finance/tables/budget_2026' +
      '?purgeRequested=true';
    // The bootstrap catalog_admin role holds CATALOG_MANAGE_ACCESS and
    // CATALOG_MANAGE_METADATA only; purging needs CATALOG_MANAGE_CONTENT.
    const denied = await lake.rest('DELETE', path);
    assert.equal(denied.status, 403);
    const granted = await lake.management('PUT',
      `/catalogs/${lake.catalogName}/catalog-roles/catalog_admin/grants`,
      { grant: { type: 'catalog', privilege: 'CATALOG_MANAGE_CONTENT' } });
    assert.equal(granted.status, 201);
    const purged = await lake.rest('DELETE', path);
    assert.equal(purged.status, 204);
    const deadline = Date.now() + 10_000;
    while (await filesUnder(budget.metadata.location) > 0 &&
      Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    assert.equal(await filesUnder(budget.metadata.location), 0);
    const reRegistered = await lake.rest('POST',
      '/v1/namespaces/finance/register',
      { name: 'budget_2026', 'metadata-location': location });
    assert.equal(reRegistered.status, 404);
    await lake.execute('CREATE TABLE budget_2026 (entry_id BIGINT)', sql);
    assert.equal(await catalog.tableExists({
      namespace: ['finance'],
      name: 'budget_2026',
    }), true);
    lake.assertNoServerErrors();
  });
});

test('14 expired soft deletes cannot be restored and are purged', {
  skip: referenceSkip ||
    'UNSUPPORTED Polaris: no soft-delete retention or purge-expired API',
}, () => {});
