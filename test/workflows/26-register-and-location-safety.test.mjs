// Workflow 26: table migration and storage-location safety.
//
// The finance team migrates its invoices table during an ERP cutover:
// unregister it, register the same metadata under a new name, restore an
// older metadata version for a point-in-time recovery, recreate the old
// name, and rename the archive. A shared lakehouse also has to survive
// tenants that try (by mistake or on purpose) to point the catalog at files
// they do not own: metadata outside the warehouse, `..` traversal, symbolic
// links, copied metadata whose location belongs to another table,
// overlapping table and namespace locations, write paths outside the table
// root, and hand-crafted commits that reference another table's files.
// Every refusal must leave the catalog exactly as it was.
import assert from 'node:assert/strict';
import {
  copyFile,
  mkdir,
  mkdtemp,
  readdir,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test from 'node:test';
import {
  createMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import {
  money,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const sql = { namespace: ['erp'] };
const idSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
};

function invoiceBatches() {
  const random = seededRandom(2601);
  let next = 1;
  return Array.from({ length: 3 }, () =>
    Array.from({ length: 25 }, () => ({
      id: BigInt(next++),
      cents: BigInt(random.integer(1_000, 2_500_000)),
    })));
}

function totals(batches) {
  const rows = batches.flat();
  return [[
    BigInt(rows.length),
    money(rows.reduce((sum, { cents }) => sum + cents, 0n)),
  ]];
}

async function fileCount(location) {
  const entries = await readdir(fileURLToPath(location), {
    recursive: true,
    withFileTypes: true,
  });
  return entries.filter((entry) => entry.isFile()).length;
}

test('26 table migration and storage-location safety', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const batches = invoiceBatches();
  const invoices = { namespace: ['erp'], name: 'invoices' };
  const migrated = { namespace: ['erp'], name: 'invoices_2025' };
  const restored = { namespace: ['erp'], name: 'invoices_restored' };
  const archive = { namespace: ['erp'], name: 'invoices_archive' };
  const outside = await mkdtemp(join(tmpdir(), 'iceberg-outside-'));
  t.after(() => rm(outside, { recursive: true, force: true }));
  let original;

  const tableNames = async () => (await catalog.listTables(['erp']))
    .map(({ name }) => name).sort();
  const invoiceTotals = (name) => lake.rows(
    `SELECT COUNT(*), SUM(amount) FROM ${name}`, sql);
  const expectForbidden = async (promise, pattern) => {
    await assert.rejects(promise, (error) => {
      assert.equal(error.status, 403, error.message);
      assert.match(error.message, pattern);
      return true;
    });
  };

  await t.test('build the invoices table with three loads', async () => {
    await catalog.createNamespace(['erp'], { owner: 'finance-platform' });
    await catalog.createNamespace(['archive'], { owner: 'records-mgmt' });
    await lake.execute(
      'CREATE TABLE invoices (id BIGINT, amount DECIMAL(12,2))', sql);
    for (const batch of batches) {
      await lake.execute('INSERT INTO invoices VALUES ' + batch.map(({
        id, cents,
      }) => `(${id}, ${money(cents)})`).join(', '), sql);
    }
    original = await catalog.loadTableMetadata(invoices);
    assert.equal(original.metadata['metadata-log'].length, 3);
    assert.deepEqual(await invoiceTotals('invoices'), totals(batches));
  });

  await t.test('unregister the table and keep every file', async () => {
    const before = await fileCount(original.metadata.location);
    const result = await catalog.unregisterTable(invoices);
    assert.equal(result.metadataLocation, original.metadataLocation);
    assert.equal(result.metadata['table-uuid'],
      original.metadata['table-uuid']);
    assert.equal(await catalog.tableExists(invoices), false);
    assert.deepEqual(await tableNames(), []);
    assert.equal((await lake.sqlFailure(
      'SELECT COUNT(*) FROM invoices', sql)).status, 404);
    assert.equal(await fileCount(original.metadata.location), before);
    // Unregistering is not a soft delete: there is nothing to undrop.
    const deleted = await lake.rest('GET',
      '/management/v1/warehouse/iceberg/deleted-tabulars');
    assert.deepEqual(deleted.body['deleted-tabulars'], []);
  });

  await t.test('register the metadata under a new name', async () => {
    const registered = await catalog.registerTable(migrated,
      original.metadataLocation);
    assert.equal(registered.metadata['table-uuid'],
      original.metadata['table-uuid']);
    assert.equal(registered.metadata.location, original.metadata.location);
    assert.deepEqual(await invoiceTotals('invoices_2025'), totals(batches));
    const snapshots = await lake.rows(
      'SELECT snapshot_id FROM invoices_2025.snapshots ORDER BY committed_at',
      sql,
    );
    assert.deepEqual(snapshots.flat(), original.metadata.snapshots.map(
      (snapshot) => snapshot['snapshot-id']));
  });

  await t.test('refuse a second registration of the same storage', async () => {
    const versions = [
      original.metadataLocation,
      original.metadata['metadata-log'][1]['metadata-file'],
    ];
    for (const location of versions) {
      await assert.rejects(
        catalog.registerTable({ namespace: ['erp'], name: 'dupe' }, location),
        (error) => {
          return error.status === 400 &&
            /overlap/u.test(error.message);
        },
      );
    }
    assert.deepEqual(await tableNames(), ['invoices_2025']);
  });

  await t.test('restore an older metadata version for recovery', async () => {
    await catalog.unregisterTable(migrated);
    // metadata-log[1] is the version written by the first INSERT.
    const firstLoad = original.metadata['metadata-log'][1]['metadata-file'];
    await catalog.registerTable(restored, firstLoad);
    assert.deepEqual(await invoiceTotals('invoices_restored'),
      totals(batches.slice(0, 1)));
    // The recovered timeline accepts new commits in the same root.
    await lake.execute(
      'INSERT INTO invoices_restored VALUES (9001, 0.01)', sql);
    const after = await catalog.loadTableMetadata(restored);
    assert.ok(after.metadataLocation.startsWith(
      `${original.metadata.location}/metadata/`));
    assert.equal(after.metadata.snapshots.length, 2);
  });

  await t.test('recreate the old name at a fresh location', async () => {
    await lake.execute(
      'CREATE TABLE invoices (id BIGINT, amount DECIMAL(12,2))', sql);
    const { metadata } = await catalog.loadTableMetadata(invoices);
    assert.notEqual(metadata.location, original.metadata.location);
    assert.ok(!metadata.location.startsWith(
      `${original.metadata.location}/`));
    assert.deepEqual(await invoiceTotals('invoices'), [[0n, null]]);
  });

  await t.test('rename within the namespace and keep the storage root', async () => {
    await catalog.renameTable(restored, archive);
    const { metadata } = await catalog.loadTableMetadata(archive);
    assert.equal(metadata.location, original.metadata.location);
    await lake.execute(
      'INSERT INTO invoices_archive VALUES (9002, 0.02)', sql);
    const [[rows]] = await invoiceTotals('invoices_archive');
    assert.equal(rows, BigInt(batches[0].length + 2));
  });

  await t.test('refuse to rename into another namespace', async () => {
    await assert.rejects(
      catalog.renameTable(archive, { namespace: ['archive'], name: 'inv' }),
      (error) => error.status === 406 &&
        /across namespaces/u.test(error.message),
    );
    assert.deepEqual(await catalog.listTables(['archive']), []);
    assert.equal(await catalog.tableExists(archive), true);
  });

  await t.test('reject registrations that escape the warehouse', async () => {
    const copied = join(outside, 'v3.metadata.json');
    await copyFile(fileURLToPath(original.metadataLocation), copied);
    const linkDirectory = join(lake.warehouse, 'erp', 'table-linky',
      'metadata');
    await mkdir(linkDirectory, { recursive: true });
    await symlink(copied, join(linkDirectory, 'v1.metadata.json'));
    const attacks = [
      pathToFileURL(copied).href,
      `${original.metadata.location}/metadata/../../../../../etc/passwd`,
      'file:///etc/passwd',
      's3://someone-elses-bucket/warehouse/t/metadata/v1.metadata.json',
      pathToFileURL(join(linkDirectory, 'v1.metadata.json')).href,
    ];
    for (const [index, location] of attacks.entries()) {
      await expectForbidden(
        catalog.registerTable({ namespace: ['erp'], name: `evil_${index}` },
          location),
        /inside the configured warehouse/u,
      );
    }
    // Copied metadata still claims the live archive's root.
    const fakeDirectory = join(lake.warehouse, 'erp', 'table-fake',
      'metadata');
    await mkdir(fakeDirectory, { recursive: true });
    await copyFile(fileURLToPath(original.metadataLocation),
      join(fakeDirectory, 'v1.metadata.json'));
    await assert.rejects(
      catalog.registerTable({ namespace: ['erp'], name: 'fake' },
        pathToFileURL(join(fakeDirectory, 'v1.metadata.json')).href),
      (error) => error.status === 400 && /overlap/u.test(error.message),
    );
    assert.deepEqual(await tableNames(), ['invoices', 'invoices_archive']);
  });

  await t.test('reject table locations that overlap or escape', async () => {
    await symlink(outside, join(lake.warehouse, 'erp', 'linked-dir'));
    const erpRoot = pathToFileURL(join(lake.warehouse, 'erp')).href;
    const cases = [
      [`${original.metadata.location}/data/nested`, 400],
      [erpRoot, 403],
      [pathToFileURL(outside).href, 403],
      [`${erpRoot}/a/../../archive/table-z`, 403],
      [pathToFileURL(join(lake.warehouse, 'archive', 'mine')).href, 403],
      [`${erpRoot}/linked-dir/table-sneaky`, 403],
    ];
    for (const [index, [location, status]] of cases.entries()) {
      const response = await lake.rest('POST', '/v1/namespaces/erp/tables', {
        name: `bad_${index}`,
        schema: idSchema,
        location,
      });
      assert.equal(response.status, status, location);
    }
    // A sibling whose name merely starts with the same characters is fine.
    for (const location of [
      `${original.metadata.location}-v2`,
      `${erpRoot}/custom-ledger`,
    ]) {
      const response = await lake.rest('POST', '/v1/namespaces/erp/tables', {
        name: location.endsWith('-v2') ? 'invoices_v2' : 'ledger',
        schema: idSchema,
        location,
      });
      assert.equal(response.status, 200, JSON.stringify(response.body));
      assert.equal(response.body.metadata.location, location);
    }
    assert.deepEqual(await tableNames(),
      ['invoices', 'invoices_archive', 'invoices_v2', 'ledger']);
  });

  await t.test('confine write paths to the table root', async () => {
    const create = (name, properties) => lake.rest('POST',
      '/v1/namespaces/erp/tables', { name, schema: idSchema, properties });
    for (const properties of [
      { 'write.data.path': pathToFileURL(outside).href },
      { 'write.data.path': '../table-invoices/data' },
      { 'write.metadata.path': pathToFileURL(outside).href },
    ]) {
      const response = await create('bad_paths', properties);
      assert.equal(response.status, 403, JSON.stringify(properties));
    }
    const created = await create('payments', {
      'write.data.path': 'landing',
    });
    assert.equal(created.status, 200);
    const root = created.body.metadata.location;
    assert.equal(created.body.metadata.properties['write.data.path'],
      `${root}/landing`);
    const payments = { namespace: ['erp'], name: 'payments' };
    await expectForbidden(
      catalog.updateProperties(payments, {
        'write.data.path': pathToFileURL(outside).href,
      }),
      /outside its table location/u,
    );
    await assert.rejects(
      catalog.updateLocation(payments, pathToFileURL(outside).href),
      (error) => error.status === 406,
    );
    await catalog.append(payments, [{ id: 1n }, { id: 2n }]);
    const files = await lake.rows('SELECT file_path FROM payments.files',
      sql);
    assert.ok(files.every(([path]) => path.startsWith(`${root}/landing/`)),
      JSON.stringify(files));
  });

  await t.test('move a namespace location without stranding tables', async () => {
    const located = (name) => pathToFileURL(join(lake.warehouse, name)).href;
    const update = (location, removals = []) => lake.rest('POST',
      '/v1/namespaces/marketing/properties', {
        updates: location ? { location } : {},
        removals,
      });
    const outsideCreate = await lake.rest('POST', '/v1/namespaces', {
      namespace: ['rogue'],
      properties: { location: pathToFileURL(outside).href },
    });
    assert.equal(outsideCreate.status, 403);
    await catalog.createNamespace(['marketing'], {
      location: located('marketing-v2'),
    });
    await lake.execute('CREATE TABLE campaigns (id BIGINT)',
      { namespace: ['marketing'] });
    assert.equal((await update(pathToFileURL(outside).href)).status, 403);
    assert.equal((await update(located('marketing-v3'))).status, 409,
      'moving away would strand the campaigns table');
    assert.equal((await update(original.metadata.location)).status, 400,
      'a namespace cannot reuse a table storage location');
    assert.equal((await update(undefined, ['location'])).status, 409);
    assert.equal((await catalog.loadNamespace(['marketing'])).location,
      located('marketing-v2'));

    await catalog.dropTable({ namespace: ['marketing'], name: 'campaigns' },
      true);
    assert.equal((await update(located('marketing-v3'))).status, 200);
    await lake.execute('CREATE TABLE leads (id BIGINT)',
      { namespace: ['marketing'] });
    const { metadata } = await catalog.loadTableMetadata({
      namespace: ['marketing'],
      name: 'leads',
    });
    assert.equal(metadata.location, `${located('marketing-v3')}/table-leads`);
  });

  await t.test('reject commits that point at files outside the table', async () => {
    const ledger = { namespace: ['erp'], name: 'ledger' };
    const ledgerRoot = fileURLToPath(
      (await catalog.loadTableMetadata(ledger)).metadata.location);
    const [[path, records, size]] = await lake.rows(
      'SELECT file_path, record_count, file_size_in_bytes ' +
        'FROM invoices_archive.files LIMIT 1',
      sql,
    );
    const descriptor = (location) => ({
      path: location,
      format: 'PARQUET',
      recordCount: records,
      fileSize: size,
    });
    await mkdir(join(ledgerRoot, 'data'), { recursive: true });
    await copyFile(fileURLToPath(path), join(outside, 'evil.parquet'));
    await symlink(join(outside, 'evil.parquet'),
      join(ledgerRoot, 'data', 'link.parquet'));
    for (const location of [
      path,
      pathToFileURL(join(outside, 'evil.parquet')).href,
      pathToFileURL(join(ledgerRoot, 'data', 'link.parquet')).href,
    ]) {
      await expectForbidden(
        catalog.appendFiles(ledger, [descriptor(location)]),
        /outside its table location/u,
      );
    }

    const { metadata } = await catalog.loadTableMetadata(ledger);
    const foreign = (await catalog.loadTableMetadata(archive)).metadata
      .snapshots.at(-1)['manifest-list'];
    const copiedList = join(ledgerRoot, 'metadata', 'snap-77-copied.avro');
    await mkdir(join(ledgerRoot, 'metadata'), { recursive: true });
    await copyFile(fileURLToPath(foreign), copiedList);
    const commit = (manifestList) => lake.rest('POST',
      '/v1/namespaces/erp/tables/ledger', {
        requirements: [{
          type: 'assert-table-uuid',
          uuid: metadata['table-uuid'],
        }],
        updates: [
          {
            action: 'add-snapshot',
            snapshot: {
              'snapshot-id': 77,
              'sequence-number': 1,
              'timestamp-ms': Date.now(),
              'manifest-list': manifestList,
              summary: { operation: 'append' },
              'schema-id': 0,
            },
          },
          {
            action: 'set-snapshot-ref',
            'ref-name': 'main',
            type: 'branch',
            'snapshot-id': 77,
          },
        ],
      });
    for (const manifestList of [
      foreign,
      pathToFileURL(copiedList).href,
      `${pathToFileURL(ledgerRoot).href}/metadata/../../` +
        foreign.split('/erp/')[1],
    ]) {
      const response = await commit(manifestList);
      assert.equal(response.status, 403, manifestList);
    }

    // Copying a foreign file into the root is an explicit, allowed import.
    await copyFile(fileURLToPath(path),
      join(ledgerRoot, 'data', 'imported.parquet'));
    await catalog.appendFiles(ledger, [descriptor(pathToFileURL(
      join(ledgerRoot, 'data', 'imported.parquet')).href)]);
    const [[rows]] = await lake.rows('SELECT COUNT(*) FROM ledger', sql);
    assert.equal(rows, records);
    const [[snapshots]] = await lake.rows(
      'SELECT COUNT(*) FROM ledger.snapshots', sql);
    assert.equal(snapshots, 1n);
    lake.assertNoServerErrors();
  });

  await t.test('answer a commit with a missing manifest list with a 4xx', async () => {
    const { metadata } = await catalog.loadTableMetadata({
      namespace: ['erp'],
      name: 'invoices_v2',
    });
    const response = await lake.rest('POST',
      '/v1/namespaces/erp/tables/invoices_v2', {
        requirements: [],
        updates: [
          {
            action: 'add-snapshot',
            snapshot: {
              'snapshot-id': 88,
              'sequence-number': 1,
              'timestamp-ms': Date.now(),
              'manifest-list': `${metadata.location}/metadata/missing.avro`,
              summary: { operation: 'append' },
              'schema-id': 0,
            },
          },
          {
            action: 'set-snapshot-ref',
            'ref-name': 'main',
            type: 'branch',
            'snapshot-id': 88,
          },
        ],
      });
    const logged = lake.takeServerErrors();
    assert.ok(response.status >= 400 && response.status < 500,
      `status ${response.status}`);
    assert.deepEqual(logged, []);
  });
});

test('26 retained table storage cannot be reclaimed', async (t) => {
  const lake = await startLakehouse(t, {
    softDelete: { retentionMs: 60_000 },
  });
  const catalog = await lake.connect();
  const source = { namespace: ['finance'], name: 'source' };
  await catalog.createNamespace(['finance']);
  await lake.execute('CREATE TABLE source (id BIGINT)', {
    namespace: ['finance'],
  });
  const original = await catalog.loadTableMetadata(source);
  await catalog.dropTable(source);

  const claimLocation = (name) =>
    `${original.metadata.location}/data/${name}`;
  const expectStorageRefusal = async (promise) => {
    await assert.rejects(promise, (error) => {
      const refusal = error?.cause ?? error;
      if (refusal.status === 501) {
        assert.match(refusal.message,
          /deleted table metadata locations/u);
        return true;
      }
      assert.equal(refusal.status, 400);
      assert.match(refusal.message,
        /cannot overlap another catalog table/u);
      return true;
    });
  };

  const registrationLocation = claimLocation('registered');
  const registrationMetadata = createMetadata(
    registrationLocation,
    idSchema,
  );
  const registrationPath = join(
    fileURLToPath(registrationLocation),
    'metadata',
    'v1.metadata.json',
  );
  await mkdir(join(fileURLToPath(registrationLocation), 'metadata'), {
    recursive: true,
  });
  await writeFile(registrationPath, stringifyIcebergJson(registrationMetadata));
  await expectStorageRefusal(catalog.registerTable(
    { namespace: ['finance'], name: 'registered' },
    pathToFileURL(registrationPath).href,
  ));

  for (const [name, stageCreate] of [
    ['created', false],
    ['staged', true],
  ]) {
    const response = await lake.rest('POST',
      '/v1/namespaces/finance/tables', {
        name,
        schema: idSchema,
        location: claimLocation(name),
        'stage-create': stageCreate,
      });
    assert.ok([400, 501].includes(response.status),
      JSON.stringify(response.body));
    assert.match(response.body.error.message,
      /overlap another catalog table|deleted table metadata locations/u);
  }

  assert.deepEqual(await catalog.listTables(['finance']), []);
  const deleted = await lake.rest('GET',
    '/management/v1/warehouse/iceberg/deleted-tabulars');
  assert.equal(deleted.status, 200);
  assert.equal(deleted.body['deleted-tabulars'].length, 1);
});
