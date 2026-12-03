// Reference workflow 26: table migration and storage-location safety on
// Apache Spark + Iceberg Java + Apache Polaris (local FILE storage).
//
// Same ERP cutover as test/workflows/26: move the invoices table to a new
// name, restore an older metadata version, recreate the old name, rename the
// archive, and fend off registrations, table locations, write paths, and
// hand-crafted commits that point at files the table does not own. Polaris
// confines every table to the catalog's allowedLocations and to its
// namespace directory, and rejects overlapping table locations. Where
// Polaris works differently (no unregister endpoint, no namespace custom
// locations by default, no manifest inspection) the step records what the
// reference stack actually does.
import assert from 'node:assert/strict';
import {
  copyFile,
  mkdir,
  mkdtemp,
  readdir,
  rm,
  symlink,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test from 'node:test';
import {
  money,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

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

test('26 reference: table migration and storage-location safety', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const batches = invoiceBatches();
  const invoices = { namespace: ['erp'], name: 'invoices' };
  const migrated = { namespace: ['erp'], name: 'invoices_2025' };
  const restored = { namespace: ['erp'], name: 'invoices_restored' };
  const archive = { namespace: ['erp'], name: 'invoices_archive' };
  const outside = await mkdtemp(join(tmpdir(), 'iceberg-outside-'));
  const escaped = join(dirname(lake.warehouse), `escaped-${lake.catalogName}`);
  t.after(() => Promise.all([
    rm(outside, { recursive: true, force: true }),
    rm(escaped, { recursive: true, force: true }),
  ]));
  const erpRoot = pathToFileURL(join(lake.warehouse, 'erp')).href;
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
  const outsideAllowed = /not in the list of allowed locations/u;
  const overlaps = /conflicts with existing table or namespace/u;

  await t.test('build the invoices table with three loads', async () => {
    await catalog.createNamespace(['erp'], { owner: 'finance-platform' });
    await catalog.createNamespace(['archive'], { owner: 'records-mgmt' });
    await lake.execute(
      'CREATE TABLE invoices (id BIGINT, amount DECIMAL(12,2)) USING iceberg',
      sql,
    );
    for (const batch of batches) {
      await lake.execute('INSERT INTO invoices VALUES ' + batch.map(({
        id, cents,
      }) => `(${id}, ${money(cents)})`).join(', '), sql);
    }
    original = await catalog.loadTableMetadata(invoices);
    assert.equal(original.metadata['metadata-log'].length, 3);
    assert.deepEqual(await invoiceTotals('invoices'), totals(batches));
  });

  await t.test('drop the table without purging and keep every file', async () => {
    // Polaris has no unregister endpoint; DROP TABLE without PURGE is the
    // Iceberg migration path and leaves every file in place.
    await assert.rejects(catalog.unregisterTable(invoices),
      (error) => error.status === 404);
    const before = await fileCount(original.metadata.location);
    await lake.execute('DROP TABLE invoices', sql);
    assert.equal(await catalog.tableExists(invoices), false);
    assert.deepEqual(await tableNames(), []);
    assert.equal((await lake.sqlFailure(
      'SELECT COUNT(*) FROM invoices', sql)).status, 404);
    assert.equal(await fileCount(original.metadata.location), before);
  });

  await t.test('register the metadata under a new name', async () => {
    const registered = await catalog.registerTable(migrated,
      original.metadataLocation);
    assert.equal(registered.metadata['table-uuid'],
      original.metadata['table-uuid']);
    assert.equal(registered.metadata.location, original.metadata.location);
    assert.deepEqual(await invoiceTotals('invoices_2025'), totals(batches));
    const snapshots = await lake.rows(
      'SELECT snapshot_id FROM erp.invoices_2025.snapshots ' +
        'ORDER BY committed_at',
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
      await expectForbidden(
        catalog.registerTable({ namespace: ['erp'], name: 'dupe' }, location),
        overlaps,
      );
    }
    const viaSpark = await lake.sqlFailure(
      "CALL system.register_table(table => 'erp.dupe_sql', " +
        `metadata_file => '${original.metadataLocation}')`,
      { ...sql, mode: 'execute' },
    );
    assert.equal(viaSpark.status, 403);
    assert.deepEqual(await tableNames(), ['invoices_2025']);
  });

  await t.test('restore an older metadata version for recovery', async () => {
    await lake.execute('DROP TABLE invoices_2025', sql);
    const firstLoad = original.metadata['metadata-log'][1]['metadata-file'];
    await catalog.registerTable(restored, firstLoad);
    assert.deepEqual(await invoiceTotals('invoices_restored'),
      totals(batches.slice(0, 1)));
    await lake.execute(
      'INSERT INTO invoices_restored VALUES (9001, 0.01)', sql);
    const after = await catalog.loadTableMetadata(restored);
    assert.ok(after.metadataLocation.replace(/^file:\/(?!\/)/u, 'file:///')
      .startsWith(`${original.metadata.location}/metadata/`));
    assert.equal(after.metadata.snapshots.length, 2);
  });

  await t.test('recreate the old name at a fresh location', async () => {
    // Polaris derives the default location from the name, which is still
    // owned by the restored table, so the recreate must choose a location.
    const clash = await lake.sqlFailure(
      'CREATE TABLE invoices (id BIGINT, amount DECIMAL(12,2)) USING iceberg',
      { ...sql, mode: 'execute' },
    );
    assert.equal(clash.status, 403);
    assert.match(clash.error.message, overlaps);
    await lake.execute(
      'CREATE TABLE invoices (id BIGINT, amount DECIMAL(12,2)) ' +
        `USING iceberg LOCATION '${erpRoot}/invoices_2026'`,
      sql,
    );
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
    await expectForbidden(
      catalog.renameTable(archive, { namespace: ['archive'], name: 'inv' }),
      outsideAllowed,
    );
    assert.deepEqual(await catalog.listTables(['archive']), []);
    assert.equal(await catalog.tableExists(archive), true);
  });

  await t.test('reject registrations that escape the warehouse', async () => {
    const copied = join(outside, 'v3.metadata.json');
    await copyFile(fileURLToPath(original.metadataLocation), copied);
    const linkDirectory = join(lake.warehouse, 'erp', 'linky', 'metadata');
    await mkdir(linkDirectory, { recursive: true });
    await symlink(copied, join(linkDirectory, 'v1.metadata.json'));
    const fakeDirectory = join(lake.warehouse, 'erp', 'fake', 'metadata');
    await mkdir(fakeDirectory, { recursive: true });
    await copyFile(fileURLToPath(original.metadataLocation),
      join(fakeDirectory, 'v1.metadata.json'));
    const attacks = [
      [pathToFileURL(copied).href, outsideAllowed],
      ['file:///etc/passwd', outsideAllowed],
      ['s3://someone-elses-bucket/warehouse/t/metadata/v1.metadata.json',
        outsideAllowed],
      // The symlink and the copied metadata both still claim the archive's
      // root, so the overlap check refuses them.
      [pathToFileURL(join(linkDirectory, 'v1.metadata.json')).href,
        overlaps],
      [pathToFileURL(join(fakeDirectory, 'v1.metadata.json')).href,
        overlaps],
    ];
    for (const [index, [location, pattern]] of attacks.entries()) {
      await expectForbidden(
        catalog.registerTable({ namespace: ['erp'], name: `evil_${index}` },
          location),
        pattern,
      );
    }
    assert.deepEqual(await tableNames(), ['invoices', 'invoices_archive']);
  });

  await t.test('reject table locations that overlap or escape', async () => {
    const cases = [
      [`${original.metadata.location}/data/nested`, overlaps],
      [erpRoot, overlaps],
      [pathToFileURL(outside).href, outsideAllowed],
      [pathToFileURL(join(lake.warehouse, 'archive', 'mine')).href,
        outsideAllowed],
    ];
    for (const [index, [location, pattern]] of cases.entries()) {
      const response = await lake.rest('POST', '/v1/namespaces/erp/tables', {
        name: `bad_${index}`,
        schema: idSchema,
        location,
      });
      assert.equal(response.status, 403, location);
      assert.match(response.body.error.message, pattern);
    }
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

  await t.test('reject `..` table locations before writing any file', {
    todo: 'BUG Polaris (FILE storage): createTable validates the requested ' +
      'location against allowedLocations as an un-normalized string, so ' +
      '<ns>/x/../../../elsewhere passes and Polaris writes the initial ' +
      'metadata.json outside the catalog; only later commits are refused',
  }, async () => {
    const response = await lake.rest('POST', '/v1/namespaces/erp/tables', {
      name: 'escapee',
      schema: idSchema,
      location: `${erpRoot}/x/../../../escaped-${lake.catalogName}/t`,
    });
    const written = await readdir(escaped, { recursive: true })
      .catch(() => []);
    assert.deepEqual(written, [], 'Polaris wrote files outside the catalog');
    assert.equal(response.status, 403, JSON.stringify(response.body));
  });

  await t.test('accept a symlinked directory inside the namespace', async () => {
    // Polaris compares location strings and never resolves filesystem
    // links, so a link inside the namespace is accepted as a table root.
    // FILE storage is flagged insecure by Polaris for this kind of reason.
    await symlink(outside, join(lake.warehouse, 'erp', 'linked-dir'));
    const response = await lake.rest('POST', '/v1/namespaces/erp/tables', {
      name: 'sneaky',
      schema: idSchema,
      location: `${erpRoot}/linked-dir/table-sneaky`,
    });
    assert.equal(response.status, 200);
    await lake.rest('DELETE', '/v1/namespaces/erp/tables/sneaky');
  });

  await t.test('confine write paths to the table root', async () => {
    const create = (name, properties) => lake.rest('POST',
      '/v1/namespaces/erp/tables', { name, schema: idSchema, properties });
    for (const properties of [
      { 'write.data.path': pathToFileURL(outside).href },
      { 'write.data.path': '../invoices/data' },
      { 'write.metadata.path': pathToFileURL(outside).href },
      // Polaris does not resolve relative write paths against the table.
      { 'write.data.path': 'landing' },
    ]) {
      const response = await create('bad_paths', properties);
      assert.equal(response.status, 403, JSON.stringify(properties));
      assert.match(response.body.error.message, outsideAllowed);
    }
    const landing = `${erpRoot}/payments/landing`;
    const created = await create('payments', { 'write.data.path': landing });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    assert.equal(created.body.metadata.properties['write.data.path'],
      landing);
    const payments = { namespace: ['erp'], name: 'payments' };
    await expectForbidden(
      catalog.updateProperties(payments, {
        'write.data.path': pathToFileURL(outside).href,
      }),
      outsideAllowed,
    );
    await expectForbidden(
      catalog.updateLocation(payments, pathToFileURL(outside).href),
      outsideAllowed,
    );
    await catalog.append(payments, [{ id: 1n }, { id: 2n }]);
    await lake.execute('INSERT INTO payments VALUES (3)', sql);
    const files = await lake.rows(
      'SELECT file_path FROM erp.payments.files', sql);
    assert.equal(files.length, 2);
    assert.ok(files.every(([path]) =>
      path.replace(/^file:\/(?!\/)/u, 'file:///').startsWith(`${landing}/`)),
    JSON.stringify(files));
  });

  await t.test('keep namespaces at their default location', async () => {
    // Polaris rejects custom namespace locations unless
    // ALLOW_NAMESPACE_CUSTOM_LOCATION is enabled, so the catalog workflow's
    // namespace move cannot happen with the default configuration.
    for (const location of [
      pathToFileURL(outside).href,
      pathToFileURL(join(lake.warehouse, 'marketing-v2')).href,
    ]) {
      const response = await lake.rest('POST', '/v1/namespaces', {
        namespace: ['marketing'],
        properties: { location },
      });
      assert.equal(response.status, 400);
      assert.match(response.body.error.message, /custom location/u);
    }
    await catalog.createNamespace(['marketing']);
    await lake.execute('CREATE TABLE campaigns (id BIGINT) USING iceberg',
      { namespace: ['marketing'] });
    const moved = await lake.rest('POST',
      '/v1/namespaces/marketing/properties', {
        updates: {
          location: pathToFileURL(join(lake.warehouse, 'marketing-v3')).href,
        },
        removals: [],
      });
    assert.equal(moved.status, 400);
    const { metadata } = await catalog.loadTableMetadata({
      namespace: ['marketing'],
      name: 'campaigns',
    });
    assert.equal(metadata.location,
      pathToFileURL(join(lake.warehouse, 'marketing', 'campaigns')).href);
  });

  const commitSnapshot = (table, uuid, manifestList, snapshotId) =>
    lake.rest('POST', `/v1/namespaces/erp/tables/${table}`, {
      requirements: [{ type: 'assert-table-uuid', uuid }],
      updates: [
        {
          action: 'add-snapshot',
          snapshot: {
            'snapshot-id': snapshotId,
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
          'snapshot-id': snapshotId,
        },
      ],
    });
  const foreignManifestList = async () => (await catalog.loadTableMetadata(
    archive)).metadata.snapshots.at(-1)['manifest-list'];

  await t.test('reject manifest lists outside the table root', async () => {
    const ledger = { namespace: ['erp'], name: 'ledger' };
    const { metadata, metadataLocation } =
      await catalog.loadTableMetadata(ledger);
    const response = await commitSnapshot('ledger', metadata['table-uuid'],
      await foreignManifestList(), 77);
    assert.equal(response.status, 403);
    assert.match(response.body.error.message, outsideAllowed);
    assert.equal(
      (await catalog.loadTableMetadata(ledger)).metadataLocation,
      metadataLocation,
    );
    const [[snapshots]] = await lake.rows(
      'SELECT COUNT(*) FROM erp.ledger.snapshots', sql);
    assert.equal(snapshots, 0n);
  });

  await t.test('reject `..` manifest lists that resolve into another table', {
    todo: 'BUG Polaris (FILE storage): commit-time location checks compare ' +
      'un-normalized strings, so <table>/metadata/../../<other>/... passes ' +
      'and the table now reads another table\'s manifests',
  }, async () => {
    const created = await lake.rest('POST', '/v1/namespaces/erp/tables', {
      name: 'traversal_target',
      schema: idSchema,
    });
    assert.equal(created.status, 200);
    const { location } = created.body.metadata;
    const foreign = await foreignManifestList();
    const response = await commitSnapshot('traversal_target',
      created.body.metadata['table-uuid'],
      `${location}/metadata/../../${foreign.split('/erp/')[1]}`, 78);
    assert.equal(response.status, 403, JSON.stringify(response.body));
  });

  await t.test('accept data files outside the table root in a commit', async () => {
    // Polaris checks table, metadata, and manifest-list locations but never
    // opens manifests, so data file paths inside them are not confined.
    // Readers follow them; vended cloud credentials would be the only fence.
    const ledger = { namespace: ['erp'], name: 'ledger' };
    const [[path, records, size]] = await lake.rows(
      'SELECT file_path, record_count, file_size_in_bytes ' +
        'FROM erp.invoices_archive.files LIMIT 1',
      sql,
    );
    await copyFile(fileURLToPath(path), join(outside, 'evil.parquet'));
    const descriptor = (location) => ({
      path: location,
      format: 'PARQUET',
      recordCount: records,
      fileSize: size,
    });
    await catalog.appendFiles(ledger, [
      descriptor(path),
      descriptor(pathToFileURL(join(outside, 'evil.parquet')).href),
    ]);
    const [[rows]] = await lake.rows('SELECT COUNT(*) FROM ledger', sql);
    assert.equal(rows, 2n * records);
  });

  await t.test('accept a commit whose manifest list does not exist', async () => {
    // Polaris does not read snapshot files on commit, so it publishes a
    // snapshot whose manifest list is missing; the table then fails reads.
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
    assert.equal(response.status, 200);
    const broken = await lake.sqlFailure(
      'SELECT COUNT(*) FROM invoices_v2', sql);
    assert.equal(broken.error.icebergType,
      'org.apache.iceberg.exceptions.NotFoundException');
    lake.takeServerErrors();
    lake.assertNoServerErrors();
  });
});
