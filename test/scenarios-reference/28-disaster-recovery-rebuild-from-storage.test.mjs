// Reference port of test/scenarios/28-disaster-recovery-rebuild-from-
// storage.test.mjs: rebuild a lost Apache Polaris catalog from the warehouse
// with Polaris's register-table and register-view APIs, Spark + Iceberg
// Java as the engine.
//
// Same story, seeds, debris, recovery tool, and oracle. What differs:
// - Losing the database: the shared Polaris runs with in-memory persistence
//   and cannot be wiped by one test, and Polaris refuses a second catalog
//   whose locations overlap a live one (even through allowedLocations). So
//   the outage drops every table and view without purge (Polaris keeps
//   their files), drops the namespaces, deletes the catalog, and creates a
//   fresh catalog with the same name on the same warehouse directory.
// - Polaris layout: tables and views live at `<namespace>/<name>` (no
//   `table-`/`view-` prefix; the Hadoop table keeps its own folder), view
//   metadata is gzipped, namespace locations end in `/`, and Polaris and
//   Hadoop write `file:/x` URIs where Node writes `file:///x`. The recovery
//   tool compares URIs in one canonical spelling.
// - Polaris has no unregister endpoint; DROP TABLE without purge is the
//   Iceberg way to unregister and keeps every file. A second claim on the
//   same storage is refused with 403 (overlap), not the catalog's 400.
// - Polaris's cleanup task deletes the metadata of a dropped view (see
//   test/reference/14), which the real outage would not do, so the outage
//   keeps a copy of the view folder and puts it back.
// - The sweep uses Iceberg's own `remove_orphan_files` procedure in Spark
//   instead of the TypeScript catalog's maintenance API. That procedure
//   refuses `older_than` within the last 24 hours (a documented safety
//   check), so the crash debris is back-dated two days and the sweep looks
//   25 hours back.
// - Listing order is implementation-defined, so namespace lists are sorted.
// - The table "migrated from a Hadoop catalog" is written by Iceberg Java's
//   HadoopCatalog (a second Spark catalog) instead of iceberg-typescript's
//   LocalTable.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import {
  readFile, readdir, stat, utimes, writeFile,
} from 'node:fs/promises';
import { basename, dirname, join, relative, sep } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { gunzipSync } from 'node:zlib';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import {
  referenceSkip,
  seededRandom,
  sqlTimestamp,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const sales = { namespace: ['sales'] };
const ops = { namespace: ['ops'] };
const legacy = { namespace: ['legacy'] };
const eu = { namespace: ['sales', 'eu'] };
const orders = { namespace: ['sales'], name: 'orders' };
const bigOrders = { namespace: ['sales'], name: 'big_orders' };
const events = { namespace: ['ops'], name: 'events' };
const scratch = { namespace: ['ops'], name: 'scratch' };
const pager = { namespace: ['ops'], name: 'pager' };
const pagerArchive = { namespace: ['ops'], name: 'pager_archive' };
const clicks = { namespace: ['legacy'], name: 'clicks' };
const returns = { namespace: ['sales', 'eu'], name: 'returns' };
const bigOrderCents = 80_000n;

const javaName = /^(\d+)-[\da-f-]+(?:\.gz)?\.metadata\.json$/u;
const hadoopName = /^v(\d+)(?:\.gz)?\.metadata\.json(?:\.gz)?$/u;

/** `file:/x` (Polaris, Hadoop) and `file:///x` (Node) are one file. */
const canonical = (uri) => uri?.replace(/^file:\/(?!\/)/u, 'file:///');

function metadataVersion(name) {
  const match = javaName.exec(name) ?? hadoopName.exec(name);
  return match ? Number(match[1]) : undefined;
}

function orderBatch(seed, first, count, channel = false) {
  const random = seededRandom(seed);
  return Array.from({ length: count }, (_, index) => ({
    order_id: BigInt(first + index),
    region: random.pick(['apac', 'eu', 'us']),
    cents: BigInt(random.integer(100, 99_999)),
    ...(channel && { channel: random.pick(['store', 'web']) }),
  }));
}

function insertOrders(rows) {
  return 'INSERT INTO orders VALUES ' + rows.map((row) =>
    `(${row.order_id}, '${row.region}', ${row.cents}` +
      (row.channel ? `, '${row.channel}')` : ')')).join(', ');
}

/** The oracle for `SELECT region, COUNT(*), SUM(cents) ... GROUP BY`. */
function byRegion(rows) {
  const totals = new Map();
  for (const { region, cents } of rows) {
    const [count, sum] = totals.get(region) ?? [0n, 0n];
    totals.set(region, [count + 1n, sum + cents]);
  }
  return [...totals.entries()].sort(([left], [right]) =>
    left.localeCompare(right)).map(([region, [count, sum]]) =>
    [region, count, sum]);
}

const regionReport = (from) =>
  `SELECT region, COUNT(*), SUM(cents) FROM ${from} ` +
  'GROUP BY region ORDER BY region';

async function tableState(catalog, identifier) {
  const { metadata, metadataLocation } =
    await catalog.loadTableMetadata(identifier);
  return {
    metadataLocation: canonical(metadataLocation),
    uuid: metadata['table-uuid'],
    location: canonical(metadata.location),
    snapshots: metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
    current: metadata['current-snapshot-id'],
    refs: metadata.refs,
    schemas: metadata.schemas.map((schema) =>
      schema.fields.map(({ name }) => name)),
    currentSchema: metadata['current-schema-id'],
    sequence: metadata['last-sequence-number'],
    properties: metadata.properties,
  };
}

/** What a pod killed between staging metadata and the pointer swap leaves. */
async function stageCrashedCommit(metadataLocation, properties) {
  const path = fileURLToPath(canonical(metadataLocation));
  const base = parseIcebergJson(await readFile(path, 'utf8'));
  const version = metadataVersion(basename(path)) + 1;
  const staged = {
    ...base,
    'last-updated-ms': Date.now(),
    properties: { ...base.properties, ...properties },
    'metadata-log': [
      ...base['metadata-log'],
      { 'timestamp-ms': base['last-updated-ms'],
        'metadata-file': metadataLocation },
    ],
  };
  const target = join(dirname(path),
    `${String(version).padStart(5, '0')}-${randomUUID()}.metadata.json`);
  await writeFile(target, stringifyIcebergJson(staged, 2) + '\n');
  return pathToFileURL(target).href;
}

/** What a pod killed halfway through writing the next metadata leaves. */
async function leaveTruncatedWrite(metadataLocation) {
  const path = fileURLToPath(canonical(metadataLocation));
  const text = await readFile(path, 'utf8');
  const version = metadataVersion(basename(path)) + 1;
  const target = join(dirname(path),
    `${String(version).padStart(5, '0')}-${randomUUID()}.metadata.json`);
  await writeFile(target, text.slice(0, Math.floor(text.length * 0.4)));
  return pathToFileURL(target).href;
}

// ---------------------------------------------------------------------------
// The recovery tool.

async function readMetadataFile(path) {
  const bytes = await readFile(path);
  const plain = bytes[0] === 0x1f && bytes[1] === 0x8b
    ? gunzipSync(bytes)
    : bytes;
  return parseIcebergJson(plain.toString('utf8'));
}

/** Directories holding a `metadata/` folder with metadata JSON files. */
async function findRoots(directory) {
  const entries = await readdir(directory, { withFileTypes: true });
  const folders = entries.filter((entry) => entry.isDirectory())
    .map(({ name }) => name).sort();
  if (folders.includes('metadata')) {
    const names = await readdir(join(directory, 'metadata'));
    if (names.some((name) => metadataVersion(name) !== undefined)) {
      return [directory];
    }
  }
  const roots = [];
  for (const name of folders) {
    roots.push(...await findRoots(join(directory, name)));
  }
  return roots;
}

function newestFirst(left, right) {
  const rank = ({ metadata }) => [
    BigInt(metadata['last-sequence-number'] ?? 0),
    BigInt(metadata['last-updated-ms'] ??
      Math.max(...metadata['version-log'].map((entry) =>
        Number(entry['timestamp-ms'])))),
  ];
  const [leftSequence, leftTime] = rank(left);
  const [rightSequence, rightTime] = rank(right);
  if (leftSequence !== rightSequence) {
    return leftSequence > rightSequence ? -1 : 1;
  }
  if (leftTime !== rightTime) {
    return leftTime > rightTime ? -1 : 1;
  }
  return right.version - left.version;
}

/** Picks the current metadata of one table or view root. */
async function scanRoot(warehouse, root) {
  const directory = join(root, 'metadata');
  const location = pathToFileURL(root).href;
  const candidates = [];
  const rejected = [];
  let hint;
  for (const name of (await readdir(directory)).sort()) {
    if (name === 'version-hint.text') {
      hint = Number((await readFile(join(directory, name), 'utf8')).trim());
      continue;
    }
    const version = metadataVersion(name);
    if (version === undefined) {
      continue;
    }
    let metadata;
    try {
      metadata = await readMetadataFile(join(directory, name));
    } catch {
      rejected.push({ name, reason: 'unparseable' });
      continue;
    }
    if (canonical(metadata.location) !== location) {
      rejected.push({ name, reason: 'foreign location' });
      continue;
    }
    candidates.push({
      name,
      version,
      location: pathToFileURL(join(directory, name)).href,
      metadata,
    });
  }
  const kind = candidates.some(({ metadata }) => 'view-uuid' in metadata)
    ? 'view'
    : 'table';
  const superseded = new Set(candidates.flatMap(({ metadata }) =>
    (metadata['metadata-log'] ?? []).map((entry) =>
      canonical(entry['metadata-file']))));
  const heads = candidates
    .filter((candidate) => !superseded.has(candidate.location))
    .sort(newestFirst);
  const segments = relative(warehouse, root).split(sep);
  const folder = segments.at(-1);
  return {
    root: segments.join('/'),
    kind,
    identifier: {
      namespace: segments.slice(0, -1),
      name: folder.slice(folder.indexOf('-') + 1),
    },
    hint,
    candidates,
    rejected,
    heads,
    head: heads[0],
  };
}

async function scanWarehouse(warehouse) {
  const scans = [];
  for (const root of await findRoots(warehouse)) {
    scans.push(await scanRoot(warehouse, root));
  }
  return scans;
}

/** Commits on the storage head that a registration of `location` loses. */
function lostCommits(scan, location) {
  const snapshotIds = ({ metadata }) => (metadata.snapshots ?? [])
    .map((snapshot) => snapshot['snapshot-id']);
  const chain = [
    ...(scan.head.metadata['metadata-log'] ?? []).map((entry) =>
      canonical(entry['metadata-file'])),
    scan.head.location,
  ];
  const position = chain.indexOf(canonical(location));
  assert.notEqual(position, -1, `${location} is not an ancestor`);
  const registered = scan.candidates.find((candidate) =>
    candidate.location === canonical(location));
  const kept = new Set(snapshotIds(registered));
  return {
    commits: chain.length - 1 - position,
    snapshots: snapshotIds(scan.head).filter((id) => !kept.has(id)),
  };
}

const key = ({ namespace, name }) => [...namespace, name].join('.');

// Polaris spells a default namespace location with a trailing slash.
const defaultLocation = (warehouse, namespace) =>
  `${pathToFileURL(join(warehouse, ...namespace)).href}/`;

/** Reconciles the storage scan with the last inventory export. */
function planRecovery(warehouse, scans, inventory) {
  const listed = new Map([...inventory.tables, ...inventory.views]
    .map((entry) => [canonical(entry.location), entry]));
  const register = [];
  const quarantine = [];
  for (const scan of scans) {
    const { metadata } = scan.head;
    const entry = listed.get(canonical(metadata.location));
    const updatedAt = Number(metadata['last-updated-ms'] ??
      metadata.versions.at(-1)['timestamp-ms']);
    if (entry) {
      register.push({
        kind: scan.kind,
        identifier: entry.identifier,
        location: scan.head.location,
        behind: lostCommits(scan, entry.metadataLocation).commits,
      });
    } else if (updatedAt > inventory.takenAt) {
      register.push({
        kind: scan.kind,
        identifier: scan.identifier,
        location: scan.head.location,
        behind: undefined,
      });
    } else {
      // Older than the inventory yet not in it: dropped or unregistered.
      quarantine.push({ root: scan.root, identifier: scan.identifier });
    }
  }
  // GET namespace reports the default location as a property; pinning it
  // would turn a default location into a custom one, so drop it.
  const namespaces = new Map(inventory.namespaces.map(
    ({ namespace, properties: { location, ...rest } }) => [
      namespace.join('.'),
      {
        namespace,
        properties: location === defaultLocation(warehouse, namespace)
          ? rest
          : { location, ...rest },
      },
    ]));
  for (const { identifier: { namespace } } of register) {
    for (let depth = 1; depth <= namespace.length; depth += 1) {
      const parent = namespace.slice(0, depth);
      if (!namespaces.has(parent.join('.'))) {
        namespaces.set(parent.join('.'),
          { namespace: parent, properties: {} });
      }
    }
  }
  return {
    namespaces: [...namespaces.values()].sort((left, right) =>
      left.namespace.length - right.namespace.length),
    register: register.sort((left, right) =>
      key(left.identifier).localeCompare(key(right.identifier))),
    quarantine,
  };
}

/** Exports what the nightly inventory job saves outside the catalog. */
async function exportInventory(catalog) {
  const namespaces = [];
  const walk = async (parent) => {
    for (const namespace of await catalog.listNamespaces(parent)) {
      namespaces.push({
        namespace,
        properties: await catalog.loadNamespace(namespace),
      });
      await walk(namespace);
    }
  };
  await walk(undefined);
  const tables = [];
  const views = [];
  for (const { namespace } of namespaces) {
    for (const identifier of await catalog.listTables(namespace)) {
      const { metadata, metadataLocation } =
        await catalog.loadTableMetadata(identifier);
      tables.push({ identifier, metadataLocation,
        location: metadata.location });
    }
    for (const identifier of await catalog.listViews(namespace)) {
      const { metadata, metadataLocation } =
        await catalog.loadView(identifier);
      views.push({ identifier, metadataLocation,
        location: metadata.location });
    }
  }
  return { takenAt: Date.now(), namespaces, tables, views };
}

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const hourMs = 3_600_000;

/** Reads every file below a folder, keyed by relative path. */
async function snapshotFolder(folder) {
  const files = new Map();
  for (const entry of await readdir(folder, {
    recursive: true,
    withFileTypes: true,
  })) {
    if (entry.isFile()) {
      const path = join(entry.parentPath, entry.name);
      files.set(relative(folder, path), await readFile(path));
    }
  }
  return files;
}

async function exists(path) {
  return stat(path).then(() => true, () => false);
}

test('28 reference: disaster recovery: rebuild a lost catalog database from the warehouse', {
  skip: referenceSkip,
}, async (t) => {
  let lake = await startReferenceLakehouse(t);
  let catalog = await lake.connect();
  const { warehouse, catalogName } = lake;
  const batches = {
    b1: orderBatch(2801, 1, 20),
    b2: orderBatch(2802, 21, 20),
    audit: orderBatch(2803, 1_001, 5),
    b3: orderBatch(2804, 41, 20),
    b4: orderBatch(2805, 61, 20, true),
  };
  const deleteBelow = 20_000n;
  const eventRows = (batch) => Array.from({ length: 10 }, (_, index) =>
    `(${batch * 10 + index}, 'kind-${(batch + index) % 3}')`).join(', ');
  const debris = {};
  const before = {};
  const snapshotsOf = {};
  let inventory;
  let scans;
  let plan;
  let failures = [];
  const scanOf = (root) => scans.find((scan) => scan.root === root);
  const orphanSweep = async (dryRun) => (await lake.rows(
    "CALL system.remove_orphan_files(table => 'sales.orders', " +
      'older_than => TIMESTAMP ' +
      `'${new Date(Date.now() - 25 * hourMs).toISOString()}', ` +
      `dry_run => ${dryRun})`, sales)).flat().map(canonical).sort();

  await t.test('run the platform until the nightly inventory export', async () => {
    await catalog.createNamespace(['sales'], { owner: 'revenue-eng' });
    await catalog.createNamespace(['ops'], { owner: 'sre', tier: 'gold' });
    await catalog.createNamespace(['legacy'], { owner: 'migration' });

    await lake.execute('CREATE TABLE orders (order_id BIGINT, region ' +
      'STRING, cents BIGINT) PARTITIONED BY (region)', sales);
    await lake.execute(insertOrders(batches.b1), sales);
    await lake.execute(insertOrders(batches.b2), sales);
    const [s1, s2] = (await catalog.loadTableMetadata(orders)).metadata
      .snapshots.map((snapshot) => snapshot['snapshot-id']);
    await catalog.createRef(orders, 'q3-close', s2, 'tag');
    await catalog.createRef(orders, 'audit', s2, 'branch');
    await catalog.append(orders, batches.audit, { branch: 'audit' });
    snapshotsOf.beforeInventory = [s1, s2];

    await catalog.createView(bigOrders, {
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [
          { id: 1, name: 'order_id', required: false, type: 'long' },
          { id: 2, name: 'cents', required: false, type: 'long' },
        ],
      },
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT order_id, cents FROM sales.orders ' +
          `WHERE cents >= ${bigOrderCents}`,
      }],
      defaultNamespace: ['sales'],
      properties: { owner: 'revenue-eng' },
    });

    // Keep two previous metadata files and delete everything older.
    await lake.execute('CREATE TABLE events (seq BIGINT, kind STRING) ' +
      "TBLPROPERTIES ('write.metadata.previous-versions-max'='2', " +
      "'write.metadata.delete-after-commit.enabled'='true')", ops);
    for (let batch = 0; batch < 3; batch += 1) {
      await lake.execute(`INSERT INTO events VALUES ${eventRows(batch)}`,
        ops);
    }

    await lake.execute('CREATE TABLE scratch (id BIGINT)', ops);
    await lake.execute('INSERT INTO scratch VALUES (1), (2)', ops);
    await catalog.dropTable(scratch, false);

    await lake.execute('CREATE TABLE pager (page_id BIGINT, who STRING)',
      ops);
    await lake.execute("INSERT INTO pager VALUES (1, 'ana'), (2, 'bo'), " +
      "(3, 'cy')", ops);
    await catalog.renameTable(pager, pagerArchive);

    // A table migrated from a Hadoop catalog keeps its v<N> files and hint.
    // Iceberg Java's HadoopCatalog writes it, through a second Spark
    // catalog on the same warehouse.
    const clicksRoot = join(warehouse, 'legacy', 'table-clicks');
    const hadoopCatalog = {
      ...legacy,
      sparkConf: {
        'spark.sql.catalog.hadoop_legacy':
          'org.apache.iceberg.spark.SparkCatalog',
        'spark.sql.catalog.hadoop_legacy.type': 'hadoop',
        'spark.sql.catalog.hadoop_legacy.warehouse':
          pathToFileURL(warehouse).href,
      },
    };
    const hadoopTable = 'hadoop_legacy.legacy.`table-clicks`';
    await lake.execute(`CREATE TABLE ${hadoopTable} (click_id BIGINT)`,
      hadoopCatalog);
    for (const id of [1, 2]) {
      await lake.execute(`INSERT INTO ${hadoopTable} VALUES (${id})`,
        hadoopCatalog);
    }
    await catalog.registerTable(clicks, pathToFileURL(
      join(clicksRoot, 'metadata', 'v3.metadata.json')).href);

    inventory = await exportInventory(catalog);
    assert.deepEqual(inventory.namespaces.map(({ namespace }) =>
      namespace.join('.')).sort(), ['legacy', 'ops', 'sales']);
    assert.deepEqual(inventory.tables.map(({ identifier }) =>
      key(identifier)).sort(),
    ['legacy.clicks', 'ops.events', 'ops.pager_archive', 'sales.orders']);
    assert.deepEqual(inventory.views.map(({ identifier }) =>
      key(identifier)), ['sales.big_orders']);
    await pause(5);
  });

  await t.test('keep committing, crash twice, and lose the database', async () => {
    // A pod dies after staging a property change; its retry then commits
    // the next batch under the same version number.
    const current = () => catalog.loadTableMetadata(orders);
    debris.ordersStaged = await stageCrashedCommit(
      (await current()).metadataLocation, { 'commit.note': 'crashed' });
    await lake.execute(insertOrders(batches.b3), sales);
    await lake.execute('ALTER TABLE orders ADD COLUMN channel STRING',
      sales);
    await lake.execute(insertOrders(batches.b4), sales);
    await lake.execute(`DELETE FROM orders WHERE cents < ${deleteBelow}`,
      sales);

    for (let batch = 3; batch < 5; batch += 1) {
      await lake.execute(`INSERT INTO events VALUES ${eventRows(batch)}`,
        ops);
    }
    await lake.execute('INSERT INTO clicks VALUES (3)', legacy);
    await lake.execute('INSERT INTO clicks VALUES (4)', legacy);

    await catalog.createNamespace(['sales', 'eu']);
    await lake.execute('CREATE TABLE returns (order_id BIGINT, ' +
      'cents BIGINT)', eu);
    await lake.execute('INSERT INTO returns VALUES (3, 120), (7, 4500)', eu);
    debris.returnsStaged = await stageCrashedCommit(
      (await catalog.loadTableMetadata(returns)).metadataLocation,
      { 'commit.note': 'crashed' });
    await pause(5);
    await lake.execute('INSERT INTO returns VALUES (11, 99)', eu);

    // The last write before the outage dies halfway through the file.
    debris.ordersTruncated = await leaveTruncatedWrite(
      (await current()).metadataLocation);

    for (const [name, identifier] of Object.entries({
      orders, events, pagerArchive, clicks, returns,
    })) {
      before[name] = await tableState(catalog, identifier);
    }
    before.view = await catalog.loadView(bigOrders);
    before.namespaces = Object.fromEntries(await Promise.all(
      [['sales'], ['ops'], ['legacy'], ['sales', 'eu']].map(
        async (namespace) => [namespace.join('.'),
          await catalog.loadNamespace(namespace)])));
    snapshotsOf.afterInventory = before.orders.snapshots.filter((id) =>
      !snapshotsOf.beforeInventory.includes(id) &&
      before.orders.refs.audit['snapshot-id'] !== id);
    assert.equal(snapshotsOf.afterInventory.length, 3);
    lake.assertNoServerErrors();

    // The outage: every catalog entity is gone, every file stays.
    const viewFolder = fileURLToPath(canonical(before.view.metadata.location));
    const viewFiles = await snapshotFolder(viewFolder);
    for (const identifier of [orders, events, pagerArchive, clicks,
      returns]) {
      await catalog.dropTable(identifier, false);
    }
    await catalog.dropView(bigOrders);
    for (const namespace of [['sales', 'eu'], ['sales'], ['ops'],
      ['legacy']]) {
      await catalog.dropNamespace(namespace);
    }
    const dropped = await lake.management('DELETE',
      `/catalogs/${catalogName}`);
    assert.equal(dropped.status, 204, JSON.stringify(dropped.body));
    lake = await startReferenceLakehouse(t, { catalogName });
    assert.equal(lake.warehouse, warehouse);
    // Let Polaris's cleanup of the dropped view finish, then put the view
    // folder back as the surviving volume holds it.
    const viewHead = fileURLToPath(canonical(before.view.metadataLocation));
    for (let attempt = 0; attempt < 75 && await exists(viewHead);
      attempt += 1) {
      await pause(200);
    }
    await pause(1_000);
    for (const [path, bytes] of viewFiles) {
      await writeFile(join(viewFolder, path), bytes);
    }
    catalog = await lake.connect();
    assert.deepEqual(await catalog.listNamespaces(), []);
    // Polaris keeps no dropped-table list to consult (no soft delete).
  });

  await t.test('pick each table head from metadata chains, not file names', async () => {
    scans = await scanWarehouse(warehouse);
    assert.deepEqual(scans.map(({ root, kind }) => `${kind}:${root}`), [
      'table:legacy/table-clicks',
      'table:ops/events',
      'table:ops/pager',
      'table:ops/scratch',
      'view:sales/big_orders',
      'table:sales/eu/returns',
      'table:sales/orders',
    ]);
    const heads = Object.fromEntries(scans.map((scan) =>
      [scan.root, scan.head.location]));
    assert.equal(heads['sales/orders'], before.orders.metadataLocation);
    assert.equal(heads['ops/events'], before.events.metadataLocation);
    assert.equal(heads['ops/pager'], before.pagerArchive.metadataLocation);
    assert.equal(heads['legacy/table-clicks'],
      before.clicks.metadataLocation);
    assert.equal(heads['sales/eu/returns'], before.returns.metadataLocation);
    assert.equal(heads['sales/big_orders'],
      canonical(before.view.metadataLocation));

    // Orders: the crash-staged file is a second head that ranks lower,
    // and the half-written file is rejected outright.
    const orderScan = scanOf('sales/orders');
    assert.deepEqual(orderScan.heads.map(({ location }) => location),
      [before.orders.metadataLocation, debris.ordersStaged]);
    assert.deepEqual(orderScan.rejected, [{
      name: basename(fileURLToPath(debris.ordersTruncated)),
      reason: 'unparseable',
    }]);
    const sameVersion = orderScan.candidates.filter(({ version }) =>
      version === metadataVersion(basename(debris.ordersStaged)));
    assert.equal(sameVersion.length, 2);

    // Returns: both heads claim version 2; the committed one advanced the
    // sequence number and was written after the crash.
    const returnScan = scanOf('sales/eu/returns');
    assert.deepEqual(returnScan.heads.map(({ version }) => version), [2, 2]);
    const [winner, loser] = returnScan.heads;
    assert.equal(loser.location, debris.returnsStaged);
    assert.ok(winner.metadata['last-sequence-number'] >
      loser.metadata['last-sequence-number']);
    assert.ok(winner.metadata['last-updated-ms'] >
      loser.metadata['last-updated-ms']);

    // Clicks: the hint and the highest version number both point at the
    // Hadoop file that the catalog has since superseded twice.
    const clickScan = scanOf('legacy/table-clicks');
    assert.equal(clickScan.hint, 3);
    const byNumber = [...clickScan.candidates].sort((left, right) =>
      right.version - left.version)[0];
    assert.equal(byNumber.name, 'v3.metadata.json');
    assert.notEqual(byNumber.location, clickScan.head.location);
    assert.deepEqual(clickScan.candidates.map(({ name }) =>
      metadataVersion(name)).sort(), [0, 1, 1, 2, 3]);

    // Events: older metadata files were deleted after commit, yet the head
    // still lists every snapshot back to the first append.
    const eventScan = scanOf('ops/events');
    assert.equal(eventScan.head.metadata['metadata-log'].length, 2);
    assert.equal(eventScan.head.metadata.snapshots.length, 5);
    assert.deepEqual(eventScan.candidates.map(({ version }) => version),
      [3, 4, 5]);

    // Every chosen head must be complete on disk.
    for (const { head } of scans) {
      for (const snapshot of head.metadata.snapshots ?? []) {
        await stat(fileURLToPath(canonical(snapshot['manifest-list'])));
      }
    }
  });

  await t.test('reconcile storage with the inventory and quarantine drops', async () => {
    plan = planRecovery(warehouse, scans, inventory);
    assert.deepEqual(plan.register.map(({ kind, identifier, behind }) =>
      [kind, key(identifier), behind]), [
      ['table', 'legacy.clicks', 2],
      ['table', 'ops.events', 2],
      ['table', 'ops.pager_archive', 0],
      ['view', 'sales.big_orders', 0],
      ['table', 'sales.eu.returns', undefined],
      ['table', 'sales.orders', 4],
    ]);
    // The dropped table is older than the inventory but absent from it.
    assert.deepEqual(plan.quarantine, [{
      root: 'ops/scratch',
      identifier: scratch,
    }]);
    // Parents come first; the listing order among them is Polaris's.
    assert.deepEqual(plan.namespaces.map(({ namespace }) =>
      namespace.length), [1, 1, 1, 2]);
    assert.deepEqual(plan.namespaces.map(({ namespace, properties }) =>
      [namespace.join('.'), properties]).sort(([left], [right]) =>
      left.localeCompare(right)), [
      ['legacy', { owner: 'migration' }],
      ['ops', { owner: 'sre', tier: 'gold' }],
      ['sales', { owner: 'revenue-eng' }],
      ['sales.eu', {}],
    ]);
  });

  await t.test('replay the exported namespace properties verbatim', async () => {
    const created = [];
    try {
      for (const { namespace, properties } of inventory.namespaces) {
        assert.equal(properties.location,
          defaultLocation(warehouse, namespace));
        const response = await lake.rest('POST', '/v1/namespaces',
          { namespace, properties });
        assert.equal(response.status, 200, JSON.stringify(response.body));
        created.push(namespace);
      }
      const child = await lake.rest('POST', '/v1/namespaces',
        { namespace: ['sales', 'eu'], properties: {} });
      if (child.status === 200) {
        created.push(['sales', 'eu']);
      }
      assert.equal(child.status, 200, JSON.stringify(child.body));
    } finally {
      for (const namespace of created.reverse()) {
        await catalog.dropNamespace(namespace);
      }
    }
  });

  await t.test('detect lost commits when restoring a stale pointer', async () => {
    for (const { namespace, properties } of plan.namespaces) {
      if (namespace.length === 1) {
        await catalog.createNamespace(namespace, properties);
        assert.deepEqual(await catalog.loadNamespace(namespace),
          before.namespaces[namespace.join('.')]);
      }
    }
    // The obvious restore re-registers last night's pointer; the catalog
    // accepts it because it is a valid, older version of the table.
    const stale = inventory.tables.find(({ identifier }) =>
      key(identifier) === 'sales.orders');
    await catalog.registerTable(orders, stale.metadataLocation);
    const restored = await tableState(catalog, orders);
    assert.equal(restored.metadataLocation, canonical(stale.metadataLocation));
    assert.deepEqual(await lake.rows(regionReport('orders'), sales),
      byRegion([...batches.b1, ...batches.b2]));

    const audit = lostCommits(scanOf('sales/orders'),
      restored.metadataLocation);
    assert.equal(audit.commits, 4);
    assert.deepEqual(audit.snapshots, snapshotsOf.afterInventory);
    assert.deepEqual(restored.schemas, [['order_id', 'region', 'cents']]);
    // Polaris has no unregister endpoint: DROP TABLE without purge
    // unregisters and keeps every file, so the right head can follow.
    await catalog.dropTable(orders, false);
    assert.equal(await catalog.tableExists(orders), false);
  });

  await t.test('register every table and view from the storage heads', async () => {
    // The runbook is idempotent, reports what it could not register, and
    // registers each namespace's tables before creating its children.
    failures = [];
    for (const { namespace, properties } of plan.namespaces) {
      if (!await catalog.namespaceExists(namespace)) {
        await catalog.createNamespace(namespace, properties);
      }
      for (const entry of plan.register) {
        const { kind, identifier, location } = entry;
        if (key(identifier) !== key({ namespace, name: identifier.name })) {
          continue;
        }
        const exists = kind === 'view'
          ? await catalog.viewExists(identifier)
          : await catalog.tableExists(identifier);
        try {
          const registered = exists
            ? await (kind === 'view'
              ? catalog.loadView(identifier)
              : catalog.loadTableMetadata(identifier))
            : await (kind === 'view'
              ? catalog.registerView(identifier, location)
              : catalog.registerTable(identifier, location));
          assert.equal(canonical(registered.metadataLocation), location,
            key(identifier));
        } catch (error) {
          assert.ok(error.status >= 400 && error.status < 500, error.stack);
          failures.push({ entry, error });
        }
      }
    }
    for (const [name, identifier] of Object.entries({
      orders, events, pagerArchive, clicks,
    })) {
      assert.deepEqual(await tableState(catalog, identifier), before[name],
        name);
    }
    const view = await catalog.loadView(bigOrders);
    assert.equal(canonical(view.metadataLocation),
      canonical(before.view.metadataLocation));
    assert.deepEqual(view.metadata, before.view.metadata);
    // Properties of a namespace created after the export are lost.
    assert.deepEqual(await catalog.loadNamespace(['sales', 'eu']),
      { location: before.namespaces['sales.eu'].location });
    assert.equal(await catalog.tableExists(scratch), false);
    assert.equal(await catalog.tableExists(pager), false);
  });

  await t.test('register the table of a nested namespace', async () => {
    assert.deepEqual(failures.map(({ entry, error }) =>
      `${key(entry.identifier)}: ${error.message}`), []);
    assert.deepEqual(await tableState(catalog, returns), before.returns);
    assert.deepEqual(await lake.rows(
      'SELECT order_id, cents FROM returns ORDER BY order_id', eu),
    [[3n, 120n], [7n, 4_500n], [11n, 99n]]);
    await assert.rejects(catalog.registerTable(
      { namespace: ['sales', 'eu'], name: 'returns_crash' },
      debris.returnsStaged), (error) => error.status === 403 &&
      /conflicts with existing table or namespace/u.test(error.message));
  });

  await t.test('serve the same rows, refs, schemas, and time travel', async () => {
    const live = [...batches.b1, ...batches.b2, ...batches.b3,
      ...batches.b4].filter(({ cents }) => cents >= deleteBelow);
    assert.deepEqual(await lake.rows(regionReport('orders'), sales),
      byRegion(live));
    assert.deepEqual(await lake.rows(
      `${regionReport("orders VERSION AS OF 'q3-close'")}`, sales),
    byRegion([...batches.b1, ...batches.b2]));
    assert.deepEqual(await lake.rows(
      `${regionReport("orders VERSION AS OF 'audit'")}`, sales),
    byRegion([...batches.b1, ...batches.b2, ...batches.audit]));
    assert.deepEqual(await lake.rows(
      `${regionReport('orders TIMESTAMP AS OF $1')}`,
      { ...sales, parameters: [sqlTimestamp(
        new Date(inventory.takenAt).toISOString())] }),
    byRegion([...batches.b1, ...batches.b2]));
    const channels = await lake.rows('SELECT channel, COUNT(*) FROM orders ' +
      'GROUP BY channel ORDER BY channel NULLS FIRST', sales);
    const expected = new Map();
    for (const { channel } of live) {
      expected.set(channel ?? null, (expected.get(channel ?? null) ?? 0n) +
        1n);
    }
    assert.deepEqual(channels, [...expected.entries()].sort(
      ([left], [right]) => {
        if (left === null) {
          return right === null ? 0 : -1;
        }
        if (right === null) {
          return 1;
        }
        return left.localeCompare(right);
      },
    ));
    assert.deepEqual(await lake.rows(
      'SELECT order_id FROM big_orders ORDER BY order_id', sales),
    live.filter(({ cents }) => cents >= bigOrderCents)
      .map(({ order_id: id }) => [id]).sort(([left], [right]) =>
        (left < right ? -1 : 1)));

    // The metadata file that committed the first event batch is gone, but
    // its snapshot still time-travels.
    const [firstEvents] = before.events.snapshots;
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*), SUM(seq) FROM events VERSION AS OF $1',
      { ...ops, parameters: [firstEvents] }), [[10n, 45n]]);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*), SUM(seq) FROM events', ops), [[50n, 1_225n]]);
    assert.deepEqual(await lake.rows(
      'SELECT click_id FROM clicks ORDER BY click_id', legacy),
    [[1n], [2n], [3n], [4n]]);
    assert.deepEqual(await lake.rows(
      'SELECT page_id, who FROM pager_archive ORDER BY page_id', ops),
    [[1n, 'ana'], [2n, 'bo'], [3n, 'cy']]);
  });

  await t.test('refuse crash debris and second claims on the same storage', {
    todo: 'BUG Polaris: registering a half-written (unparseable) metadata ' +
      'file answers 503 ServiceUnavailable, which tells clients to retry a ' +
      'request that can never succeed, instead of a 4xx',
  }, async () => {
    await assert.rejects(catalog.registerTable(
      { namespace: ['sales'], name: 'orders_crash' }, debris.ordersStaged),
    (error) => error.status === 403 &&
      /conflicts with existing table or namespace/u.test(error.message));
    assert.deepEqual((await catalog.listTables(['sales']))
      .map(({ name }) => name), ['orders']);
    lake.assertNoServerErrors();
    const truncated = await lake.rest('POST',
      '/v1/namespaces/sales/register', {
        name: 'orders_debris',
        'metadata-location': debris.ordersTruncated,
      });
    lake.takeServerErrors();
    assert.deepEqual((await catalog.listTables(['sales']))
      .map(({ name }) => name), ['orders']);
    assert.ok(truncated.status >= 400 && truncated.status < 500,
      `truncated metadata: ${truncated.status}`);
  });

  await t.test('resume writes and sweep the crash debris', async () => {
    const extra = orderBatch(2806, 81, 5, true);
    await lake.execute(insertOrders(extra), sales);
    const after = await tableState(catalog, orders);
    const name = basename(fileURLToPath(after.metadataLocation));
    // The next commit reuses the version number of the half-written file.
    assert.equal(metadataVersion(name), metadataVersion(
      basename(fileURLToPath(debris.ordersTruncated))));
    assert.deepEqual(after.snapshots.slice(0, -1), before.orders.snapshots);

    // The crash left the debris long before the sweep runs.
    const longAgo = new Date(Date.now() - 48 * hourMs);
    for (const uri of [debris.ordersStaged, debris.ordersTruncated]) {
      await utimes(fileURLToPath(uri), longAgo, longAgo);
    }
    assert.deepEqual(await orphanSweep(true),
      [debris.ordersStaged, debris.ordersTruncated].sort());
    assert.deepEqual(await orphanSweep(false),
      [debris.ordersStaged, debris.ordersTruncated].sort());
    const rescan = await scanRoot(warehouse,
      join(warehouse, 'sales', 'orders'));
    assert.deepEqual(rescan.rejected, []);
    assert.deepEqual(rescan.heads.map(({ location }) => location),
      [after.metadataLocation]);
    const live = [...batches.b1, ...batches.b2, ...batches.b3,
      ...batches.b4].filter(({ cents }) => cents >= deleteBelow);
    assert.deepEqual(await lake.rows(regionReport('orders'), sales),
      byRegion([...live, ...extra]));
    lake.assertNoServerErrors();
  });
});
