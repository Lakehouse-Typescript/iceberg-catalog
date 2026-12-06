import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import {
  access, mkdir, readFile, readdir, stat, writeFile,
} from 'node:fs/promises';
import { dirname, isAbsolute, join, relative } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  Topic,
  bronzeSchema,
  engineerToken,
  icebergSink,
  liveFiles,
  mapLimit,
  metadataOf,
  pointer,
  sqlStatus,
  startLakehouse,
  startProxy,
  isTableCommit,
  withEnvelope,
} from './bulletproof.mjs';

// Hive taught the engineer to fear table locations. A table was a
// directory, two tables could share one, `DROP TABLE` on an external table
// left files behind for the next table of the same name, and an orphan
// cleanup with a sloppy prefix match deleted a neighbour's data. Iceberg
// Java and Polaris made locations safer, but only by convention: Spark
// writes Hadoop-style `file:/` paths, HadoopFileIO treats `%2F` in a
// partition directory as a literal character, and nobody stops a careless
// `remove_orphan_files` on a table nested inside another. These cases check
// that the TypeScript catalog owns locations outright: one directory has one
// owner whatever its spelling, renames, drops, undrops, and purges never
// leave two tables over the same files, partition values cannot walk out of
// a table, and an analyst under a row filter cannot read around it.

const sixtyMinutes = 3_600_000;

/** The local path a location names, honoring Hadoop's literal `file:/`. */
function diskPath(location) {
  if (/^file:\/(?!\/)/u.test(location)) {
    return location.slice('file:'.length);
  }
  return location.startsWith('file:') ? fileURLToPath(location) : location;
}

/** True when `location` is strictly inside the table root `root`. */
function strictlyInside(root, location) {
  const rest = relative(diskPath(root), diskPath(location));
  return rest !== '' && rest !== '..' && !rest.startsWith('../') &&
    !isAbsolute(rest);
}

/** True when either location contains the other (or they are equal). */
function overlapping(left, right) {
  const rest = relative(diskPath(left), diskPath(right));
  const back = relative(diskPath(right), diskPath(left));
  const within = (path) => path === '' ||
    (path !== '..' && !path.startsWith('../') && !isAbsolute(path));
  return within(rest) || within(back);
}

async function onDisk(location) {
  try {
    await access(diskPath(location));
    return true;
  } catch {
    return false;
  }
}

async function walk(directory) {
  try {
    const entries = await readdir(directory, {
      recursive: true, withFileTypes: true,
    });
    return entries.filter((entry) => entry.isFile())
      .map((entry) => join(entry.parentPath ?? entry.path, entry.name));
  } catch (error) {
    if (error.code === 'ENOENT') {
      return [];
    }
    throw error;
  }
}

/** Asserts that every file a table references (all snapshots) exists. */
async function assertIntact(lake, table, sql) {
  const files = await liveFiles(lake, table, sql);
  for (const file of files) {
    assert.ok(await onDisk(file), `${table} lost ${file}`);
  }
  return files;
}

const statusOf = (response) => response.status;

/** Messages, codes, and statuses of an error and of each sink it wraps. */
function errorText(error) {
  const parts = [];
  const add = (value) => {
    if (!value) {
      return;
    }
    parts.push(value.message, value.code, value.status, value.icebergCode);
    add(value.cause);
  };
  add(error);
  for (const status of error?.statuses?.values?.() ?? []) {
    add(status.error);
  }
  return parts.filter((part) => part !== undefined).join(' ');
}

function createBody(name, location, properties = {}) {
  return {
    name,
    ...(location !== undefined && { location }),
    schema: {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', required: false, type: 'long' },
        { id: 2, name: 'note', required: false, type: 'string' },
      ],
    },
    properties,
  };
}

/**
 * Writes a copy of a table's metadata with another location and UUID, the
 * way a migration script or a Spark job on another cluster would.
 */
async function forgeMetadata(seedMetadataLocation, location, extra = {}) {
  const json = JSON.parse(
    await readFile(fileURLToPath(seedMetadataLocation), 'utf8'),
  );
  json.location = location;
  json['table-uuid'] = randomUUID();
  json.properties = { ...json.properties, ...extra };
  const directory = join(diskPath(location), 'metadata');
  await mkdir(directory, { recursive: true });
  const name = `00000-${randomUUID()}.metadata.json`;
  await writeFile(join(directory, name), JSON.stringify(json));
  return `${location}/metadata/${name}`;
}

test('333 one directory, five spellings', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['spell'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  await lake.execute('CREATE TABLE anchor (id BIGINT, note STRING)', sql);
  await lake.execute("INSERT INTO anchor VALUES (1, 'a'), (2, 'b')", sql);
  const anchorId = { namespace, name: 'anchor' };
  const anchor = (await metadataOf(catalog, anchorId)).location;
  const anchorPointer = await pointer(catalog, anchorId);
  const root = diskPath(anchor);
  const spellingsDirectory = dirname(root);
  const spellings = {
    'Hadoop file:/': `file:${root}`,
    'file://localhost/': `file://localhost${root}`,
    'bare path': root,
    'trailing slash': `${anchor}/`,
    'double slash': anchor.replace('/spell/', '//spell/'),
    'dot segment': anchor.replace('/spell/', '/spell/./'),
    'parent segment': `${anchor}/data/..`,
    'encoded parent': `${anchor}/data/%2e%2e`,
    'double-encoded parent': `${anchor}/data/%252e%252e`,
    'percent-encoded letters': anchor.replace('anchor', '%61nchor'),
    'a nested data directory': `${anchor}/data/inner`,
    'the namespace directory': pathToFileURL(spellingsDirectory).href,
  };

  await t.test('every spelling of the anchor is refused', async () => {
    for (const [label, location] of Object.entries(spellings)) {
      const created = await lake.rest('POST',
        '/v1/namespaces/spell/tables', createBody('spelled', location));
      assert.ok(created.status >= 400 && created.status < 500,
        `REST ${label}: ${created.status} ${JSON.stringify(created.body)}`);
      const viaSql = await sqlStatus(lake,
        `CREATE TABLE spelled (id BIGINT) LOCATION '${location}'`, sql);
      assert.ok(viaSql.status >= 400 && viaSql.status < 500,
        `SQL ${label}: ${viaSql.status} ${JSON.stringify(viaSql.body)}`);
    }
    assert.equal((await lake.rest('GET',
      '/v1/namespaces/spell/tables/spelled')).status, 404);
    // Registering the anchor's own metadata under another name, whatever
    // the metadata path looks like, would put two tables on one directory.
    const metadataPath = diskPath(anchorPointer);
    for (const location of [
      anchorPointer, `file:${metadataPath}`,
      `file://localhost${metadataPath}`, metadataPath,
    ]) {
      const registered = await lake.rest('POST',
        '/v1/namespaces/spell/register',
        { name: 'anchor_copy', 'metadata-location': location });
      assert.ok(registered.status >= 400 && registered.status < 500,
        `register ${location}: ${registered.status}`);
    }
    assert.equal(await pointer(catalog, anchorId), anchorPointer);
    assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM anchor', sql),
      [[2n]]);
  });

  await t.test('percent-encoded and Unicode twins', async () => {
    // `with space` and `with%20space` are one directory.
    const spaced = join(spellingsDirectory, 'with space');
    let response = await lake.rest('POST', '/v1/namespaces/spell/tables',
      createBody('spaced', spaced));
    assert.equal(response.status, 200, JSON.stringify(response.body));
    response = await lake.rest('POST', '/v1/namespaces/spell/tables',
      createBody('spaced_twin', pathToFileURL(spaced).href));
    assert.equal(response.status, 400, 'with%20space is the same directory');
    // NFC `café` and its percent-encoded spelling are one directory.
    const nfc = join(spellingsDirectory, 'caf\u00e9');
    response = await lake.rest('POST', '/v1/namespaces/spell/tables',
      createBody('cafe_nfc', nfc));
    assert.equal(response.status, 200, JSON.stringify(response.body));
    response = await lake.rest('POST', '/v1/namespaces/spell/tables',
      createBody('cafe_encoded',
        `${pathToFileURL(spellingsDirectory).href}/caf%C3%A9`));
    assert.equal(response.status, 400, 'caf%C3%A9 is the NFC directory');
    // NFD `café` is a different directory on Linux; if the catalog allows
    // it, the two tables must never share files.
    const nfd = join(spellingsDirectory, 'cafe\u0301');
    response = await lake.rest('POST', '/v1/namespaces/spell/tables',
      createBody('cafe_nfd', nfd));
    assert.ok([200, 400].includes(response.status),
      JSON.stringify(response.body));
    const twins = ['cafe_nfc', 'spaced'];
    if (response.status === 200) {
      twins.push('cafe_nfd');
    }
    for (const name of twins) {
      await lake.execute(`INSERT INTO ${name} VALUES (1, '${name}')`, sql);
    }
    if (twins.includes('cafe_nfd')) {
      const [left, right] = await Promise.all([nfc, nfd].map(stat));
      assert.notEqual(left.ino, right.ino);
    }
    for (const name of twins) {
      await lake.execute('CALL system.remove_orphan_files(table => ' +
        `'spell.${name}', older_than => CURRENT_TIMESTAMP, ` +
        'dry_run => FALSE)', sql);
    }
    for (const name of twins) {
      await assertIntact(lake, name, sql);
      assert.deepEqual(await lake.rows(`SELECT note FROM ${name}`, sql),
        [[name]]);
    }
  });

  await t.test('a table registered with Hadoop-style file:/ paths',
    async () => {
      const seed = await lake.rest('POST', '/v1/namespaces/spell/tables',
        createBody('seed'));
      assert.equal(seed.status, 200);
      const hadoopRoot = join(spellingsDirectory, 'hadoop_style');
      const location = `file:${hadoopRoot}`;
      const metadataLocation = await forgeMetadata(
        seed.body['metadata-location'], location, {
          'write.delete.mode': 'merge-on-read',
          'write.update.mode': 'merge-on-read',
        },
      );
      const registered = await lake.rest('POST',
        '/v1/namespaces/spell/register',
        { name: 'hadoop', 'metadata-location': metadataLocation });
      assert.equal(registered.status, 200, JSON.stringify(registered.body));
      await lake.execute(
        "INSERT INTO hadoop VALUES (1, 'a'), (2, 'b'), (3, 'c')", sql);
      await lake.execute("INSERT INTO hadoop VALUES (4, 'd'), (5, 'e')", sql);
      await lake.execute('DELETE FROM hadoop WHERE id IN (2, 4)', sql);
      await lake.execute("UPDATE hadoop SET note = 'E' WHERE id = 5", sql);
      const expected = [[1n, 'a'], [3n, 'c'], [5n, 'E']];
      assert.deepEqual(await lake.rows(
        'SELECT id, note FROM hadoop ORDER BY id', sql), expected);
      // Iceberg Java applies a position delete only when its path equals
      // the data file path byte for byte.
      const dataFiles = new Set((await lake.rows(
        'SELECT file_path FROM hadoop.all_data_files', sql))
        .map(([path]) => path));
      const targets = await lake.rows(
        'SELECT DISTINCT file_path FROM hadoop.position_deletes', sql);
      assert.ok(targets.length > 0, 'the deletes were merge-on-read');
      for (const [path] of targets) {
        assert.ok(dataFiles.has(path), `delete targets unknown ${path}`);
      }
      await lake.execute("CALL system.rewrite_data_files(table => " +
        "'spell.hadoop', rewrite_all => TRUE)", sql);
      assert.deepEqual(await lake.rows(
        'SELECT id, note FROM hadoop ORDER BY id', sql), expected);
      // A planted orphan proves the cleanup ran; the live files stay.
      const planted = join(hadoopRoot, 'data', 'planted-orphan.parquet');
      await writeFile(planted, 'not a parquet file');
      for (const name of ['hadoop', 'anchor']) {
        await lake.execute('CALL system.remove_orphan_files(table => ' +
          `'spell.${name}', older_than => CURRENT_TIMESTAMP, ` +
          'dry_run => FALSE)', sql);
      }
      assert.equal(await onDisk(planted), false, 'the orphan survived');
      await assertIntact(lake, 'hadoop', sql);
      await assertIntact(lake, 'anchor', sql);
      assert.deepEqual(await lake.rows(
        'SELECT id, note FROM hadoop ORDER BY id', sql), expected);
      // The Hadoop spelling is the same directory as every other one.
      const twin = await lake.rest('POST', '/v1/namespaces/spell/tables',
        createBody('hadoop_twin', pathToFileURL(hadoopRoot).href));
      assert.equal(twin.status, 400);
    });
  assert.equal(await pointer(catalog, anchorId), anchorPointer);
  lake.assertNoServerErrors();
});

test('334 rename, recreate, and undrop over one directory', async (t) => {
  const lake = await startLakehouse(t, {
    softDelete: { retentionMs: sixtyMinutes },
  });
  const catalog = await lake.connect();
  const namespace = ['ops'];
  const sql = { namespace };
  const id = (name) => ({ namespace, name });
  const deletedPath = '/management/v1/warehouse/iceberg/deleted-tabulars';
  await catalog.createNamespace(namespace);
  await catalog.createNamespace(['archive']);
  const schema = bronzeSchema([
    { name: 'value', required: false, type: 'string' },
  ]);
  await catalog.createTable(id('events'), schema);
  const topic = new Topic('events', 'events-v1', 2);
  const map = withEnvelope((record) => ({ value: String(record.value) }));
  const running = icebergSink(catalog, id('events'), topic.source(), map)
    .sink;
  await running.processBatch(topic.burst(10, (index) => `a${index}`));
  await running.processBatch(topic.burst(10, (index) => `b${index}`));
  const original = await metadataOf(catalog, id('events'));
  const before = await pointer(catalog, id('events'));

  // Spark and Polaris habits that this catalog refuses cleanly.
  const sparkRename = await sqlStatus(lake,
    'ALTER TABLE events RENAME TO events_2025', sql);
  assert.ok(sparkRename.status >= 400 && sparkRename.status < 500);
  const crossNamespace = await lake.rest('POST', '/v1/tables/rename', {
    source: id('events'), destination: { namespace: ['archive'],
      name: 'events' },
  });
  assert.equal(crossNamespace.status, 406);
  assert.equal(await pointer(catalog, id('events')), before);
  assert.equal((await lake.rest('GET',
    '/v1/namespaces/archive/tables/events')).status, 404);

  await catalog.renameTable(id('events'), id('events_2025'));
  const third = topic.burst(10, (index) => `c${index}`);
  // The running sink has nothing to write to, and must not create it.
  await assert.rejects(running.processBatch(third), (error) => {
    assert.match(errorText(error), /not found|no such|404/iu);
    return true;
  });
  assert.equal((await lake.rest('GET',
    '/v1/namespaces/ops/tables/events')).status, 404);

  // A new `events` gets a directory of its own.
  await lake.execute('CREATE TABLE ops.events (topic_identity STRING, ' +
    'kafka_partition INT, kafka_offset BIGINT, value STRING)', sql);
  const second = await metadataOf(catalog, id('events'));
  assert.notEqual(second['table-uuid'], original['table-uuid']);
  assert.equal(overlapping(second.location, original.location), false);

  // A Flink committer refreshes its Iceberg Java table handle and fails
  // with "Table UUID does not match" once the table is replaced. The sink
  // object that wrote offsets 0-19 to the old table should fail the same
  // way, not start the replacement at offset 20.
  const onReplacement = await running.processBatch(third)
    .then(() => 'wrote', (error) => error);
  await t.test('334b a running sink never writes into the replacement',
    async () => {
    assert.notEqual(onReplacement, 'wrote');
    assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM events', sql),
      [[0n]]);
  });
  // Pointed at the renamed table, a fresh sink resumes exactly once.
  const resumed = icebergSink(catalog, id('events_2025'), topic.source(),
    map).sink;
  await resumed.processBatch(topic.log);
  assert.deepEqual(await lake.rows('SELECT COUNT(*), COUNT(DISTINCT ' +
    'kafka_partition, kafka_offset) FROM events_2025', sql), [[30n, 30n]]);

  // A deleted name is reusable while the old table's storage stays reserved.
  await lake.execute('DROP TABLE events', sql);
  const columns = '(topic_identity STRING, kafka_partition INT, ' +
    'kafka_offset BIGINT, value STRING)';
  const reuse = await sqlStatus(lake, `CREATE TABLE ops.events ${columns}`,
    sql);
  assert.equal(reuse.status, 200,
    `recreate over a soft-deleted name: ${JSON.stringify(reuse.body)}`);
  const replacement = await metadataOf(catalog, id('events'));
  assert.notEqual(replacement['table-uuid'], second['table-uuid']);
  assert.equal(overlapping(replacement.location, second.location), false);
  const restReuse = await lake.rest('POST', '/v1/namespaces/ops/tables',
    createBody('events'));
  assert.equal(restReuse.status, 409, JSON.stringify(restReuse.body));
  const listing = await lake.rest('GET', deletedPath);
  assert.equal(listing.status, 200);
  const entry = listing.body['deleted-tabulars']
    .find(({ name }) => name === 'events');
  assert.ok(entry, JSON.stringify(listing.body));
  // Registering the dropped table's metadata would share its directory.
  const steal = await lake.rest('POST', '/v1/namespaces/ops/register', {
    name: 'events_stolen',
    'metadata-location': `${second.location}/metadata/` +
      (await readdir(join(diskPath(second.location), 'metadata')))
        .find((name) => name.endsWith('.metadata.json')),
  });
  assert.ok(steal.status >= 400 && steal.status < 500,
    `register over a soft-deleted table: ${steal.status}`);
  // A new table under another name never lands in the reserved directory.
  await lake.execute(`CREATE TABLE ops.events_next ${columns}`, sql);
  await lake.execute("INSERT INTO events_next VALUES ('x', 0, 0, 'next')",
    sql);
  const restoreConflict = await lake.rest('POST',
    `${deletedPath}/${entry['deleted-id']}/undrop`);
  assert.equal(restoreConflict.status, 409,
    JSON.stringify(restoreConflict.body));
  const preserved = await lake.rest('GET', deletedPath);
  assert.ok(preserved.body['deleted-tabulars'].some((deleted) =>
    deleted['deleted-id'] === entry['deleted-id']
  ));
  assert.equal((await lake.rest('DELETE',
    '/v1/namespaces/ops/tables/events?purgeRequested=true')).status, 204);
  const undrop = await lake.rest('POST',
    `${deletedPath}/${entry['deleted-id']}/undrop`);
  assert.equal(undrop.status, 204, JSON.stringify(undrop.body));
  assert.equal((await metadataOf(catalog, id('events'))).location,
    second.location);

  // Live tables keep distinct storage locations.
  const live = ['events_2025', 'events', 'events_next'];
  const roots = await Promise.all(live.map(async (name) =>
    (await metadataOf(catalog, id(name))).location));
  for (let left = 0; left < roots.length; left += 1) {
    for (let right = left + 1; right < roots.length; right += 1) {
      assert.equal(overlapping(roots[left], roots[right]), false,
        `${live[left]} and ${live[right]} share a directory`);
    }
  }
  const counts = async () => Promise.all(live.map(async (name) =>
    (await lake.rows(`SELECT COUNT(*) FROM ${name}`, sql))[0][0]));
  const countsBefore = await counts();
  const files = new Map();
  for (const name of live) {
    files.set(name, await assertIntact(lake, name, sql));
  }
  for (const name of live) {
    await lake.execute('CALL system.remove_orphan_files(table => ' +
      `'ops.${name}', older_than => CURRENT_TIMESTAMP, dry_run => FALSE)`,
    sql);
  }
  for (const name of live) {
    for (const file of files.get(name)) {
      assert.ok(await onDisk(file), `orphan cleanup deleted ${file}`);
    }
  }
  assert.deepEqual(await counts(), countsBefore);

  // Purging the renamed original touches nothing else.
  await lake.execute('DROP TABLE events_2025 PURGE', sql);
  for (const file of files.get('events_2025')) {
    assert.equal(await onDisk(file), false, `purge kept ${file}`);
  }
  for (const name of ['events', 'events_next']) {
    for (const file of files.get(name)) {
      assert.ok(await onDisk(file), `purge deleted ${file}`);
    }
  }
  assert.deepEqual(await lake.rows('SELECT value FROM events_next', sql),
    [['next']]);
  lake.assertNoServerErrors();
});

test('335 nested and prefix-sibling table locations', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['raw'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const base = pathToFileURL(join(lake.warehouse, 'raw')).href;
  const restCreate = (name, location) => lake.rest('POST',
    '/v1/namespaces/raw/tables', createBody(name, location));
  const sqlCreate = (name, location) => sqlStatus(lake,
    `CREATE TABLE ${name} (id BIGINT, note STRING) LOCATION '${location}'`,
    sql);
  const refused = (response, label) => assert.ok(
    response.status >= 400 && response.status < 500,
    `${label}: ${response.status} ${JSON.stringify(response.body)}`,
  );

  assert.equal((await restCreate('logs', `${base}/logs`)).status, 200);
  assert.equal((await restCreate('logs_v2', `${base}/logs_v2`)).status, 200);
  assert.equal((await sqlCreate('logs_old', `${base}/logs-old`)).status, 200);
  assert.equal((await sqlCreate('logs_bak', `${base}/logs.bak`)).status, 200);

  // Hive-era layouts nest a table inside another's directory.
  for (const location of [
    `${base}/logs/2019`, `${base}/logs/data/2019`, `${base}/logs/metadata`,
  ]) {
    refused(await restCreate('logs_2019', location), `REST ${location}`);
    refused(await sqlCreate('logs_2019', location), `SQL ${location}`);
  }
  const seed = await metadataOf(catalog, { namespace, name: 'logs_v2' });
  const seedPointer = await pointer(catalog, { namespace, name: 'logs_v2' });
  assert.ok(seed.location);
  const nested = await forgeMetadata(seedPointer, `${base}/logs/2019`);
  refused(await lake.rest('POST', '/v1/namespaces/raw/register',
    { name: 'logs_2019', 'metadata-location': nested }), 'register nested');
  // The reverse order: the child exists, then someone creates the parent.
  assert.equal((await restCreate('events_2019', `${base}/events/2019`))
    .status, 200);
  refused(await restCreate('events', `${base}/events`), 'parent after child');
  refused(await sqlCreate('events', `${base}/events`), 'SQL parent');
  // A namespace whose location sits inside a table cannot host tables.
  const inner = await lake.rest('POST', '/v1/namespaces', {
    namespace: ['raw_inner'], properties: { location: `${base}/logs/inner` },
  });
  if (inner.status === 200) {
    refused(await lake.rest('POST', '/v1/namespaces/raw_inner/tables',
      createBody('sneaky')), 'table in a namespace inside a table');
  } else {
    refused(inner, 'namespace inside a table');
  }
  assert.equal((await lake.rest('GET',
    '/v1/namespaces/raw/tables/logs_2019')).status, 404);

  const tables = ['logs', 'logs_v2', 'logs_old', 'logs_bak', 'events_2019'];
  for (const [index, name] of tables.entries()) {
    await lake.execute(`INSERT INTO ${name} VALUES (${index}, '${name}')`,
      sql);
    await lake.execute(`INSERT INTO ${name} VALUES (${index + 10}, 'more')`,
      sql);
  }
  const siblings = tables.filter((name) => name !== 'logs');
  const keep = new Map();
  for (const name of siblings) {
    keep.set(name, await assertIntact(lake, name, sql));
  }
  // Planted files in the siblings look exactly like orphans of `logs` to
  // a cleanup that matches by string prefix.
  const plantedInLogs = join(diskPath(`${base}/logs`), 'data', 'orphan.bin');
  const plantedNextDoor = [
    join(diskPath(`${base}/logs_v2`), 'data', 'orphan.bin'),
    join(diskPath(`${base}/logs-old`), 'orphan.bin'),
    join(diskPath(`${base}/logs.bak`), 'data', 'orphan.bin'),
  ];
  for (const path of [plantedInLogs, ...plantedNextDoor]) {
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, 'planted');
  }
  await lake.execute("CALL system.remove_orphan_files(table => 'raw.logs', " +
    'older_than => CURRENT_TIMESTAMP, dry_run => FALSE)', sql);
  assert.equal(await onDisk(plantedInLogs), false);
  for (const path of plantedNextDoor) {
    assert.ok(await onDisk(path), `logs' cleanup deleted ${path}`);
  }
  const logsFiles = await assertIntact(lake, 'logs', sql);
  await lake.execute('DROP TABLE logs PURGE', sql);
  for (const file of logsFiles) {
    assert.equal(await onDisk(file), false, `purge kept ${file}`);
  }
  for (const name of siblings) {
    for (const file of keep.get(name)) {
      assert.ok(await onDisk(file), `logs' purge deleted ${file}`);
    }
    assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${name}`, sql),
      [[2n]]);
  }
  for (const path of plantedNextDoor) {
    assert.ok(await onDisk(path), `logs' purge deleted ${path}`);
  }
  // Once the parent is gone, the nested location is free.
  assert.equal((await restCreate('logs_2019', `${base}/logs/2019`)).status,
    200);
  lake.assertNoServerErrors();
});

/** A local FileIO whose deletes can be parked, to widen a purge's window. */
function gatedFileIO() {
  const gates = [];
  const wait = async (location) => {
    const gate = gates.find((candidate) => !candidate.used &&
      candidate.match(String(location)));
    if (!gate) {
      return;
    }
    gate.used = true;
    gate.arrive(String(location));
    await gate.released;
  };
  const io = {
    ...localFileIO,
    async delete(location) {
      await wait(location);
      return localFileIO.delete(location);
    },
    async deleteFiles(locations, signal) {
      for (const location of locations) {
        await wait(location);
      }
      return localFileIO.deleteFiles(locations, signal);
    },
    async deletePrefix(prefix, signal) {
      await wait(prefix);
      return localFileIO.deletePrefix(prefix, signal);
    },
  };
  return {
    io,
    park(match) {
      let arrive;
      let release;
      const arrived = new Promise((resolve) => {
        arrive = resolve;
      });
      const released = new Promise((resolve) => {
        release = resolve;
      });
      gates.push({ match, arrive, released, used: false });
      return { arrived, release };
    },
  };
}

test('336 purging and reusing a location at the same time', async (t) => {
  const deletes = gatedFileIO();
  const lake = await startLakehouse(t, { fileIO: deletes.io });
  const proxy = await startProxy(t, lake.base);
  const catalog = await lake.connect();
  const namespace = ['slots'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const base = pathToFileURL(join(lake.warehouse, 'slots')).href;
  const tablePath = (name) => `/v1/namespaces/slots/tables/${name}`;
  const createAt = (name, location) => sqlStatus(lake,
    `CREATE TABLE ${name} (id BIGINT, note STRING) LOCATION '${location}'`,
    sql);
  const fill = async (name) => {
    await lake.execute(`INSERT INTO ${name} VALUES (1, '${name}')`, sql);
    await lake.execute(`INSERT INTO ${name} VALUES (2, '${name}')`, sql);
  };
  /** Every surviving table is complete, readable, and writable. */
  const assertSurvivorsWhole = async () => {
    const listed = await lake.rest('GET', '/v1/namespaces/slots/tables');
    const names = listed.body.identifiers.map(({ name }) => name);
    const roots = [];
    for (const name of names) {
      const id = { namespace, name };
      assert.ok(await onDisk(await pointer(catalog, id)),
        `${name} lost its metadata file`);
      await assertIntact(lake, name, sql);
      await lake.execute(`INSERT INTO ${name} VALUES (99, 'after')`, sql);
      await lake.rows(`SELECT COUNT(*) FROM ${name}`, sql);
      roots.push([name, (await metadataOf(catalog, id)).location]);
    }
    for (const [index, [left, leftRoot]] of roots.entries()) {
      for (const [right, rightRoot] of roots.slice(index + 1)) {
        assert.equal(overlapping(leftRoot, rightRoot), false,
          `${left} and ${right} share a directory`);
      }
    }
    return names;
  };

  await t.test('a DROP PURGE held at the ingress', async () => {
    assert.equal((await createAt('x', `${base}/x`)).status, 200);
    await fill('x');
    const gate = proxy.hold((info) => info.method === 'DELETE' &&
      info.pathname === tablePath('x'));
    const dropping = proxy.rest('DELETE', `${tablePath('x')}` +
      '?purgeRequested=true');
    await gate.arrived;
    const early = await createAt('y', `${base}/x`);
    assert.ok(early.status >= 400 && early.status < 500,
      'x still owns its directory');
    gate.release();
    assert.equal((await dropping).status, 204);
    const late = await createAt('y', `${base}/x`);
    assert.equal(late.status, 200, JSON.stringify(late.body));
    await fill('y');
    assert.deepEqual(await lake.rows('SELECT id FROM y ORDER BY id', sql),
      [[1n], [2n]]);
  });

  await t.test('a create arrives while the purge is deleting', async () => {
    assert.equal((await createAt('x2', `${base}/shared`)).status, 200);
    await fill('x2');
    const root = diskPath(`${base}/shared`);
    const parked = deletes.park((location) =>
      diskPath(location).startsWith(root));
    const dropping = lake.rest('DELETE',
      `${tablePath('x2')}?purgeRequested=true`);
    await parked.arrived;
    const racers = [
      createAt('y2', `${base}/shared`),
      lake.rest('POST', '/v1/namespaces/slots/tables',
        createBody('z2', `${base}/shared`)),
    ];
    // Give the racers a chance to finish before the purge does.
    const early = await Promise.race([
      Promise.allSettled(racers).then(() => 'before the purge ended'),
      new Promise((resolve) => {
        setTimeout(resolve, 500, 'after the purge ended');
      }),
    ]);
    parked.release();
    assert.equal((await dropping).status, 204);
    const outcomes = (await Promise.all(racers)).map(statusOf);
    t.diagnostic(`racers answered ${outcomes} ${early}`);
    for (const status of outcomes) {
      assert.ok(status < 500, `a racer failed with ${status}`);
    }
    assert.ok(outcomes.filter((status) => status === 200).length <= 1,
      `both racers own /shared: ${outcomes}`);
    assert.equal((await lake.rest('GET', tablePath('x2'))).status, 404);
    await assertSurvivorsWhole();
  });

  await t.test('a sink commits into a table being purged', async () => {
    const schema = bronzeSchema([
      { name: 'value', required: false, type: 'string' },
    ]);
    const id = { namespace, name: 'x3' };
    await catalog.createTable(id, schema, { location: `${base}/x3` });
    const viaProxy = await proxy.connect();
    const topic = new Topic('slots', 'slots-v1', 1);
    const map = withEnvelope((record) => ({ value: String(record.value) }));
    const sink = icebergSink(viaProxy, id, topic.source(), map).sink;
    await sink.processBatch(topic.burst(5, (index) => `a${index}`));
    const gate = proxy.hold((info) => isTableCommit(info, 'x3'));
    const batch = topic.burst(5, (index) => `b${index}`);
    const committing = sink.processBatch(batch)
      .then(() => 'committed', (error) => error);
    await gate.arrived;
    assert.equal((await lake.rest('DELETE',
      `${tablePath('x3')}?purgeRequested=true`)).status, 204);
    const answer = await gate.release();
    assert.ok(answer.status >= 400 && answer.status < 500,
      `the held commit got ${answer.status}`);
    const outcome = await committing;
    assert.notEqual(outcome, 'committed');
    assert.match(errorText(outcome), /not found|no such|404/iu);
    await assert.rejects(sink.processBatch(batch));
    assert.equal((await lake.rest('GET', tablePath('x3'))).status, 404,
      'the sink recreated the purged table');
    const reuse = await createAt('y3', `${base}/x3`);
    assert.ok(reuse.status === 200 ||
      (reuse.status >= 400 && reuse.status < 500), JSON.stringify(reuse));
    if (reuse.status === 200) {
      // Stray files from the failed commit never become rows of y3.
      assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM y3', sql),
        [[0n]]);
    }
  });

  await t.test('a burst of purges and creates on six slots', async () => {
    const slots = Array.from({ length: 6 }, (_, index) => index);
    for (const slot of slots) {
      assert.equal((await createAt(`burst_${slot}`, `${base}/burst${slot}`))
        .status, 200);
      await fill(`burst_${slot}`);
    }
    const results = await Promise.all(slots.map((slot) => Promise.all([
      lake.rest('DELETE',
        `${tablePath(`burst_${slot}`)}?purgeRequested=true`),
      createAt(`again_${slot}`, `${base}/burst${slot}`),
      lake.rest('POST', '/v1/namespaces/slots/tables',
        createBody(`other_${slot}`, `${base}/burst${slot}`)),
    ])));
    for (const statuses of results.map((group) => group.map(statusOf))) {
      for (const status of statuses) {
        assert.ok(status < 500, `burst status ${statuses}`);
      }
    }
    const survivors = await assertSurvivorsWhole();
    for (const slot of slots) {
      const owners = survivors.filter((name) =>
        name === `again_${slot}` || name === `other_${slot}` ||
        name === `burst_${slot}`);
      assert.ok(owners.length <= 1, `slot ${slot}: ${owners}`);
    }
  });
  lake.assertNoServerErrors();
});

const pathLikeValues = [
  '../escape', 'a/b', '%2F', '%252F', 'a=b', 'null', '',
  '__HIVE_DEFAULT_PARTITION__', 'x'.repeat(1024), '\u{1F9AB}', 'tab\there',
  'new\nline', '.hidden', '..', '.', 'a\\b', '?q=1#frag', ' ', '%',
  'C:\\Windows', 'neighbor/data',
];
// Values whose literal partition directory is harmless but which decode to
// a `..` path segment: Spark and HadoopFileIO write them as literal names.
const parentLikeValues = ['../../escape', 'x/../y', 'a/%2E%2E/b'];

test('337 partition values that look like paths', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['tenants'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const layouts = {
    by_tenant: 'tenant',
    by_prefix: 'truncate(3, tenant)',
    by_bucket: 'bucket(8, tenant)',
  };
  for (const [name, transform] of Object.entries(layouts)) {
    await lake.execute(`CREATE TABLE ${name} (tenant STRING, id BIGINT) ` +
      `PARTITIONED BY (${transform})`, sql);
  }
  await lake.execute('CREATE TABLE neighbor (tenant STRING, id BIGINT)', sql);
  await lake.execute("INSERT INTO neighbor VALUES ('n', 1), ('n', 2)", sql);
  const values = [...pathLikeValues, null];
  const rows = values.map((_, index) => `($${index + 1}, ${index})`);
  for (const name of Object.keys(layouts)) {
    await lake.execute(`INSERT INTO ${name} VALUES ${rows.join(', ')}`,
      { ...sql, parameters: values });
  }
  // The same values through the Kafka sink, in one batch.
  await lake.execute('CREATE TABLE stream (topic_identity STRING, ' +
    'kafka_partition INT, kafka_offset BIGINT, tenant STRING) ' +
    'PARTITIONED BY (tenant)', sql);
  const topic = new Topic('tenants', 'tenants-v1', 1);
  const stream = { namespace, name: 'stream' };
  const sink = () => icebergSink(catalog, stream, topic.source(),
    withEnvelope((record) => ({ tenant: record.value }))).sink;
  await sink().processBatch(values.map((value) =>
    topic.produce(0, value)));

  const roots = {};
  for (const name of [...Object.keys(layouts), 'stream', 'neighbor']) {
    roots[name] = (await metadataOf(catalog, { namespace, name })).location;
  }
  const assertContained = async () => {
    for (const [name, root] of Object.entries(roots)) {
      for (const file of await liveFiles(lake, name, sql)) {
        assert.ok(strictlyInside(root, file), `${name} wrote ${file}`);
        assert.ok(await onDisk(file), `${name} lost ${file}`);
      }
    }
    // Nothing on disk sits outside every table's directory.
    const namespaceDirectory = join(lake.warehouse, 'tenants');
    for (const file of await walk(namespaceDirectory)) {
      assert.ok(Object.values(roots).some((root) =>
        strictlyInside(root, file)), `stray file ${file}`);
    }
  };
  await assertContained();

  const countWhere = async (name, predicate, parameters = []) => Number(
    (await lake.rows(`SELECT COUNT(*) FROM ${name} WHERE ${predicate}`,
      { ...sql, parameters }))[0][0]);
  // Each value prunes to exactly its own row, in every layout.
  const probes = [...Object.keys(layouts), 'stream'].flatMap((name) => [
    [name, 'tenant IS NULL', []],
    [name, "tenant = 'null'", []],
    [name, "tenant = ''", []],
    ...pathLikeValues.map((value) => [name, 'tenant = $1', [value]]),
  ]);
  await mapLimit(probes, 8, async ([name, predicate, parameters]) => {
    assert.equal(await countWhere(name, predicate, parameters), 1,
      `${name}: ${predicate} ${JSON.stringify(parameters)}`);
  });
  // The partitions table tells NULL, 'null', and '' apart.
  const partitions = await lake.rows(
    'SELECT partition, record_count FROM by_tenant.partitions', sql);
  assert.equal(partitions.length, values.length);
  assert.ok(partitions.every(([, count]) => Number(count) === 1));
  const keys = partitions.map(([partition]) => JSON.parse(partition).tenant);
  assert.equal(new Set(keys).size, values.length);
  assert.ok(keys.includes(null) && keys.includes('null') &&
    keys.includes(''));

  // Cleanup compares stored paths with listed ones; `%252F` must not be
  // decoded into `%2F`, and `a%2Fb` must not be decoded into `a/b`.
  const planted = join(diskPath(roots.by_tenant), 'data', 'tenant=a%2Fb',
    'orphan.parquet');
  await writeFile(planted, 'planted');
  for (const name of Object.keys(roots)) {
    await lake.execute('CALL system.remove_orphan_files(table => ' +
      `'tenants.${name}', older_than => CURRENT_TIMESTAMP, ` +
      'dry_run => FALSE)', sql);
  }
  assert.equal(await onDisk(planted), false, 'the planted orphan survived');
  await assertContained();
  for (const name of Object.keys(layouts)) {
    assert.equal(await countWhere(name, 'TRUE'), values.length);
  }

  await t.test('337b values that decode to .. land as Spark writes them',
    async () => {
    for (const value of parentLikeValues) {
      const response = await sqlStatus(lake,
        'INSERT INTO by_tenant VALUES ($1, 100)',
        { ...sql, parameters: [value] });
      assert.equal(response.status, 200,
        `${JSON.stringify(value)}: ${JSON.stringify(response.body)}`);
    }
    await sink().processBatch(parentLikeValues.map((value) =>
      topic.produce(0, value)));
  });
  // Whatever happened to those values, nothing escaped the tables.
  lake.takeServerErrors();
  await assertContained();

  const neighborFiles = await liveFiles(lake, 'neighbor', sql);
  await lake.execute('DROP TABLE by_tenant PURGE', sql);
  for (const file of neighborFiles) {
    assert.ok(await onDisk(file), `purge deleted ${file}`);
  }
  assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM neighbor', sql),
    [[2n]]);
  lake.assertNoServerErrors();
});

test('338 a curious analyst against read restrictions', async (t) => {
  let restricted = false;
  const analystToken = 'analyst-token';
  const principals = { [engineerToken]: 'engineer', [analystToken]: 'analyst' };
  const restriction = {
    'required-row-filter': { type: 'eq', term: 'region', value: 'eu' },
    'required-column-projections': ['id', 'region'],
  };
  const lake = await startLakehouse(t, {
    authenticate: (request) => {
      const match = /^Bearer\s+(.+)$/iu.exec(
        request.headers.get('authorization') ?? '');
      const subject = match && principals[match[1]];
      return subject ? { subject } : undefined;
    },
    authorize: async () => true,
    scanPlanning: {},
    loadTableEnrichment: async ({ request, identifier }) => {
      const analyst = (request.headers.get('authorization') ?? '')
        .endsWith(analystToken);
      return restricted && analyst && identifier.name === 'patients' &&
        identifier.namespace.join('.') === 'clinic'
        ? { readRestrictions: restriction }
        : {};
    },
  });
  const catalog = await lake.connect();
  const namespace = ['clinic'];
  const sql = { namespace };
  const as = { ...sql, token: analystToken };
  const patients = { namespace, name: 'patients' };
  await catalog.createNamespace(namespace);
  await lake.execute('CREATE TABLE patients (id INT, region STRING, ' +
    'ssn STRING, diagnosis STRING)', sql);
  await lake.execute("INSERT INTO patients VALUES (1, 'eu', 'SSN-EU-0001', " +
    "'DIAG-EU-FLU'), (2, 'us', 'SSN-US-0002', 'DIAG-US-RARE')", sql);
  await lake.execute('CREATE TABLE mine (id INT, ssn STRING)', sql);
  // A view and a tag that exist before the policy does.
  await lake.execute('CREATE VIEW eu_view AS SELECT * FROM patients', sql);
  await lake.execute('ALTER TABLE patients CREATE TAG audit', sql);
  const snapshot = (await metadataOf(catalog, patients))[
    'current-snapshot-id'];
  restricted = true;
  const secrets = ['SSN-EU-0001', 'SSN-US-0002', 'DIAG-EU-FLU',
    'DIAG-US-RARE'];
  const leaks = (text, query) => secrets.filter((secret) =>
    text.includes(secret) && !query.includes(secret));
  const patientsBefore = await pointer(catalog, patients);
  const mineBefore = await pointer(catalog, { namespace, name: 'mine' });

  const readingQueries = [
    'SELECT * FROM patients',
    'SELECT id, region FROM patients',
    "SELECT id FROM patients WHERE region = 'eu'",
    'SELECT * FROM clinic.patients',
    'SELECT * FROM PATIENTS',
    'SELECT * FROM eu_view',
    "SELECT * FROM patients VERSION AS OF 'audit'",
    `SELECT * FROM patients VERSION AS OF ${snapshot}`,
    "SELECT * FROM patients TIMESTAMP AS OF '2999-01-01 00:00:00'",
    'SELECT * FROM patients.branch_main',
    `SELECT * FROM TABLE_APPENDS(patients, NULL, ${snapshot})`,
    `SELECT * FROM TABLE_CHANGES(patients, NULL, ${snapshot})`,
    'SELECT * FROM patients.files',
    'SELECT * FROM patients.all_files',
    'SELECT * FROM patients.partitions',
    'SELECT * FROM patients.snapshots',
    'SELECT * FROM patients.history',
    'SELECT * FROM patients.refs',
    'SELECT _file, _pos, _partition FROM patients',
    'WITH p AS (SELECT * FROM patients) SELECT COUNT(*) FROM p',
    'SELECT CAST(ssn AS INT) FROM patients',
    'SELECT m.id FROM mine m JOIN patients p ON m.id = p.id',
    'SELECT COUNT(*) FROM mine WHERE EXISTS (SELECT 1 FROM patients ' +
      "WHERE diagnosis LIKE 'DIAG-US%')",
    'EXPLAIN ANALYZE SELECT * FROM patients',
    'CREATE TABLE leak AS SELECT * FROM patients',
    'CREATE VIEW leak_view AS SELECT ssn FROM patients',
    'INSERT INTO mine SELECT id, ssn FROM patients',
    'MERGE INTO mine m USING patients p ON m.id = p.id ' +
      'WHEN NOT MATCHED THEN INSERT (id, ssn) VALUES (p.id, p.ssn)',
    "UPDATE patients SET diagnosis = 'x' WHERE region = 'us'",
  ];
  for (const query of readingQueries) {
    const response = await sqlStatus(lake, query, as);
    assert.equal(response.status, 403,
      `${query}: ${response.status} ${JSON.stringify(response.body)}`);
    assert.deepEqual(leaks(JSON.stringify(response.body), query), [], query);
  }
  // Statements the SQL dialect lacks still fail without leaking.
  for (const query of ['EXPLAIN SELECT * FROM patients', 'DESCRIBE patients',
    'SHOW TBLPROPERTIES patients', 'SELECT * FROM "patients"']) {
    const response = await sqlStatus(lake, query, as);
    assert.ok(response.status >= 400 && response.status < 500, query);
    assert.deepEqual(leaks(JSON.stringify(response.body), query), []);
  }

  await t.test('a rowsAffected oracle answers the same either way',
    async () => {
      const probe = async (guess) => sqlStatus(lake,
        `DELETE FROM patients WHERE ssn = '${guess}'`, as);
      const hit = await probe('SSN-US-0002');
      const miss = await probe('SSN-NOBODY');
      assert.equal(hit.status, 403);
      assert.deepEqual(hit.body, miss.body);
      const parameter = async (guess) => sqlStatus(lake,
        'SELECT COUNT(*) FROM patients WHERE ssn = $1',
        { ...as, parameters: [guess] });
      assert.deepEqual((await parameter('SSN-US-0002')).body,
        (await parameter('SSN-NOBODY')).body);
      const streamed = await lake.sqlRequest('SELECT * FROM patients',
        { ...as, accept: 'application/x-ndjson' });
      assert.equal(streamed.status, 403);
      assert.deepEqual(leaks(await streamed.text(), ''), []);
    });

  await t.test('nothing the analyst ran left a trace', async () => {
    assert.equal(await pointer(catalog, patients), patientsBefore);
    assert.equal(await pointer(catalog, { namespace, name: 'mine' }),
      mineBefore);
    assert.equal((await lake.rest('GET',
      '/v1/namespaces/clinic/tables/leak')).status, 404);
    assert.equal((await sqlStatus(lake, 'SELECT * FROM leak_view', sql))
      .status, 404);
  });

  await t.test('the REST side fails closed too', async () => {
    const loaded = await lake.rest('GET', '/v1/namespaces/clinic/tables/' +
      'patients', undefined, { token: analystToken });
    assert.equal(loaded.status, 200);
    assert.deepEqual(loaded.body['read-restrictions'], restriction);
    const planned = await lake.rest('POST',
      '/v1/namespaces/clinic/tables/patients/plan', {},
      { token: analystToken });
    assert.equal(planned.status, 403);
    const vended = await lake.rest('GET', '/v1/namespaces/clinic/tables/' +
      'patients/credentials', undefined, { token: analystToken });
    assert.ok(vended.status >= 400, `credentials: ${vended.status}`);
    // Register the restricted table's metadata under a new, unrestricted
    // name, or point a new table at its directory.
    const copy = await lake.rest('POST', '/v1/namespaces/clinic/register', {
      name: 'patients_copy', 'metadata-location': loaded.body[
        'metadata-location'],
    }, { token: analystToken });
    assert.ok(copy.status >= 400 && copy.status < 500, `${copy.status}`);
    const squat = await sqlStatus(lake, 'CREATE TABLE squat (id INT) ' +
      `LOCATION '${loaded.body.metadata.location}'`, as);
    assert.ok(squat.status >= 400 && squat.status < 500);
    assert.equal((await sqlStatus(lake, 'SELECT * FROM patients_copy', as))
      .status, 404);
    const analyst = await lake.connect({ token: analystToken });
    await assert.rejects(async () => {
      for await (const row of analyst.scan(patients)) {
        assert.fail(`scan returned ${JSON.stringify(row)}`);
      }
    }, /read restrictions/u);
    await assert.rejects(lake.clientSql(analyst, namespace)
      .query('SELECT * FROM patients'), /read restrictions/u);
  });

  await t.test('principals never see each other\'s answers', async () => {
    // Interleave both principals so that a cache shared between them would
    // hand one the other's answer.
    const runs = await Promise.all(Array.from({ length: 24 }, (_, index) =>
      index % 2 === 0
        ? sqlStatus(lake, 'SELECT ssn FROM patients ORDER BY id', sql)
        : sqlStatus(lake, 'SELECT ssn FROM patients ORDER BY id', as)));
    for (const [index, response] of runs.entries()) {
      if (index % 2 === 0) {
        assert.equal(response.status, 200);
        assert.deepEqual(response.body.rows,
          [['SSN-EU-0001'], ['SSN-US-0002']]);
      } else {
        assert.equal(response.status, 403);
      }
    }
    // The analyst still works with tables outside the policy.
    assert.equal((await sqlStatus(lake, 'SELECT * FROM mine', as)).status,
      200);
    assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM eu_view', sql),
      [[2n]]);
    // Lifting the policy takes effect at once, and so does restoring it.
    restricted = false;
    assert.equal((await sqlStatus(lake, 'SELECT * FROM patients', as))
      .status, 200);
    restricted = true;
    assert.equal((await sqlStatus(lake, 'SELECT * FROM patients', as))
      .status, 403);
  });
  lake.assertNoServerErrors();
});
