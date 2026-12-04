import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { gzipSync } from 'node:zlib';
import { localFileIO } from 'iceberg-typescript/storage';
import { describeDataFile } from 'iceberg-typescript/table';
import {
  Topic,
  collect,
  farFuture,
  icebergSink,
  metadataOf,
  pointer,
  scalar,
  sqlStatus,
  startLakehouse,
  stripParquetFieldIds,
} from './edge.mjs';

// Iceberg spec corners that Java let the engineer forget about: metadata
// written by Spark with gzip and Java-only quirks, partition sources inside
// structs, Parquet definition levels, snapshot summaries feeding dashboards,
// very wide and very deep schemas, and files imported without field IDs.

const parquetDist = process.env.PARQUET_TS_DIST
  ? pathToFileURL(`${resolve(process.env.PARQUET_TS_DIST)}/`)
  : new URL('../../../parquet-typescript/dist/', import.meta.url);
const { writeParquet } = await import(new URL('index.js', parquetDist).href);

test('291 metadata written by Spark: gzip, -1 snapshot, extra fields',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['javaland'];
    const sql = { namespace };
    await lake.execute('CREATE NAMESPACE javaland');
    await lake.execute('CREATE TABLE javaland.probe (id INT)', sql);
    const probe = await metadataOf(catalog, { namespace, name: 'probe' });
    const namespaceRoot = probe.location
      .slice(0, probe.location.lastIndexOf('/'));
    const location = `${namespaceRoot}/spark_events`;
    const metadataDirectory = fileURLToPath(`${location}/metadata`);
    await mkdir(metadataDirectory, { recursive: true });
    const now = Date.now();
    // What Iceberg Java 1.x writes for a fresh table with
    // write.metadata.compression-codec=gzip, including fields this reader
    // may not know yet.
    const metadata = {
      'format-version': 2,
      'table-uuid': randomUUID(),
      location,
      'last-sequence-number': 0,
      'last-updated-ms': now,
      'last-column-id': 3,
      'current-schema-id': 0,
      schemas: [{
        type: 'struct',
        'schema-id': 0,
        'identifier-field-ids': [1],
        fields: [
          { id: 1, name: 'id', required: true, type: 'long' },
          { id: 2, name: 'name', required: false, type: 'string' },
          { id: 3, name: 'ts', required: false, type: 'timestamptz' },
        ],
      }],
      'default-spec-id': 0,
      'partition-specs': [{
        'spec-id': 0,
        fields: [{
          name: 'ts_day', transform: 'day', 'source-id': 3, 'field-id': 1000,
        }],
      }],
      'last-partition-id': 1000,
      'default-sort-order-id': 0,
      'sort-orders': [{ 'order-id': 0, fields: [] }],
      properties: {
        owner: 'spark',
        'write.metadata.compression-codec': 'gzip',
        'write.parquet.compression-codec': 'zstd',
      },
      'current-snapshot-id': -1,
      refs: {},
      snapshots: [],
      statistics: [],
      'partition-statistics': [],
      'snapshot-log': [],
      'metadata-log': [],
    };
    const file = join(metadataDirectory,
      `00000-${randomUUID()}.gz.metadata.json`);
    await writeFile(file, gzipSync(JSON.stringify(metadata)));
    const registered = await lake.rest('POST',
      '/v1/namespaces/javaland/register', {
        name: 'spark_events',
        'metadata-location': pathToFileURL(file).href,
      });
    assert.equal(registered.status, 200, JSON.stringify(registered.body));
    const id = { namespace, name: 'spark_events' };
    assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM spark_events', sql),
      0);
    await lake.execute(
      "INSERT INTO spark_events VALUES (1, 'a', " +
        "TIMESTAMP '2026-12-01T10:00:00Z'), (2, NULL, NULL)",
      sql,
    );
    assert.deepEqual(await lake.rows(
      'SELECT id, name FROM spark_events ORDER BY id', sql,
    ), [[1n, 'a'], [2n, null]]);
    // The table keeps writing the metadata codec Spark chose, so Spark can
    // keep reading the history it expects.
    assert.match(await pointer(catalog, id), /\.gz\.metadata\.json$/u);
    const after = await metadataOf(catalog, id);
    assert.equal(after['metadata-log'].length, 1);
    assert.deepEqual(after.schemas[0]['identifier-field-ids'], [1]);
    assert.equal(after.properties.owner, 'spark');
    // Identifier fields drive an upsert exactly like Spark's MERGE.
    await lake.execute(
      'MERGE INTO spark_events t USING (SELECT 2 AS id, ' +
        "'b' AS name) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET " +
        't.name = s.name',
      sql,
    );
    assert.deepEqual(await lake.rows(
      'SELECT name FROM spark_events WHERE id = 2', sql,
    ), [['b']]);
    lake.assertNoServerErrors();
  });

test('292 partition sources inside structs', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['nested'];
  const sql = { namespace };
  const id = { namespace, name: 'events' };
  await catalog.createNamespace(namespace);
  const created = await lake.rest('POST', '/v1/namespaces/nested/tables', {
    name: 'events',
    schema: {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'event_id', required: true, type: 'long' },
        {
          id: 2,
          name: 'event',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 3, name: 'ts', required: true, type: 'timestamptz' },
              {
                id: 4,
                name: 'customer',
                required: false,
                type: {
                  type: 'struct',
                  fields: [
                    { id: 5, name: 'id', required: true, type: 'long' },
                    { id: 6, name: 'region', required: false, type: 'string' },
                  ],
                },
              },
            ],
          },
        },
      ],
    },
    'partition-spec': {
      'spec-id': 0,
      fields: [
        { name: 'event_day', transform: 'day', 'source-id': 3,
          'field-id': 1000 },
        { name: 'customer_bucket', transform: 'bucket[4]', 'source-id': 5,
          'field-id': 1001 },
        { name: 'region', transform: 'identity', 'source-id': 6,
          'field-id': 1002 },
      ],
    },
    properties: { 'format-version': '2' },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const row = (eventId, day, customer, region) =>
    `(${eventId}, ${day === null
      ? 'NULL'
      : `named_struct('ts', TIMESTAMP '2026-12-0${day}T10:00:00Z', ` +
        `'customer', ${customer === null
          ? 'NULL'
          : `named_struct('id', ${customer}, 'region', ${
            region === null ? 'CAST(NULL AS STRING)' : `'${region}'`})`})`})`;
  await lake.execute(
    'INSERT INTO events VALUES ' + [
      row(1, 1, 42, 'eu'), row(2, 1, 43, 'us'), row(3, 2, 42, 'eu'),
      row(4, 2, 7, null), row(5, 3, null, null), row(6, null, null, null),
    ].join(', '),
    sql,
  );
  assert.deepEqual(await lake.rows(
    "SELECT event_id FROM events WHERE event.customer.region = 'eu' " +
      'ORDER BY event_id',
    sql,
  ), [[1n], [3n]]);
  // Spark's typed NULL for a struct is not supported yet; it fails loudly
  // without writing anything.
  const head = await pointer(catalog, id);
  const typedNull = await sqlStatus(lake,
    "INSERT INTO events VALUES (8, named_struct('ts', " +
      "TIMESTAMP '2026-12-04T10:00:00Z', 'customer', " +
      'CAST(NULL AS STRUCT<id: BIGINT, region: STRING>)))',
    sql,
  );
  assert.equal(typedNull.status, 501);
  assert.equal(await pointer(catalog, id), head);
  assert.deepEqual(await lake.rows(
    'SELECT event_id FROM events WHERE event IS NULL', sql,
  ), [[6n]]);
  const partitions = (await lake.rows(
    'SELECT partition, record_count FROM events.partitions', sql,
  )).map(([partition, count]) => [JSON.parse(partition), Number(count)]);
  assert.equal(partitions.reduce((total, [, count]) => total + count, 0), 6);
  // A NULL struct makes every partition value under it NULL, and a NULL
  // customer nulls the bucket and the region but not the day.
  const shape = ({ event_day: day, customer_bucket: bucket, region }) =>
    [day === null, bucket === null, region === null];
  assert.deepEqual(partitions.map(([partition]) => shape(partition))
    .filter(([, bucket, region]) => bucket && region)
    .sort(), [[false, true, true], [true, true, true]]);
  const explain = await sqlStatus(lake,
    "EXPLAIN ANALYZE SELECT event_id FROM events WHERE " +
      "event.customer.region = 'us'",
    sql,
  );
  assert.equal(explain.status, 200);

  // Java renames the nested source; the partition field keeps its name.
  await catalog.updateSchema(id, (update) =>
    update.renameColumn('event.customer.region', 'area'));
  await lake.execute(`INSERT INTO events VALUES ${
    row(7, 3, 44, 'apac').replace("'region'", "'area'")}`, sql);
  assert.deepEqual(await lake.rows(
    "SELECT event_id FROM events WHERE event.customer.area IN ('eu', 'apac') " +
      'ORDER BY event_id',
    sql,
  ), [[1n], [3n], [7n]]);
  const spec = (await metadataOf(catalog, id))['partition-specs'][0];
  assert.deepEqual(spec.fields.map(({ name }) => name),
    ['event_day', 'customer_bucket', 'region']);

  // Dropping a column the current spec reads is refused and changes nothing.
  const before = await pointer(catalog, id);
  await assert.rejects(catalog.updateSchema(id, (update) =>
    update.deleteColumn('event.ts')));
  const dropped = await sqlStatus(lake,
    'ALTER TABLE events DROP COLUMN event.customer.id', sql);
  assert.ok(dropped.status >= 400 && dropped.status < 500,
    `${dropped.status}`);
  assert.equal(await pointer(catalog, id), before);

  // The client and SQL see the same rows.
  const scanned = (await collect(catalog.scan(id)))
    .map(({ event_id: eventId, event }) =>
      [eventId, event?.customer?.area ?? null])
    .sort(([a], [b]) => Number(a - b));
  assert.deepEqual(scanned, await lake.rows(
    'SELECT event_id, event.customer.area FROM events ORDER BY event_id', sql,
  ));
  lake.assertNoServerErrors();
});

test('293 Parquet definition levels survive every path', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['levels'];
  const sql = { namespace };
  const id = { namespace, name: 'shapes' };
  await catalog.createNamespace(namespace);
  await catalog.createTable(id, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', required: true, type: 'int' },
      {
        id: 2, name: 's', required: false,
        type: { type: 'struct', fields: [
          { id: 3, name: 'a', required: false, type: 'int' },
          { id: 4, name: 'b', required: false, type: 'string' },
        ] },
      },
      {
        id: 5, name: 'l', required: false,
        type: { type: 'list', 'element-id': 6, element: 'int',
          'element-required': false },
      },
      {
        id: 7, name: 'll', required: false,
        type: {
          type: 'list', 'element-id': 8, 'element-required': false,
          element: {
            type: 'list', 'element-id': 9, 'element-required': false,
            element: { type: 'struct', fields: [
              { id: 10, name: 'x', required: false, type: 'int' },
            ] },
          },
        },
      },
      {
        id: 11, name: 'm', required: false,
        type: { type: 'map', 'key-id': 12, key: 'string', 'value-id': 13,
          value: 'int', 'value-required': false },
      },
      { id: 14, name: 'e', required: false, type: 'string' },
    ],
  });
  // The shapes every JSON producer eventually sends.
  const shapes = [
    { s: null, l: null, ll: null, m: null, e: null },
    { s: { a: null, b: null }, l: [], ll: [], m: new Map(), e: '' },
    { s: { a: 1, b: null }, l: [null], ll: [[]], m: new Map([['k', null]]),
      e: 'x' },
    { s: { a: null, b: '' }, l: [null, 1], ll: [[null]],
      m: new Map([['k', 1], ['', null]]), e: null },
    { s: { a: 2, b: 'b' }, l: [1, null, 2], ll: [null, [{ x: null }], []],
      m: null, e: ' ' },
  ];
  const model = [];
  // Path 1: the client.
  await catalog.append(id, shapes.map((shape, index) => {
    model.push({ id: index + 1, ...shape });
    return { id: index + 1, ...shape };
  }));
  // Path 2: the Kafka sink, from JSON.
  const topic = new Topic('shapes', 'shapes-v1', 1);
  shapes.forEach((shape, index) => topic.produce(0, JSON.stringify({
    id: index + 11, ...shape, m: shape.m && Object.fromEntries(shape.m),
  })));
  const fromJson = (record) => {
    const body = JSON.parse(record.value);
    return { ...body, m: body.m && new Map(Object.entries(body.m)) };
  };
  // The table already has client rows, so the new stream says so.
  await icebergSink(catalog, id, topic.source(), fromJson,
    { initialization: 'allow-existing' }).sink.processBatch(topic.log);
  shapes.forEach((shape, index) => model.push({ id: index + 11, ...shape }));
  // Path 3: SQL literals. Spark's CAST(array() AS ARRAY<INT>) is a 501
  // here; untyped array() and map() take the column type.
  await lake.execute(
    'INSERT INTO shapes VALUES ' +
      '(21, NULL, NULL, NULL, NULL, NULL), ' +
      "(22, named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS STRING)), " +
      "array(), array(), map(), ''), " +
      "(23, named_struct('a', 1, 'b', CAST(NULL AS STRING)), " +
      'array(CAST(NULL AS INT)), array(array()), ' +
      "map('k', CAST(NULL AS INT)), 'x'), " +
      "(24, named_struct('a', 2, 'b', 'b'), array(1, NULL, 2), " +
      "array(NULL, array(named_struct('x', CAST(NULL AS INT))), array()), " +
      "NULL, ' ')",
    sql,
  );
  model.push({ id: 21, s: null, l: null, ll: null, m: null, e: null });
  model.push({ id: 22, ...shapes[1] });
  model.push({ id: 23, ...shapes[2] });
  model.push({ id: 24, ...shapes[4] });

  const probes = 'SELECT id, s IS NULL, s.a IS NULL, s.b IS NULL, ' +
    'l IS NULL, cardinality(l), ll IS NULL, cardinality(ll), ' +
    'm IS NULL, cardinality(m), e IS NULL, length(e) FROM shapes ORDER BY id';
  const expected = model.map((row) => [
    row.id,
    row.s === null,
    row.s === null || row.s.a === null,
    row.s === null || row.s.b === null,
    row.l === null,
    row.l === null ? null : row.l.length,
    row.ll === null,
    row.ll === null ? null : row.ll.length,
    row.m === null,
    row.m === null ? null : row.m.size,
    row.e === null,
    row.e === null ? null : row.e.length,
  ]).sort(([a], [b]) => a - b);
  const normalize = (rows) => rows.map((values) => values.map((value) =>
    typeof value === 'bigint' ? Number(value) : value));
  assert.deepEqual(normalize(await lake.rows(probes, sql)), expected);
  // Deep values, not just shapes, come back from the client scan.
  const plain = (value) => value instanceof Map
    ? [...value].sort(([a], [b]) => (a < b ? -1 : 1))
    : value;
  const byId = (rows) => rows
    .map((row) => ({ ...row, m: plain(row.m) }))
    .sort((left, right) => left.id - right.id);
  assert.deepEqual(byId(await collect(catalog.scan(id))), byId(model));

  // Compaction and a nested schema change leave every shape intact.
  await lake.execute("CALL system.rewrite_data_files(table => " +
    "'levels.shapes', rewrite_all => TRUE)", sql);
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM shapes.files', sql),
    1);
  assert.deepEqual(normalize(await lake.rows(probes, sql)), expected);
  await catalog.updateSchema(id, (update) =>
    update.addColumn('c', 'string', { parent: 's' }));
  assert.deepEqual(await lake.rows(
    'SELECT id, s IS NULL, s.c FROM shapes WHERE id IN (1, 2) ORDER BY id',
    sql,
  ), [[1, true, null], [2, false, null]]);
  assert.deepEqual(byId(await collect(catalog.scan(id)))
    .map(({ s }) => s), byId(model).map(({ s }) =>
    s === null ? null : { ...s, c: null }));
  lake.assertNoServerErrors();
});

test('294 snapshot summaries agree with the files they describe',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['monitor'];
    const sql = { namespace };
    const id = { namespace, name: 'orders' };
    await lake.execute('CREATE NAMESPACE monitor');
    await lake.execute(
      'CREATE TABLE monitor.orders (id BIGINT, status STRING, cents BIGINT) ' +
        "TBLPROPERTIES ('format-version' = '2', " +
        "'write.delete.mode' = 'merge-on-read', " +
        "'write.update.mode' = 'merge-on-read')",
      sql,
    );
    // The Grafana panel reads only snapshot summaries; they must match the
    // live files after every kind of operation.
    const check = async (step) => {
      const metadata = await metadataOf(catalog, id);
      const current = metadata.snapshots.find((snapshot) =>
        String(snapshot['snapshot-id']) ===
          String(metadata['current-snapshot-id']));
      const summary = current.summary;
      const files = await lake.rows(
        'SELECT content, record_count, file_size_in_bytes FROM orders.files',
        sql,
      );
      const sum = (content, index) => files
        .filter(([kind]) => content.includes(Number(kind)))
        .reduce((total, row) => total + BigInt(row[index]), 0n);
      const count = (content) => BigInt(files
        .filter(([kind]) => content.includes(Number(kind))).length);
      assert.deepEqual({
        dataFiles: summary['total-data-files'],
        deleteFiles: summary['total-delete-files'],
        records: summary['total-records'],
        positionDeletes: summary['total-position-deletes'],
        equalityDeletes: summary['total-equality-deletes'],
        size: summary['total-files-size'],
      }, {
        dataFiles: String(count([0])),
        deleteFiles: String(count([1, 2])),
        records: String(sum([0], 1)),
        positionDeletes: String(sum([1], 1)),
        equalityDeletes: String(sum([2], 1)),
        size: String(sum([0, 1, 2], 2)),
      }, step);
      return current['snapshot-id'];
    };
    for (let batch = 0; batch < 3; batch += 1) {
      const values = Array.from({ length: 5 }, (_, index) => {
        const order = batch * 5 + index;
        return `(${order}, 'open', ${order * 100})`;
      });
      await lake.execute(`INSERT INTO orders VALUES ${values.join(', ')}`,
        sql);
    }
    const appended = await check('appends');
    await lake.execute('DELETE FROM orders WHERE id IN (1, 7)', sql);
    await check('position delete');
    await lake.execute("UPDATE orders SET status = 'paid' WHERE id < 4", sql);
    await check('merge-on-read update');
    await catalog.deleteEqual(id, ['id'], [{ id: 12n }, { id: 13n }]);
    const equality = await check('equality delete');
    // SQL refuses this procedure (501); Java's action lives on the client.
    await catalog.rewritePositionDeleteFiles(id,
      { selection: { rewriteAll: true } });
    await check('rewrite position deletes');
    await lake.execute("CALL system.rewrite_data_files(table => " +
      "'monitor.orders', rewrite_all => TRUE)", sql);
    await check('compaction');
    assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM orders', sql), 11);
    await lake.execute(
      `CALL system.rollback_to_snapshot('monitor.orders', ${equality})`, sql);
    await check('rollback');
    await lake.execute("INSERT INTO orders VALUES (99, 'late', 1)", sql);
    const late = await check('append after rollback');
    await lake.execute(
      `CALL system.rollback_to_snapshot('monitor.orders', ${appended})`, sql);
    // SQL answers 501 for cherrypick_snapshot; the client has Java's action.
    await catalog.cherryPick(id, late);
    await check('cherry-pick');
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*), SUM(cents) FROM orders', sql,
    ), [[16n, 10_501n]]);
    await lake.execute("CALL system.expire_snapshots(table => " +
      `'monitor.orders', older_than => ${farFuture}, retain_last => 1)`, sql);
    await check('expire');
    lake.assertNoServerErrors();
  });

test('295 very wide and very deep schemas', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['shapes'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);

  // A 1,200-column feature table, as a feature store exports it.
  const width = 1_200;
  const kinds = ['long', 'string', 'double', 'boolean', 'date',
    'decimal(10,2)'];
  const name = (index) => `c${String(index).padStart(4, '0')}`;
  const value = (kind, row, column) => {
    switch (kind) {
      case 'long': return BigInt(row * 10_000 + column);
      case 'string': return `r${row}c${column}`;
      case 'double': return row + column / 1_000;
      case 'boolean': return (row + column) % 2 === 0;
      case 'date': return `2026-01-${String(1 + (row % 28)).padStart(2, '0')}`;
      default: return `${row}.${String(column % 100).padStart(2, '0')}`;
    }
  };
  const wide = { namespace, name: 'wide' };
  await catalog.createTable(wide, {
    type: 'struct',
    'schema-id': 0,
    fields: Array.from({ length: width }, (_, index) => ({
      id: index + 1, name: name(index), required: false,
      type: kinds[index % kinds.length],
    })),
  });
  await catalog.append(wide, Array.from({ length: 40 }, (_, row) =>
    Object.fromEntries(Array.from({ length: width }, (_, column) =>
      [name(column), value(kinds[column % kinds.length], row, column)]))));
  assert.deepEqual(await lake.rows(
    'SELECT c1199, c0601, c1194 FROM wide WHERE c0000 = 70000', sql,
  ), [['7.99', 'r7c601', 71_194n]]);
  const all = await lake.query('SELECT * FROM wide WHERE c0000 = 0', sql);
  assert.equal(all.columns.length, width);
  assert.equal(all.columns.at(-1), 'c1199');
  await lake.execute('ALTER TABLE wide ADD COLUMN c1200 STRING', sql);
  await lake.execute(
    "INSERT INTO wide (c0000, c1200) VALUES (999999, 'late')", sql);
  assert.deepEqual(await lake.rows(
    'SELECT c0001, c1200 FROM wide WHERE c0000 = 999999', sql,
  ), [[null, 'late']]);
  await lake.execute("CALL system.rewrite_data_files(table => 'shapes.wide', " +
    'rewrite_all => TRUE)', sql);
  assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM wide', sql), 41);
  const metadataBytes = (await readFile(fileURLToPath(
    await pointer(catalog, wide)))).length;
  assert.ok(metadataBytes < 2_000_000, `metadata.json is ${metadataBytes} B`);

  // A 40-level struct, as protobuf-generated schemas nest.
  const depth = 40;
  let nextId = 1;
  const nestedType = (level) => level === depth
    ? { type: 'struct', fields: [
      { id: nextId++, name: 'v', required: false, type: 'long' },
    ] }
    : { type: 'struct', fields: [
      { id: nextId++, name: `l${level + 1}`, required: false,
        type: nestedType(level + 1) },
    ] };
  const deep = { namespace, name: 'deep' };
  const rootId = nextId++;
  await catalog.createTable(deep, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: rootId, name: 'd', required: false, type: nestedType(0) },
    ],
  });
  const nest = (level, leaf) => level === depth
    ? { v: leaf }
    : { [`l${level + 1}`]: nest(level + 1, leaf) };
  await catalog.append(deep, [{ d: nest(0, 5n) }, { d: nest(0, 6n) },
    { d: null }]);
  const path = ['d', ...Array.from({ length: depth }, (_, index) =>
    `l${index + 1}`), 'v'].join('.');
  assert.deepEqual(await lake.rows(
    `SELECT ${path} FROM deep WHERE ${path} > 5`, sql,
  ), [[6n]]);
  assert.deepEqual(await lake.rows(
    `SELECT COUNT(*) FROM deep WHERE ${path} IS NULL`, sql,
  ), [[1n]]);
  lake.assertNoServerErrors();
});

test('296 Parquet files without field IDs need a name mapping',
  async (t) => {
    const lake = await startLakehouse(t);
    const catalog = await lake.connect();
    const namespace = ['imports'];
    const sql = { namespace };
    await lake.execute('CREATE NAMESPACE imports');
    // A pyarrow export: no field IDs, and the columns in another order.
    const bytes = stripParquetFieldIds(writeParquet([
      { name: 'message', type: 'string' },
      { name: 'id', type: 'long', required: true },
    ], [
      { message: 'started', id: 1n },
      { message: 'finished', id: 2n },
    ]));
    const importInto = async (name, properties) => {
      await lake.execute(`CREATE TABLE imports.${name} (id BIGINT NOT NULL, ` +
        `message STRING)${properties}`, sql);
      const id = { namespace, name };
      const metadata = await metadataOf(catalog, id);
      const landing = join(fileURLToPath(metadata.location), 'data');
      await mkdir(landing, { recursive: true });
      const copy = join(landing, 'pyarrow-export-0.parquet');
      await writeFile(copy, bytes);
      return { id, metadata, copy };
    };

    // With Java's schema.name-mapping.default, columns bind by name.
    const mapping = JSON.stringify([
      { 'field-id': 1, names: ['id'] },
      { 'field-id': 2, names: ['message', 'msg'] },
    ]);
    const mapped = await importInto('mapped',
      ` TBLPROPERTIES ('schema.name-mapping.default' = '${mapping}')`);
    await catalog.appendFiles(mapped.id, [await describeDataFile(localFileIO,
      mapped.metadata, pathToFileURL(mapped.copy).href)]);
    assert.deepEqual(await lake.rows(
      'SELECT id, message FROM mapped ORDER BY id', sql,
    ), [[1n, 'started'], [2n, 'finished']]);
    // Renaming the column keeps old files readable, as Java updates the
    // mapping with the new name.
    await lake.execute('ALTER TABLE mapped RENAME COLUMN message TO body',
      sql);
    assert.deepEqual(await lake.rows(
      'SELECT id, body FROM mapped ORDER BY id', sql,
    ), [[1n, 'started'], [2n, 'finished']]);
    assert.deepEqual((await collect(catalog.scan(mapped.id)))
      .map(({ body }) => body).sort(), ['finished', 'started']);

    // Without a mapping the import must fail loudly or bind by name; it
    // must never shift `message` into `id` by position.
    const bare = await importInto('bare', '');
    let imported = true;
    try {
      await catalog.appendFiles(bare.id, [await describeDataFile(localFileIO,
        bare.metadata, pathToFileURL(bare.copy).href)]);
    } catch {
      imported = false;
    }
    if (imported) {
      const read = await sqlStatus(lake,
        'SELECT id, message FROM bare ORDER BY id', sql);
      if (read.status === 200) {
        assert.deepEqual(await lake.rows(
          'SELECT id, message FROM bare ORDER BY id', sql,
        ), [[1n, 'started'], [2n, 'finished']]);
      } else {
        assert.ok(read.status >= 400 && read.status < 500, `${read.status}`);
      }
    }
    // A tool that numbered columns by position wrote IDs that contradict
    // the table (message = 1, id = 2). IDs win over names, so the import
    // must be refused instead of reading text as a long.
    const numbered = await importInto('numbered', '');
    await writeFile(numbered.copy, writeParquet([
      { name: 'message', type: 'string' },
      { name: 'id', type: 'long', required: true },
    ], [{ message: 'started', id: 1n }]));
    await assert.rejects(async () => catalog.appendFiles(numbered.id, [
      await describeDataFile(localFileIO, numbered.metadata,
        pathToFileURL(numbered.copy).href),
    ]), /cannot be read as long/u);
    assert.equal(await scalar(lake, 'SELECT COUNT(*) FROM numbered', sql), 0);
    lake.assertNoServerErrors();
  });
