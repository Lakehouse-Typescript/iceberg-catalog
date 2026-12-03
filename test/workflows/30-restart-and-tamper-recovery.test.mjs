// Workflow 30: restarts, storage tampering, and rolling-deploy shutdown.
//
// The incident-analytics catalog runs as a single pod with a SQLite catalog
// file and a local warehouse on a persistent volume. The SRE team checks
// that a pod restart preserves every namespace, table, snapshot, ref, view,
// and ETag, and that the persisted snapshot validation cache spares a cold
// start from re-reading manifests. They then simulate storage incidents: a
// data file overwritten with garbage, a deleted data file, a corrupted
// manifest, a truncated metadata file, and a catalog pointer edited by a
// botched manual repair. Each must fail cleanly without leaking storage
// paths, must not affect other tables, and must heal when the bytes are
// restored. Finally, a dashboard streams a large result while the pod is
// drained during a rolling deploy.
import assert from 'node:assert/strict';
import fs, { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  engineerToken,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const incidentSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'incident_id', required: true, type: 'long' },
    { id: 2, name: 'severity', required: true, type: 'string' },
    { id: 3, name: 'status', required: true, type: 'string' },
    { id: 4, name: 'opened_at', required: true, type: 'timestamptz' },
    { id: 5, name: 'minutes_to_ack', required: false, type: 'int' },
  ],
};

const pageSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'page_id', required: true, type: 'long' },
    { id: 2, name: 'incident_id', required: true, type: 'long' },
    { id: 3, name: 'responder', required: true, type: 'string' },
  ],
};

const incidentReport =
  'SELECT severity, status, COUNT(*), SUM(minutes_to_ack) FROM incidents ' +
  'GROUP BY severity, status ORDER BY severity, status';

function generateIncidents(batch, size) {
  const random = seededRandom(3_000 + batch);
  return Array.from({ length: size }, (_, index) => ({
    incident_id: BigInt(batch * 1_000 + index),
    severity: random.pick(['sev1', 'sev2', 'sev3']),
    status: 'open',
    opened_at: new Date(Date.UTC(2026, 10, 1 + batch, random.integer(0, 23))),
    minutes_to_ack: random.chance(0.1) ? null : random.integer(1, 90),
  }));
}

/** Counts filesystem calls made by the in-process server, by file type. */
function countFileSystemCalls() {
  const counts = new Map();
  for (const name of ['lstat', 'stat', 'realpath', 'open', 'readFile']) {
    const original = fs[name];
    fs[name] = function countedCall(...parameters) {
      const extension = /\.(avro|parquet|json)$/u.exec(String(parameters[0]));
      const key = `${name}${extension?.[0] ?? ''}`;
      counts.set(key, (counts.get(key) ?? 0) + 1);
      return original.apply(this, parameters);
    };
  }
  syncBuiltinESMExports();
  return counts;
}

async function tableState(catalog, identifier) {
  const { metadata, metadataLocation } =
    await catalog.loadTableMetadata(identifier);
  return {
    metadataLocation,
    uuid: metadata['table-uuid'],
    snapshots: metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
    current: metadata['current-snapshot-id'],
    refs: metadata.refs,
    properties: metadata.properties,
  };
}

async function readStream(response, { onFirstChunk } = {}) {
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let text = '';
  let first = true;
  let failure;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      text += decoder.decode(value, { stream: true });
      if (first) {
        first = false;
        await onFirstChunk?.();
      }
    }
  } catch (error) {
    failure = error;
  }
  const frames = text.split('\n').filter(Boolean).map((line) => {
    try {
      return JSON.parse(line);
    } catch {
      return { type: 'truncated' };
    }
  });
  return { frames, failure };
}

test('30 restart and tamper recovery: durability, integrity, graceful drain', async (t) => {
  const fileSystem = countFileSystemCalls();
  const root = await mkdtemp(join(tmpdir(), 'iceberg-workflow-restart-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const paths = {
    database: join(root, 'catalog.sqlite'),
    warehouse: join(root, 'warehouse'),
  };
  const incidents = { namespace: ['ops'], name: 'incidents' };
  const pages = { namespace: ['ops'], name: 'pages' };
  const ledger = { namespace: ['finance'], name: 'ledger' };
  const view = { namespace: ['ops'], name: 'open_incidents' };
  const sql = { namespace: ['ops'] };
  const before = {};
  let lake;
  let catalog;

  const assertCleanFailure = (status, body, label) => {
    assert.ok(status >= 400, `${label}: ${status}`);
    const text = JSON.stringify(body);
    assert.ok(!text.includes(root), `${label} leaked a storage path`);
    assert.ok(!text.includes('file:'), `${label} leaked a storage URI`);
  };
  const sqlStatus = async (query, options = sql) => {
    const response = await lake.sqlRequest(query, options);
    return { status: response.status, body: await response.json() };
  };
  const assertOtherTablesServe = async () => {
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM pages', sql);
    assert.equal(count, 80n);
    const [[entries]] = await lake.rows('SELECT COUNT(*) FROM ledger',
      { namespace: ['finance'] });
    assert.equal(entries, 3n);
  };

  await t.test('run the incident pipeline on the first pod', async (t1) => {
    lake = await startLakehouse(t1, paths);
    catalog = await lake.connect();
    await catalog.createNamespace(['ops'], {
      owner: 'sre',
      'pagerduty.service': 'P0XK9QZ',
    });
    await catalog.createNamespace(['ops', 'archive'], { retention: '365d' });
    await catalog.createNamespace(['finance'], { owner: 'finance-eng' });
    await catalog.createTable(incidents, incidentSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 2,
          'field-id': 1000,
          name: 'severity',
          transform: 'identity',
        }],
      },
    });
    for (let batch = 0; batch < 3; batch += 1) {
      await catalog.append(incidents, generateIncidents(batch, 60));
    }
    const { metadata } = await catalog.loadTableMetadata(incidents);
    const [first, second] = metadata.snapshots.map((snapshot) =>
      snapshot['snapshot-id']);
    await catalog.createRef(incidents, 'triage', second, 'branch');
    await catalog.createRef(incidents, 'postmortem-2026-11', first, 'tag');
    await lake.execute(
      "UPDATE incidents SET status = 'resolved' WHERE minutes_to_ack < 30",
      sql,
    );
    await catalog.createTable(pages, pageSchema, { formatVersion: 2 });
    for (let batch = 0; batch < 2; batch += 1) {
      await catalog.append(pages, Array.from({ length: 40 }, (_, index) => ({
        page_id: BigInt(batch * 40 + index),
        incident_id: BigInt(index),
        responder: `oncall-${index % 7}`,
      })));
    }
    await lake.execute('CREATE TABLE finance.ledger (entry_id BIGINT, ' +
      'amount DECIMAL(12,2))', sql);
    await lake.execute(
      'INSERT INTO finance.ledger VALUES (1, 10.00), (2, -4.50), (3, 0.01)',
      sql,
    );
    await catalog.createView(view, {
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [
          { id: 1, name: 'incident_id', required: false, type: 'long' },
          { id: 2, name: 'severity', required: false, type: 'string' },
        ],
      },
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT incident_id, severity FROM ops.incidents ' +
          "WHERE status = 'open'",
      }],
      defaultNamespace: ['ops'],
      properties: { owner: 'sre' },
    });

    before.incidents = await tableState(catalog, incidents);
    before.pages = await tableState(catalog, pages);
    before.namespace = await catalog.loadNamespace(['ops']);
    before.view = (await catalog.loadView(view)).metadata;
    before.report = await lake.rows(incidentReport, sql);
    before.tagged = await lake.rows(
      "SELECT COUNT(*), SUM(minutes_to_ack) FROM incidents VERSION AS OF " +
        "'postmortem-2026-11'",
      sql,
    );
    const response = await lake.rest('GET',
      '/v1/namespaces/ops/tables/incidents');
    before.etag = response.headers.get('etag');
    assert.ok(before.etag);
    lake.assertNoServerErrors();
    await lake.server.close();

    const database = new DatabaseSync(paths.database, { readOnly: true });
    const { cached } = database.prepare(
      'SELECT COUNT(*) AS cached FROM ' +
        'iceberg_catalog_snapshot_validation_cache',
    ).get();
    database.close();
    assert.ok(cached > 0, 'no snapshot validations were persisted');
  });

  await t.test('restart on the same database and warehouse', async () => {
    // Registered on the outer test so this pod outlives the subtest.
    lake = await startLakehouse(t, paths);
    catalog = await lake.connect();

    // The first load after a restart trusts the persisted validations: it
    // checks file versions but does not read manifest contents again.
    fileSystem.clear();
    const cold = await lake.rest('GET', '/v1/namespaces/ops/tables/incidents');
    assert.equal(cold.status, 200);
    assert.equal(fileSystem.get('readFile.avro') ?? 0, 0,
      JSON.stringify([...fileSystem]));
    assert.ok((fileSystem.get('lstat.avro') ?? 0) > 0);
    assert.equal(cold.headers.get('etag'), before.etag);

    const cached = await lake.rest('GET',
      '/v1/namespaces/ops/tables/incidents', undefined,
      { headers: { 'if-none-match': before.etag } });
    assert.equal(cached.status, 304);
  });

  await t.test('find every namespace, table, snapshot, ref, and view', async () => {
    assert.deepEqual(
      (await catalog.listNamespaces()).map((namespace) =>
        namespace.join('.')).sort(),
      ['finance', 'ops'],
    );
    assert.deepEqual(await catalog.listNamespaces(['ops']),
      [['ops', 'archive']]);
    assert.deepEqual(await catalog.loadNamespace(['ops']), before.namespace);
    assert.deepEqual(
      (await catalog.listTables(['ops'])).map(({ name }) => name).sort(),
      ['incidents', 'pages'],
    );
    assert.deepEqual(await tableState(catalog, incidents), before.incidents);
    assert.deepEqual(await tableState(catalog, pages), before.pages);
    assert.deepEqual(Object.keys(before.incidents.refs).sort(),
      ['main', 'postmortem-2026-11', 'triage']);
    assert.deepEqual((await catalog.loadView(view)).metadata, before.view);
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
    assert.deepEqual(await lake.rows(
      "SELECT COUNT(*), SUM(minutes_to_ack) FROM incidents VERSION AS OF " +
        "'postmortem-2026-11'",
      sql,
    ), before.tagged);
  });

  await t.test('re-read manifests only after one changes on disk', async () => {
    const [[manifest]] = await lake.rows(
      'SELECT path FROM incidents.manifests LIMIT 1', sql);
    const path = fileURLToPath(manifest);
    // Same bytes, new modification time: the cached version no longer
    // matches, so the server validates the manifests again.
    await new Promise((resolve) => setTimeout(resolve, 20));
    await writeFile(path, await readFile(path));
    fileSystem.clear();
    const response = await lake.rest('GET',
      '/v1/namespaces/ops/tables/incidents');
    assert.equal(response.status, 200);
    assert.ok((fileSystem.get('readFile.avro') ?? 0) > 0);
  });

  await t.test('fail cleanly on a data file overwritten with garbage', async () => {
    const [[dataUri]] = await lake.rows(
      'SELECT file_path FROM incidents.files ORDER BY file_path LIMIT 1',
      sql,
    );
    const path = fileURLToPath(dataUri);
    const original = await readFile(path);
    await writeFile(path, Buffer.alloc(original.length, 0x41));
    const failure = await sqlStatus(incidentReport);
    assertCleanFailure(failure.status, failure.body, 'garbage data');
    assert.ok(failure.status >= 500);
    await assertOtherTablesServe();
    assert.ok(lake.takeServerErrors().length > 0);

    await writeFile(path, original);
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
  });

  await t.test('fail cleanly on a deleted data file', async () => {
    const [[dataUri]] = await lake.rows(
      'SELECT file_path FROM incidents.files ORDER BY file_path DESC ' +
        'LIMIT 1',
      sql,
    );
    const path = fileURLToPath(dataUri);
    const original = await readFile(path);
    await rm(path);
    const failure = await sqlStatus(incidentReport);
    assertCleanFailure(failure.status, failure.body, 'deleted data');
    await assertOtherTablesServe();
    lake.takeServerErrors();

    await writeFile(path, original);
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
  });

  await t.test('fail cleanly on a corrupted manifest', async () => {
    const manifests = await lake.rows(
      'SELECT path FROM incidents.manifests', sql);
    const path = fileURLToPath(manifests[0][0]);
    const original = await readFile(path);
    // A torn write: the file keeps its length but its second half is zeros.
    const corrupted = Buffer.from(original);
    corrupted.fill(0, Math.floor(original.length / 2));
    await writeFile(path, corrupted);
    const load = await lake.rest('GET', '/v1/namespaces/ops/tables/incidents');
    assertCleanFailure(load.status, load.body, 'manifest load');
    const query = await sqlStatus(incidentReport);
    assertCleanFailure(query.status, query.body, 'manifest query');
    await assertOtherTablesServe();
    lake.takeServerErrors();

    await writeFile(path, original);
    const healed = await lake.rest('GET',
      '/v1/namespaces/ops/tables/incidents');
    assert.equal(healed.status, 200);
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
  });

  await t.test('fail cleanly on a truncated metadata file', async () => {
    const path = fileURLToPath(before.incidents.metadataLocation);
    const original = await readFile(path);
    await writeFile(path, original.subarray(0, 97));
    const load = await lake.rest('GET', '/v1/namespaces/ops/tables/incidents');
    assertCleanFailure(load.status, load.body, 'metadata load');
    const query = await sqlStatus(incidentReport);
    assertCleanFailure(query.status, query.body, 'metadata query');
    await assertOtherTablesServe();
    lake.takeServerErrors();

    await writeFile(path, original);
    assert.deepEqual(await tableState(catalog, incidents), before.incidents);
  });

  await t.test('report corrupt stored metadata as a server error', async () => {
    const path = fileURLToPath(before.incidents.metadataLocation);
    const original = await readFile(path);
    await writeFile(path, '{"format-version": 2, "table-uuid": ');
    try {
      const load = await lake.rest('GET',
        '/v1/namespaces/ops/tables/incidents');
      assert.ok(load.status >= 500, JSON.stringify(load.body));
    } finally {
      await writeFile(path, original);
      lake.takeServerErrors();
    }
  });

  const repointIncidents = (metadataLocation) => {
    const database = new DatabaseSync(paths.database);
    try {
      database.prepare(
        'UPDATE iceberg_tables SET metadata_location = ? WHERE ' +
          "table_namespace = 'ops' AND table_name = 'incidents'",
      ).run(metadataLocation);
    } finally {
      database.close();
    }
  };

  await t.test('refuse a catalog pointer into another namespace', async () => {
    const { metadataLocation } = await catalog.loadTableMetadata(ledger);
    repointIncidents(metadataLocation);
    try {
      const load = await lake.rest('GET',
        '/v1/namespaces/ops/tables/incidents');
      assertCleanFailure(load.status, load.body, 'cross-namespace pointer');
      const query = await sqlStatus(incidentReport);
      assertCleanFailure(query.status, query.body, 'cross-namespace query');
      await assertOtherTablesServe();
    } finally {
      repointIncidents(before.incidents.metadataLocation);
      lake.takeServerErrors();
    }
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
  });

  await t.test('refuse a catalog pointer to a sibling table', async () => {
    repointIncidents(before.pages.metadataLocation);
    try {
      const load = await lake.rest('GET',
        '/v1/namespaces/ops/tables/incidents');
      assert.ok(load.status >= 400,
        `served table ${load.body?.metadata?.['table-uuid']} as incidents`);
    } finally {
      repointIncidents(before.incidents.metadataLocation);
      lake.takeServerErrors();
    }
  });

  await t.test('serve normally after every repair', async () => {
    assert.deepEqual(await tableState(catalog, incidents), before.incidents);
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
    await assertOtherTablesServe();
    lake.assertNoServerErrors();
    await lake.server.close();
  });

  const streamDuringShutdown = async (t3, shutdownTimeoutMs) => {
    const pod = await startLakehouse(t3, {
      ...paths,
      shutdownTimeoutMs,
      limits: { sql: { query: { maxResultRows: 100_000 } } },
    });
    const response = await pod.sqlRequest(
      'SELECT a.page_id * 1000 + b.page_id AS pair, a.responder ' +
        'FROM pages a CROSS JOIN pages b CROSS JOIN ' +
        '(SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT 3) c',
      { ...sql, accept: 'application/x-ndjson' },
    );
    assert.equal(response.status, 200);
    let closing;
    let refused;
    let shutdownStartedAt;
    const { frames, failure } = await readStream(response, {
      onFirstChunk: async () => {
        shutdownStartedAt = Date.now();
        closing = pod.server.close();
        try {
          const late = await fetch(`${pod.base}/v1/config`, {
            headers: { authorization: `Bearer ${engineerToken}` },
          });
          refused = late.status === 503;
        } catch {
          refused = true;
        }
      },
    });
    await closing;
    return {
      frames,
      failure,
      refused,
      shutdownMs: Date.now() - shutdownStartedAt,
      errors: pod.takeServerErrors(),
    };
  };

  await t.test('drain a streaming dashboard query during a rolling deploy', async (t3) => {
    const { frames, failure, refused } =
      await streamDuringShutdown(t3, 20_000);
    assert.equal(failure, undefined);
    assert.equal(refused, true, 'accepted a request while draining');
    assert.equal(frames[0].type, 'columns');
    assert.deepEqual(frames.at(-1), { type: 'complete', rowCount: 19_200 });
  });

  await t.test('honor a short shutdown timeout for an in-flight stream', async (t4) => {
    const { frames, failure, refused, shutdownMs } =
      await streamDuringShutdown(t4, 4_000);
    assert.ok(
      shutdownMs < 4_500,
      `shutdown took ${shutdownMs}ms for a 4,000ms deadline`,
    );
    assert.equal(refused, true, 'accepted a request while draining');
    assert.equal(frames[0].type, 'columns');
    if (failure) {
      assert.ok(failure instanceof TypeError, String(failure));
      assert.notEqual(frames.at(-1)?.type, 'complete');
    } else {
      assert.deepEqual(frames.at(-1), { type: 'complete', rowCount: 19_200 });
    }
  });
});
