// Reference workflow 30: durability and storage tampering on Apache Spark +
// Iceberg Java + Apache Polaris.
//
// Same incident-analytics pipeline as test/workflows/30. The shared
// reference stack runs Polaris with in-memory persistence and cannot be
// restarted by a test, so the pod-restart, catalog-pointer, and graceful
// drain steps are skipped; a fresh client and Spark session stand in for
// the cold start. The storage incidents run for real: a data file
// overwritten with garbage, a deleted data file, a torn manifest, and a
// truncated or invalid metadata file. Each must fail cleanly (never return
// wrong answers), must not affect other tables, and must heal once the
// bytes are restored. The local warehouse keeps Hadoop `.crc` sidecars,
// which would catch byte damage first; the tamper steps remove them so the
// Parquet, Avro, and JSON readers face the damage as on object storage.
import assert from 'node:assert/strict';
import { readFile, rm, writeFile } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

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

// GROUP BY keeps Spark from answering the aggregates from file statistics,
// so the report really reads every data file.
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

/** Hadoop writes `file:/x` URIs; Polaris and Node use `file:///x`. */
const localPath = (uri) =>
  fileURLToPath(uri.replace(/^file:\/(?!\/)/u, 'file:///'));

/**
 * Replaces a file's bytes and drops its Hadoop checksum sidecar, returning
 * a function that restores both.
 */
async function tamper(path, damage) {
  const sidecar = join(dirname(path), `.${basename(path)}.crc`);
  const original = await readFile(path);
  const checksum = await readFile(sidecar).catch(() => undefined);
  await rm(sidecar, { force: true });
  await damage(path, original);
  return async () => {
    await writeFile(path, original);
    if (checksum) {
      await writeFile(sidecar, checksum);
    }
  };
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

test('30 reference: durability and tamper recovery on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  let catalog = await lake.connect();
  const incidents = { namespace: ['ops'], name: 'incidents' };
  const pages = { namespace: ['ops'], name: 'pages' };
  const view = { namespace: ['ops'], name: 'open_incidents' };
  const sql = { namespace: ['ops'] };
  const before = {};

  const assertCleanFailure = (status, label) => {
    // Spark and Polaris error bodies name the storage path of the damaged
    // file; tables already expose their locations, so this is not checked.
    assert.ok(status >= 400, `${label}: ${status}`);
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

  await t.test('run the incident pipeline', async () => {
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
      'amount DECIMAL(12,2)) USING iceberg', sql);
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
    before.open = await lake.rows(
      'SELECT COUNT(*) FROM open_incidents', sql);
    const response = await lake.rest('GET',
      '/v1/namespaces/ops/tables/incidents');
    before.etag = response.headers.get('etag');
    assert.ok(before.etag);
    lake.assertNoServerErrors();
  });

  await t.test('restart on the same catalog database and warehouse', {
    skip: 'HARNESS: the shared reference stack runs Polaris with ' +
      'in-memory persistence and cannot be restarted by one workflow',
  }, () => {});

  await t.test('find everything again from a fresh client and session', async () => {
    catalog = await lake.connect();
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
    const cached = await lake.rest('GET',
      '/v1/namespaces/ops/tables/incidents', undefined,
      { headers: { 'if-none-match': before.etag } });
    assert.equal(cached.status, 304);
  });

  await t.test('re-read manifests only after one changes on disk', {
    skip: 'UNSUPPORTED Polaris: the catalog never reads manifests, so it ' +
      'keeps no snapshot validation cache to invalidate',
  }, () => {});

  await t.test('fail cleanly on a data file overwritten with garbage', async () => {
    const [[dataUri]] = await lake.rows(
      'SELECT file_path FROM ops.incidents.files ORDER BY file_path LIMIT 1',
      sql,
    );
    const restore = await tamper(localPath(dataUri), (path, original) =>
      writeFile(path, Buffer.alloc(original.length, 0x41)));
    try {
      const failure = await sqlStatus(incidentReport);
      assertCleanFailure(failure.status, 'garbage data');
      // Polaris only serves metadata, so the table still loads.
      const load = await lake.rest('GET',
        '/v1/namespaces/ops/tables/incidents');
      assert.equal(load.status, 200);
      await assertOtherTablesServe();
    } finally {
      await restore();
      lake.takeServerErrors();
    }
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
  });

  await t.test('fail cleanly on a deleted data file', async () => {
    const [[dataUri]] = await lake.rows(
      'SELECT file_path FROM ops.incidents.files ORDER BY file_path DESC ' +
        'LIMIT 1',
      sql,
    );
    const restore = await tamper(localPath(dataUri), (path) => rm(path));
    try {
      const failure = await sqlStatus(incidentReport);
      assertCleanFailure(failure.status, 'deleted data');
      await assertOtherTablesServe();
    } finally {
      await restore();
      lake.takeServerErrors();
    }
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
  });

  await t.test('fail cleanly on a torn manifest', async () => {
    const manifests = await lake.rows(
      'SELECT path FROM ops.incidents.manifests', sql);
    const restores = [];
    try {
      // A torn write in every manifest: same length, second half zeros.
      for (const [manifest] of manifests) {
        restores.push(await tamper(localPath(manifest), (path, original) => {
          const corrupted = Buffer.from(original);
          corrupted.fill(0, Math.floor(original.length / 2));
          return writeFile(path, corrupted);
        }));
      }
      const load = await lake.rest('GET',
        '/v1/namespaces/ops/tables/incidents');
      assert.equal(load.status, 200, 'Polaris does not read manifests');
      const query = await sqlStatus(incidentReport);
      assertCleanFailure(query.status, `manifest query ${JSON.stringify(
        query.body).slice(0, 300)}`);
      await assertOtherTablesServe();
    } finally {
      for (const restore of restores) {
        await restore();
      }
      lake.takeServerErrors();
    }
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
  });

  await t.test('fail cleanly on a truncated metadata file', async () => {
    const restore = await tamper(
      localPath(before.incidents.metadataLocation),
      (path, original) => writeFile(path, original.subarray(0, 97)),
    );
    try {
      const load = await lake.rest('GET',
        '/v1/namespaces/ops/tables/incidents');
      assertCleanFailure(load.status, 'metadata load');
      const query = await sqlStatus(incidentReport);
      assertCleanFailure(query.status, 'metadata query');
      await assertOtherTablesServe();
    } finally {
      await restore();
      lake.takeServerErrors();
    }
    assert.deepEqual(await tableState(catalog, incidents), before.incidents);
  });

  await t.test('report corrupt stored metadata as a server error', async () => {
    const restore = await tamper(
      localPath(before.incidents.metadataLocation),
      (path) => writeFile(path, '{"format-version": 2, "table-uuid": '),
    );
    try {
      const load = await lake.rest('GET',
        '/v1/namespaces/ops/tables/incidents');
      // Polaris answers 503 ServiceUnavailable for unreadable metadata.
      assert.ok(load.status >= 500, JSON.stringify(load.body));
    } finally {
      await restore();
      lake.takeServerErrors();
    }
  });

  await t.test('refuse catalog pointers edited behind the catalog', {
    skip: 'HARNESS: Polaris runs with in-memory persistence here, so its ' +
      'stored metadata pointer cannot be edited from outside the process',
  }, () => {});

  await t.test('serve normally after every repair', async () => {
    assert.deepEqual(await tableState(catalog, incidents), before.incidents);
    assert.deepEqual(await lake.rows(incidentReport, sql), before.report);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*) FROM open_incidents', sql), before.open);
    await assertOtherTablesServe();
    lake.assertNoServerErrors();
  });

  await t.test('drain a streaming dashboard query during a rolling deploy', {
    skip: 'HARNESS: the shim buffers NDJSON and the shared Spark driver and ' +
      'Polaris server cannot be shut down by one workflow',
  }, () => {});

  await t.test('honor a short shutdown timeout for an in-flight stream', {
    skip: 'HARNESS: the shared reference stack cannot be shut down by one ' +
      'workflow',
  }, () => {});
});
