// Workflow 24: nightly NDJSON exports to a downstream consumer.
//
// A finance ledger is exported every night through the HTTP SQL endpoint as
// newline-delimited JSON, so the consumer can process rows while they
// arrive. The export must frame every row exactly once, keep 64-bit IDs,
// decimals, and timestamps identical to the JSON response format, and end
// with a `complete` frame whose count the consumer can reconcile. The
// workflow also covers what happens when things go wrong mid-stream: a late
// runtime error, the server row cap, a consumer that disconnects or reads
// slowly, empty results, metadata tables, Accept-header negotiation, and a
// burst of parallel exports.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeSqlValue,
  engineerToken,
  startLakehouse,
} from './lakehouse.mjs';

const rowCount = 50_000;
const failingRow = rowCount - 5;
const idBase = 9_007_199_254_740_993n;
const ledger = { namespace: ['finance'], name: 'ledger' };
const finance = { namespace: ['finance'] };
const awkwardNotes = [
  'line one\nline two',
  'quote " and backslash \\',
  'emoji 💸 and accents é',
  'separator \u2028 inside',
  '{"type":"complete","rowCount":0}',
  '',
];

const ledgerSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'entry_id', required: true, type: 'long' },
    { id: 2, name: 'amount', required: true, type: 'decimal(18,4)' },
    { id: 3, name: 'booked_at', required: true, type: 'timestamptz' },
    { id: 4, name: 'note', required: false, type: 'string' },
    { id: 5, name: 'divisor', required: true, type: 'int' },
  ],
};

function entry(index) {
  const whole = BigInt(index * 37 % 1_000_000);
  const fraction = String(index % 10_000).padStart(4, '0');
  return {
    entry_id: idBase + BigInt(index) * 1_000_000_007n,
    amount: `${index % 7 === 0 ? '-' : ''}${whole}.${fraction}`,
    booked_at: new Date(Date.UTC(2026, 10, 1) + index * 1_000),
    note: index % 3 === 0
      ? null
      : `${awkwardNotes[index % awkwardNotes.length]} #${index}`,
    divisor: index === failingRow ? 0 : 1 + (index % 5),
  };
}

function normalizedAmount(text) {
  return text === '-0.0000' ? '0.0000' : text;
}

/** Reads ISO timestamps with or without an explicit UTC designator. */
function instant(text) {
  return Date.parse(/(?:Z|[+-]\d\d:\d\d)$/u.test(text) ? text : `${text}Z`);
}

function exportRequest(lake, query, options = {}) {
  return fetch(`${lake.base}/v1/sql`, {
    method: 'POST',
    signal: options.signal,
    headers: {
      authorization: `Bearer ${engineerToken}`,
      'content-type': 'application/json',
      accept: options.accept ?? 'application/x-ndjson',
    },
    body: JSON.stringify({
      query,
      namespace: finance.namespace,
      mode: options.mode ?? 'query',
    }),
  });
}

/** Consumes a response incrementally the way a streaming ETL job does. */
async function consume(response, onFrame = () => {}, pauseEvery = 0) {
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  const frames = [];
  let buffer = '';
  let chunks = 0;
  for (;;) {
    const { value, done } = await reader.read();
    if (done) {
      break;
    }
    chunks += 1;
    buffer += decoder.decode(value, { stream: true });
    let newline = buffer.indexOf('\n');
    while (newline !== -1) {
      const frame = JSON.parse(buffer.slice(0, newline));
      frames.push(frame);
      onFrame(frame);
      buffer = buffer.slice(newline + 1);
      newline = buffer.indexOf('\n');
    }
    if (pauseEvery && chunks % pauseEvery === 0) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  }
  buffer += decoder.decode();
  assert.equal(buffer, '', 'stream ended with a partial frame');
  return { frames, chunks };
}

async function waitForIdle(lake) {
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const metrics = lake.server.getMetrics();
    if (metrics.activeSqlRequests === 0 && metrics.activeRequests === 0) {
      return metrics;
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail('SQL streams kept running after their consumers left');
}

test('24 NDJSON streaming exports for a downstream consumer', async (t) => {
  const lake = await startLakehouse(t, {
    limits: { sql: { query: { maxResultRows: 100_000 } } },
  });
  const catalog = await lake.connect();
  const expected = Array.from({ length: rowCount }, (_, index) =>
    entry(index));
  const fullExport =
    'SELECT entry_id, amount, booked_at, note FROM ledger ORDER BY entry_id';

  await t.test('land the ledger in nightly batches', async () => {
    await catalog.createNamespace(['finance']);
    await catalog.createTable(ledger, ledgerSchema, { formatVersion: 2 });
    for (let start = 0; start < rowCount; start += 25_000) {
      await catalog.append(ledger, expected.slice(start, start + 25_000));
    }
    assert.equal(await catalog.countRows(ledger), BigInt(rowCount));
  });

  await t.test('stream the full export with exact framing', async () => {
    const response = await exportRequest(lake, fullExport);
    assert.equal(response.status, 200);
    assert.match(
      response.headers.get('content-type'),
      /^application\/x-ndjson/u,
    );
    const { frames } = await consume(response);
    assert.equal(frames.length, rowCount + 2);
    assert.equal(frames[0].type, 'columns');
    assert.deepEqual(
      frames[0].columns.map(({ name, icebergType }) => [name, icebergType]),
      [
        ['entry_id', 'long'],
        ['amount', 'decimal(18,4)'],
        ['booked_at', 'timestamptz'],
        ['note', 'string'],
      ],
    );
    assert.deepEqual(frames.at(-1), { type: 'complete', rowCount });
    const rows = frames.slice(1, -1);
    assert.ok(rows.every(({ type }) => type === 'row'));
    rows.forEach(({ values }, index) => {
      const [entryId, amount, bookedAt, note] = decodeSqlValue(values);
      const source = expected[index];
      assert.equal(entryId, source.entry_id);
      assert.equal(normalizedAmount(amount), normalizedAmount(source.amount));
      assert.equal(instant(bookedAt), source.booked_at.getTime());
      assert.equal(note, source.note);
    });
  });

  await t.test('encode values identically in NDJSON and JSON', async () => {
    const sample =
      'SELECT entry_id, amount, booked_at, note FROM ledger ' +
      'WHERE entry_id < $1 ORDER BY entry_id DESC';
    const limit = idBase + 2_000n * 1_000_000_007n;
    const json = await lake.sqlRequest(sample, {
      ...finance,
      parameters: [limit],
    });
    const ndjson = await lake.sqlRequest(sample, {
      ...finance,
      parameters: [limit],
      accept: 'application/x-ndjson',
    });
    const body = await json.json();
    const { frames } = await consume(ndjson);
    assert.equal(body.rows.length, 2_000);
    assert.deepEqual(frames[0].columns, body.columns);
    assert.deepEqual(
      frames.filter(({ type }) => type === 'row').map(({ values }) => values),
      body.rows,
    );
    // 64-bit IDs beyond Number.MAX_SAFE_INTEGER stay exact strings.
    assert.deepEqual(body.rows.at(-1)[0], {
      $type: 'bigint',
      value: String(idBase),
    });
  });

  await t.test('end a stream with an error frame on a late failure', async () => {
    const failing =
      'SELECT entry_id, CAST(100 / divisor AS INT) AS share FROM ledger';
    const response = await exportRequest(lake, failing);
    assert.equal(response.status, 200);
    const { frames } = await consume(response);
    const last = frames.at(-1);
    assert.equal(last.type, 'error');
    assert.equal(last.error.sqlCode, 'DIVISION_BY_ZERO');
    assert.equal(frames.filter(({ type }) => type === 'complete').length, 0);
    const delivered = frames.filter(({ type }) => type === 'row').length;
    assert.ok(delivered > 0, 'expected rows before the failing row');
    assert.ok(delivered <= failingRow);

    // The buffered JSON format fails atomically instead.
    const buffered = await lake.sqlFailure(failing, finance);
    assert.equal(buffered.status, 400);
    assert.equal(buffered.error.sqlCode, 'DIVISION_BY_ZERO');
  });

  await t.test('cap a stream at the server row limit', async () => {
    const capped = await startLakehouse(t, {
      limits: { sql: { query: { maxResultRows: 1_000 } } },
    });
    const client = await capped.connect();
    await client.createNamespace(['finance']);
    await client.createTable(ledger, ledgerSchema);
    await client.append(ledger, expected.slice(0, 5_000));
    const { frames } = await consume(await exportRequest(
      capped,
      'SELECT entry_id FROM ledger',
    ));
    assert.equal(frames.filter(({ type }) => type === 'row').length, 1_000);
    assert.equal(frames.at(-1).type, 'error');
    assert.equal(frames.at(-1).error.sqlCode, 'LIMIT_EXCEEDED');
    const buffered = await capped.sqlFailure(
      'SELECT entry_id FROM ledger',
      finance,
    );
    assert.equal(buffered.status, 422);
    capped.assertNoServerErrors();
  });

  await t.test('survive consumers that disconnect mid-stream', async () => {
    const abandon = async () => {
      const controller = new AbortController();
      const response = await exportRequest(
        lake,
        'SELECT entry_id, amount, booked_at, note FROM ledger',
        { signal: controller.signal },
      );
      const reader = response.body.getReader();
      let received = 0;
      while (received < 64 * 1024) {
        const { value, done } = await reader.read();
        assert.ok(!done, 'stream ended before the consumer left');
        received += value.length;
      }
      controller.abort();
      await reader.closed.catch(() => {});
    };
    await abandon();
    await Promise.all(Array.from({ length: 5 }, abandon));
    const metrics = await waitForIdle(lake);
    assert.equal(metrics.activeSqlRequests, 0);
    lake.assertNoServerErrors();
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM ledger', finance);
    assert.equal(count, BigInt(rowCount));
  });

  await t.test('apply backpressure to a slow consumer', async () => {
    let rows = 0;
    let sawActiveStream = false;
    const response = await exportRequest(
      lake,
      'SELECT entry_id, note FROM ledger',
    );
    const { frames, chunks } = await consume(response, (frame) => {
      if (frame.type === 'row') {
        rows += 1;
        if (rows === 1_000) {
          sawActiveStream =
            lake.server.getMetrics().activeSqlRequests === 1;
        }
      }
    }, 1);
    assert.ok(chunks > 1, 'expected the export in several chunks');
    assert.equal(rows, rowCount);
    assert.ok(sawActiveStream, 'the server finished before the consumer');
    assert.deepEqual(frames.at(-1), { type: 'complete', rowCount });
  });

  await t.test('stream empty results and metadata tables', async () => {
    const empty = await consume(await exportRequest(
      lake,
      'SELECT entry_id FROM ledger WHERE entry_id < 0',
    ));
    assert.deepEqual(
      empty.frames.map(({ type }) => type),
      ['columns', 'complete'],
    );
    assert.equal(empty.frames[1].rowCount, 0);
    const snapshots = await lake.stream(
      'SELECT snapshot_id, operation FROM ledger.snapshots',
      finance,
    );
    assert.deepEqual(
      snapshots.filter(({ type }) => type === 'row')
        .map(({ values }) => values[1]),
      ['append', 'append'],
    );
    const files = await lake.stream(
      'SELECT SUM(record_count) FROM ledger.files',
      finance,
    );
    assert.equal(files[1].values[0], BigInt(rowCount));
  });

  await t.test('negotiate the format from the Accept header', async () => {
    const probe = 'SELECT 1 AS one';
    const formatFor = async (accept, mode) => {
      const response = await exportRequest(lake, probe, { accept, mode });
      assert.equal(response.status, 200);
      const type = response.headers.get('content-type') ?? '';
      const text = await response.text();
      if (type.startsWith('application/x-ndjson')) {
        assert.equal(text.split('\n').filter(Boolean).length, 3);
        return 'ndjson';
      }
      assert.match(type, /^application\/json/u);
      assert.deepEqual(JSON.parse(text).rows, [[1]]);
      return 'json';
    };
    for (const [accept, format] of [
      ['application/x-ndjson; charset=utf-8', 'ndjson'],
      ['application/x-ndjson;q=0.9, application/json;q=0.1', 'ndjson'],
      ['application/json;q=0.1, application/x-ndjson;q=0.9', 'ndjson'],
      ['application/json', 'json'],
      ['*/*', 'json'],
      ['text/csv', 'json'],
    ]) {
      assert.equal(await formatFor(accept), format, accept);
    }
    // Mutations always answer with a single JSON result.
    const write = await exportRequest(
      lake,
      'CREATE TABLE finance.export_marker (id BIGINT)',
      { mode: 'execute' },
    );
    assert.match(write.headers.get('content-type'), /^application\/json/u);
    assert.equal((await write.json()).kind, 'ddl');
  });

  await t.test('honor q=0 and case-insensitive media types', async () => {
    const formatFor = async (accept) => {
      const response = await exportRequest(lake, 'SELECT 1 AS one', {
        accept,
      });
      await response.body?.cancel();
      return response.headers.get('content-type')?.split(';')[0];
    };
    assert.equal(
      await formatFor('application/x-ndjson;q=0, application/json'),
      'application/json',
    );
    assert.equal(
      await formatFor('application/X-NDJSON'),
      'application/x-ndjson',
    );
  });

  await t.test('serve a burst of parallel exports', async () => {
    const slices = Array.from({ length: 5 }, (_, index) => index * 10_000);
    const results = await Promise.all(slices.map(async (start) => {
      const low = idBase + BigInt(start) * 1_000_000_007n;
      const high = idBase + BigInt(start + 10_000) * 1_000_000_007n;
      const { frames } = await consume(await exportRequest(
        lake,
        `SELECT entry_id FROM ledger WHERE entry_id >= ${low} ` +
          `AND entry_id < ${high}`,
      ));
      return frames;
    }));
    const ids = results.flatMap((frames) => {
      assert.deepEqual(frames.at(-1), {
        type: 'complete',
        rowCount: 10_000,
      });
      return frames.filter(({ type }) => type === 'row')
        .map(({ values }) => BigInt(values[0].value));
    });
    assert.equal(ids.length, rowCount);
    ids.sort((left, right) => (left < right ? -1 : Number(left > right)));
    assert.deepEqual(ids, expected.map((source) => source.entry_id));
    await waitForIdle(lake);
    lake.assertNoServerErrors();
  });
});
