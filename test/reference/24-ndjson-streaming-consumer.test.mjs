// Reference workflow 24: nightly NDJSON exports on Spark + Polaris.
//
// The same export scenario as test/workflows/24, run against Spark SQL with
// the Iceberg Java runtime and Apache Polaris. A finance ledger written by
// the TypeScript client is exported as newline-delimited JSON. The export
// must frame every row exactly once, keep 64-bit IDs, decimals, and
// timestamps identical to the JSON format, end with a `complete` frame whose
// count the consumer can reconcile, report a late runtime error, and serve a
// burst of parallel exports.
//
// Spark has no HTTP endpoint of its own; the reference shim collects each
// result and then writes NDJSON frames. Checks that need true streaming
// (rows before a late error, disconnects, backpressure) or that only test
// the shim's Accept-header parsing are HARNESS skips.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeSqlValue,
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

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

/** Parses an NDJSON body into frames, refusing a trailing partial frame. */
async function consume(response) {
  const text = await response.text();
  assert.ok(text === '' || text.endsWith('\n'), 'partial final frame');
  return text.split('\n').filter(Boolean).map((line) => JSON.parse(line));
}

test('24 reference: NDJSON exports for a downstream consumer', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const expected = Array.from({ length: rowCount }, (_, index) =>
    entry(index));
  const exportRequest = (query, options = {}) => lake.sqlRequest(query, {
    ...finance,
    accept: 'application/x-ndjson',
    ...options,
  });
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

  await t.test('export the full ledger with exact framing', async () => {
    const response = await exportRequest(fullExport);
    assert.equal(response.status, 200);
    assert.match(
      response.headers.get('content-type'),
      /^application\/x-ndjson/u,
    );
    const frames = await consume(response);
    assert.equal(frames.length, rowCount + 2);
    assert.equal(frames[0].type, 'columns');
    // Spark reports SQL types; timestamptz is Spark's TIMESTAMP (LTZ).
    assert.deepEqual(
      frames[0].columns.map(({ name, type }) => [name, type]),
      [
        ['entry_id', 'bigint'],
        ['amount', 'decimal(18,4)'],
        ['booked_at', 'timestamp'],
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
    const ndjson = await exportRequest(sample, { parameters: [limit] });
    const body = await json.json();
    const frames = await consume(ndjson);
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

  await t.test('fail the export on a late runtime error', async () => {
    const failing =
      'SELECT entry_id, CAST(100 / divisor AS INT) AS share FROM ledger';
    const frames = await consume(await exportRequest(failing));
    const last = frames.at(-1);
    assert.equal(last.type, 'error');
    assert.equal(last.error.code, 'DIVIDE_BY_ZERO');
    assert.equal(frames.filter(({ type }) => type === 'complete').length, 0);
    // The buffered JSON format fails atomically.
    const buffered = await lake.sqlFailure(failing, finance);
    assert.equal(buffered.status, 422);
    assert.equal(buffered.error.code, 'DIVIDE_BY_ZERO');
  });

  await t.test('deliver rows before the late error frame', {
    skip: 'HARNESS: the shim collects the whole result before writing ' +
      'NDJSON, so a late failure yields only an error frame',
  }, () => {});

  await t.test('cap a stream at the server row limit', {
    skip: 'UNSUPPORTED Spark: no per-query result-row limit',
  }, () => {});

  await t.test('survive consumers that disconnect mid-stream', {
    skip: 'HARNESS: the shim buffers results; disconnects are not streamed',
  }, () => {});

  await t.test('apply backpressure to a slow consumer', {
    skip: 'HARNESS: the shim buffers results; there is no backpressure',
  }, () => {});

  await t.test('stream empty results and metadata tables', async () => {
    const empty = await consume(await exportRequest(
      'SELECT entry_id FROM ledger WHERE entry_id < 0'));
    assert.deepEqual(empty.map(({ type }) => type), ['columns', 'complete']);
    assert.equal(empty[1].rowCount, 0);
    const snapshots = await lake.stream(
      'SELECT snapshot_id, operation FROM finance.ledger.snapshots',
      finance,
    );
    assert.deepEqual(
      snapshots.filter(({ type }) => type === 'row')
        .map(({ values }) => values[1]),
      ['append', 'append'],
    );
    const files = await lake.stream(
      'SELECT SUM(record_count) FROM finance.ledger.files',
      finance,
    );
    assert.equal(files[1].values[0], BigInt(rowCount));
  });

  await t.test('negotiate the format from the Accept header', {
    skip: 'HARNESS: Accept negotiation would test the shim, not Spark',
  }, () => {});

  await t.test('serve a burst of parallel exports', async () => {
    const slices = Array.from({ length: 5 }, (_, index) => index * 10_000);
    const results = await Promise.all(slices.map(async (start) => {
      const low = idBase + BigInt(start) * 1_000_000_007n;
      const high = idBase + BigInt(start + 10_000) * 1_000_000_007n;
      return await consume(await exportRequest(
        `SELECT entry_id FROM ledger WHERE entry_id >= ${low} ` +
          `AND entry_id < ${high}`,
      ));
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
    lake.assertNoServerErrors();
  });
});
