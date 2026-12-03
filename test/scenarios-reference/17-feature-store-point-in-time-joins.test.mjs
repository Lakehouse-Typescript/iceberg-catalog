// Reference port of test/scenarios/17-feature-store-point-in-time-joins.
// test.mjs on Apache Polaris + Apache Spark + Iceberg Java.
//
// What differs from the TypeScript-trio scenario: SQL runs on Spark SQL
// (ANSI mode) through the reference shim, which returns timestamps as UTC
// wall-clock text without a `Z` (`sparkMicros()`), reports no row counts
// (a CTAS is checked through the snapshot's `added-records`), and needs
// namespace-qualified metadata tables. Spark answers the correlated as-of
// subquery the catalog refuses with 501, so the port checks that answer.
// `rewrite_data_files` takes `options => map('rewrite-all', 'true')`.
// Iceberg Java's vectorized reader rejects the RLE boolean pages that
// iceberg-typescript writes for `labels.churned`, so the scenario reads
// with vectorization off and a separate subtest records the gap. Each
// report is replayed right away in an in-process iceberg-sql session over
// Polaris; differences are collected and checked in the last subtest.
//
// Scenario 17: an ML feature store with point-in-time correct joins.
//
// A churn model trains on labels joined to the latest feature vector that
// existed at or before each label's timestamp. Anything later is leakage
// from the future. Timestamps carry microseconds, two feature rows can
// share one microsecond (the later ingestion wins), some labels come
// before any feature or for unknown entities, and some feature rows have a
// NULL column that a naive per-column IGNORE NULLS fill quietly replaces
// with an older value.
//
// Training set v1 is materialized with CTAS from tagged versions. Late
// backfills, late labels, compaction, and snapshot expiration then land,
// and v1 must still be reproducible bit for bit from the tags. Finally an
// online-serving branch is compared to offline main for training/serving
// skew. Every answer comes from an in-memory oracle.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  normalizeSqlRows,
  referenceSkip,
  seededRandom,
  sqlTimestamp,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const windowStart = BigInt(Date.UTC(2024, 2, 1)) * 1000n;
const dayMicros = 86_400_000_000n;
const featureEntities = 29;
const bands = ['low', 'mid', 'high'];

const featureSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'entity_id', required: true, type: 'long' },
    { id: 2, name: 'event_ts', required: true, type: 'timestamptz' },
    { id: 3, name: 'ingest_seq', required: true, type: 'long' },
    { id: 4, name: 'spend_30d', required: false, type: 'decimal(14,4)' },
    { id: 5, name: 'txn_count_7d', required: true, type: 'int' },
    { id: 6, name: 'risk_band', required: false, type: 'string' },
  ],
};

const labelSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'label_id', required: true, type: 'long' },
    { id: 2, name: 'entity_id', required: true, type: 'long' },
    { id: 3, name: 'label_ts', required: true, type: 'timestamptz' },
    { id: 4, name: 'churned', required: true, type: 'boolean' },
  ],
};

function spend(units) {
  const text = String(units).padStart(5, '0');
  return `${text.slice(0, -4)}.${text.slice(-4)}`;
}

function isoMicros(value) {
  const base = new Date(Number(value / 1000n)).toISOString().slice(0, 19);
  const fraction = String(value % 1_000_000n).padStart(6, '0')
    .replace(/0+$/u, '');
  return `${base}${fraction ? `.${fraction}` : ''}Z`;
}

/** The shim's timestamp text: UTC wall clock without the `Z`. */
const sparkMicros = (value) => isoMicros(value).slice(0, -1);

// Most reports use the row-based reader; a dedicated subtest also verifies
// the default vectorized reader against TypeScript-written Boolean pages.
const rowReader = { 'spark.sql.iceberg.vectorization.enabled': 'false' };

class FeatureStore {
  constructor() {
    this.random = seededRandom(17_2024);
    this.nextSeq = 1n;
    this.nextLabel = 1n;
    this.features = [];
    this.labels = [];
  }

  feature(entity, eventTs, overrides = {}) {
    const row = {
      entity_id: BigInt(entity),
      event_ts: eventTs,
      ingest_seq: this.nextSeq,
      spend_30d: this.random.chance(0.05)
        ? null
        : spend(this.random.integer(0, 5_000_000)),
      txn_count_7d: this.random.integer(0, 50),
      risk_band: this.random.chance(0.15) ? null : this.random.pick(bands),
      ...overrides,
    };
    this.nextSeq += 1n;
    this.features.push(row);
    return row;
  }

  label(entity, labelTs) {
    const row = {
      label_id: this.nextLabel,
      entity_id: BigInt(entity),
      label_ts: labelTs,
      churned: this.random.chance(0.3),
    };
    this.nextLabel += 1n;
    this.labels.push(row);
    return row;
  }

  randomInstant(days = 10) {
    return windowStart +
      BigInt(this.random.integer(0, days * 86_400 - 1)) * 1_000_000n +
      BigInt(this.random.integer(0, 999_999));
  }

  entityRows(entity) {
    return this.features
      .filter((row) => row.entity_id === BigInt(entity))
      .sort((left, right) => Number(left.event_ts - right.event_ts) ||
        Number(left.ingest_seq - right.ingest_seq));
  }
}

function buildHistory() {
  const store = new FeatureStore();
  for (let entity = 1; entity <= featureEntities; entity += 1) {
    const count = store.random.integer(6, 14);
    for (let index = 0; index < count; index += 1) {
      store.feature(entity, store.randomInstant());
    }
  }
  for (let index = 0; index < 240; index += 1) {
    store.label(store.random.integer(1, 31), store.randomInstant());
  }
  const edges = {};
  // A label at exactly a feature's microsecond sees it; one microsecond
  // earlier it does not.
  const pinned = store.entityRows(1)[3];
  edges.exact = store.label(1, pinned.event_ts);
  edges.justBefore = store.label(1, pinned.event_ts - 1n);
  edges.pinned = pinned;
  // Two rows at the same microsecond: the later ingestion wins.
  const tied = store.entityRows(2)[2];
  edges.tieWinner = store.feature(2, tied.event_ts, { txn_count_7d: 999 });
  edges.tie = store.label(2, tied.event_ts);
  // Before the first feature, for an entity without features, unknown.
  edges.beforeFirst = store.label(4, store.entityRows(4)[0].event_ts - 1n);
  edges.featureless = store.label(30, windowStart + 5n * dayMicros);
  edges.unknown = store.label(31, windowStart + 5n * dayMicros);
  // The latest feature row has a NULL band but an older row does not.
  const [older, latest] = store.entityRows(5).slice(-2);
  older.risk_band = 'high';
  latest.risk_band = null;
  edges.nullBand = store.label(5, latest.event_ts + 10n);
  return { store, edges };
}

/** The point-in-time join: the latest feature row at or before a label. */
function pointInTime(features, labels) {
  return [...labels]
    .sort((left, right) => Number(left.label_id - right.label_id))
    .map((label) => {
      let best = null;
      for (const row of features) {
        if (row.entity_id !== label.entity_id ||
          row.event_ts > label.label_ts) {
          continue;
        }
        if (!best || row.event_ts > best.event_ts ||
          (row.event_ts === best.event_ts &&
            row.ingest_seq > best.ingest_seq)) {
          best = row;
        }
      }
      return [label.label_id, label.entity_id, best?.ingest_seq ?? null,
        best?.spend_30d ?? null, best?.txn_count_7d ?? null,
        best?.risk_band ?? null, label.churned];
    });
}

/** What a per-column LAST_VALUE(...) IGNORE NULLS fill returns. */
function naiveBands(features, labels) {
  return pointInTime(features, labels).map(([labelId, entity, seq]) => {
    const label = labels.find((row) => row.label_id === labelId);
    const band = features
      .filter((row) => row.entity_id === entity &&
        row.event_ts <= label.label_ts && row.risk_band !== null)
      .sort((left, right) => Number(left.event_ts - right.event_ts) ||
        Number(left.ingest_seq - right.ingest_seq))
      .at(-1)?.risk_band ?? null;
    return [labelId, seq === null ? null : band];
  });
}

function checksum(rows) {
  let xor = 0n;
  let labelSum = 0n;
  let spendUnits = 0n;
  let txns = 0n;
  for (const [labelId, , seq, spendText, txnCount] of rows) {
    labelSum += labelId;
    xor ^= labelId * 1_000_003n + (seq ?? 0n);
    spendUnits += spendText === null
      ? 0n
      : BigInt(spendText.replace('.', ''));
    txns += BigInt(txnCount ?? 0);
  }
  const text = String(spendUnits).padStart(5, '0');
  return [
    BigInt(rows.length),
    labelSum,
    BigInt(rows.filter((row) => row[2] !== null).length),
    rows.some((row) => row[3] !== null)
      ? `${text.slice(0, -4)}.${text.slice(-4)}`
      : null,
    txns,
    BigInt(rows.filter((row) => row[5] !== null).length),
    xor,
    BigInt(rows.filter((row) => row[6]).length),
  ];
}

const versionClause = (tag) => tag ? `VERSION AS OF '${tag}'` : '';

const rowNumberJoin = (tag) => `
  WITH candidates AS (
    SELECT l.label_id, l.entity_id, f.ingest_seq, f.spend_30d,
           f.txn_count_7d, f.risk_band, l.churned,
           ROW_NUMBER() OVER (
             PARTITION BY l.label_id
             ORDER BY f.event_ts DESC, f.ingest_seq DESC) AS pick
    FROM labels ${versionClause(tag)} AS l
    LEFT JOIN features ${versionClause(tag)} AS f
      ON f.entity_id = l.entity_id AND f.event_ts <= l.label_ts
  )
  SELECT label_id, entity_id, ingest_seq, spend_30d, txn_count_7d,
         risk_band, churned
  FROM candidates
  WHERE pick = 1`;

const maxByJoin = `
  WITH picked AS (
    SELECT l.label_id, l.entity_id, l.churned,
           MAX_BY(f.ingest_seq,
             CAST(unix_micros(f.event_ts) AS DECIMAL(38,0)) * 1000000 +
             f.ingest_seq) AS ingest_seq
    FROM labels l
    LEFT JOIN features f
      ON f.entity_id = l.entity_id AND f.event_ts <= l.label_ts
    GROUP BY l.label_id, l.entity_id, l.churned
  )
  SELECT p.label_id, p.entity_id, p.ingest_seq, f.spend_30d,
         f.txn_count_7d, f.risk_band, p.churned
  FROM picked p
  LEFT JOIN features f ON f.ingest_seq = p.ingest_seq
  ORDER BY p.label_id`;

const timeline = `
  timeline AS (
    SELECT entity_id, event_ts AS ts, 0 AS kind, ingest_seq AS seq,
           ingest_seq AS feature_row, risk_band,
           CAST(NULL AS BIGINT) AS label_id
    FROM features
    UNION ALL
    SELECT entity_id, label_ts, 1, CAST(0 AS BIGINT), CAST(NULL AS BIGINT),
           CAST(NULL AS STRING), label_id
    FROM labels
  )`;

const unionJoin = `
  WITH ${timeline}, carried AS (
    SELECT label_id, entity_id,
           LAST_VALUE(feature_row) IGNORE NULLS OVER (
             PARTITION BY entity_id ORDER BY ts, kind, seq
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ingest_seq
    FROM timeline
  )
  SELECT c.label_id, c.entity_id, c.ingest_seq, f.spend_30d,
         f.txn_count_7d, f.risk_band, l.churned
  FROM carried c
  JOIN labels l ON l.label_id = c.label_id
  LEFT JOIN features f ON f.ingest_seq = c.ingest_seq
  WHERE c.label_id IS NOT NULL
  ORDER BY c.label_id`;

const naiveFillQuery = `
  WITH ${timeline}, filled AS (
    SELECT label_id,
           LAST_VALUE(risk_band) IGNORE NULLS OVER w AS risk_band,
           LAST_VALUE(feature_row) IGNORE NULLS OVER w AS feature_row
    FROM timeline t
    WINDOW w AS (PARTITION BY entity_id ORDER BY ts, kind, seq
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
  )
  SELECT label_id, CASE WHEN feature_row IS NULL THEN NULL
                        ELSE risk_band END
  FROM filled WHERE label_id IS NOT NULL ORDER BY label_id`;

const checksumQuery = (relation) => `
  SELECT COUNT(*), SUM(label_id), COUNT(ingest_seq), SUM(spend_30d),
         SUM(COALESCE(txn_count_7d, 0)), COUNT(risk_band),
         BIT_XOR(label_id * 1000003 + COALESCE(ingest_seq, 0)),
         COUNT_IF(churned)
  FROM (${relation}) r`;

const columns = 'label_id, entity_id, ingest_seq, spend_30d, ' +
  'txn_count_7d, risk_band, churned';

test('17 feature store point-in-time joins: as-of joins, leakage, reproducible training sets, serving skew', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const { store, edges } = buildHistory();
  const featuresId = { namespace: ['ml'], name: 'features' };
  const labelsId = { namespace: ['ml'], name: 'labels' };
  const sql = { namespace: ['ml'], sparkConf: rowReader };
  const ddl = { ...sql, mode: 'execute' };
  let crossChecks = 0;
  const differences = [];
  // Every report is replayed in an in-process session right away, because
  // later steps keep changing the tables; differences are checked last.
  const report = async (query, parameters = []) => {
    const rows = await lake.rows(query, { ...sql, parameters });
    try {
      const local = await lake.clientSql(catalog, ['ml'])
        .query(query, { parameters });
      assert.deepEqual(normalizeSqlRows(local.rows), rows);
    } catch (error) {
      differences.push(`${query.trim().slice(0, 60)}: ${error.message
        .split('\n')[0]}`);
    }
    crossChecks += 1;
    return rows;
  };
  let v1Features;
  let v1Labels;
  let v1Expected;

  await t.test('load labels and out-of-order feature vectors with microsecond ties', async () => {
    await catalog.createNamespace(['ml'], { owner: 'ml-platform' });
    await catalog.createTable(featuresId, featureSchema, {
      formatVersion: 2,
    });
    await catalog.createTable(labelsId, labelSchema, { formatVersion: 2 });
    // Arrival order is not event order: odd entities land first.
    const odd = store.features.filter((row) => row.entity_id % 2n === 1n);
    const even = store.features.filter((row) => row.entity_id % 2n === 0n);
    await catalog.append(featuresId, even.reverse());
    await catalog.append(featuresId, odd);
    await catalog.append(labelsId, store.labels);
    const precise = await lake.rows(
      'SELECT event_ts, unix_micros(event_ts) FROM features ' +
        'WHERE ingest_seq = $1',
      { ...sql, parameters: [edges.tieWinner.ingest_seq] },
    );
    assert.deepEqual(precise, [[sparkMicros(edges.tieWinner.event_ts),
      edges.tieWinner.event_ts]]);
    const [[ties]] = await lake.rows(
      'SELECT COUNT(*) FROM (SELECT entity_id, event_ts FROM features ' +
        'GROUP BY entity_id, event_ts HAVING COUNT(*) > 1) x',
      sql,
    );
    assert.ok(ties >= 1n);
  });

  await t.test('join each label to the latest feature row at or before it', async () => {
    const rows = await report(`${rowNumberJoin()} ORDER BY label_id`);
    const expected = pointInTime(store.features, store.labels);
    assert.deepEqual(rows, expected);
    const byLabel = new Map(rows.map((row) => [row[0], row]));
    assert.equal(byLabel.get(edges.exact.label_id)[2],
      edges.pinned.ingest_seq);
    assert.notEqual(byLabel.get(edges.justBefore.label_id)[2],
      edges.pinned.ingest_seq);
    assert.equal(byLabel.get(edges.tie.label_id)[2],
      edges.tieWinner.ingest_seq);
    assert.equal(byLabel.get(edges.tie.label_id)[4], 999);
    for (const label of [edges.beforeFirst, edges.featureless,
      edges.unknown]) {
      assert.deepEqual(byLabel.get(label.label_id).slice(2, 6),
        [null, null, null, null]);
    }
  });

  await t.test('agree across MAX_BY, a carried row key, and ROW_NUMBER', async () => {
    const expected = pointInTime(store.features, store.labels);
    assert.deepEqual(await report(maxByJoin), expected);
    assert.deepEqual(await report(unionJoin), expected);
  });

  await t.test('catch the per-column IGNORE NULLS fill borrowing an older value', async () => {
    const naive = await report(naiveFillQuery);
    assert.deepEqual(naive, naiveBands(store.features, store.labels));
    const correct = new Map(pointInTime(store.features, store.labels)
      .map((row) => [row[0], row[5]]));
    const borrowed = naive.filter(([labelId, band]) =>
      band !== correct.get(labelId));
    assert.ok(borrowed.length >= 1);
    assert.ok(borrowed.some(([labelId, band]) =>
      labelId === edges.nullBand.label_id && band === 'high'));
    assert.equal(correct.get(edges.nullBand.label_id), null);
  });

  await t.test('prove that no label sees a feature from its future', async () => {
    const [[leaks]] = await lake.rows(`
      SELECT COUNT(*) FROM (${rowNumberJoin()}) p
      JOIN features f ON f.ingest_seq = p.ingest_seq
      JOIN labels l ON l.label_id = p.label_id
      WHERE f.event_ts > l.label_ts`, sql);
    assert.equal(leaks, 0n);
    // Joining the latest vector per entity regardless of time leaks.
    const [[naiveLeaks]] = await lake.rows(`
      WITH latest AS (
        SELECT entity_id, MAX(event_ts) AS event_ts FROM features
        GROUP BY entity_id
      )
      SELECT COUNT(*) FROM labels l
      JOIN latest f ON f.entity_id = l.entity_id
      WHERE f.event_ts > l.label_ts`, sql);
    const latest = new Map();
    for (const row of store.features) {
      const current = latest.get(row.entity_id);
      if (current === undefined || row.event_ts > current) {
        latest.set(row.entity_id, row.event_ts);
      }
    }
    const expectedLeaks = store.labels.filter((label) =>
      latest.has(label.entity_id) &&
      latest.get(label.entity_id) > label.label_ts).length;
    assert.equal(naiveLeaks, BigInt(expectedLeaks));
    assert.ok(expectedLeaks > 100);
  });

  await t.test('answer the correlated as-of subquery the catalog refuses with 501', async () => {
    // Spark decorrelates the non-equality predicate, so the catalog's clean
    // 501 has no counterpart here; the port checks Spark's answer instead.
    const rows = await lake.rows(`
      SELECT l.label_id,
             (SELECT MAX(f.event_ts) FROM features f
              WHERE f.entity_id = l.entity_id
                AND f.event_ts <= l.label_ts) AS as_of
      FROM labels l ORDER BY l.label_id`, sql);
    assert.deepEqual(rows, [...store.labels]
      .sort((left, right) => Number(left.label_id - right.label_id))
      .map((label) => {
        const times = store.features
          .filter((row) => row.entity_id === label.entity_id &&
            row.event_ts <= label.label_ts)
          .map((row) => row.event_ts);
        const latest = times.reduce((max, value) =>
          max === null || value > max ? value : max, null);
        return [label.label_id, latest === null ? null : sparkMicros(latest)];
      }));
    lake.assertNoServerErrors();
  });

  await t.test('materialize training set v1 from tagged versions', async () => {
    await lake.execute('ALTER TABLE features CREATE TAG `train-v1`', ddl);
    await lake.execute('ALTER TABLE labels CREATE TAG `train-v1`', ddl);
    await lake.execute(
      `CREATE TABLE training_v1 AS ${rowNumberJoin('train-v1')}`, ddl);
    v1Features = [...store.features];
    v1Labels = [...store.labels];
    v1Expected = pointInTime(v1Features, v1Labels);
    // Spark reports no row count; the CTAS snapshot records it.
    const [[written]] = await lake.rows(
      "SELECT summary['added-records'] FROM ml.training_v1.snapshots", sql);
    assert.equal(BigInt(written), BigInt(v1Expected.length));
    assert.deepEqual(
      await report(`SELECT ${columns} FROM training_v1 ORDER BY label_id`),
      v1Expected,
    );
    assert.deepEqual(
      await report(checksumQuery(`SELECT * FROM training_v1`)),
      [checksum(v1Expected)],
    );
  });

  await t.test('backfill late features and labels and watch the live set drift', async () => {
    const late = [];
    for (const entity of [6, 7, 9, 10]) {
      late.push(store.feature(entity, store.randomInstant(8)));
    }
    // A late row at an existing microsecond outranks the original.
    const original = store.entityRows(7)[1];
    late.push(store.feature(7, original.event_ts, { txn_count_7d: 777 }));
    // A late row one microsecond after a label does not reach it.
    const watched = store.labels.find((label) => label.entity_id === 8n);
    late.push(store.feature(8, watched.label_ts + 1n));
    await catalog.append(featuresId, late);
    for (let index = 0; index < 20; index += 1) {
      store.label(store.random.integer(1, 30), store.randomInstant());
    }
    await catalog.append(labelsId, store.labels.slice(v1Labels.length));

    const live = await report(`${rowNumberJoin()} ORDER BY label_id`);
    const expectedLive = pointInTime(store.features, store.labels);
    assert.deepEqual(live, expectedLive);
    const drifted = expectedLive
      .slice(0, v1Expected.length)
      .filter((row, index) => row[2] !== v1Expected[index][2])
      .map(([labelId]) => labelId);
    assert.ok(drifted.length > 0);
    const watchedRow = expectedLive.find(([labelId]) =>
      labelId === watched.label_id);
    const watchedV1 = v1Expected.find(([labelId]) =>
      labelId === watched.label_id);
    assert.deepEqual(watchedRow, watchedV1);
    const [[changed]] = await lake.rows(`
      SELECT COUNT(*) FROM training_v1 v
      JOIN (${rowNumberJoin()}) p ON p.label_id = v.label_id
      WHERE NOT (p.ingest_seq <=> v.ingest_seq)`, sql);
    assert.equal(changed, BigInt(drifted.length));
  });

  const assertReproducible = async () => {
    const replayed = rowNumberJoin('train-v1');
    for (const [left, right] of [
      [replayed, `SELECT ${columns} FROM training_v1`],
      [`SELECT ${columns} FROM training_v1`, replayed],
    ]) {
      const [[extra]] = await lake.rows(
        `SELECT COUNT(*) FROM (SELECT * FROM (${left}) a ` +
          `EXCEPT SELECT * FROM (${right}) b) x`, sql);
      assert.equal(extra, 0n);
    }
    assert.deepEqual(await lake.rows(checksumQuery(replayed), sql),
      [checksum(v1Expected)]);
  };

  await t.test('reproduce training set v1 exactly from the tags', async () => {
    await assertReproducible();
    assert.deepEqual(await report(checksumQuery(rowNumberJoin('train-v1'))),
      [checksum(v1Expected)]);
  });

  await t.test('reproduce v1 after compaction and snapshot expiration', async () => {
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'ml.features', " +
        "options => map('rewrite-all', 'true'))",
      ddl,
    );
    const [[files]] = await lake.rows(
      'SELECT COUNT(*) FROM ml.features.files', sql);
    assert.equal(files, 1n);
    await assertReproducible();
    const before = await lake.rows(
      'SELECT snapshot_id FROM ml.features.snapshots', sql);
    await lake.execute(
      'CALL system.expire_snapshots(table => $1, older_than => $2, ' +
        'retain_last => 1)',
      {
        ...ddl,
        parameters: ['ml.features',
          sqlTimestamp(new Date(Date.now() + 1_000).toISOString())],
      },
    );
    const after = await lake.rows(
      'SELECT snapshot_id FROM ml.features.snapshots', sql);
    const [[tagged]] = await lake.rows(
      "SELECT snapshot_id FROM ml.features.refs WHERE name = 'train-v1'",
      sql);
    assert.ok(after.length < before.length);
    assert.ok(after.some(([id]) => id === tagged));
    await assertReproducible();
  });

  await t.test('compare an online serving branch with offline main for skew', async () => {
    await lake.execute('ALTER TABLE features CREATE BRANCH `online`', ddl);
    const day = windowStart + 11n * dayMicros;
    const dayText = isoMicros(day);
    const random = seededRandom(11);
    const offline = [];
    const online = [];
    const expected = [];
    for (let entity = 1; entity <= 22; entity += 1) {
      const eventTs = day + BigInt(random.integer(0, 3_599_999_999));
      const units = random.integer(10_000, 9_000_000);
      const base = {
        entity_id: BigInt(entity),
        event_ts: eventTs,
        spend_30d: entity === 12 ? null : spend(units),
        txn_count_7d: random.integer(0, 50),
        risk_band: random.pick(bands),
      };
      const servedUnits = entity % 5 === 0
        ? Math.round(units / 100) * 100
        : units;
      const served = {
        ...base,
        spend_30d: entity === 12 ? null : spend(servedUnits),
        txn_count_7d: entity === 7 || entity === 14
          ? base.txn_count_7d + 1
          : base.txn_count_7d,
        risk_band: entity === 9 ? null : base.risk_band,
      };
      let status;
      if (entity === 3 || entity === 16 || entity === 18) {
        status = 'missing_online';
      } else if (entity > 20) {
        status = 'missing_offline';
      } else if (served.txn_count_7d !== base.txn_count_7d ||
        served.risk_band !== base.risk_band) {
        status = 'mismatch';
      } else if (servedUnits !== units && entity !== 12) {
        status = 'within_tolerance';
      } else {
        status = 'match';
      }
      expected.push([BigInt(entity), status]);
      if (status !== 'missing_offline') {
        offline.push(store.feature(entity, eventTs, base));
      }
      if (status !== 'missing_online') {
        online.push({ ...served, ingest_seq: 1_000_000n + BigInt(entity) });
      }
    }
    await catalog.append(featuresId, offline);
    await catalog.append(featuresId, online, { branch: 'online' });
    const rows = await report(`
      WITH offline AS (
        SELECT * FROM features WHERE event_ts >= TIMESTAMP '${dayText}'
      ), served AS (
        SELECT * FROM features VERSION AS OF 'online' AS o
        WHERE event_ts >= TIMESTAMP '${dayText}'
      )
      SELECT COALESCE(f.entity_id, o.entity_id) AS entity_id,
             CASE WHEN o.entity_id IS NULL THEN 'missing_online'
                  WHEN f.entity_id IS NULL THEN 'missing_offline'
                  WHEN f.txn_count_7d <> o.txn_count_7d
                    OR f.risk_band IS DISTINCT FROM o.risk_band
                    OR (f.spend_30d IS NULL) <> (o.spend_30d IS NULL)
                    OR ABS(f.spend_30d - o.spend_30d) > 0.005
                    THEN 'mismatch'
                  WHEN f.spend_30d IS DISTINCT FROM o.spend_30d
                    THEN 'within_tolerance'
                  ELSE 'match' END AS status
      FROM offline f
      FULL OUTER JOIN served o
        ON f.entity_id = o.entity_id AND f.event_ts = o.event_ts
      ORDER BY 1`);
    assert.deepEqual(rows, expected);
    const statuses = new Set(rows.map(([, status]) => status));
    assert.deepEqual([...statuses].sort(), ['match', 'mismatch',
      'missing_offline', 'missing_online', 'within_tolerance']);
    // The branch leaves main's history untouched.
    const [[mainCount]] = await lake.rows(
      'SELECT COUNT(*) FROM features', sql);
    assert.equal(mainCount, BigInt(store.features.length));
  });

  await t.test('read TypeScript-written booleans with vectorized Spark',
    async () => {
      const [[churned]] = await lake.rows(
        'SELECT COUNT_IF(churned) FROM labels', { namespace: ['ml'] });
      assert.equal(churned,
        BigInt(store.labels.filter((label) => label.churned).length));
    });

  await t.test('match every report in an in-process SQL session', () => {
    assert.ok(crossChecks >= 9);
    assert.deepEqual(differences, []);
    lake.assertNoServerErrors();
  });
});
