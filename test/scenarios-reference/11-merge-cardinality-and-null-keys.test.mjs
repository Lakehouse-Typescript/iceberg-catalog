// Reference port of test/scenarios/11-merge-cardinality-and-null-keys on
// Apache Polaris + Apache Spark 4 + Iceberg Java (through the Spark shim).
//
// What differs from the TypeScript-trio scenario:
// - Metadata tables are qualified (`crm.<table>.snapshots`): Spark reads a
//   two-part name as namespace.table, not table.metadata-table.
// - Refusals carry Spark error conditions (MERGE_CARDINALITY_VIOLATION,
//   NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION) instead of INVALID_ARGUMENT.
// - The partitions metadata table has a `partition` struct and no
//   total_record_count column.
// - ORACLE FIX: the original model refuses every repeated non-null source
//   key. SQL (and Spark, Delta, PostgreSQL) raise a cardinality violation
//   only when one target row matches several source rows in a MERGE with
//   WHEN MATCHED clauses; repeated keys that match nothing are each
//   inserted. The model below follows that rule, the unmatched repeat is
//   applied (then removed so the story continues unchanged), and the
//   empty-target step checks that an empty and a non-empty target obey the
//   same rule.
// - ORACLE FIX: keys are compared by SQL value, so DECIMAL 17.50 matches
//   no BIGINT (an unmatched no-op, not an error) and DOUBLE 17.0E0 equals
//   17. Spark's implicit STRING-to-BIGINT comparison is a documented ANSI
//   coercion and is split into its own skipped step.
// - Added step: a repeated key that matches a target row in a MERGE with no
//   WHEN MATCHED clause must leave the row alone (scratch tables).
// Original description follows.
//
// Scenario 11: dbt-style upserts gone wrong.
//
// A customer dimension is maintained by an incremental dbt model that
// MERGEs a staging extract into the target every hour. Upstream is messy:
// the extract sometimes repeats a key, carries rows whose key is NULL,
// spells the same e-mail address with different case or a trailing space,
// and ships keys as DECIMAL or INT instead of BIGINT. The same story runs
// against four physical layouts of the target (format v2 and v3, each with
// copy-on-write and merge-on-read row-level writes). After every MERGE the
// tables must agree with an oracle written in plain JavaScript that applies
// SQL MERGE semantics: a target row matching several source rows fails the
// statement without a snapshot, a NULL key never matches, the first WHEN
// clause whose condition is TRUE wins, and a MERGE that changes nothing
// commits nothing.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  money,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
  units,
} from './reference-lakehouse.mjs';

const sql = { namespace: ['crm'] };
const layouts = [
  { name: 'dim_v2_cow', formatVersion: 2, mode: 'copy-on-write' },
  { name: 'dim_v2_mor', formatVersion: 2, mode: 'merge-on-read' },
  { name: 'dim_v3_cow', formatVersion: 3, mode: 'copy-on-write' },
  { name: 'dim_v3_mor', formatVersion: 3, mode: 'merge-on-read' },
];
const regions = ['amer', 'apac', 'emea'];
const columns = 'customer_id, email, tier, region, balance';
const cardinality = 'MERGE_CARDINALITY_VIOLATION';
const noOpCommitBug = 'BUG Iceberg Java: iceberg-spark row-level writes ' +
  '(SparkWrite copy-on-write, SparkPositionDeltaWrite merge-on-read) ' +
  'commit an empty "overwrite" snapshot when a MERGE matches or inserts ' +
  'nothing, even into a table that has no snapshot yet';

function createStatement(name, formatVersion, mode) {
  return `CREATE TABLE ${name} (customer_id BIGINT, email STRING, ` +
    'tier STRING, region STRING, balance DECIMAL(12,2)) USING iceberg ' +
    `PARTITIONED BY (region) TBLPROPERTIES ('format-version' = ` +
    `'${formatVersion}', 'write.merge.mode' = '${mode}', ` +
    `'write.update.mode' = '${mode}', 'write.delete.mode' = '${mode}')`;
}

function quote(value) {
  return value === null ? 'NULL' : `'${value.replaceAll("'", "''")}'`;
}

function idLiteral(id) {
  return id === null ? 'CAST(NULL AS BIGINT)' : `${id}L`;
}

/** A row literal for a VALUES source with columns matching the target. */
function rowLiteral({ id, email, tier, region, balance }) {
  return `(${idLiteral(id)}, ${quote(email)}, ${quote(tier)}, ` +
    `${quote(region)}, CAST(${money(balance)} AS DECIMAL(12,2)))`;
}

function valuesSource(rows) {
  return `(SELECT * FROM VALUES ${rows.map(rowLiteral).join(', ')} ` +
    `AS s(${columns}))`;
}

/** Canonical, order-independent rendering of a set of rows. */
function canonical(rows) {
  return rows
    .map(({ id, email, tier, region, balance }) => JSON.stringify([
      id === null ? null : String(id), email, tier, region, String(balance),
    ]))
    .sort();
}

/**
 * Applies SQL MERGE semantics to a copy of `target`. Keys are compared with
 * SQL equality, so NULL never matches. A target row that matches more than
 * one source row is a cardinality violation when the MERGE has WHEN
 * MATCHED clauses; without them the row is simply not acted on. Source rows
 * that match nothing each go to NOT MATCHED, repeated keys included. Each
 * clause is `{ when, apply }`; `when` returns true, false, or null.
 */
function mergeModel(target, source, keyOf, clauses) {
  const keyed = new Map();
  for (const row of source) {
    const key = keyOf.source(row);
    if (key !== null) {
      keyed.set(key, [...(keyed.get(key) ?? []), row]);
    }
  }
  const matchedSources = new Set();
  const next = [];
  const choose = (choices, ...args) =>
    choices.find(({ when }) => !when || when(...args) === true);
  for (const row of target) {
    const key = keyOf.target(row);
    const matches = key === null ? [] : keyed.get(key) ?? [];
    if (matches.length > 1 && (clauses.matched ?? []).length > 0) {
      throw new Error(`target key ${key} matches ${matches.length} rows`);
    }
    if (matches.length > 0) {
      for (const match of matches) {
        matchedSources.add(match);
      }
      const clause = choose(clauses.matched ?? [], row, matches[0]);
      if (!clause) {
        next.push(row);
      } else if (clause.apply !== 'delete') {
        next.push({ ...row, ...clause.apply(row, matches[0]) });
      }
      continue;
    }
    const clause = choose(clauses.bySource ?? [], row);
    if (!clause) {
      next.push(row);
    } else if (clause.apply !== 'delete') {
      next.push({ ...row, ...clause.apply(row) });
    }
  }
  for (const row of source) {
    if (matchedSources.has(row)) {
      continue;
    }
    const clause = choose(clauses.notMatched ?? [], row);
    if (clause) {
      next.push(clause.apply(row));
    }
  }
  return next;
}

const byId = {
  source: ({ id }) => id,
  target: ({ id }) => id,
};

test('11 reference: merge cardinality, NULL keys, and clause order across four layouts', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(1101);
  const models = new Map();
  let seed;
  let seedSnapshots;

  const meta = (name, table) => `crm.${name}.${table}`;

  const snapshotIds = async (name) => (await lake.rows(
    `SELECT snapshot_id FROM ${meta(name, 'snapshots')} ` +
      'ORDER BY committed_at',
    sql,
  )).flat();

  const operations = async (name) => (await lake.rows(
    `SELECT operation FROM ${meta(name, 'snapshots')} ORDER BY committed_at`,
    sql,
  )).flat();

  const currentSnapshot = async (name) => (await catalog.loadTableMetadata({
    namespace: sql.namespace,
    name,
  })).metadata['current-snapshot-id'];

  const readRows = async (name, version) => (await lake.rows(
    `SELECT ${columns} FROM ${name}` +
      (version === undefined ? '' : ' VERSION AS OF $1'),
    { ...sql, parameters: version === undefined ? [] : [version] },
  )).map(([id, email, tier, region, balance]) =>
    ({ id, email, tier, region, balance: units(balance) }));

  const dataFilePaths = async (name) => (await lake.rows(
    `SELECT file_path FROM ${meta(name, 'files')}`, sql)).flat().sort();

  const reconcile = async (name) => {
    assert.deepEqual(canonical(await readRows(name)),
      canonical(models.get(name)), `${name} diverged from the oracle`);
  };

  // Layouts are independent tables, so each step drives them concurrently.
  const eachLayout = (work) => Promise.all(layouts.map(work));
  const forEachLayout = (work) => eachLayout(async (layout) => {
    await work(layout);
    await reconcile(layout.name);
  });

  /** Runs a MERGE that must fail and proves it left no trace. */
  const refuse = async (name, statement, status, code) => {
    const before = await snapshotIds(name);
    const files = await dataFilePaths(name);
    const failure = await lake.sqlFailure(statement,
      { ...sql, mode: 'execute' });
    assert.equal(failure.status, status, JSON.stringify(failure));
    assert.equal(failure.error.code, code);
    assert.deepEqual(await snapshotIds(name), before);
    assert.deepEqual(await dataFilePaths(name), files);
  };

  /** Runs a MERGE that must succeed and applies it to the model. */
  const merge = async (name, statement, source, clauses, keyOf = byId) => {
    await lake.execute(statement, sql);
    models.set(name, mergeModel(models.get(name), source, keyOf, clauses));
  };

  await t.test('seed four identical targets across write modes and format versions', async () => {
    await catalog.createNamespace(['crm']);
    seed = Array.from({ length: 24 }, (_, index) => ({
      id: BigInt(index + 1),
      email: `user${index + 1}@example.com`,
      tier: random.pick(['bronze', 'silver', 'gold']),
      region: regions[index % regions.length],
      balance: BigInt(random.integer(0, 90_000)),
    }));
    // A broken upstream job once loaded customers without an id.
    seed.push(
      { id: null, email: 'ghost1@example.com', tier: 'bronze',
        region: 'emea', balance: 100n },
      { id: null, email: 'ghost2@example.com', tier: 'silver',
        region: 'amer', balance: 200n },
    );
    seed.push({ id: 25n, email: 'ana@example.com', tier: 'gold',
      region: 'emea', balance: 50_000n });
    seedSnapshots = new Map();
    await eachLayout(async ({ name, formatVersion, mode }) => {
      await lake.execute(createStatement(name, formatVersion, mode), sql);
      await lake.execute(
        `INSERT INTO ${name} VALUES ${seed.map(rowLiteral).join(', ')}`,
        sql,
      );
      models.set(name, seed.map((row) => ({ ...row })));
      seedSnapshots.set(name, await currentSnapshot(name));
      await reconcile(name);
    });
  });

  await t.test('reject a target row matched by repeated source keys without committing a snapshot', async () => {
    const matchedTwice = [
      { ...seed[2], tier: 'gold', balance: 1n },
      { ...seed[2], tier: 'silver', balance: 2n },
    ];
    const unmatchedTwice = [
      { ...seed[0], id: 900n, email: 'new@example.com' },
      { ...seed[0], id: 900n, email: 'other@example.com' },
    ];
    const nullKeys = [
      { id: null, email: 'late1@example.com', tier: 'bronze',
        region: 'apac', balance: 10n },
      { id: null, email: 'late2@example.com', tier: 'bronze',
        region: 'apac', balance: 20n },
    ];
    const clauses = {
      matched: [{ apply: (_, s) => ({ tier: s.tier }) }],
      notMatched: [{ apply: (s) => ({ ...s }) }],
    };
    const statement = (name, rows) =>
      `MERGE INTO ${name} t USING ${valuesSource(rows)} s ` +
        'ON t.customer_id = s.customer_id ' +
        'WHEN MATCHED THEN UPDATE SET tier = s.tier ' +
        'WHEN NOT MATCHED THEN INSERT *';
    assert.throws(() => mergeModel(seed, matchedTwice, byId, clauses));
    await forEachLayout(async ({ name }) => {
      await refuse(name, statement(name, matchedTwice), 400, cardinality);
      // A repeated key that matches no target row is not a cardinality
      // violation: each source row is inserted.
      await merge(name, statement(name, unmatchedTwice), unmatchedTwice,
        clauses);
      await reconcile(name);
      assert.equal(models.get(name).filter(({ id }) => id === 900n).length,
        2);
      // Undo the extra customer so the rest of the story is unchanged.
      await lake.execute(`DELETE FROM ${name} WHERE customer_id = 900`, sql);
      models.set(name, models.get(name).filter(({ id }) => id !== 900n));
      // NULL is not a key value, so two NULL-keyed rows are not a repeat.
      await merge(name, statement(name, nullKeys), nullKeys, clauses);
    });
  });

  await t.test('leave a row matched by repeated keys alone when no WHEN MATCHED clause exists', {
    todo: 'BUG Spark: RewriteMergeIntoTable skips the cardinality check ' +
      'when a MERGE has no WHEN MATCHED clause, and the copy-on-write ' +
      'ReplaceData plan then copies a target row once per matching source ' +
      'row: MERGE INTO t USING (VALUES (1,x),(1,y)) s ON t.k = s.k WHEN ' +
      'NOT MATCHED BY SOURCE AND t.k = 2 THEN UPDATE ... duplicates k = 1 ' +
      '(merge-on-read is correct)',
  }, async () => {
    // Added in the port, on scratch tables: the complement of the rule
    // above. Without WHEN MATCHED clauses nothing acts on a matched row.
    const target = seed.slice(0, 3).map((row) => ({ ...row }));
    const source = [
      { ...seed[0], tier: 'gold', email: 'dup1@example.com' },
      { ...seed[0], tier: 'silver', email: 'dup2@example.com' },
    ];
    const clauses = {
      notMatched: [{ apply: (s) => ({ ...s }) }],
      bySource: [{
        when: (row) => row.id === 2n,
        apply: () => ({ tier: 'lapsed' }),
      }],
    };
    const expected = canonical(mergeModel(target, source, byId, clauses));
    const wrong = [];
    await eachLayout(async ({ name, formatVersion, mode }) => {
      const scratch = `${name}_fanout`;
      await lake.execute(createStatement(scratch, formatVersion, mode), sql);
      await lake.execute(
        `INSERT INTO ${scratch} VALUES ${target.map(rowLiteral).join(', ')}`,
        sql,
      );
      await lake.execute(
        `MERGE INTO ${scratch} t USING ${valuesSource(source)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN NOT MATCHED THEN INSERT * ' +
          'WHEN NOT MATCHED BY SOURCE AND t.customer_id = 2 ' +
          "THEN UPDATE SET tier = 'lapsed'",
        sql,
      );
      const actual = canonical(await readRows(scratch));
      if (JSON.stringify(actual) !== JSON.stringify(expected)) {
        wrong.push({ table: scratch, actual });
      }
    });
    assert.deepEqual(wrong, []);
  });

  await t.test('route NULL source keys to NOT MATCHED and NULL target keys to BY SOURCE', async () => {
    const source = [
      { id: null, email: 'ghost1@example.com', tier: 'gold',
        region: 'emea', balance: 999_999n },
      { id: 4n, email: 'user4@example.com', tier: 'gold',
        region: 'amer', balance: 4_444n },
      { id: 50n, email: 'user50@example.com', tier: 'bronze',
        region: 'apac', balance: 5_000n },
    ];
    const clauses = {
      matched: [{ apply: (_, s) => ({ balance: s.balance }) }],
      notMatched: [
        {
          when: (s) => s.id === null,
          apply: (s) => ({ ...s, tier: 'quarantine' }),
        },
        { apply: (s) => ({ ...s }) },
      ],
      bySource: [{
        when: (row) => row.id === null,
        apply: () => ({ tier: 'orphan' }),
      }],
    };
    await forEachLayout(async ({ name }) => {
      await merge(name,
        `MERGE INTO ${name} t USING ${valuesSource(source)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET balance = s.balance ' +
          'WHEN NOT MATCHED AND s.customer_id IS NULL THEN INSERT ' +
          `(${columns}) VALUES (NULL, s.email, 'quarantine', s.region, ` +
          's.balance) ' +
          'WHEN NOT MATCHED THEN INSERT * ' +
          'WHEN NOT MATCHED BY SOURCE AND t.customer_id IS NULL ' +
          "THEN UPDATE SET tier = 'orphan'",
        source, clauses);
      // The NULL-keyed source row never touched the NULL-keyed ghost.
      const ghosts = await lake.rows(
        `SELECT tier, balance FROM ${name} WHERE ` +
          "email = 'ghost1@example.com' ORDER BY tier",
        sql,
      );
      assert.deepEqual(ghosts, [['orphan', '1.00'],
        ['quarantine', '9999.99']]);
    });
  });

  await t.test('let the first WHEN MATCHED clause whose condition is TRUE win', async () => {
    const actions = [
      [5n, 'close', null],
      [6n, 'vip', null],
      [7n, 'vip', 25_00n],
      [8n, null, 1_00n],
      [9n, 'noop', null],
      [10n, null, null],
      [700n, 'close', null],
      [701n, 'vip', 10n],
    ];
    const source = actions.map(([id, op, amount]) => ({ id, op, amount }));
    const values = source.map(({ id, op, amount }) =>
      `(${idLiteral(id)}, ${quote(op)}, ` +
        (amount === null
          ? 'CAST(NULL AS DECIMAL(12,2))'
          : `CAST(${money(amount)} AS DECIMAL(12,2))`) +
        ')').join(', ');
    const statement = (name) =>
      `MERGE INTO ${name} t USING (SELECT * FROM VALUES ${values} ` +
        'AS s(customer_id, op, amount)) s ' +
        'ON t.customer_id = s.customer_id ' +
        "WHEN MATCHED AND s.op = 'close' THEN DELETE " +
        "WHEN MATCHED AND s.op = 'vip' AND t.balance >= 500 " +
        "THEN UPDATE SET tier = 'platinum' " +
        "WHEN MATCHED AND s.op = 'vip' THEN UPDATE SET tier = 'gold' " +
        'WHEN MATCHED AND s.amount IS NOT NULL ' +
        'THEN UPDATE SET balance = t.balance + s.amount ' +
        "WHEN NOT MATCHED AND s.op <> 'close' THEN INSERT " +
        `(${columns}) VALUES (s.customer_id, ` +
        "'signup@example.com', 'bronze', 'apac', COALESCE(s.amount, 0))";
    const clauses = {
      matched: [
        { when: (_, s) => s.op === null ? null : s.op === 'close',
          apply: 'delete' },
        {
          when: (row, s) => s.op === null
            ? null
            : s.op === 'vip' && row.balance >= 50_000n,
          apply: () => ({ tier: 'platinum' }),
        },
        { when: (_, s) => s.op === null ? null : s.op === 'vip',
          apply: () => ({ tier: 'gold' }) },
        {
          when: (_, s) => s.amount !== null,
          apply: (row, s) => ({ balance: row.balance + s.amount }),
        },
      ],
      notMatched: [{
        when: (s) => s.op === null ? null : s.op !== 'close',
        apply: (s) => ({
          id: s.id,
          email: 'signup@example.com',
          tier: 'bronze',
          region: 'apac',
          balance: s.amount ?? 0n,
        }),
      }],
    };
    await forEachLayout(async ({ name }) => {
      await merge(name, statement(name), source, clauses);
      // Rows 9 and 10 matched, but no clause selected them.
      assert.deepEqual(canonical((await readRows(name)).filter(({ id }) =>
        id === 9n || id === 10n)), canonical(seed.slice(8, 10)));
    });

    // An unconditional clause before a conditional one is unreachable.
    await eachLayout(async ({ name }) => {
      await refuse(name,
        `MERGE INTO ${name} t USING ${valuesSource([seed[0]])} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET tier = s.tier ' +
          "WHEN MATCHED AND s.tier = 'gold' THEN DELETE",
        400, 'NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION');
    });
  });

  await t.test('move rows across partitions with MERGE and UPDATE', async () => {
    const moves = [11n, 12n, 13n, 14n].map((id) => ({
      ...seed[Number(id) - 1],
      region: 'emea',
    }));
    await forEachLayout(async ({ name, mode }) => {
      await merge(name,
        `MERGE INTO ${name} t USING ${valuesSource(moves)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET region = s.region',
        moves,
        { matched: [{ apply: (_, s) => ({ region: s.region }) }] });
      await lake.execute(
        `UPDATE ${name} SET region = 'amer' ` +
          "WHERE region = 'apac' AND tier = 'gold'",
        sql,
      );
      for (const row of models.get(name)) {
        if (row.region === 'apac' && row.tier === 'gold') {
          row.region = 'amer';
        }
      }
      const expected = new Map(regions.map((region) => [region, 0n]));
      for (const { region } of models.get(name)) {
        expected.set(region, expected.get(region) + 1n);
      }
      // Spark's partitions table has a partition struct and no
      // total_record_count column.
      const partitions = (await lake.rows(
        'SELECT partition.region, record_count, ' +
          `position_delete_record_count FROM ${meta(name, 'partitions')}`,
        sql,
      )).sort(([left], [right]) => left.localeCompare(right));
      for (const [region, records, deleted] of partitions) {
        const live = expected.get(region) ?? 0n;
        if (mode === 'copy-on-write') {
          assert.equal(records, live, `${name} ${region}`);
          assert.equal(deleted, 0n);
        } else {
          assert.equal(records - deleted, live, `${name} ${region}`);
        }
      }
      assert.deepEqual(
        partitions.map(([region]) => region).filter((region) =>
          expected.get(region) > 0n),
        [...expected].filter(([, count]) => count > 0n)
          .map(([region]) => region),
      );
    });
  });

  await t.test('bootstrap an empty target with MERGE', {
    todo: noOpCommitBug,
  }, async () => {
    const source = [
      { id: 1n, email: 'a@example.com', tier: 'gold', region: 'amer',
        balance: 1n },
      { id: null, email: 'b@example.com', tier: 'gold', region: 'emea',
        balance: 2n },
      { id: 3n, email: 'c@example.com', tier: 'gold', region: 'apac',
        balance: 3n },
    ];
    const noOps = [];
    await eachLayout(async ({ name, formatVersion, mode }) => {
      const empty = `${name}_bootstrap`;
      await lake.execute(createStatement(empty, formatVersion, mode), sql);
      // Without a NOT MATCHED clause there is nothing to write.
      await lake.execute(
        `MERGE INTO ${empty} t USING ${valuesSource(source)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN DELETE',
        sql,
      );
      const afterNoOp = await operations(empty);
      await lake.execute(
        `MERGE INTO ${empty} t USING ${valuesSource(source)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *',
        sql,
      );
      assert.deepEqual(canonical(await readRows(empty)), canonical(source));
      const all = await operations(empty);
      assert.equal(all.at(-1), 'append');
      assert.equal(all.length, afterNoOp.length + 1);
      if (afterNoOp.length > 0) {
        noOps.push(`${empty}: ${afterNoOp.join(', ')}`);
      }
    });
    // Checked last so that the data checks above always run.
    assert.deepEqual(noOps, [], 'a MERGE that wrote nothing committed');
  });

  await t.test('apply the same key rules when the target is empty', async () => {
    // The TypeScript trio refused both sources on a non-empty target but
    // not on an empty one. SQL semantics (and Spark) accept both either
    // way: no target row matches two source rows, and DECIMAL 1.50 equals
    // no BIGINT, so both are NOT MATCHED inserts. What must hold is that
    // an empty and a non-empty target behave the same.
    const repeated = [
      { id: 7n, email: 'x@example.com', tier: 'gold', region: 'amer',
        balance: 1n },
      { id: 7n, email: 'y@example.com', tier: 'gold', region: 'amer',
        balance: 2n },
    ];
    const sources = [
      valuesSource(repeated),
      '(SELECT 1.50BD AS customer_id, ' +
        "'z@example.com' AS email, 'gold' AS tier, " +
        "'amer' AS region, CAST(1 AS DECIMAL(12,2)) AS balance)",
    ];
    const bystander = { id: 500n, email: 'keep@example.com', tier: 'gold',
      region: 'emea', balance: 5n };
    const stored = [];
    await eachLayout(async ({ name, formatVersion, mode }) => {
      const results = {};
      for (const kind of ['empty', 'seeded']) {
        const outcomes = [];
        const rows = [];
        for (const [index, source] of sources.entries()) {
          const table = `${name}_first_run_${kind}_${index}`;
          await lake.execute(createStatement(table, formatVersion, mode),
            sql);
          if (kind === 'seeded') {
            await lake.execute(
              `INSERT INTO ${table} VALUES ${rowLiteral(bystander)}`, sql);
          }
          const response = await lake.sqlRequest(
            `MERGE INTO ${table} t USING ${source} s ` +
              'ON t.customer_id = s.customer_id ' +
              'WHEN NOT MATCHED THEN INSERT *',
            { ...sql, mode: 'execute' },
          );
          await response.text();
          outcomes.push(response.status);
          rows.push(...(await readRows(table))
            .filter(({ id }) => id !== bystander.id));
        }
        results[kind] = { outcomes, rows: canonical(rows) };
      }
      assert.deepEqual(results.empty, results.seeded, name);
      assert.deepEqual(results.empty.outcomes, [200, 200], name);
      const inserted = results.empty.rows.map((row) => JSON.parse(row));
      assert.deepEqual(inserted.filter(([id]) => id === '7')
        .map(([, email]) => email).sort(), ['x@example.com', 'y@example.com']);
      const [decimalKey] = inserted.filter(([, email]) =>
        email === 'z@example.com');
      stored.push(`${name}: 1.50 stored as ${decimalKey[0]}`);
    });
    t.diagnostic(stored.join('; '));
  });

  await t.test('commit nothing when the source is empty', {
    todo: noOpCommitBug,
  }, async () => {
    const empty = `(SELECT * FROM ${valuesSource([seed[0]])} x ` +
      'WHERE customer_id < 0)';
    const noOps = [];
    await forEachLayout(async ({ name }) => {
      const before = await snapshotIds(name);
      await lake.execute(
        `MERGE INTO ${name} t USING ${empty} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *',
        sql,
      );
      // Every target row is unmatched, but this clause selects none.
      await lake.execute(
        `MERGE INTO ${name} t USING ${empty} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN NOT MATCHED BY SOURCE AND t.balance > 1000000 THEN DELETE',
        sql,
      );
      const afterNoOps = await snapshotIds(name);
      // With an empty source, NOT MATCHED BY SOURCE sees every target row.
      await merge(name,
        `MERGE INTO ${name} t USING ${empty} s ` +
          'ON t.customer_id = s.customer_id ' +
          "WHEN NOT MATCHED BY SOURCE AND t.tier = 'orphan' THEN DELETE",
        [],
        { bySource: [{ when: (row) => row.tier === 'orphan',
          apply: 'delete' }] });
      assert.equal((await snapshotIds(name)).length, afterNoOps.length + 1);
      if (afterNoOps.length !== before.length) {
        noOps.push(`${name}: ${afterNoOps.length - before.length} commits`);
      }
    });
    // Checked last so that the data checks above always run.
    assert.deepEqual(noOps, [], 'MERGEs that changed nothing committed');
  });

  await t.test('merge a table into itself from its own snapshot', async () => {
    const nullCount = async (name) => (await lake.rows(
      `SELECT COUNT(*) FROM ${name} WHERE customer_id IS NULL`, sql))[0][0];
    await forEachLayout(async ({ name }) => {
      const source = models.get(name).map((row) => ({ ...row }));
      const nulls = await nullCount(name);
      // The source is read from the pre-merge snapshot, so each balance
      // doubles exactly once, and NULL-keyed rows never match themselves.
      await merge(name,
        `MERGE INTO ${name} t USING ${name} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET balance = s.balance * 2 ' +
          'WHEN NOT MATCHED THEN INSERT *',
        source,
        {
          matched: [{ apply: (_, s) => ({ balance: s.balance * 2n }) }],
          notMatched: [{ apply: (s) => ({ ...s }) }],
        });
      assert.equal(await nullCount(name), nulls * 2n);
    });
    // Once the target holds a repeated key it can no longer be its own
    // source.
    await eachLayout(async ({ name }) => {
      await lake.execute(
        `INSERT INTO ${name} VALUES ${rowLiteral(seed[0])}`, sql);
      models.get(name).push({ ...seed[0] });
      await refuse(name,
        `MERGE INTO ${name} t USING ${name} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET balance = s.balance',
        400, cardinality);
      await reconcile(name);
    });
  });

  await t.test('match numeric keys only through exact conversions', async () => {
    const keyed = (key, balance) =>
      `(SELECT ${key} AS customer_id, ` +
        `CAST(${money(balance)} AS DECIMAL(12,2)) AS balance)`;
    const update = { matched: [{ apply: (_, s) => ({ balance: s.balance }) }] };
    await forEachLayout(async ({ name }) => {
      // 15.00 is exactly 15; an INT 16 widens exactly to BIGINT 16; the
      // DOUBLE 17.0E0 has the value 17, so SQL equality holds.
      for (const [key, id, balance] of [
        ['15.00BD', 15n, 1_500n],
        ['CAST(16 AS INT)', 16n, 1_600n],
        ['17.0E0', 17n, 1n],
      ]) {
        await merge(name,
          `MERGE INTO ${name} t USING ${keyed(key, balance)} s ` +
            'ON t.customer_id = s.customer_id ' +
            'WHEN MATCHED THEN UPDATE SET balance = s.balance',
          [{ id, balance }], update);
      }
      // 17.50 equals no BIGINT, so it matches nothing and changes nothing
      // (whether it commits an empty snapshot is the no-op step above).
      const files = await dataFilePaths(name);
      await merge(name,
        `MERGE INTO ${name} t USING ${keyed('17.50BD', 2n)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET balance = s.balance',
        [{ id: null, balance: 2n }], update);
      await reconcile(name);
      assert.deepEqual(await dataFilePaths(name), files);
      // A key beyond the BIGINT range cannot match any row, so it is
      // unmatched rather than an error.
      const huge = { id: null, email: 'huge@example.com', tier: 'bronze',
        region: 'amer', balance: 77n };
      await merge(name,
        `MERGE INTO ${name} t USING ${keyed('99999999999999999999BD', 77n)} ` +
          's ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN DELETE ' +
          `WHEN NOT MATCHED THEN INSERT (${columns}) VALUES (NULL, ` +
          "'huge@example.com', 'bronze', 'amer', s.balance)",
        [{ id: null, balance: 77n }],
        {
          matched: [{ apply: 'delete' }],
          notMatched: [{ apply: () => ({ ...huge }) }],
        });
    });
  });

  await t.test('refuse a STRING key for a BIGINT column', {
    skip: "UNSUPPORTED Spark: ANSI mode implicitly casts STRING to the " +
      "numeric side of a comparison (documented type coercion), so '17' " +
      'matches customer 17 instead of being refused; a malformed string ' +
      'fails with CAST_INVALID_INPUT (422)',
  }, () => {});

  await t.test('compare string keys byte for byte', async () => {
    const source = [
      'ana@example.com',
      'ANA@example.com',
      'ana@example.com ',
      ' ana@example.com',
      // Decomposed and precomposed forms are different keys.
      'zoë@example.com',
    ].map((email, index) => ({
      id: BigInt(800 + index),
      email,
      tier: 'silver',
      region: 'emea',
      balance: BigInt(index),
    }));
    const byEmail = {
      source: ({ email }) => email,
      target: ({ email }) => email,
    };
    await forEachLayout(async ({ name }) => {
      await lake.execute(
        `INSERT INTO ${name} VALUES (900, 'zoë@example.com', ` +
          "'gold', 'emea', 1.00)",
        sql,
      );
      models.get(name).push({ id: 900n, email: 'zoë@example.com',
        tier: 'gold', region: 'emea', balance: 100n });
      await merge(name,
        `MERGE INTO ${name} t USING ${valuesSource(source)} s ` +
          'ON t.email = s.email ' +
          "WHEN MATCHED THEN UPDATE SET tier = 'matched' " +
          'WHEN NOT MATCHED THEN INSERT *',
        source,
        {
          matched: [{ apply: () => ({ tier: 'matched' }) }],
          notMatched: [{ apply: (s) => ({ ...s }) }],
        },
        byEmail);
      assert.deepEqual(await lake.rows(
        `SELECT customer_id FROM ${name} WHERE tier = 'matched'`, sql),
      [[25n]]);
    });
  });

  await t.test('agree across all four layouts and keep each file shape', async () => {
    const contents = layouts.map(({ name }) => canonical(models.get(name)));
    for (const other of contents.slice(1)) {
      assert.deepEqual(other, contents[0]);
    }
    await eachLayout(async ({ name, formatVersion, mode }) => {
      await reconcile(name);
      const files = await lake.rows(
        'SELECT content, file_format, referenced_data_file FROM ' +
          meta(name, 'files'),
        sql,
      );
      const deletes = files.filter(([content]) => content !== 0);
      if (mode === 'copy-on-write') {
        assert.deepEqual(deletes, [], `${name} rewrote files instead`);
      } else {
        assert.ok(deletes.length > 0, `${name} wrote delete files`);
        assert.ok(deletes.every(([content, format]) => content === 1 &&
          format === (formatVersion === 2 ? 'PARQUET' : 'PUFFIN')));
      }
      if (formatVersion === 3) {
        const vectors = deletes.map(([, , referenced]) => referenced);
        assert.equal(new Set(vectors).size, vectors.length);
      }
      // History is intact: the seed snapshot still reads the seed rows.
      assert.deepEqual(
        canonical(await readRows(name, seedSnapshots.get(name))),
        canonical(seed),
      );
    });
    lake.assertNoServerErrors();
  });
});
