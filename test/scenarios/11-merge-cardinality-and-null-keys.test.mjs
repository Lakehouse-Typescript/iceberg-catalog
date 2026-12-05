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
// SQL MERGE semantics: repeated source keys fail when they match a target
// row, unmatched duplicates are inserted, NULL keys never match, the first
// WHEN clause whose condition is TRUE wins, and a no-op commits nothing.
import assert from 'node:assert/strict';
import test from 'node:test';
import { money, seededRandom, startLakehouse, units } from './lakehouse.mjs';

const sql = { namespace: ['crm'] };
const layouts = [
  { name: 'dim_v2_cow', formatVersion: 2, mode: 'copy-on-write' },
  { name: 'dim_v2_mor', formatVersion: 2, mode: 'merge-on-read' },
  { name: 'dim_v3_cow', formatVersion: 3, mode: 'copy-on-write' },
  { name: 'dim_v3_mor', formatVersion: 3, mode: 'merge-on-read' },
];
const regions = ['amer', 'apac', 'emea'];
const columns = 'customer_id, email, tier, region, balance';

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
 * SQL equality, so NULL never matches. Each clause is
 * `{ when, apply }`; `when` returns true, false, or null (unknown).
 */
function mergeModel(target, source, keyOf, clauses) {
  const keyed = new Map();
  for (const row of source) {
    const key = keyOf.source(row);
    if (key === null) {
      continue;
    }
    const matches = keyed.get(key) ?? [];
    matches.push(row);
    keyed.set(key, matches);
  }
  const matchedSources = new Set();
  const next = [];
  const choose = (choices, ...args) =>
    choices.find(({ when }) => !when || when(...args) === true);
  const matchedClauses = clauses.matched ?? [];
  const unconditionalDelete = matchedClauses.length === 1 &&
    !matchedClauses[0].when && matchedClauses[0].apply === 'delete';
  for (const row of target) {
    const key = keyOf.target(row);
    const matches = key === null ? undefined : keyed.get(key);
    if (matches?.length) {
      if (matches.length > 1 && matchedClauses.length &&
        !unconditionalDelete) {
        throw new Error(`MERGE cardinality violation for key ${key}`);
      }
      for (const match of matches) {
        matchedSources.add(match);
      }
      const match = matches[0];
      const clause = choose(matchedClauses, row, match);
      if (!clause) {
        next.push(row);
      } else if (clause.apply !== 'delete') {
        next.push({ ...row, ...clause.apply(row, match) });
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

test('11 merge cardinality, NULL keys, and clause order across four layouts', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(1101);
  const models = new Map();
  let seed;
  let seedSnapshots;

  const snapshotIds = async (name) => (await lake.rows(
    `SELECT snapshot_id FROM ${name}.snapshots ORDER BY committed_at`,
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
    const files = await lake.rows(`SELECT file_path FROM ${name}.files`, sql);
    const failure = await lake.sqlFailure(statement,
      { ...sql, mode: 'execute' });
    assert.equal(failure.status, status, JSON.stringify(failure));
    assert.equal(failure.error.sqlCode, code);
    assert.deepEqual(await snapshotIds(name), before);
    assert.deepEqual(
      await lake.rows(`SELECT file_path FROM ${name}.files`, sql), files);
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

  await t.test('reject repeated source keys only when they match a target', async () => {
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
    assert.throws(() => mergeModel(seed, matchedTwice, byId, {
      matched: [{ apply: (_, s) => ({ tier: s.tier }) }],
    }), /MERGE cardinality violation/u);
    await forEachLayout(async ({ name }) => {
      await refuse(name,
        `MERGE INTO ${name} t USING ${valuesSource(matchedTwice)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET tier = s.tier ' +
          'WHEN NOT MATCHED THEN INSERT *',
        400, 'INVALID_ARGUMENT');
      await merge(name,
        `MERGE INTO ${name} t USING ${valuesSource(unmatchedTwice)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET tier = s.tier ' +
          'WHEN NOT MATCHED THEN INSERT *',
        unmatchedTwice,
        {
          matched: [{ apply: (_, s) => ({ tier: s.tier }) }],
          notMatched: [{ apply: (s) => ({ ...s }) }],
        });
      assert.equal((await lake.rows(
        `SELECT COUNT(*) FROM ${name} WHERE customer_id = 900`, sql,
      ))[0][0], 2n);
      await lake.execute(`DELETE FROM ${name} WHERE customer_id = 900`, sql);
      models.set(name, models.get(name).filter(({ id }) => id !== 900n));
      // NULL is not a key value, so two NULL-keyed rows are not a repeat.
      await merge(name,
        `MERGE INTO ${name} t USING ${valuesSource(nullKeys)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET tier = s.tier ' +
          'WHEN NOT MATCHED THEN INSERT *',
        nullKeys,
        {
          matched: [{ apply: (_, s) => ({ tier: s.tier }) }],
          notMatched: [{ apply: (s) => ({ ...s }) }],
        });
    });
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
        400, 'INVALID_ARGUMENT');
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
      // The partitions table renders the partition tuple as JSON text.
      const partitions = (await lake.rows(
        'SELECT partition, record_count, ' +
          'position_delete_record_count, total_record_count ' +
          `FROM ${name}.partitions`,
        sql,
      )).map(([tuple, ...counts]) => [JSON.parse(tuple).region, ...counts])
        .sort(([left], [right]) => left.localeCompare(right));
      for (const [region, records, deleted, total] of partitions) {
        const live = expected.get(region) ?? 0n;
        if (mode === 'copy-on-write') {
          assert.equal(records, live, `${name} ${region}`);
          assert.equal(deleted, 0n);
        } else {
          assert.equal(records - deleted, live, `${name} ${region}`);
        }
        if (total !== null) {
          assert.equal(total, live, `${name} ${region} total`);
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

  await t.test('bootstrap an empty target with MERGE', async () => {
    const source = [
      { id: 1n, email: 'a@example.com', tier: 'gold', region: 'amer',
        balance: 1n },
      { id: null, email: 'b@example.com', tier: 'gold', region: 'emea',
        balance: 2n },
      { id: 3n, email: 'c@example.com', tier: 'gold', region: 'apac',
        balance: 3n },
    ];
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
      assert.deepEqual(await snapshotIds(empty), []);
      await lake.execute(
        `MERGE INTO ${empty} t USING ${valuesSource(source)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *',
        sql,
      );
      assert.deepEqual(canonical(await readRows(empty)), canonical(source));
      assert.deepEqual(await lake.rows(
        `SELECT operation FROM ${empty}.snapshots`, sql), [['append']]);
    });
  });

  await t.test('applies the same key rules when the target is empty', async () => {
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
          await lake.execute(createStatement(table, formatVersion, mode), sql);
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

  await t.test('commit nothing when the source is empty', async () => {
    const empty = `(SELECT * FROM ${valuesSource([seed[0]])} x ` +
      'WHERE customer_id < 0)';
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
      assert.deepEqual(await snapshotIds(name), before);
      // With an empty source, NOT MATCHED BY SOURCE sees every target row.
      await merge(name,
        `MERGE INTO ${name} t USING ${empty} s ` +
          'ON t.customer_id = s.customer_id ' +
          "WHEN NOT MATCHED BY SOURCE AND t.tier = 'orphan' THEN DELETE",
        [],
        { bySource: [{ when: (row) => row.tier === 'orphan',
          apply: 'delete' }] });
      assert.equal((await snapshotIds(name)).length, before.length + 1);
    });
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
        400, 'INVALID_ARGUMENT');
      await reconcile(name);
    });
  });

  await t.test('match numeric keys only through exact conversions', async () => {
    const keyed = (key, balance) =>
      `(SELECT ${key} AS customer_id, ` +
        `CAST(${money(balance)} AS DECIMAL(12,2)) AS balance)`;
    await forEachLayout(async ({ name }) => {
      // 15.00 is exactly 15; an INT 16 widens exactly to BIGINT 16.
      for (const [key, id, balance] of [
        ['15.00BD', 15n, 1_500n],
        ['CAST(16 AS INT)', 16n, 1_600n],
      ]) {
        await merge(name,
          `MERGE INTO ${name} t USING ${keyed(key, balance)} s ` +
            'ON t.customer_id = s.customer_id ' +
            'WHEN MATCHED THEN UPDATE SET balance = s.balance',
          [{ id, balance }],
          { matched: [{ apply: (_, s) => ({ balance: s.balance }) }] });
      }
      // DECIMAL 17.50 is not equal to BIGINT 17; without a NOT MATCHED
      // action, it is a no-op rather than a lossy key conversion.
      const beforeFractionalKey = await snapshotIds(name);
      await lake.execute(
        `MERGE INTO ${name} t USING ${keyed('17.50BD', 1n)} s ` +
          'ON t.customer_id = s.customer_id ' +
          'WHEN MATCHED THEN UPDATE SET balance = s.balance',
        sql,
      );
      assert.deepEqual(await snapshotIds(name), beforeFractionalKey);

      // DOUBLE and STRING keys still need a supported exact conversion.
      for (const key of ['17.0E0', "'17'"]) {
        await refuse(name,
          `MERGE INTO ${name} t USING ${keyed(key, 1n)} s ` +
            'ON t.customer_id = s.customer_id ' +
            'WHEN MATCHED THEN UPDATE SET balance = s.balance',
          400, 'INVALID_ARGUMENT');
      }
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
        `SELECT content, file_format, referenced_data_file FROM ${name}.files`,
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
