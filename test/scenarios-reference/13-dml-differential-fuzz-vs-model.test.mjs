// Reference port of test/scenarios/13-dml-differential-fuzz-vs-model on
// Apache Polaris + Apache Spark 4 + Iceberg Java (through the Spark shim).
// Same seeds, layouts, and 120 operations per layout (no size reduction).
//
// What differs from the TypeScript-trio scenario:
// - The bare `NULL` predicate is written CAST(NULL AS BOOLEAN): Spark types
//   an untyped NULL as VOID and rejects it as a filter in some plans
//   (FILTER_NOT_BOOLEAN). The model is unchanged; a separate step checks the
//   untyped form on every layout.
// - rewrite_all => X is options => map('rewrite-all', 'x').
// - ORACLE FIX: a repeated source key is a cardinality violation only when
//   it matches a target row and the MERGE has WHEN MATCHED clauses (SQL
//   standard, Spark). Otherwise the repeat is applied like any other source
//   row, so the model handles repeated keys. The RNG draws are unchanged.
// - Commit hygiene ("an operation that changes nothing commits nothing") is
//   collected during the fuzz and asserted in its own step, so the data
//   oracle keeps running when Iceberg Java commits empty snapshots. A failed
//   statement must still leave the snapshot unchanged inside the fuzz.
// - Metadata tables are qualified with the namespace.
// Original description follows.
//
// Scenario 13: differential fuzzing of row-level DML against a model.
//
// A platform team trusts SQL DML on Iceberg only after it agrees, operation
// by operation, with something simple enough to be obviously right. This
// scenario drives three physical layouts of one table (format v2
// copy-on-write, v2 merge-on-read with position delete files, and v3
// merge-on-read with deletion vectors) through the same seeded random
// sequence of INSERT, INSERT ... SELECT, UPDATE, DELETE, MERGE, compaction,
// manifest rewrites, and rollbacks. A JavaScript model applies each
// statement with SQL three-valued logic (NULL keys, NULL predicates,
// simultaneous SET assignments, first-match MERGE clauses) and the full
// table is compared after every operation. Old snapshots recorded along the
// way are re-read with VERSION AS OF at the end. A mismatch reports the
// seed, the layout, and the operation log so it can be replayed.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

const sql = { namespace: ['fuzz'] };
const operationsPerTable = 120;
const layouts = [
  { name: 'fuzz_v2_cow', formatVersion: 2, mode: 'copy-on-write', seed: 1301 },
  { name: 'fuzz_v2_mor', formatVersion: 2, mode: 'merge-on-read', seed: 1302 },
  { name: 'fuzz_v3_mor', formatVersion: 3, mode: 'merge-on-read', seed: 1303 },
];
const groups = ['a', 'b', 'c'];

// Three-valued logic: true, false, or null for unknown.
const not3 = (value) => (value === null ? null : !value);
function and3(left, right) {
  if (left === false || right === false) {
    return false;
  }
  return left === null || right === null ? null : true;
}
function or3(left, right) {
  if (left === true || right === true) {
    return true;
  }
  return left === null || right === null ? null : false;
}
const compare = (left, right, test) =>
  (left === null || right === null ? null : test(left, right));
function in3(value, list) {
  if (value === null) {
    return null;
  }
  if (list.some((item) => item !== null && item === value)) {
    return true;
  }
  return list.includes(null) ? null : false;
}
const plus = (left, right) =>
  (left === null || right === null ? null : left + right);

function literal(value) {
  if (value === null) {
    return 'NULL';
  }
  if (typeof value === 'string') {
    return `'${value}'`;
  }
  return String(value).toUpperCase();
}

function listLiteral(values) {
  return values.map(literal).join(', ');
}

/** A random predicate that Iceberg can evaluate exactly. */
function predicate(random, depth = 0) {
  if (depth < 2 && random.chance(0.45)) {
    const left = predicate(random, depth + 1);
    const right = predicate(random, depth + 1);
    switch (random.integer(0, 2)) {
      case 0:
        return { sql: `(${left.sql}) AND (${right.sql})`,
          test: (row) => and3(left.test(row), right.test(row)) };
      case 1:
        return { sql: `(${left.sql}) OR (${right.sql})`,
          test: (row) => or3(left.test(row), right.test(row)) };
      default:
        return { sql: `NOT (${left.sql})`,
          test: (row) => not3(left.test(row)) };
    }
  }
  const key = random.integer(-1, 12);
  const id = BigInt(key);
  const amount = random.integer(-3, 18);
  const group = random.pick(groups);
  const keys = [random.integer(0, 12), random.integer(0, 12)]
    .map((value) => BigInt(value));
  if (random.chance(0.3)) {
    keys.push(null);
  }
  const leaves = [
    () => ({ sql: `id = ${key}`,
      test: (row) => compare(row.id, id, (a, b) => a === b) }),
    () => ({ sql: `id <> ${key}`,
      test: (row) => compare(row.id, id, (a, b) => a !== b) }),
    () => ({ sql: `id < ${key}`,
      test: (row) => compare(row.id, id, (a, b) => a < b) }),
    () => ({ sql: `${key} <= id`,
      test: (row) => compare(row.id, id, (a, b) => a >= b) }),
    () => ({ sql: 'id IS NULL', test: (row) => row.id === null }),
    () => ({ sql: 'id IS NOT NULL', test: (row) => row.id !== null }),
    () => ({ sql: `id IN (${listLiteral(keys)})`,
      test: (row) => in3(row.id, keys) }),
    () => ({ sql: `id NOT IN (${listLiteral(keys)})`,
      test: (row) => not3(in3(row.id, keys)) }),
    () => ({ sql: `id BETWEEN ${key} AND ${key + 4}`,
      test: (row) => and3(compare(row.id, id, (a, b) => a >= b),
        compare(row.id, id + 4n, (a, b) => a <= b)) }),
    () => ({ sql: `id IS DISTINCT FROM ${key}`,
      test: (row) => row.id === null || row.id !== id }),
    () => ({ sql: 'id IS NOT DISTINCT FROM NULL',
      test: (row) => row.id === null }),
    () => ({ sql: `grp = '${group}'`,
      test: (row) => compare(row.grp, group, (a, b) => a === b) }),
    () => ({ sql: `grp > '${group}'`,
      test: (row) => compare(row.grp, group, (a, b) => a > b) }),
    () => ({ sql: `grp IN ('${group}', NULL)`,
      test: (row) => in3(row.grp, [group, null]) }),
    () => ({ sql: 'grp IS NULL', test: (row) => row.grp === null }),
    () => ({ sql: `amt >= ${amount}`,
      test: (row) => compare(row.amt, amount, (a, b) => a >= b) }),
    () => ({ sql: `amt NOT BETWEEN ${amount} AND ${amount + 5}`,
      test: (row) => not3(and3(compare(row.amt, amount, (a, b) => a >= b),
        compare(row.amt, amount + 5, (a, b) => a <= b))) }),
    () => ({ sql: 'amt IS NULL', test: (row) => row.amt === null }),
    () => ({ sql: 'flag', test: (row) => row.flag }),
    () => ({ sql: 'NOT flag', test: (row) => not3(row.flag) }),
    () => ({ sql: 'flag IS NOT TRUE', test: (row) => row.flag !== true }),
    () => ({ sql: 'flag IS FALSE', test: (row) => row.flag === false }),
    () => ({ sql: 'flag = TRUE',
      test: (row) => compare(row.flag, true, (a, b) => a === b) }),
    () => ({ sql: 'flag IS NULL', test: (row) => row.flag === null }),
    // Spark needs a typed NULL to use it as a condition.
    () => ({ sql: 'CAST(NULL AS BOOLEAN)', test: () => null }),
    () => ({ sql: 'TRUE', test: () => true }),
  ];
  return random.pick(leaves)();
}

/** SET clauses; every right-hand side reads the row before the update. */
const assignments = [
  { sql: 'amt = amt + 3', apply: (row) => ({ amt: plus(row.amt, 3) }) },
  { sql: 'amt = NULL', apply: () => ({ amt: null }) },
  { sql: 'amt = COALESCE(amt, 0) - 1',
    apply: (row) => ({ amt: (row.amt ?? 0) - 1 }) },
  { sql: 'flag = NOT flag', apply: (row) => ({ flag: not3(row.flag) }) },
  { sql: 'flag = amt > 5, amt = amt + 1',
    apply: (row) => ({ flag: compare(row.amt, 5, (a, b) => a > b),
      amt: plus(row.amt, 1) }) },
  { sql: 'amt = amt + 1, flag = amt > 5',
    apply: (row) => ({ amt: plus(row.amt, 1),
      flag: compare(row.amt, 5, (a, b) => a > b) }) },
  { sql: "grp = 'c'", apply: () => ({ grp: 'c' }) },
  { sql: 'grp = NULL', apply: () => ({ grp: null }) },
  { sql: "grp = CASE WHEN amt > 8 THEN 'a' ELSE grp END",
    apply: (row) => ({
      grp: compare(row.amt, 8, (a, b) => a > b) === true ? 'a' : row.grp,
    }) },
  { sql: 'id = COALESCE(id, 11)', apply: (row) => ({ id: row.id ?? 11n }) },
  { sql: 'amt = CASE WHEN flag THEN amt ELSE 0 - amt END',
    apply: (row) => ({
      amt: row.flag === true || row.amt === null ? row.amt : -row.amt,
    }) },
];

function randomRow(random) {
  return {
    id: random.chance(0.15) ? null : BigInt(random.integer(0, 12)),
    grp: random.chance(0.1) ? null : random.pick(groups),
    amt: random.chance(0.15) ? null : random.integer(-3, 18),
    flag: random.chance(0.2) ? null : random.chance(0.5),
  };
}

function rowLiteral({ id, grp, amt, flag }) {
  return `(CAST(${literal(id)} AS BIGINT), CAST(${literal(grp)} AS STRING), ` +
    `CAST(${literal(amt)} AS INT), CAST(${literal(flag)} AS BOOLEAN))`;
}

const canonicalRow = ({ id, grp, amt, flag }) => JSON.stringify(
  [id === null ? null : String(id), grp, amt === 0 ? 0 : amt, flag]);
const canonical = (rows) => rows.map(canonicalRow).sort();

/**
 * Rows of `expected` that `actual` lacks (as multisets), or null when
 * `actual` holds a row that `expected` does not.
 */
function missingRows(expected, actual) {
  const counts = new Map();
  for (const row of actual) {
    const key = canonicalRow(row);
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  const missing = [];
  for (const row of expected) {
    const key = canonicalRow(row);
    if (counts.get(key)) {
      counts.set(key, counts.get(key) - 1);
    } else {
      missing.push(row);
    }
  }
  return [...counts.values()].some((count) => count > 0) ? null : missing;
}

/** Random MERGE clauses in a legal order: unconditional clauses last. */
function mergeClauses(random) {
  const matched = [
    { sql: "WHEN MATCHED AND s.op = 'd' THEN DELETE",
      when: (_, s) => compare(s.op, 'd', (a, b) => a === b),
      apply: 'delete' },
    { sql: 'WHEN MATCHED AND t.amt > s.amt THEN UPDATE SET amt = s.amt',
      when: (t, s) => compare(t.amt, s.amt, (a, b) => a > b),
      apply: (_, s) => ({ amt: s.amt }) },
    { sql: 'WHEN MATCHED AND s.flag THEN UPDATE SET flag = NOT t.flag, ' +
        'grp = s.grp',
      when: (_, s) => s.flag,
      apply: (t, s) => ({ flag: not3(t.flag), grp: s.grp }) },
    { sql: 'WHEN MATCHED THEN UPDATE SET amt = t.amt + s.amt',
      apply: (t, s) => ({ amt: plus(t.amt, s.amt) }) },
  ];
  const notMatched = [
    { sql: 'WHEN NOT MATCHED AND s.amt IS NULL THEN INSERT ' +
        '(id, grp, amt, flag) VALUES (s.id, s.grp, -1, s.flag)',
      when: (s) => s.amt === null,
      apply: (s) => ({ id: s.id, grp: s.grp, amt: -1, flag: s.flag }) },
    { sql: "WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT *",
      when: (s) => compare(s.op, 'd', (a, b) => a !== b),
      apply: (s) => ({ id: s.id, grp: s.grp, amt: s.amt, flag: s.flag }) },
  ];
  const bySource = [
    { sql: "WHEN NOT MATCHED BY SOURCE AND t.grp = 'c' AND t.amt > 10 " +
        'THEN DELETE',
      when: (t) => and3(compare(t.grp, 'c', (a, b) => a === b),
        compare(t.amt, 10, (a, b) => a > b)),
      apply: 'delete' },
    { sql: 'WHEN NOT MATCHED BY SOURCE AND t.id IS NULL ' +
        'THEN UPDATE SET amt = COALESCE(t.amt, 0) + 1',
      when: (t) => t.id === null,
      apply: (t) => ({ amt: (t.amt ?? 0) + 1 }) },
  ];
  const subset = (clauses, chance) =>
    clauses.filter(() => random.chance(chance));
  const chosen = {
    matched: subset(matched, 0.6),
    notMatched: subset(notMatched, 0.7),
    bySource: subset(bySource, 0.3),
  };
  if (!chosen.matched.length && !chosen.notMatched.length &&
    !chosen.bySource.length) {
    chosen.notMatched = [notMatched[1]];
  }
  return chosen;
}

/**
 * SQL MERGE semantics over the model, keyed by id with SQL equality.
 * Returns the new rows and how many rows a clause acted on. A target row
 * that matches several source rows is a cardinality violation when the
 * MERGE has WHEN MATCHED clauses (`violation`); without them nothing acts
 * on it. Repeated keys that match nothing each go to NOT MATCHED.
 */
function mergeModel(target, source, clauses) {
  const keyed = new Map();
  for (const row of source) {
    if (row.id !== null) {
      keyed.set(row.id, [...(keyed.get(row.id) ?? []), row]);
    }
  }
  const choose = (choices, ...args) =>
    choices.find(({ when }) => !when || when(...args) === true);
  const matched = new Set();
  const rows = [];
  let touched = 0;
  for (const row of target) {
    const matches = row.id === null ? [] : keyed.get(row.id) ?? [];
    if (matches.length > 1 && clauses.matched.length > 0) {
      return { violation: true, rows: target, touched: 0 };
    }
    for (const match of matches) {
      matched.add(match);
    }
    const [match] = matches;
    const clause = match
      ? choose(clauses.matched, row, match)
      : choose(clauses.bySource, row);
    if (!clause) {
      rows.push(row);
      continue;
    }
    touched += 1;
    if (clause.apply !== 'delete') {
      rows.push({ ...row, ...clause.apply(row, match) });
    }
  }
  for (const row of source) {
    const clause = matched.has(row)
      ? undefined
      : choose(clauses.notMatched, row);
    if (clause) {
      touched += 1;
      rows.push(clause.apply(row));
    }
  }
  return { violation: false, rows, touched };
}

test('13 reference: DML differential fuzz against a three-valued-logic model', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const states = new Map(layouts.map(({ name }) => [name, []]));
  // Successful statements that changed no row but committed a snapshot.
  const noOpCommits = [];
  // DELETEs that removed rows whose condition was NULL (see below).
  const nullDeletes = [];

  const readRows = async (name, version) => (await lake.rows(
    `SELECT id, grp, amt, flag FROM ${name}` +
      (version === undefined ? '' : ' VERSION AS OF $1'),
    { ...sql, parameters: version === undefined ? [] : [version] },
  )).map(([id, grp, amt, flag]) => ({ id, grp, amt, flag }));

  const currentSnapshot = async (name) => {
    const { metadata } = await catalog.loadTableMetadata({
      namespace: sql.namespace,
      name,
    });
    const snapshot = metadata['current-snapshot-id'];
    return snapshot === undefined || snapshot === null || snapshot < 0n
      ? null
      : snapshot;
  };

  /** Runs one seeded operation sequence against one layout. */
  const fuzz = async ({ name, seed }) => {
    const random = seededRandom(seed);
    const log = [];
    let model = [];
    let current = null;
    // Snapshots on the current branch, oldest first, with their model.
    const lineage = [];
    const report = (index) => `seed ${seed}, ${name}, after operation ` +
      `${index}:\n${log.map((line, at) => `${at}: ${line}`).join('\n')}`;

    for (let index = 0; index < operationsPerTable; index += 1) {
      const roll = random.next();
      const before = current;
      let statement;
      let next = model;
      // Rows the statement acts on; undefined for maintenance calls.
      let touched;
      let expectFailure = false;
      let deleteWhere;
      if (roll < 0.18 || model.length === 0) {
        const rows = Array.from({ length: random.integer(1, 6) },
          () => randomRow(random));
        statement = `INSERT INTO ${name} VALUES ` +
          rows.map(rowLiteral).join(', ');
        next = [...model, ...rows];
        touched = rows.length;
      } else if (roll < 0.24) {
        const where = predicate(random);
        statement = `INSERT INTO ${name} SELECT id, grp, amt, flag ` +
          `FROM ${name} WHERE ${where.sql}`;
        const copies = model.filter((row) => where.test(row) === true);
        next = [...model, ...copies];
        touched = copies.length;
      } else if (roll < 0.44) {
        const where = random.chance(0.1) ? undefined : predicate(random);
        const set = random.pick(assignments);
        statement = `UPDATE ${name} SET ${set.sql}` +
          (where ? ` WHERE ${where.sql}` : '');
        const selected = (row) => !where || where.test(row) === true;
        next = model.map((row) => (selected(row)
          ? { ...row, ...set.apply(row) }
          : row));
        touched = model.filter(selected).length;
      } else if (roll < 0.58) {
        const where = random.chance(0.03) ? undefined : predicate(random);
        statement = `DELETE FROM ${name}` +
          (where ? ` WHERE ${where.sql}` : '');
        next = model.filter((row) => where && where.test(row) !== true);
        touched = model.length - next.length;
        deleteWhere = where;
      } else if (roll < 0.82) {
        const ids = [...new Set(Array.from({ length: random.integer(1, 5) },
          () => BigInt(random.integer(0, 14))))];
        const source = ids.map((id) => ({
          ...randomRow(random),
          id,
          op: random.pick(['d', 'u', 'u', null]),
        }));
        if (random.chance(0.3)) {
          source.push({ ...randomRow(random), id: null, op: 'u' });
        }
        // The original injects a repeated key into non-empty targets only;
        // the same draw is kept so the operation sequence is unchanged.
        if (random.chance(0.06) && model.length > 0) {
          source.push({ ...source[0], op: 'u' });
        }
        const clauses = mergeClauses(random);
        const values = source.map((row) =>
          rowLiteral(row).slice(0, -1) + `, CAST(${literal(row.op)} AS ` +
          'STRING))').join(', ');
        statement = `MERGE INTO ${name} t USING (SELECT * FROM VALUES ` +
          `${values} AS s(id, grp, amt, flag, op)) s ON t.id = s.id ` +
          [...clauses.matched, ...clauses.notMatched, ...clauses.bySource]
            .map(({ sql: text }) => text).join(' ');
        const merged = mergeModel(model, source, clauses);
        expectFailure = merged.violation;
        ({ rows: next, touched } = merged);
      } else if (roll < 0.9) {
        statement = "CALL system.rewrite_data_files(table => 'fuzz." +
          `${name}', options => map('rewrite-all', ` +
          `'${random.chance(0.5) ? 'true' : 'false'}'))`;
      } else if (roll < 0.94) {
        statement = `CALL system.rewrite_manifests(table => 'fuzz.${name}')`;
      } else if (lineage.length > 1) {
        const target = lineage[random.integer(0, lineage.length - 2)];
        statement = "CALL system.rollback_to_snapshot(table => 'fuzz." +
          `${name}', snapshot_id => ${target.snapshot})`;
        next = target.model;
      } else {
        // A contradiction selects nothing.
        statement = `DELETE FROM ${name} WHERE id IS NULL AND id = 1`;
        touched = 0;
      }
      log.push(statement);

      const response = await lake.sqlRequest(statement,
        { ...sql, mode: 'execute' });
      const body = await response.json();
      assert.equal(response.status, expectFailure ? 400 : 200,
        `${JSON.stringify(body)}\n${report(index)}`);
      if (expectFailure) {
        assert.equal(body.error.code, 'MERGE_CARDINALITY_VIOLATION');
      }
      const previous = model;
      model = next;
      const actual = await readRows(name);
      const missing = deleteWhere && missingRows(model, actual);
      if (missing?.length > 0 &&
        missing.every((row) => deleteWhere.test(row) === null)) {
        // The known Iceberg Java bug checked in its own step below: the
        // DELETE also removed rows whose condition is NULL. Record it and
        // continue from the table's actual state.
        nullDeletes.push(`${name} #${index}: ${statement} removed ` +
          `${missing.length} row(s) whose condition is NULL`);
        model = actual;
        touched = previous.length - actual.length;
      }
      assert.deepEqual(canonical(actual), canonical(model), report(index));

      const after = await currentSnapshot(name);
      current = after;
      if (expectFailure) {
        assert.equal(after, before,
          `failed statement committed\n${report(index)}`);
      } else if (touched === 0) {
        if (after !== before) {
          noOpCommits.push(`${name} #${index}: ${statement.slice(0, 70)}`);
        }
      } else if (touched !== undefined) {
        assert.notEqual(after, before, `write lost\n${report(index)}`);
      }
      const position = lineage.findIndex(({ snapshot }) =>
        snapshot === after);
      if (position >= 0) {
        lineage.length = position + 1;
      } else if (after !== null) {
        lineage.push({ snapshot: after, model });
        states.get(name).push({ snapshot: after, model, index });
      }
    }
    return log;
  };

  await t.test('create three layouts of the same table', async () => {
    await catalog.createNamespace(['fuzz']);
    for (const { name, formatVersion, mode } of layouts) {
      await lake.execute(
        `CREATE TABLE ${name} (id BIGINT, grp STRING, amt INT, ` +
          'flag BOOLEAN) USING iceberg PARTITIONED BY (grp) ' +
          `TBLPROPERTIES ('format-version' = '${formatVersion}', ` +
          `'write.merge.mode' = '${mode}', ` +
          `'write.update.mode' = '${mode}', ` +
          `'write.delete.mode' = '${mode}')`,
        sql,
      );
    }
  });

  const logs = new Map();
  for (const layout of layouts) {
    await t.test(
      `replay ${operationsPerTable} seeded operations on ${layout.name}`,
      async () => {
        logs.set(layout.name, await fuzz(layout));
        const kinds = logs.get(layout.name)
          .map((line) => line.split(' ')[0]);
        for (const kind of ['INSERT', 'UPDATE', 'DELETE', 'MERGE', 'CALL']) {
          assert.ok(kinds.includes(kind), `${layout.name} ran ${kind}`);
        }
      },
    );
  }

  await t.test('keep rows whose DELETE condition is NULL', {
    todo: 'BUG Iceberg Java: Spark DELETE converts SQL NOT, <>, and NOT IN ' +
      'to Iceberg not/notEqual/notIn, which are true for NULL, and the ' +
      'metadata-only delete path (SparkTable.canDeleteWhere/deleteWhere, ' +
      'StrictMetricsEvaluator) drops whole files whose rows are NULL in ' +
      'the column: INSERT INTO t VALUES (NULL); DELETE FROM t WHERE ' +
      'id <> 12 leaves no row (copy-on-write and merge-on-read)',
  }, async (st) => {
    // A minimal reproduction on every layout, then what the fuzz saw.
    const lost = [];
    for (const { name, formatVersion, mode } of layouts) {
      const table = `${name}_null_keys`;
      await lake.execute(
        `CREATE TABLE ${table} (id BIGINT, grp STRING) USING iceberg ` +
          `TBLPROPERTIES ('format-version' = '${formatVersion}', ` +
          `'write.delete.mode' = '${mode}')`,
        sql,
      );
      await lake.execute(
        `INSERT INTO ${table} VALUES (CAST(NULL AS BIGINT), 'a')`, sql);
      for (const where of ['id <> 12', 'NOT (id = 12)', 'id NOT IN (12)']) {
        await lake.execute(`DELETE FROM ${table} WHERE ${where}`, sql);
        const [[count]] = await lake.rows(
          `SELECT COUNT(*) FROM ${table}`, sql);
        if (count !== 1n) {
          lost.push(`${table}: DELETE WHERE ${where}`);
          await lake.execute(
            `INSERT INTO ${table} VALUES (CAST(NULL AS BIGINT), 'a')`, sql);
        }
      }
    }
    st.diagnostic(`${nullDeletes.length} fuzz DELETEs removed NULL-condition ` +
      `rows; first: ${nullDeletes.slice(0, 2).join(' | ')}`);
    assert.deepEqual({ lost, nullDeletes }, { lost: [], nullDeletes: [] });
  });

  await t.test('commit nothing for statements that change no row', {
    todo: 'BUG Iceberg Java: iceberg-spark row-level writes and the ' +
      'metadata-only delete path commit empty "overwrite"/"delete" ' +
      'snapshots when a DELETE, UPDATE, or MERGE changes no row',
  }, (st) => {
    st.diagnostic(`${noOpCommits.length} no-op commits; first: ` +
      noOpCommits.slice(0, 3).join(' | '));
    assert.deepEqual(noOpCommits, []);
  });

  await t.test('re-read recorded snapshots with VERSION AS OF', async () => {
    const random = seededRandom(1399);
    for (const { name } of layouts) {
      const recorded = states.get(name);
      assert.ok(recorded.length > 20);
      for (let sample = 0; sample < 12; sample += 1) {
        const { snapshot, model, index } = random.pick(recorded);
        assert.deepEqual(canonical(await readRows(name, snapshot)),
          canonical(model), `${name} snapshot after operation ${index}`);
      }
    }
  });

  await t.test('keep each layout in its own delete-file format', async () => {
    for (const { name, formatVersion, mode } of layouts) {
      const formats = await lake.rows(
        'SELECT DISTINCT content, file_format FROM ' +
          `fuzz.${name}.delete_files`,
        sql,
      );
      for (const [content, format] of formats) {
        assert.equal(content, 1, name);
        assert.equal(format, formatVersion === 2 ? 'PARQUET' : 'PUFFIN');
      }
      if (mode === 'copy-on-write') {
        assert.deepEqual(formats, [], `${name} wrote no delete files`);
      }
    }
  });

  await t.test('treat an untyped NULL filter the same on every layout', {
    todo: 'BUG Spark: an untyped NULL filter is rejected with ' +
      'DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN by SELECT, INSERT ... SELECT, ' +
      'and merge-on-read DELETE/UPDATE, accepted by copy-on-write DELETE ' +
      '(which commits an empty snapshot), and fails copy-on-write UPDATE ' +
      'with INTERNAL_ERROR (500): UPDATE t SET amt = amt WHERE NULL',
  }, async (st) => {
    // Added in the port: the fuzzer's bare NULL predicate, run as written.
    // A NULL condition selects nothing; a strict engine may refuse the
    // untyped literal instead, but every layout must agree, and nothing
    // may change or fail with a server error.
    const outcomes = {};
    const serverErrors = [];
    const changed = [];
    for (const { name } of layouts) {
      const rows = canonical(await readRows(name));
      for (const statement of [
        `DELETE FROM ${name} WHERE NULL`,
        `UPDATE ${name} SET amt = amt WHERE NULL`,
        `SELECT COUNT(*) FROM ${name} WHERE NULL`,
      ]) {
        const response = await lake.sqlRequest(statement,
          { ...sql, mode: 'execute' });
        const body = await response.json();
        const kind = statement.split(' ')[0];
        outcomes[kind] = [...outcomes[kind] ?? [],
          `${name} ${response.status} ${body.error?.code ?? ''}`];
        if (response.status >= 500) {
          serverErrors.push(`${statement}: ${body.error?.code}`);
        }
      }
      if (JSON.stringify(canonical(await readRows(name))) !==
        JSON.stringify(rows)) {
        changed.push(name);
      }
    }
    // The untyped-NULL failures are the point of this step.
    lake.takeServerErrors();
    st.diagnostic(JSON.stringify(outcomes));
    assert.deepEqual(changed, []);
    assert.deepEqual(serverErrors, []);
    for (const results of Object.values(outcomes)) {
      const statuses = results.map((line) => line.split(' ')[1]);
      assert.equal(new Set(statuses).size, 1, results.join(', '));
    }
  });

  await t.test('keep the stack free of server errors', () => {
    lake.assertNoServerErrors();
  });
});
