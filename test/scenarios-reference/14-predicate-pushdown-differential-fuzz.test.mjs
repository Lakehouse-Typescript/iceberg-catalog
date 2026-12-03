// Reference port of test/scenarios/14-predicate-pushdown-differential-fuzz
// on Apache Polaris + Apache Spark 4 + Iceberg Java (through the Spark
// shim). Same seed, 240 rows, 160 predicates, 40 client predicates (no size
// reduction: each predicate is one Spark query per layout).
//
// What differs from the TypeScript-trio scenario:
// - Metadata tables are qualified with the namespace.
// - Polaris has no REST scan planning, so the TypeScript client cross-check
//   runs with client planning only; server planning is a skipped step.
// - Spark writes one file per input task, so the single-file baseline is
//   written with a COALESCE(1) hint.
// - Spark pushes every comparison it can into Iceberg Java (file pruning,
//   Parquet row-group filters), decimal literals on the DOUBLE column
//   included, since Spark folds the cast into a double literal.
// Original description follows.
//
// Scenario 14: differential fuzzing of predicate pushdown.
//
// File pruning is only safe if it never changes an answer. One seeded data
// set (ints, longs, decimals, strings with Unicode, empty strings and
// wildcard characters, pre-epoch dates and timestamps, booleans, doubles
// with NaN and signed zeros, and NULLs in every column) is written three
// ways: (a) an unpartitioned table with a single data file, (b) a table
// partitioned by bucket and truncate transforms with a sort order and many
// small files, and (c) a table whose spec evolved half way through loading
// from day/year partitions to hour/month/identity partitions. Hundreds of
// random predicates (nested AND/OR/NOT, IN and NOT IN lists containing
// NULL, BETWEEN, IS [NOT] NULL, IS [NOT] DISTINCT FROM, LIKE, casts, and
// date/time arithmetic) must select the same rows from all three tables,
// and those rows must match a JavaScript evaluator with SQL three-valued
// logic. The evaluator itself is cross-checked against SQL by projecting
// every predicate as a column of the baseline. A subset also runs through
// the TypeScript client's Iceberg `where` filter with client and server
// planning. A mismatch is shrunk to a minimal sub-predicate.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  collect,
  epochDay,
  isoDate,
  mapLimit,
  money,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
  units,
} from './reference-lakehouse.mjs';

const sql = { namespace: ['prune'] };
const seed = 1401;
const rowCount = 240;
const predicateCount = 160;
const clientPredicateCount = 40;
const tables = ['base', 'part', 'evolved'];
const columnList = 'rid, i, l, d, s, dt, ts, b, f';
const microsPerDay = 86_400_000_000n;
const microsPerHour = 3_600_000_000n;

// ---------------------------------------------------------------------
// Value helpers. Canonical forms: i number, l bigint, d bigint cents,
// s string, dt epoch day, ts epoch microseconds (bigint), b boolean,
// f number.

const floorDiv = (value, divisor) => {
  const quotient = value / divisor;
  return value % divisor < 0n ? quotient - 1n : quotient;
};

function formatTimestamp(micros) {
  const seconds = floorDiv(micros, 1_000_000n);
  const fraction = String(micros - seconds * 1_000_000n).padStart(6, '0');
  const text = new Date(Number(seconds) * 1000).toISOString().slice(0, 19);
  return `${text.replace('T', ' ')}.${fraction}`;
}

function parseTimestamp(text) {
  const match = /^(.{19})(?:\.(\d{1,9}))?$/u.exec(text);
  assert.ok(match, `unexpected timestamp ${text}`);
  const millis = BigInt(Date.parse(`${match[1]}Z`));
  const fraction = BigInt((match[2] ?? '').padEnd(6, '0').slice(0, 6));
  return millis * 1000n + fraction;
}

const utf8 = (text) => Buffer.from(text, 'utf8');
const compareStrings = (left, right) => Buffer.compare(utf8(left),
  utf8(right));

/** Spark double order: -0 equals 0, NaN equals NaN and sorts last. */
function compareDoubles(left, right) {
  if (Number.isNaN(left) || Number.isNaN(right)) {
    return Number(Number.isNaN(left)) - Number(Number.isNaN(right));
  }
  return left < right ? -1 : Number(left > right);
}

/** Exact decimals: `{ coefficient, scale }`. */
function compareDecimals(left, right) {
  const scale = Math.max(left.scale, right.scale);
  const lift = ({ coefficient, scale: own }) =>
    coefficient * 10n ** BigInt(scale - own);
  const difference = lift(left) - lift(right);
  return difference < 0n ? -1 : Number(difference > 0n);
}

const sign = (value) => (value < 0n ? -1 : Number(value > 0n));

/** Per-column SQL comparison of canonical values (both non-null). */
const comparators = {
  i: (left, right) => compareDecimals(left, right),
  l: (left, right) => compareDecimals(left, right),
  d: (left, right) => compareDecimals(left, right),
  s: compareStrings,
  dt: (left, right) => sign(BigInt(left) - BigInt(right)),
  ts: (left, right) => sign(left - right),
  b: (left, right) => Number(left) - Number(right),
  f: compareDoubles,
};

/** Converts a row value to the comparator's domain. */
const domain = {
  i: (value) => ({ coefficient: BigInt(value), scale: 0 }),
  l: (value) => ({ coefficient: value, scale: 0 }),
  d: (value) => ({ coefficient: value, scale: 2 }),
  s: (value) => value,
  dt: (value) => value,
  ts: (value) => value,
  b: (value) => value,
  f: (value) => value,
};

// ---------------------------------------------------------------------
// Three-valued logic.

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

const operators = {
  '=': (order) => order === 0,
  '<>': (order) => order !== 0,
  '<': (order) => order < 0,
  '<=': (order) => order <= 0,
  '>': (order) => order > 0,
  '>=': (order) => order >= 0,
};
const mirrored = { '=': '=', '<>': '<>', '<': '>', '<=': '>=', '>': '<',
  '>=': '<=' };

/** SQL comparison of column value against literal value (3VL). */
function compare3(column, value, operator, literal) {
  if (value === null || literal === null) {
    return null;
  }
  return operators[operator](comparators[column](domain[column](value),
    literal));
}

function in3(column, value, literals) {
  if (value === null) {
    return null;
  }
  if (literals.some((literal) => literal !== null &&
    compare3(column, value, '=', literal))) {
    return true;
  }
  return literals.includes(null) ? null : false;
}

/** LIKE with `%`, `_`, and an optional escape character. */
function likeRegex(pattern, escape) {
  let source = '';
  const characters = [...pattern];
  for (let index = 0; index < characters.length; index += 1) {
    const character = characters[index];
    if (escape && character === escape) {
      index += 1;
      source += characters[index].replace(/[.*+?^${}()|[\]\\/-]/gu, '\\$&');
    } else if (character === '%') {
      source += '[\\s\\S]*';
    } else if (character === '_') {
      source += '[\\s\\S]';
    } else {
      source += character.replace(/[.*+?^${}()|[\]\\/-]/gu, '\\$&');
    }
  }
  return new RegExp(`^${source}$`, 'u');
}

// ---------------------------------------------------------------------
// Data set.

const stringPool = [
  '', ' ', 'a', 'ab', 'abc', 'abc ', 'abd', 'ABC', 'b', 'B', 'm', 'zz',
  'é', 'é', 'ü', '日本', '日本語',
  '\u{1F600}', '\u{1F600}x', '￿', 'a%b', 'a_b', '100%', '_',
  'warehouse-region-europe-west-aaa', 'warehouse-region-europe-west-zzz',
  'warehouse-region-europe-west-\u{1F600}',
];
const firstDay = epochDay('2025-12-01');
const firstMicro = BigInt(epochDay('2026-01-10')) * microsPerDay;
const extremeDays = ['1900-01-01', '1969-12-31', '1970-01-01', '2099-12-31']
  .map(epochDay);
const extremeMicros = [-1n, 0n, -microsPerHour - 1n, firstMicro + 1n];
const doublePool = [Number.NaN, -0, 0, Infinity, -Infinity, 1.5, -2.25,
  1e300];

function generateRows(random) {
  const maybe = (make, nulls = 0.12) => (random.chance(nulls) ? null : make());
  return Array.from({ length: rowCount }, (_, rid) => ({
    rid,
    i: maybe(() => (random.chance(0.06)
      ? random.pick([-2_147_483_648, 2_147_483_647, 0])
      : random.integer(-40, 40))),
    l: maybe(() => (random.chance(0.06)
      ? random.pick([-9_223_372_036_854_775_808n, 9_223_372_036_854_775_807n])
      : BigInt(random.integer(-300, 300)) * 1_000_000_007n)),
    d: maybe(() => BigInt(random.integer(-99_999, 99_999))),
    s: maybe(() => (random.chance(0.7)
      ? random.pick(stringPool)
      : Array.from({ length: random.integer(1, 3) },
        () => random.pick(['a', 'b', 'c', 'x'])).join(''))),
    dt: maybe(() => (random.chance(0.08)
      ? random.pick(extremeDays)
      : firstDay + random.integer(0, 80))),
    ts: maybe(() => (random.chance(0.08)
      ? random.pick(extremeMicros)
      : firstMicro + BigInt(random.integer(0, 4 * 3600)) * 1_000_000n +
        BigInt(random.integer(0, 999_999)))),
    b: maybe(() => random.chance(0.5), 0.15),
    f: maybe(() => (random.chance(0.25)
      ? random.pick(doublePool)
      : random.integer(-40, 40) / 4)),
  }));
}

function quote(text) {
  return `'${text.replaceAll("'", "''")}'`;
}

function doubleLiteral(value) {
  if (Object.is(value, -0)) {
    return "CAST('-0.0' AS DOUBLE)";
  }
  return `CAST('${String(value)}' AS DOUBLE)`;
}

function rowLiteral(row) {
  const parts = [
    String(row.rid),
    row.i === null ? 'NULL' : String(row.i),
    row.l === null ? 'NULL' : `CAST('${row.l}' AS BIGINT)`,
    row.d === null ? 'NULL' : money(row.d),
    row.s === null ? 'NULL' : quote(row.s),
    row.dt === null ? 'NULL' : `DATE '${isoDate(row.dt)}'`,
    row.ts === null ? 'NULL' : `TIMESTAMP '${formatTimestamp(row.ts)}'`,
    row.b === null ? 'NULL' : String(row.b).toUpperCase(),
    row.f === null ? 'NULL' : doubleLiteral(row.f),
  ];
  return `(${parts.join(', ')})`;
}

function decodeRow([rid, i, l, d, s, dt, ts, b, f]) {
  return {
    rid,
    i,
    l,
    d: d === null ? null : units(d),
    s,
    dt: dt === null ? null : epochDay(dt),
    ts: ts === null ? null : parseTimestamp(ts),
    b,
    f,
  };
}

// ---------------------------------------------------------------------
// Predicate generator. Each node has `sql`, a 3VL `test`, child `kids` for
// shrinking, and leaf details that icebergLeaf() reuses for the client.

function leafValue(random, rows, column) {
  const present = rows.filter((row) => row[column] !== null);
  return random.pick(present)[column];
}

const node = (sql, testRow, extra = {}) => ({ sql, test: testRow, ...extra });

function numericLeaf(random, rows, column) {
  const base = leafValue(random, rows, column);
  let literal;
  if (column === 'd') {
    const scale = random.pick([0, 1, 2, 2, 3]);
    const cents = base + BigInt(random.integer(-1, 1));
    const coefficient = scale >= 2
      ? cents * 10n ** BigInt(scale - 2) + BigInt(random.integer(0, 1))
      : cents / 10n ** BigInt(2 - scale);
    literal = { coefficient, scale };
  } else if (random.chance(0.1)) {
    literal = random.pick([
      { coefficient: 3_000_000_000n, scale: 0 },
      { coefficient: 25n, scale: 1 },
      { coefficient: 9_223_372_036_854_775_807n, scale: 0 },
      { coefficient: -2_147_483_648n, scale: 0 },
    ]);
  } else {
    literal = {
      coefficient: BigInt(base) + BigInt(random.integer(-1, 1)),
      scale: 0,
    };
  }
  const digits = String(literal.coefficient < 0n
    ? -literal.coefficient
    : literal.coefficient).padStart(literal.scale + 1, '0');
  const text = (literal.coefficient < 0n ? '-' : '') + (literal.scale
    ? `${digits.slice(0, -literal.scale)}.${digits.slice(-literal.scale)}`
    : digits);
  return { literal, text };
}

function stringLiteral(random, rows) {
  const value = random.chance(0.7)
    ? leafValue(random, rows, 's')
    : random.pick(stringPool);
  return { literal: value, text: quote(value) };
}

function dateLiteral(random, rows) {
  const day = leafValue(random, rows, 'dt') + random.integer(-1, 1);
  // A DATE literal, a string compared as a date, or a cast.
  const text = random.pick([
    `DATE '${isoDate(day)}'`,
    quote(isoDate(day)),
    `CAST('${isoDate(day)}' AS DATE)`,
  ]);
  return { literal: day, text };
}

function timestampLiteral(random, rows) {
  const micros = leafValue(random, rows, 'ts') +
    BigInt(random.pick([-1, 0, 0, 1]));
  return { literal: micros, text: `TIMESTAMP '${formatTimestamp(micros)}'` };
}

/** Literal for a column, or null for a NULL literal. */
function literalFor(random, rows, column) {
  switch (column) {
    case 'i':
    case 'l':
    case 'd':
      return numericLeaf(random, rows, column);
    case 's':
      return stringLiteral(random, rows);
    case 'dt':
      return dateLiteral(random, rows);
    case 'ts':
      return timestampLiteral(random, rows);
    case 'b': {
      const value = random.chance(0.5);
      return { literal: value, text: String(value).toUpperCase() };
    }
    default: {
      // Decimal literals keep double predicates on the SQL residual path;
      // IEEE literals (1.5E0) are exercised in their own subtest below.
      const value = random.pick([0, 1.5, -2.25, 7, -0.5]);
      return { literal: value, text: value.toFixed(2) };
    }
  }
}

function comparisonLeaf(random, rows, column) {
  const operator = random.pick(column === 'b'
    ? ['=', '<>']
    : ['=', '<>', '<', '<=', '>', '>=']);
  const { literal, text } = literalFor(random, rows, column);
  const swap = random.chance(0.25);
  const sqlText = swap
    ? `${text} ${mirrored[operator]} ${column}`
    : `${column} ${operator} ${text}`;
  return node(sqlText, (row) => compare3(column, row[column], operator,
    literal), { column, operator, literal });
}

function leaf(random, rows) {
  const column = random.pick(['i', 'l', 'd', 's', 'dt', 'ts', 'b', 'f']);
  const kind = random.integer(0, 11);
  if (kind <= 4) {
    return comparisonLeaf(random, rows, column);
  }
  if (kind === 5) {
    const negated = random.chance(0.5);
    return node(`${column} IS ${negated ? 'NOT ' : ''}NULL`,
      (row) => (row[column] === null) !== negated, { column,
        nullTest: negated ? 'not-null' : 'is-null' });
  }
  if (kind === 6 && column !== 'b') {
    const values = Array.from({ length: random.integer(1, 3) },
      () => literalFor(random, rows, column));
    if (random.chance(0.35)) {
      values.push({ literal: null, text: 'NULL' });
    }
    const negated = random.chance(0.4);
    const literals = values.map(({ literal }) => literal);
    return node(
      `${column} ${negated ? 'NOT ' : ''}IN ` +
        `(${values.map(({ text }) => text).join(', ')})`,
      (row) => {
        const result = in3(column, row[column], literals);
        return negated ? not3(result) : result;
      },
      { column, inList: literals, negated },
    );
  }
  if (kind === 7 && column !== 'b') {
    const low = literalFor(random, rows, column);
    const high = literalFor(random, rows, column);
    const negated = random.chance(0.3);
    return node(
      `${column} ${negated ? 'NOT ' : ''}BETWEEN ${low.text} AND ${high.text}`,
      (row) => {
        const result = and3(compare3(column, row[column], '>=', low.literal),
          compare3(column, row[column], '<=', high.literal));
        return negated ? not3(result) : result;
      },
    );
  }
  if (kind === 8) {
    const { literal, text } = random.chance(0.2)
      ? { literal: null, text: 'NULL' }
      : literalFor(random, rows, column);
    const negated = random.chance(0.5);
    return node(
      `${column} IS ${negated ? 'NOT ' : ''}DISTINCT FROM ${text}`,
      (row) => {
        const value = row[column];
        const same = value === null || literal === null
          ? value === literal
          : compare3(column, value, '=', literal);
        return negated ? same : !same;
      },
    );
  }
  if (kind === 9 && (column === 's' || column === 'b')) {
    if (column === 'b') {
      const form = random.pick(['b', 'NOT b', 'b IS NOT TRUE',
        'b IS FALSE', 'b IS NOT FALSE']);
      const tests = {
        b: (value) => value,
        'NOT b': (value) => not3(value),
        'b IS NOT TRUE': (value) => value !== true,
        'b IS FALSE': (value) => value === false,
        'b IS NOT FALSE': (value) => value !== false,
      };
      return node(form, (row) => tests[form](row.b));
    }
    const sample = leafValue(random, rows, 's');
    const characters = [...sample];
    const cut = random.integer(0, characters.length);
    const shapes = [
      [`${characters.slice(0, cut).join('')}%`, undefined],
      [`%${characters.slice(cut).join('')}`, undefined],
      [characters.map((character, index) =>
        (index === cut ? '_' : character)).join(''), undefined],
      ['%!_%', '!'],
      ['%!%%', '!'],
      ['%', undefined],
    ];
    const [pattern, escape] = random.pick(shapes);
    const regex = likeRegex(pattern, escape);
    const negated = random.chance(0.3);
    return node(
      `s ${negated ? 'NOT ' : ''}LIKE ${quote(pattern)}` +
        (escape ? ` ESCAPE '${escape}'` : ''),
      (row) => {
        if (row.s === null) {
          return null;
        }
        return regex.test(row.s) !== negated;
      },
      negated || escape || !pattern.endsWith('%') ||
        pattern.slice(0, -1).includes('%') ||
        pattern.slice(0, -1).includes('_')
        ? {}
        : { column: 's', prefix: pattern.slice(0, -1) },
    );
  }
  if (kind === 10 && (column === 'dt' || column === 'ts')) {
    const offset = random.integer(1, 5);
    if (column === 'dt') {
      const { literal } = dateLiteral(random, rows);
      const operator = random.pick(['<', '>=', '=']);
      const form = random.integer(0, 1);
      const text = form === 0
        ? `DATE '${isoDate(literal)}' + INTERVAL ${offset} DAY`
        : `DATE_ADD(DATE '${isoDate(literal)}', ${offset})`;
      return node(`dt ${operator} ${text}`, (row) =>
        compare3('dt', row.dt, operator, literal + offset));
    }
    const { literal } = timestampLiteral(random, rows);
    const operator = random.pick(['<', '>=', '>']);
    return node(
      `ts ${operator} TIMESTAMP '${formatTimestamp(literal)}' - ` +
        `INTERVAL ${offset} HOURS`,
      (row) => compare3('ts', row.ts, operator,
        literal - BigInt(offset) * microsPerHour),
    );
  }
  if (kind === 11 && column === 'ts') {
    const day = leafValue(random, rows, 'dt');
    return node(`CAST(ts AS DATE) = DATE '${isoDate(day)}'`, (row) =>
      (row.ts === null
        ? null
        : Number(floorDiv(row.ts, microsPerDay)) === day));
  }
  if (kind === 11 && column === 'i') {
    return node('i < l', (row) => (row.i === null || row.l === null
      ? null
      : BigInt(row.i) < row.l));
  }
  return comparisonLeaf(random, rows, column);
}

function predicate(random, rows, depth = 0) {
  if (depth < 3 && random.chance(depth === 0 ? 0.75 : 0.4)) {
    const left = predicate(random, rows, depth + 1);
    const kind = random.integer(0, 4);
    if (kind === 4) {
      return node(`NOT (${left.sql})`, (row) => not3(left.test(row)),
        { kind: 'not', kids: [left] });
    }
    const right = predicate(random, rows, depth + 1);
    const conjunction = kind < 2;
    return node(
      `(${left.sql}) ${conjunction ? 'AND' : 'OR'} (${right.sql})`,
      (row) => (conjunction ? and3 : or3)(left.test(row), right.test(row)),
      { kind: conjunction ? 'and' : 'or', kids: [left, right] },
    );
  }
  return leaf(random, rows);
}

// ---------------------------------------------------------------------
// Iceberg predicates for the TypeScript client, with Iceberg's two-valued
// semantics: comparisons are false for NULL, `neq` and NOT IN are true.

function icebergValue(column, literal) {
  switch (column) {
    case 'i':
      return Number(literal.coefficient);
    case 'l':
      return literal.coefficient;
    case 'dt':
      return isoDate(literal);
    default:
      return literal;
  }
}

const icebergOperators = { '=': 'eq', '<>': 'neq', '<': 'lt', '<=': 'lte',
  '>': 'gt', '>=': 'gte' };

function icebergLeaf(random, rows) {
  for (;;) {
    const candidate = leaf(random, rows);
    const { column } = candidate;
    if (!['i', 'l', 's', 'dt', 'b'].includes(column)) {
      continue;
    }
    // The client rejects literals its column type cannot hold, so only
    // in-range integer literals are translated.
    const bits = { i: 31n, l: 63n }[column];
    const fits = (literal) => bits === undefined || (literal.scale === 0 &&
      literal.coefficient >= -(1n << bits) &&
      literal.coefficient < 1n << bits);
    if (candidate.operator && fits(candidate.literal)) {
      const { operator, literal } = candidate;
      const op = icebergOperators[operator];
      return {
        where: { op, column, value: icebergValue(column, literal) },
        test: (row) => (row[column] === null
          ? op === 'neq'
          : compare3(column, row[column], operator, literal)),
      };
    }
    if (candidate.nullTest) {
      const op = candidate.nullTest;
      return {
        where: { op, column },
        test: (row) => (row[column] === null) === (op === 'is-null'),
      };
    }
    if (candidate.prefix !== undefined) {
      const { prefix } = candidate;
      return {
        where: { op: 'starts-with', column: 's', value: prefix },
        test: (row) => row.s !== null && row.s.startsWith(prefix),
      };
    }
    if (candidate.inList && !candidate.inList.includes(null) &&
      ['s', 'dt', 'l'].includes(column) &&
      (column !== 'l' || candidate.inList.every(fits))) {
      const values = candidate.inList.map((literal) =>
        icebergValue(column, literal));
      const member = { op: 'in', column, values };
      const test = (row) => row[column] !== null &&
        in3(column, row[column], candidate.inList) === true;
      return candidate.negated
        ? { where: { op: 'not', predicate: member },
          test: (row) => !test(row) }
        : { where: member, test };
    }
  }
}

function icebergPredicate(random, rows, depth = 0) {
  if (depth < 2 && random.chance(0.5)) {
    const left = icebergPredicate(random, rows, depth + 1);
    const right = icebergPredicate(random, rows, depth + 1);
    switch (random.integer(0, 2)) {
      case 0:
        return { where: { op: 'and', predicates: [left.where, right.where] },
          test: (row) => left.test(row) && right.test(row) };
      case 1:
        return { where: { op: 'or', predicates: [left.where, right.where] },
          test: (row) => left.test(row) || right.test(row) };
      default:
        return { where: { op: 'not', predicate: left.where },
          test: (row) => !left.test(row) };
    }
  }
  return icebergLeaf(random, rows);
}

test('14 reference: predicate pushdown agrees across layouts and with a 3VL evaluator', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(seed);
  let rows;
  let predicates;
  // Layout mismatches that are the double pushdown bug checked last.
  const doubleMisses = [];

  const selected = async (table, where) => (await lake.rows(
    `SELECT rid FROM ${table} WHERE ${where}`, sql))
    .map(([rid]) => rid).sort((left, right) => left - right);
  const expectedRids = (candidate) => rows
    .filter((row) => candidate.test(row) === true)
    .map(({ rid }) => rid);

  /** Shrinks a failing predicate to its smallest failing sub-tree. */
  const shrink = async (candidate, failing) => {
    let current = candidate;
    for (;;) {
      let next;
      for (const kid of current.kids ?? []) {
        if (await failing(kid)) {
          next = kid;
          break;
        }
      }
      if (!next) {
        return current;
      }
      current = next;
    }
  };

  await t.test('load one data set into three physical layouts', async () => {
    await catalog.createNamespace(['prune']);
    const generated = generateRows(random);
    const definition = '(rid INT, i INT, l BIGINT, d DECIMAL(10,2), ' +
      's STRING, dt DATE, ts TIMESTAMP, b BOOLEAN, f DOUBLE) USING iceberg';
    await lake.execute(`CREATE TABLE staging ${definition}`, sql);
    for (let start = 0; start < rowCount; start += 20) {
      await lake.execute('INSERT INTO staging VALUES ' +
        generated.slice(start, start + 20).map(rowLiteral).join(', '), sql);
    }
    await lake.execute(`CREATE TABLE base ${definition}`, sql);
    // Spark writes one file per input task; a COALESCE hint keeps the
    // baseline in a single data file.
    await lake.execute('INSERT INTO base SELECT /*+ COALESCE(1) */ ' +
      `${columnList} FROM staging`, sql);
    await lake.execute(
      `CREATE TABLE part ${definition} PARTITIONED BY ` +
        '(bucket(2, l), truncate(1, s))',
      sql,
    );
    // The sort order applies to every file written after this change.
    await catalog.updateSortOrder({ namespace: ['prune'], name: 'part' }, [
      { 'source-id': 2, transform: 'identity', direction: 'asc',
        'null-order': 'nulls-first' },
      { 'source-id': 6, transform: 'day', direction: 'desc',
        'null-order': 'nulls-last' },
    ]);
    for (let batch = 0; batch < 2; batch += 1) {
      await lake.execute(
        `INSERT INTO part SELECT ${columnList} FROM staging ` +
          `WHERE rid % 2 = ${batch}`,
        sql,
      );
    }
    await lake.execute(
      `CREATE TABLE evolved ${definition} PARTITIONED BY ` +
        '(days(ts), years(dt))',
      sql,
    );
    await lake.execute(
      `INSERT INTO evolved SELECT ${columnList} FROM staging WHERE rid < 120`,
      sql,
    );
    await lake.execute(
      'ALTER TABLE evolved REPLACE PARTITION FIELD ts_day WITH hours(ts)',
      sql,
    );
    await lake.execute(
      'ALTER TABLE evolved REPLACE PARTITION FIELD dt_year WITH months(dt)',
      sql,
    );
    await lake.execute('ALTER TABLE evolved ADD PARTITION FIELD b', sql);
    await lake.execute(
      `INSERT INTO evolved SELECT ${columnList} FROM staging ` +
        'WHERE rid >= 120',
      sql,
    );

    rows = (await lake.rows(`SELECT ${columnList} FROM base ORDER BY rid`,
      sql)).map(decodeRow);
    // The round trip through SQL literals is exact, including -0.0 and NaN.
    assert.equal(rows.length, rowCount);
    for (const [index, row] of rows.entries()) {
      const expected = generated[index];
      for (const column of Object.keys(expected)) {
        assert.ok(Object.is(row[column], expected[column]) ||
          row[column] === expected[column],
        `row ${index} ${column}: ${row[column]} vs ${expected[column]}`);
      }
    }
    const fileCounts = {};
    for (const table of tables) {
      [[fileCounts[table]]] = await lake.rows(
        `SELECT COUNT(*) FROM prune.${table}.files`, sql);
    }
    assert.equal(fileCounts.base, 1n);
    assert.ok(fileCounts.part > 30n, `part has ${fileCounts.part} files`);
    assert.ok(fileCounts.evolved > 30n, `evolved has ${fileCounts.evolved}`);
    const specs = (await lake.rows(
      'SELECT DISTINCT spec_id FROM prune.evolved.files ORDER BY spec_id',
      sql))
      .flat();
    assert.equal(specs.length, 2, 'files from the old and the new spec');
    t.diagnostic(`files: ${JSON.stringify(fileCounts, (_, value) =>
      (typeof value === 'bigint' ? Number(value) : value))}`);
    predicates = Array.from({ length: predicateCount },
      () => predicate(random, rows));
  });

  await t.test('match the evaluator to SQL projection on every row', async () => {
    const mismatches = [];
    for (let start = 0; start < predicates.length; start += 25) {
      const batch = predicates.slice(start, start + 25);
      const projected = await lake.rows(
        'SELECT rid, ' + batch.map(({ sql: text }, index) =>
          `(${text}) AS p${index}`).join(', ') + ' FROM base ORDER BY rid',
        sql,
      );
      for (const [rid, ...values] of projected) {
        for (const [index, value] of values.entries()) {
          const expected = batch[index].test(rows[rid]);
          if (value !== expected) {
            mismatches.push(`${batch[index].sql} on rid ${rid}: SQL ` +
              `${value}, evaluator ${expected}`);
          }
        }
      }
    }
    assert.deepEqual(mismatches.slice(0, 5), [], `seed ${seed}`);
  });

  await t.test('select identical rows from all three layouts', async () => {
    const mismatches = [];
    await mapLimit(predicates, 4, async (candidate, index) => {
      const expected = expectedRids(candidate);
      for (const table of tables) {
        const actual = await selected(table, candidate.sql);
        if (JSON.stringify(actual) === JSON.stringify(expected)) {
          continue;
        }
        const minimal = await shrink(candidate, async (part) =>
          JSON.stringify(await selected(table, part.sql)) !==
            JSON.stringify(expectedRids(part)));
        const mismatch = { index, table, sql: candidate.sql,
          minimal: minimal.sql,
          missing: expected.filter((rid) => !actual.includes(rid)),
          extra: actual.filter((rid) => !expected.includes(rid)) };
        // Rows lost only because a DOUBLE comparison was pushed down with
        // IEEE semantics (NaN and -0.0 rows) are the known bug checked in
        // the IEEE step; anything else fails here.
        const doubleOnly = /\bf\b/u.test(minimal.sql) &&
          !/\b(?:i|l|d|s|dt|ts|b)\b/u.test(minimal.sql);
        if (doubleOnly && mismatch.extra.length === 0 &&
          mismatch.missing.every((rid) => Number.isNaN(rows[rid].f) ||
            Object.is(rows[rid].f, -0))) {
          doubleMisses.push(`${table} #${index}: ${minimal.sql} lost ` +
            `${mismatch.missing.length}`);
        } else {
          mismatches.push(mismatch);
        }
      }
    });
    assert.deepEqual(mismatches, [], `seed ${seed}`);
  });

  await t.test('prune with the TypeScript client like the SQL engine does', async () => {
    const clientRandom = seededRandom(seed + 1);
    const mismatches = [];
    for (let index = 0; index < clientPredicateCount; index += 1) {
      const { where, test: matches } = icebergPredicate(clientRandom, rows);
      const expected = rows.filter(matches).map(({ rid }) => rid);
      for (const name of ['part', 'evolved']) {
        // Polaris has no scan-planning endpoint; see the skipped step.
        for (const planning of ['client']) {
          const scanned = (await collect(catalog.scan(
            { namespace: ['prune'], name },
            { where, columns: ['rid'], planning },
          ))).map(({ rid }) => rid).sort((left, right) => left - right);
          if (JSON.stringify(scanned) !== JSON.stringify(expected)) {
            mismatches.push({ index, name, planning,
              where: JSON.stringify(where, (_, value) =>
                (typeof value === 'bigint' ? `${value}n` : value)),
              missing: expected.filter((rid) => !scanned.includes(rid)),
              extra: scanned.filter((rid) => !expected.includes(rid)) });
          }
        }
      }
    }
    assert.deepEqual(mismatches, [], `seed ${seed + 1}`);
  });

  await t.test('prune with server-side scan planning', {
    skip: 'UNSUPPORTED Polaris: no REST scan-planning endpoints ' +
      '(planTableScan is not advertised in /v1/config)',
  }, () => {});

  await t.test('apply SQL double semantics to IEEE literal predicates', {
    todo: 'BUG Iceberg Java: Spark pushes DOUBLE comparisons (decimal ' +
      'literals folded to doubles included) into Iceberg, whose metrics ' +
      'evaluators and Parquet row-group filters use IEEE/Java order: NaN ' +
      'never matches an ordered comparison and Double.compare(-0.0, 0.0) ' +
      '< 0. Files are pruned that hold rows Spark semantics select (NaN ' +
      'largest, -0.0 = 0.0): with one file holding only NaN, SELECT ' +
      'COUNT(*) WHERE f > 1.0 returns 0; with one file holding only -0.0, ' +
      'WHERE f = 0.0 returns 0 and DELETE WHERE f = 0.0 keeps the row',
  }, async (st) => {
    // Minimal predicates the fuzzer shrank to when IEEE literals were on.
    const cases = [
      ['f = 0.0E0', (value) => compareDoubles(value, 0) === 0],
      ['f < 0.0E0', (value) => compareDoubles(value, 0) < 0],
      ['f > 1.0E0', (value) => compareDoubles(value, 1) > 0],
      ['f >= -0.0E0', (value) => compareDoubles(value, 0) >= 0],
      ['f NOT IN (0.0E0)', (value) => compareDoubles(value, 0) !== 0],
      ['f <> 0.0E0', (value) => compareDoubles(value, 0) !== 0],
      ['-2.25E0 < f', (value) => compareDoubles(value, -2.25) > 0],
    ];
    const wrong = [];
    for (const [where, holds] of cases) {
      const expected = rows.filter(({ f }) => f !== null && holds(f))
        .map(({ rid }) => rid);
      for (const table of tables) {
        const actual = await selected(table, where);
        if (JSON.stringify(actual) !== JSON.stringify(expected)) {
          wrong.push(`${table}: ${where} -> ${actual.length} rows, ` +
            `expected ${expected.length}`);
        }
      }
    }
    // The same predicate in a DELETE removes the wrong rows.
    await lake.execute('CREATE TABLE doubles AS SELECT rid, f FROM base',
      sql);
    await lake.execute('DELETE FROM doubles WHERE f = 0.0E0', sql);
    const survivors = (await lake.rows(
      'SELECT COUNT(*) FROM doubles WHERE f = 0.0', sql))[0][0];
    if (survivors !== 0n) {
      wrong.push(`DELETE WHERE f = 0.0E0 left ${survivors} zero rows`);
    }
    // What the fuzz above saw on the partitioned layouts.
    st.diagnostic(`${doubleMisses.length} fuzz predicates lost NaN or -0.0 ` +
      `rows: ${doubleMisses.slice(0, 4).join(' | ')}`);
    assert.deepEqual({ wrong, doubleMisses }, { wrong: [], doubleMisses: [] });
  });

  await t.test('keep the server free of errors', () => {
    lake.assertNoServerErrors();
  });
});
