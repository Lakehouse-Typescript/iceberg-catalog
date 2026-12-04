// Shared helpers for the opt-in engine interop workflows (cases 241-248).
//
// Each case starts the same SQLite-backed catalog as the other scenario
// suites and attaches a second engine to its REST endpoint. DuckDB runs as
// a CLI process (DuckDB 2.0+ with the iceberg extension installed). Set
// ICEBERG_DUCKDB_BIN to that CLI; without it every case is skipped.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { engineerToken } from '../scenarios-pipelines/pipeline.mjs';

export * from '../scenarios-jvm-migration/migration.mjs';

const run = promisify(execFile);
export const duckdbBin = process.env.ICEBERG_DUCKDB_BIN;
export const skip = !duckdbBin && 'Set ICEBERG_DUCKDB_BIN to a DuckDB CLI';

/** Statements that attach the catalog as `lake`, in UTC. */
export function attach(base, token = engineerToken) {
  return [
    "SET TimeZone = 'UTC';",
    'LOAD iceberg;',
    `CREATE SECRET lake_secret (TYPE ICEBERG, TOKEN '${token}');`,
    `ATTACH 'warehouse' AS lake (TYPE ICEBERG, URI '${base}', ` +
      "SECRET lake_secret, ACCESS_DELEGATION_MODE 'none');",
  ].join('\n');
}

/**
 * Runs a DuckDB script against the catalog and returns the rows of its
 * last statement. Rejects with DuckDB's error text when the script fails.
 */
export async function duckdb(lake, script) {
  try {
    const { stdout } = await run(duckdbBin, [
      '-no-agent', '-json', '-c', `${attach(lake.base)}\n${script}`,
    ], { maxBuffer: 256 * 1024 * 1024 });
    // Each statement prints one JSON array, possibly over several lines.
    const lines = stdout.trimEnd().split('\n');
    const start = lines.findLastIndex((line) => line.startsWith('['));
    return start < 0 ? [] : JSON.parse(lines.slice(start).join('\n'));
  } catch (error) {
    throw new Error((error.stderr || error.message).trim());
  }
}

/** Runs a DuckDB statement, retrying Iceberg commit conflicts. */
export async function duckdbWithRetries(lake, script, attempts = 30) {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await duckdb(lake, script);
    } catch (error) {
      if (attempt >= attempts || !/conflict|409|CommitFailed|retry/iu
        .test(error.message)) {
        throw error;
      }
    }
  }
}

/**
 * Normalizes a UTC timestamp from either engine to
 * `YYYY-MM-DDThh:mm:ss[.fraction]` with trailing fraction zeros removed.
 * DuckDB prints `YYYY-MM-DD hh:mm:ss[.ffffff]+00`; the SQL endpoint prints
 * `YYYY-MM-DDThh:mm:ss[.ffffff]`.
 */
export function utc(text) {
  if (text === null || text === undefined) {
    return null;
  }
  const match = new RegExp('^(-?\\d{4,}-\\d\\d-\\d\\d)[ T]' +
    '(\\d\\d:\\d\\d:\\d\\d)(?:\\.(\\d+))?(?:\\+00(?::?00)?|Z)?$', 'u')
    .exec(String(text));
  assert.ok(match, `not a UTC timestamp: ${text}`);
  const fraction = (match[3] ?? '').replace(/0+$/u, '');
  return `${match[1]}T${match[2]}${fraction ? `.${fraction}` : ''}`;
}
