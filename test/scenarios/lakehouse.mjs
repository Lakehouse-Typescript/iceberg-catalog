// Shared harness for the edge-case scenario workflows.
//
// Each scenario starts a real catalog server on a loopback port, then drives
// it the way a data platform would: the Iceberg REST API over HTTP, the
// server-side SQL endpoint, the `iceberg-typescript` REST client, and an
// in-process `iceberg-sql` session attached to that client.
//
// The catalog build is loaded from `dist/` by default. Set
// ICEBERG_CATALOG_DIST to a directory (or file URL) holding another build of
// `src/` to test that build instead; import catalog modules through
// `catalogModule()` so the override applies everywhere.
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import { SqlSession, icebergRestCatalog } from 'iceberg-sql';

const distRoot = process.env.ICEBERG_CATALOG_DIST
  ? pathToFileURL(`${resolve(process.env.ICEBERG_CATALOG_DIST)}/`)
  : new URL('../../dist/', import.meta.url);

const deltaDistRoot = process.env.DELTA_LAKE_TS_DIST
  ? pathToFileURL(`${resolve(process.env.DELTA_LAKE_TS_DIST)}/`)
  : new URL('../../../delta-lake-ts/dist/', import.meta.url);
const deltaModule = new URL('index.js', deltaDistRoot).href;

export async function createDeltaTable(...args) {
  const { createTable } = await import(deltaModule);
  return createTable(...args);
}

export async function openDeltaTable(...args) {
  const { openTable } = await import(deltaModule);
  return openTable(...args);
}

/** Imports a module of the catalog build, for example `catalog/types.js`. */
export function catalogModule(path = 'index.js') {
  return import(new URL(path, distRoot).href);
}

const catalog = await catalogModule();
const { encodeSqlValue } = await catalogModule('catalog/sql/codec-encode.js');
export const {
  bearerToken,
  createSQLiteCatalogServer,
  createSQLiteMultiWarehouseServer,
} = catalog;

export const engineerToken =
  'workflow-data-engineer-token-0123456789abcdef0123456789';

/** Deterministic PRNG so every workflow run builds the same data set. */
export function seededRandom(seed) {
  let state = seed >>> 0;
  const next = () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = state;
    mixed = Math.imul(mixed ^ (mixed >>> 15), mixed | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
  };
  return {
    next,
    integer: (minimum, maximum) =>
      minimum + Math.floor(next() * (maximum - minimum + 1)),
    pick: (values) => values[Math.floor(next() * values.length)],
    chance: (probability) => next() < probability,
  };
}

/** Formats integer cents as an exact decimal string with two places. */
export function money(cents) {
  const value = BigInt(cents);
  const sign = value < 0n ? '-' : '';
  const absolute = value < 0n ? -value : value;
  const whole = absolute / 100n;
  const fraction = String(absolute % 100n).padStart(2, '0');
  return `${sign}${whole}.${fraction}`;
}

/** Parses an exact decimal string into integer units at the given scale. */
export function units(text, scale = 2) {
  const match = /^(-?)(\d+)(?:\.(\d+))?$/u.exec(text);
  assert.ok(match, `Expected a decimal string, got ${text}`);
  const fraction = (match[3] ?? '').padEnd(scale, '0');
  assert.equal(fraction.length, scale, `Unexpected scale in ${text}`);
  const value = BigInt(match[2] + fraction);
  return match[1] === '-' ? -value : value;
}

export function isoDate(epochDay) {
  return new Date(epochDay * 86_400_000).toISOString().slice(0, 10);
}

export function epochDay(text) {
  return Math.floor(Date.parse(`${text}T00:00:00Z`) / 86_400_000);
}

export function sqlDate(value) {
  return { $type: 'date', value };
}

export function sqlTimestamp(value) {
  return { $type: 'timestamp', value, withTimeZone: true };
}

function encodeParameter(value) {
  return typeof value === 'bigint'
    ? { $type: 'bigint', value: value.toString() }
    : value;
}

/**
 * Decodes the HTTP SQL wire format into plain values: bigints stay exact,
 * decimals, dates, and timestamps stay as their canonical strings.
 */
export function decodeSqlValue(value) {
  if (Array.isArray(value)) {
    return value.map(decodeSqlValue);
  }
  if (value === null || typeof value !== 'object') {
    return value;
  }
  switch (value.$type) {
    case 'bigint':
      return BigInt(value.value);
    case 'decimal':
    case 'date':
    case 'timestamp':
      return value.value;
    case 'double':
      return Number(value.value);
    case undefined:
      return Object.fromEntries(
        Object.entries(value).map(([key, item]) => [key, decodeSqlValue(item)]),
      );
    default:
      return value;
  }
}

/** Normalizes in-process `iceberg-sql` rows to the HTTP SQL representation. */
export function normalizeSqlRows(rows) {
  return decodeSqlValue(encodeSqlValue(rows));
}

export async function collect(iterable) {
  const rows = [];
  for await (const row of iterable) {
    rows.push(row);
  }
  return rows;
}

export async function mapLimit(values, limit, work) {
  const results = new Array(values.length);
  let index = 0;
  const workers = Array.from({ length: Math.min(limit, values.length) },
    async () => {
      while (index < values.length) {
        const current = index;
        index += 1;
        results[current] = await work(values[current], current);
      }
    });
  await Promise.all(workers);
  return results;
}

export function namespacePath(namespace) {
  return namespace.map(encodeURIComponent).join('%1F');
}

class Lakehouse {
  constructor(base, directory, warehouse, server, serverErrors) {
    this.base = base;
    this.directory = directory;
    this.warehouse = warehouse;
    this.server = server;
    this.serverErrors = serverErrors;
  }

  headers(token = engineerToken, extra = {}) {
    return {
      ...(token !== undefined && { authorization: `Bearer ${token}` }),
      'content-type': 'application/json',
      ...extra,
    };
  }

  async fetchRequest(input, init, retryDroppedConnection = false) {
    try {
      return await fetch(input, init);
    } catch (error) {
      if (
        !retryDroppedConnection || !(error instanceof TypeError) ||
        error.message !== 'fetch failed'
      ) {
        throw error;
      }
      return fetch(input, init);
    }
  }

  /** Sends an Iceberg REST request and parses 64-bit IDs exactly. */
  async rest(method, path, body, options = {}) {
    const response = await this.fetchRequest(`${this.base}${path}`, {
      method,
      headers: this.headers(options.token ?? engineerToken, options.headers),
      ...(body !== undefined && { body: stringifyIcebergJson(body) }),
    }, method === 'GET');
    const text = await response.text();
    return {
      status: response.status,
      headers: response.headers,
      body: text ? parseIcebergJson(text) : undefined,
    };
  }

  async sqlRequest(query, options = {}) {
    const prefix = options.prefix ? `/${options.prefix}` : '';
    const mode = options.mode ?? 'query';
    const response = await this.fetchRequest(`${this.base}/v1${prefix}/sql`, {
      method: 'POST',
      headers: this.headers(options.token ?? engineerToken, {
        ...(options.accept && { accept: options.accept }),
      }),
      body: JSON.stringify({
        query,
        mode,
        namespace: options.namespace ?? ['default'],
        parameters: (options.parameters ?? []).map(encodeParameter),
      }),
    }, mode === 'query');
    return response;
  }

  /** Runs a read query through `POST /v1/sql` and returns decoded rows. */
  async query(query, options = {}) {
    const response = await this.sqlRequest(query, options);
    const body = await response.json();
    assert.equal(
      response.status,
      200,
      `SQL query failed: ${query}\n${JSON.stringify(body)}`,
    );
    return {
      columns: body.columns.map(({ name }) => name),
      types: body.columns.map(({ icebergType, type }) => icebergType ?? type),
      rows: decodeSqlValue(body.rows),
    };
  }

  async rows(query, options = {}) {
    return (await this.query(query, options)).rows;
  }

  /** Runs a mutation through `POST /v1/sql` in execute mode. */
  async execute(query, options = {}) {
    const response = await this.sqlRequest(query, {
      ...options,
      mode: 'execute',
    });
    const body = await response.json();
    assert.equal(
      response.status,
      200,
      `SQL statement failed: ${query}\n${JSON.stringify(body)}`,
    );
    return decodeSqlValue(body);
  }

  /** Returns the HTTP status and decoded error body of a rejected SQL call. */
  async sqlFailure(query, options = {}) {
    const response = await this.sqlRequest(query, options);
    const body = await response.json();
    assert.notEqual(response.status, 200, `Expected ${query} to fail`);
    return { status: response.status, error: body.error };
  }

  /** Streams a query as NDJSON frames. */
  async stream(query, options = {}) {
    const response = await this.sqlRequest(query, {
      ...options,
      accept: 'application/x-ndjson',
    });
    assert.equal(response.status, 200);
    assert.match(
      response.headers.get('content-type') ?? '',
      /^application\/x-ndjson/u,
    );
    const frames = (await response.text())
      .split('\n')
      .filter(Boolean)
      .map((line) => decodeSqlValue(JSON.parse(line)));
    return frames;
  }

  /** Connects an `iceberg-typescript` REST client to this catalog. */
  connect(options = {}) {
    return RestCatalog.connect(this.base, {
      token: engineerToken,
      allowLocalFileIO: true,
      ...options,
    });
  }

  /** Attaches an in-process `iceberg-sql` session to a REST client. */
  clientSql(catalog, namespace) {
    return new SqlSession().attachCatalog(
      'lake',
      icebergRestCatalog(catalog),
      namespace,
    );
  }

  /** Removes and returns server error log entries captured so far. */
  takeServerErrors() {
    return this.serverErrors.splice(0);
  }

  assertNoServerErrors() {
    const errors = this.takeServerErrors();
    assert.deepEqual(
      errors.map(({ path, status, message }) => ({ path, status, message })),
      [],
      'The catalog logged unexpected server errors',
    );
  }
}

/**
 * Starts a SQLite-backed catalog server for one workflow and registers its
 * shutdown with the test context.
 */
export async function startLakehouse(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-scenario-'));
  const warehouse = join(directory, 'warehouse');
  const serverErrors = [];
  // Options may be a function of the temporary directory, for servers whose
  // storage roots must live inside it (for example, several warehouses).
  const resolved = typeof options === 'function' ? options(directory) : options;
  const { createServer = createSQLiteCatalogServer, ...serverOptions } =
    resolved;
  const server = await createServer({
    database: join(directory, 'catalog.sqlite'),
    ...(serverOptions.warehouses === undefined && { warehouse }),
    authenticate: bearerToken(engineerToken),
    logger: (entry) => {
      if (entry.level === 'error') {
        serverErrors.push(entry);
      }
    },
    authorizationManagement: { authorize: async () => true },
    sql: { writeEnabled: true },
    ...serverOptions,
  });
  t.after(async () => {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  });
  const address = await server.listen(0, '127.0.0.1');
  return new Lakehouse(
    `http://127.0.0.1:${address.port}`,
    directory,
    warehouse,
    server,
    serverErrors,
  );
}
