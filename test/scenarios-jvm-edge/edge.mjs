// Shared helpers for the opt-in JVM edge-case workflows (cases 279-308).
//
// These cases continue the JVM-migration persona: a data engineer who ran
// Polaris, Lakekeeper, Spark, Iceberg Java, and Kafka Connect for years and
// now runs the TypeScript stack in production for the first time. They reuse
// the JVM-migration harness (a real SQLite-backed catalog server on a
// loopback port, the `iceberg-typescript` REST client, server-side and
// in-process `iceberg-sql`, and the real `lakehouse-kafka` sink) and add the
// operational pieces those engineers reach for: a second catalog replica on
// the same database, a process that holds the catalog database lock, and a
// storage volume that turns read-only.
//
// The usual overrides apply: ICEBERG_CATALOG_DIST, LAKEHOUSE_KAFKA_TS_DIST,
// and DELTA_LAKE_TS_DIST select other builds.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  bearerToken,
  createSQLiteCatalogServer,
  decodeSqlValue,
  engineerToken,
} from '../scenarios-jvm-migration/migration.mjs';

export * from '../scenarios-jvm-migration/migration.mjs';

/** Authorization management that allows everything, as the harness uses. */
export const allowAll = {
  registry: {},
  grantStore: {},
  catalogRoleStore: {},
  auditStore: {},
  authorize: async () => true,
};

/** A 48-byte page-token key shared by replicas of one deployment. */
export const sharedPageTokenKey =
  'replica-page-token-key-0123456789abcdef-shared!';

/**
 * Starts another catalog server on the same SQLite database and warehouse as
 * `lake`, as a second Polaris replica behind a load balancer would run.
 */
export async function startReplica(t, lake, extra = {}) {
  const server = await createSQLiteCatalogServer({
    database: join(lake.directory, 'catalog.sqlite'),
    warehouse: lake.warehouse,
    authenticate: bearerToken(engineerToken),
    authorizationManagement: allowAll,
    sql: { writeEnabled: true },
    logger: () => {},
    ...extra,
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(() => server.close());
  const base = `http://127.0.0.1:${address.port}`;
  return { server, base, ...replicaClient(base) };
}

/** Raw REST and SQL calls against another server base URL. */
export function replicaClient(base) {
  const headers = (extra = {}) => ({
    authorization: `Bearer ${engineerToken}`,
    'content-type': 'application/json',
    ...extra,
  });
  return {
    async sql(query, { namespace = ['default'], mode, parameters = [] } = {}) {
      const response = await fetch(`${base}/v1/sql`, {
        method: 'POST',
        headers: headers(),
        body: JSON.stringify({
          query,
          mode: mode ?? (/^\s*(?:SELECT|WITH)\b/iu.test(query)
            ? 'query'
            : 'execute'),
          namespace,
          parameters,
        }),
      });
      const text = await response.text();
      const body = text ? JSON.parse(text) : {};
      return {
        status: response.status,
        body,
        rows: body.rows ? decodeSqlValue(body.rows) : undefined,
      };
    },
    async rest(method, path, body, extra = {}) {
      const response = await fetch(`${base}${path}`, {
        method,
        headers: headers(extra),
        ...(body !== undefined && { body: stringifyIcebergJson(body) }),
      });
      const text = await response.text();
      return {
        status: response.status,
        headers: response.headers,
        body: text ? parseIcebergJson(text) : undefined,
      };
    },
    connect(options = {}) {
      return RestCatalog.connect(base, {
        token: engineerToken,
        allowLocalFileIO: true,
        ...options,
      });
    },
  };
}

/** Status and parsed body of one `POST /v1/sql` call, never asserting. */
export async function sqlStatus(lake, query, options = {}) {
  const mode = options.mode ??
    (/^\s*(?:SELECT|WITH|SHOW|EXPLAIN|VALUES)\b/iu.test(query)
      ? 'query'
      : 'execute');
  const response = await lake.sqlRequest(query, { ...options, mode });
  const text = await response.text();
  let body;
  try {
    body = text ? JSON.parse(text) : {};
  } catch {
    body = { raw: text };
  }
  return { status: response.status, body, headers: response.headers };
}

/** A single-column bigint result as a JavaScript number. */
export async function scalar(lake, query, options) {
  const [[value]] = await lake.rows(query, options);
  return typeof value === 'bigint' ? Number(value) : value;
}

/**
 * Holds an exclusive lock on a SQLite database from another process, as a
 * backup job or a second replica in the middle of a commit would. Resolves
 * once the lock is held; `released` resolves when the process lets go.
 */
export async function holdDatabaseLock(database, milliseconds) {
  const child = spawn(process.execPath, ['--no-warnings', '-e', `
    const { DatabaseSync } = require('node:sqlite');
    const db = new DatabaseSync(process.argv[1]);
    db.exec('PRAGMA busy_timeout = 10000');
    db.exec('BEGIN EXCLUSIVE');
    process.stdout.write('locked\\n');
    setTimeout(() => {
      db.exec('COMMIT');
      db.close();
      process.stdout.write('released\\n');
    }, Number(process.argv[2]));
  `, database, String(milliseconds)], {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: { ...process.env, NODE_OPTIONS: '' },
  });
  let output = '';
  const lockedAt = new Promise((resolve, reject) => {
    child.stdout.on('data', (chunk) => {
      output += chunk;
      if (output.includes('locked')) {
        resolve(performance.now());
      }
    });
    child.once('error', reject);
    child.once('exit', (code) => {
      if (!output.includes('locked')) {
        reject(new Error(`lock holder exited with ${code}`));
      }
    });
  });
  const released = once(child, 'exit').then(([code]) => {
    assert.equal(code, 0, 'the lock holder failed');
    return performance.now();
  });
  return { lockedAt: await lockedAt, released };
}

/** Snapshot IDs of the main branch, from the root to the current head. */
export function mainLineage(metadata) {
  const byId = new Map(metadata.snapshots.map((snapshot) =>
    [String(snapshot['snapshot-id']), snapshot]));
  const lineage = [];
  let current = metadata['current-snapshot-id'];
  while (current !== undefined && current !== null && current !== -1n &&
    byId.has(String(current))) {
    lineage.unshift(String(current));
    current = byId.get(String(current))['parent-snapshot-id'];
  }
  return lineage;
}

/** Waits until `probe` returns a truthy value, polling every 25 ms. */
export async function eventually(probe, { timeoutMs = 10_000 } = {}) {
  const deadline = performance.now() + timeoutMs;
  for (;;) {
    const value = await probe();
    if (value) {
      return value;
    }
    if (performance.now() > deadline) {
      throw new Error('condition not reached in time');
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

/** True when the current process can bypass file permissions. */
export const runsAsRoot = typeof process.getuid === 'function' &&
  process.getuid() === 0;

/**
 * Rewrites a Parquet footer without field IDs or key-value metadata, so the
 * file looks like a pyarrow or DuckDB export rather than an Iceberg write.
 * The footer is Thrift compact protocol; data pages are left untouched.
 */
export function stripParquetFieldIds(bytes) {
  const buffer = Buffer.from(bytes);
  assert.equal(buffer.subarray(-4).toString('latin1'), 'PAR1');
  const length = buffer.readUInt32LE(buffer.length - 8);
  const start = buffer.length - 8 - length;
  const footer = buffer.subarray(start, buffer.length - 8);
  let position = 0;
  let out = [];
  const readByte = () => footer[position++];
  const readVarint = () => {
    let result = 0n;
    let shift = 0n;
    for (;;) {
      const byte = readByte();
      result |= BigInt(byte & 0x7f) << shift;
      if (!(byte & 0x80)) {return result;}
      shift += 7n;
    }
  };
  const writeVarint = (value) => {
    let rest = BigInt(value);
    do {
      let byte = Number(rest & 0x7fn);
      rest >>= 7n;
      if (rest) {byte |= 0x80;}
      out.push(byte);
    } while (rest);
  };
  const copyValue = (type, rules, inCollection) => {
    switch (type) {
      case 1: case 2:
        if (inCollection) {out.push(readByte());}
        return;
      case 3: out.push(readByte()); return;
      case 4: case 5: case 6: writeVarint(readVarint()); return;
      case 7: for (let index = 0; index < 8; index += 1) {out.push(readByte());}
        return;
      case 8: {
        const size = Number(readVarint());
        writeVarint(size);
        for (let index = 0; index < size; index += 1) {out.push(readByte());}
        return;
      }
      case 9: case 10: {
        const header = readByte();
        const element = header & 0x0f;
        let size = header >> 4;
        if (size === 15) {size = Number(readVarint());}
        if (size < 15) {
          out.push((size << 4) | element);
        } else {
          out.push(0xf0 | element);
          writeVarint(size);
        }
        for (let index = 0; index < size; index += 1) {
          copyValue(element, rules?.element, true);
        }
        return;
      }
      case 11: {
        const size = Number(readVarint());
        writeVarint(size);
        if (!size) {return;}
        const kinds = readByte();
        out.push(kinds);
        for (let index = 0; index < size; index += 1) {
          copyValue(kinds >> 4, undefined, true);
          copyValue(kinds & 0x0f, undefined, true);
        }
        return;
      }
      case 12: copyStruct(rules); return;
      default: throw new Error(`unknown Thrift type ${type}`);
    }
  };
  const copyStruct = (rules) => {
    let lastIn = 0;
    let lastOut = 0;
    for (;;) {
      const header = readByte();
      const type = header & 0x0f;
      if (type === 0) {
        out.push(0);
        return;
      }
      const delta = header >> 4;
      let id;
      if (delta) {
        id = lastIn + delta;
      } else {
        const zigzag = readVarint();
        id = Number((zigzag >> 1n) ^ -(zigzag & 1n));
      }
      lastIn = id;
      if (rules?.drop?.has(id)) {
        const kept = out;
        out = [];
        copyValue(type, undefined, false);
        out = kept;
        continue;
      }
      const gap = id - lastOut;
      if (gap > 0 && gap <= 15) {
        out.push((gap << 4) | type);
      } else {
        out.push(type);
        writeVarint((BigInt(id) << 1n) ^ (BigInt(id) >> 63n));
      }
      lastOut = id;
      copyValue(type, rules?.children?.[id], false);
    }
  };
  // FileMetaData: drop key_value_metadata (5); in each schema element (2)
  // drop field_id (9).
  copyStruct({
    drop: new Set([5]),
    children: { 2: { element: { drop: new Set([9]) } } },
  });
  const rewritten = Buffer.from(out);
  const size = Buffer.alloc(4);
  size.writeUInt32LE(rewritten.length);
  return Buffer.concat([buffer.subarray(0, start), rewritten, size,
    Buffer.from('PAR1')]);
}

/** The file URL of the catalog build's entry module, for child processes. */
export function catalogIndexUrl() {
  return process.env.ICEBERG_CATALOG_DIST
    ? new URL('index.js', pathToFileURL(
      `${resolve(process.env.ICEBERG_CATALOG_DIST)}/`)).href
    : new URL('../../dist/index.js', import.meta.url).href;
}

/**
 * Starts a catalog server in a child process with its own TZ environment,
 * as a container whose image sets a local zone would run it.
 */
export async function startZonedServer(t, directory, zone) {
  const script = `
    const { createSQLiteCatalogServer, bearerToken } =
      await import(process.env.EDGE_CATALOG_INDEX);
    const server = await createSQLiteCatalogServer({
      database: process.argv[1],
      warehouse: process.argv[2],
      authenticate: bearerToken(process.argv[3]),
      sql: { writeEnabled: true },
      authorizationManagement: {
        registry: {}, grantStore: {}, catalogRoleStore: {}, auditStore: {},
        authorize: async () => true,
      },
      logger: () => {},
    });
    const { port } = await server.listen(0, '127.0.0.1');
    process.stdout.write(JSON.stringify({
      port,
      zone: Intl.DateTimeFormat().resolvedOptions().timeZone,
      offset: new Date('2026-06-01T00:00:00Z').getTimezoneOffset(),
    }) + '\\n');
    process.stdin.on('end', () => server.close().then(() => process.exit(0)));
    process.stdin.resume();
  `;
  const child = spawn(process.execPath, ['--input-type=module', '-e', script,
    join(directory, `${zone.replaceAll('/', '_')}.sqlite`),
    join(directory, `wh-${zone.replaceAll('/', '_')}`), engineerToken], {
    env: { ...process.env, TZ: zone, EDGE_CATALOG_INDEX: catalogIndexUrl() },
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  t.after(async () => {
    child.stdin.end();
    await once(child, 'exit');
  });
  const [line] = await new Promise((resolveLine, reject) => {
    let buffered = '';
    child.stdout.on('data', (chunk) => {
      buffered += chunk;
      if (buffered.includes('\n')) {resolveLine(buffered.split('\n'));}
    });
    child.once('exit', (code) => reject(new Error(`server exited ${code}`)));
  });
  const info = JSON.parse(line);
  return { ...info, ...replicaClient(`http://127.0.0.1:${info.port}`) };
}
