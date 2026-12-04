// Shared helpers for the opt-in "bulletproof" workflows (cases 321-350).
//
// The persona is the same data engineer as in cases 121-320: years of
// Polaris, Lakekeeper, Spark, Iceberg Java, and Kafka Connect, now running
// the TypeScript stack (iceberg-catalog, iceberg-sql, iceberg-typescript,
// lakehouse-kafka) for the first time. These cases reuse the JVM edge-case
// harness (a real SQLite-backed catalog server on a loopback port) and add a
// fault-injecting HTTP proxy, so races that Iceberg Java's commit validation
// used to catch can be replayed deterministically: hold a commit until
// another writer lands, lose a response after the server committed, or slow
// the catalog down until Kafka rebalances.
//
// The usual overrides apply: ICEBERG_CATALOG_DIST, LAKEHOUSE_KAFKA_TS_DIST,
// DELTA_LAKE_TS_DIST, and PARQUET_TS_DIST select other builds. `run.sh`
// points all of them at the private compiles that `build-private.sh` makes.
import assert from 'node:assert/strict';
import { createServer, request as httpRequest } from 'node:http';
import { once } from 'node:events';
import { RestCatalog } from 'iceberg-typescript/rest';
import { engineerToken, replicaClient } from '../scenarios-jvm-edge/edge.mjs';

export * from '../scenarios-jvm-edge/edge.mjs';

const hopByHop = new Set([
  'connection', 'keep-alive', 'proxy-connection', 'transfer-encoding',
  'upgrade', 'te', 'trailer', 'content-length', 'host',
]);

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

function forward(upstream, info) {
  return new Promise((resolve, reject) => {
    const headers = Object.fromEntries(Object.entries(info.headers)
      .filter(([name]) => !hopByHop.has(name)));
    const outgoing = httpRequest({
      host: upstream.hostname,
      port: upstream.port,
      method: info.method,
      path: info.path,
      headers: { ...headers, 'content-length': info.body.length },
    }, async (response) => {
      try {
        const chunks = [];
        for await (const chunk of response) {
          chunks.push(chunk);
        }
        resolve({
          status: response.statusCode,
          headers: response.headers,
          body: Buffer.concat(chunks),
        });
      } catch (error) {
        reject(error);
      }
    });
    outgoing.once('error', reject);
    outgoing.end(info.body);
  });
}

function reply(response, status, headers, body) {
  const kept = Object.fromEntries(Object.entries(headers ?? {})
    .filter(([name]) => !hopByHop.has(name)));
  response.writeHead(status, { ...kept, 'content-length': body.length });
  response.end(body);
}

/** A request as the proxy saw it; `json()` parses the body exactly. */
function describe(request, body) {
  const url = new URL(request.url, 'http://proxy');
  return {
    method: request.method,
    path: request.url,
    pathname: url.pathname,
    headers: request.headers,
    body,
    text: () => body.toString('utf8'),
    json: () => JSON.parse(body.toString('utf8')),
  };
}

/** True for an Iceberg REST table commit (`POST .../tables/{table}`). */
export function isTableCommit(info, table) {
  if (info.method !== 'POST') {
    return false;
  }
  const match = /\/namespaces\/[^/]+\/tables\/([^/?]+)$/u.exec(info.pathname);
  return match !== null &&
    (table === undefined || decodeURIComponent(match[1]) === table);
}

/** True for a multi-table commit (`POST .../transactions/commit`). */
export function isTransactionCommit(info) {
  return info.method === 'POST' &&
    info.pathname.endsWith('/transactions/commit');
}

/** True for a server-side SQL request whose text matches `pattern`. */
export function isSql(info, pattern) {
  if (info.method !== 'POST' || !info.pathname.endsWith('/sql')) {
    return false;
  }
  return pattern === undefined || pattern.test(info.json().query ?? '');
}

/**
 * Starts an HTTP proxy in front of a catalog server, the way an ingress, a
 * service mesh sidecar, or a flaky VPN would sit in front of Polaris.
 *
 * Every request is buffered and forwarded unchanged unless a rule matches:
 *
 * - `hold(match)` parks the first matching request until the test decides.
 *   `gate.arrived` resolves with the request once it is parked. Then call
 *   `gate.release()` to forward it, `gate.release('lose-response')` to
 *   forward it and cut the client connection after the server answered,
 *   `gate.release({ status: 504 })` to forward it and answer 504 instead,
 *   `gate.release('refuse')` to cut the connection without forwarding, or
 *   `gate.release({ status: 503, forward: false })` to answer without
 *   forwarding. `gate.upstream` resolves with the server's real answer.
 * - `fault(match, action, { times })` applies one of those actions to the
 *   next `times` matching requests without parking them.
 * - `delay(match, milliseconds, { times })` adds latency before forwarding.
 *
 * `proxy.log` records every request with the status the client saw (or
 * `'lost'`), and `proxy.clear()` removes all rules.
 */
export async function startProxy(t, target) {
  const upstream = new URL(target);
  const rules = [];
  const log = [];
  const sockets = new Set();
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) {
      chunks.push(chunk);
    }
    const info = describe(request, Buffer.concat(chunks));
    const entry = { method: info.method, path: info.path, status: undefined };
    log.push(entry);
    let action = 'forward';
    const rule = rules.find((candidate) =>
      candidate.remaining > 0 && candidate.match(info));
    if (rule) {
      rule.remaining -= 1;
      action = await rule.decide(info);
    }
    const act = typeof action === 'string' ? { kind: action } : {
      kind: action.forward === false ? 'answer' : 'replace', ...action,
    };
    try {
      if (act.kind === 'refuse') {
        entry.status = 'lost';
        request.socket.destroy();
        rule?.upstream?.resolve(undefined);
        return;
      }
      if (act.kind === 'answer') {
        entry.status = act.status;
        rule?.upstream?.resolve(undefined);
        reply(response, act.status, { 'content-type': 'text/plain' },
          Buffer.from(act.body ?? `proxy answered ${act.status}`));
        return;
      }
      const answer = await forward(upstream, info);
      rule?.upstream?.resolve(answer);
      if (act.kind === 'lose-response') {
        entry.status = 'lost';
        request.socket.destroy();
        return;
      }
      if (act.kind === 'replace') {
        entry.status = act.status;
        reply(response, act.status, { 'content-type': 'text/html' },
          Buffer.from(act.body ?? '<html><body>504 Gateway Time-out' +
            '</body></html>'));
        return;
      }
      entry.status = answer.status;
      reply(response, answer.status, answer.headers, answer.body);
    } catch (error) {
      entry.status = 'lost';
      rule?.upstream?.reject?.(error);
      request.socket.destroy();
    }
  });
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const base = `http://127.0.0.1:${server.address().port}`;
  const stop = async () => {
    for (const rule of rules) {
      rule.cancel?.();
    }
    for (const socket of sockets) {
      socket.destroy();
    }
    server.close();
    await once(server, 'close').catch(() => {});
  };
  t.after(stop);

  const proxy = {
    base,
    log,
    stop,
    clear() {
      for (const rule of rules.splice(0)) {
        rule.cancel?.();
      }
    },
    hold(match) {
      const arrived = deferred();
      const decision = deferred();
      const upstreamAnswer = deferred();
      upstreamAnswer.promise.catch(() => {});
      const rule = {
        match,
        remaining: 1,
        upstream: upstreamAnswer,
        decide(info) {
          arrived.resolve(info);
          return decision.promise;
        },
        cancel() {
          decision.resolve('refuse');
        },
      };
      rules.push(rule);
      return {
        arrived: arrived.promise,
        upstream: upstreamAnswer.promise,
        release(action = 'forward') {
          decision.resolve(action);
          return upstreamAnswer.promise;
        },
      };
    },
    fault(match, action, { times = 1 } = {}) {
      const upstreamAnswer = deferred();
      upstreamAnswer.promise.catch(() => {});
      rules.push({
        match,
        remaining: times,
        upstream: upstreamAnswer,
        decide: () => action,
      });
    },
    delay(match, milliseconds, { times = Infinity } = {}) {
      const timers = new Set();
      rules.push({
        match,
        remaining: times,
        decide: () => new Promise((resolve) => {
          const timer = setTimeout(() => {
            timers.delete(timer);
            resolve('forward');
          }, typeof milliseconds === 'function'
            ? milliseconds()
            : milliseconds);
          timers.add(timer);
        }),
        cancel() {
          for (const timer of timers) {
            clearTimeout(timer);
          }
        },
      });
    },
    /** An `iceberg-typescript` REST client that talks through the proxy. */
    connect(options = {}) {
      return RestCatalog.connect(base, {
        token: engineerToken,
        allowLocalFileIO: true,
        ...options,
      });
    },
    ...Object.fromEntries(Object.entries(replicaClient(base))
      .filter(([name]) => name !== 'connect')),
  };
  return proxy;
}

/** `[rows, distinct Kafka coordinates]` of a bronze table, as numbers. */
export async function exactlyOnceCounts(lake, table, options) {
  const [[rows, distinct]] = await lake.rows(
    `SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) FROM ${
      table}`,
    options,
  );
  return [Number(rows), Number(distinct)];
}

/** Asserts that a bronze table holds every produced record exactly once. */
export async function assertExactlyOnce(lake, table, produced, options) {
  assert.deepEqual(await exactlyOnceCounts(lake, table, options),
    [produced, produced], `${table} is not exactly-once`);
}

/** Every data and delete file a table's current snapshot references. */
export async function liveFiles(lake, table, options) {
  const rows = await lake.rows(`SELECT file_path FROM ${table}.all_files`,
    options);
  return [...new Set(rows.map(([path]) => path))].sort();
}

/** A deterministic shuffle, so seeded chaos runs replay exactly. */
export function shuffled(values, random) {
  const copy = [...values];
  for (let index = copy.length - 1; index > 0; index -= 1) {
    const other = Math.floor(random.next() * (index + 1));
    [copy[index], copy[other]] = [copy[other], copy[index]];
  }
  return copy;
}
