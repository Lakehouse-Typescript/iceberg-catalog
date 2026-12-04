import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import {
  generateKeyPairSync,
  randomBytes,
  randomUUID,
  sign,
} from 'node:crypto';
import { once } from 'node:events';
import {
  access,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  stat,
  truncate,
  unlink,
  writeFile,
} from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  Topic,
  bearerToken,
  bronzeSchema,
  catalogIndexUrl,
  catalogModule,
  engineerToken,
  exactlyOnceCounts,
  exists,
  icebergSink,
  isSql,
  isTableCommit,
  liveFiles,
  mainLineage,
  replicaClient,
  seededRandom,
  sharedPageTokenKey,
  startLakehouse,
  startProxy,
  startRestartable,
  withEnvelope,
} from './bulletproof.mjs';

// Day two. The pipelines from cases 321-344 are in production, and the
// engineer now runs the catalog the way their JVM runbook ran Polaris and
// Lakekeeper: logs shipped to a shared Elasticsearch, a PostgreSQL catalog
// behind two replicas, pods that the OOM killer takes down mid-commit, a
// metadata file someone deleted by hand, an S3 bucket instead of a laptop
// disk, and a game day that throws all of it at the stack at once.

/** UUIDv7-shaped Idempotency-Key, as the Iceberg REST spec asks for. */
function uuidV7() {
  const hex = randomUUID().replaceAll('-', '');
  const time = Date.now().toString(16).padStart(12, '0');
  const value = `${time}7${hex.slice(13, 16)}${
    ((parseInt(hex[16], 16) & 0x3) | 0x8).toString(16)}${hex.slice(17, 32)}`;
  return `${value.slice(0, 8)}-${value.slice(8, 12)}-${
    value.slice(12, 16)}-${value.slice(16, 20)}-${value.slice(20)}`;
}

/** An in-memory idempotency store, shared by every replica that uses it. */
function memoryIdempotencyStore() {
  const entries = new Map();
  return {
    entries,
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
        if (existing.fingerprint !== request.fingerprint) {
          return new Response(JSON.stringify({ error: {
            message: 'Idempotency-Key reused with another request',
            type: 'ConflictException', code: 409,
          } }), {
            status: 409,
            headers: { 'content-type': 'application/json' },
          });
        }
        return existing.response.clone();
      }
      const response = await execute();
      if (response.status < 500) {
        entries.set(key, {
          fingerprint: request.fingerprint,
          response: response.clone(),
          text: await response.clone().text(),
        });
      }
      return response;
    },
  };
}

const orderSchema = bronzeSchema([
  { name: 'order_id', required: true, type: 'long' },
  { name: 'customer', required: true, type: 'string' },
  { name: 'cents', required: true, type: 'long' },
]);

const orderValue = (index) => ({
  order_id: index,
  customer: `c-${index % 13}`,
  cents: 100 + (index * 37) % 9_000,
});

const orderMapper = withEnvelope(({ value }) => ({
  order_id: BigInt(value.order_id),
  customer: value.customer,
  cents: BigInt(value.cents),
}));

// ---------------------------------------------------------------------------
// 345

function base64url(value) {
  return Buffer.from(value).toString('base64url');
}

/** A loopback OIDC provider with one RSA key, like a dev Keycloak realm. */
async function startOidcProvider(t) {
  const { privateKey, publicKey } = generateKeyPairSync('rsa', {
    modulusLength: 2048,
  });
  const kid = 'day-two-key';
  const jwk = { ...publicKey.export({ format: 'jwk' }), kid, alg: 'RS256',
    use: 'sig' };
  const state = { up: true };
  const server = createServer((request, response) => {
    if (!state.up) {
      response.writeHead(503).end();
      return;
    }
    const issuer = `http://127.0.0.1:${server.address().port}/realms/lake`;
    if (request.url === '/realms/lake/.well-known/openid-configuration') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ issuer, jwks_uri: `${issuer}/certs` }));
      return;
    }
    if (request.url === '/realms/lake/certs') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ keys: [jwk] }));
      return;
    }
    response.writeHead(404).end();
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const issuer = `http://127.0.0.1:${server.address().port}/realms/lake`;
  const token = (claims, header = {}) => {
    const now = Math.floor(Date.now() / 1000);
    const head = base64url(JSON.stringify({
      alg: 'RS256', typ: 'at+jwt', kid, ...header,
    }));
    const body = base64url(JSON.stringify({
      iss: issuer, aud: 'iceberg-catalog', iat: now, exp: now + 300,
      ...claims,
    }));
    const signature = sign('sha256', Buffer.from(`${head}.${body}`),
      privateKey).toString('base64url');
    return `${head}.${body}.${signature}`;
  };
  return { issuer, token, state };
}

test('345 nothing secret in the logs', async (t) => {
  // Every value that must never reach a log line or an error message.
  const secrets = {
    adminToken: engineerToken,
    analystToken: 'analyst-bearer-6f1d0c2e',
    staleToken: 'expired-bearer-9b8a7c6d',
    basicPassword: 'hunter2-basic-pw',
    propertyKey: 'AKIA-props-secret-5e4d',
    propertyClient: 'client-props-secret-3c2b',
    propertyToken: 'token-props-secret-1a0f',
    oauthSecret: 'oauth-client-secret-8e7d',
    jsonSecret: 'json-body-secret-6c5b',
    vendedSecret: 'vended-secret-access-4a39',
    vendedSession: 'vended-session-token-2817',
    jwtSubject: 'jdoe@example.com',
  };
  const basic = Buffer.from(`alice:${secrets.basicPassword}`)
    .toString('base64');
  const principals = {
    [secrets.adminToken]: 'platform-admin',
    [secrets.analystToken]: 'analyst',
  };
  const logs = [];
  const store = memoryIdempotencyStore();
  const lake = await startLakehouse(t, {
    logger: (entry) => logs.push(entry),
    authenticate: (request) => {
      const token = (request.headers.authorization ?? '')
        .replace(/^Bearer /u, '');
      const subject = principals[token];
      return subject === undefined ? undefined : { subject };
    },
    authorize: async ({ subject }, action, request, resource) => {
      if (subject === 'platform-admin') {
        return true;
      }
      const vault = resource.kind === 'table' &&
        resource.identifier.name === 'vault';
      return action === 'read' && !vault;
    },
    idempotency: { store },
    loadStorageCredentials: async ({ identifier, metadata }) => {
      if (identifier.name === 'broken') {
        throw new Error(`STS timed out with ${secrets.vendedSecret}`);
      }
      return [{
        prefix: metadata.location,
        config: {
          's3.access-key-id': 'ASIA-DAY-TWO',
          's3.secret-access-key': secrets.vendedSecret,
          's3.session-token': secrets.vendedSession,
        },
      }];
    },
  });
  const responses = [];
  const call = async (method, path, {
    token = secrets.adminToken, headers = {}, body, raw,
  } = {}) => {
    const response = await fetch(`${lake.base}${path}`, {
      method,
      headers: {
        ...(token !== undefined && { authorization: `Bearer ${token}` }),
        'content-type': 'application/json',
        ...headers,
      },
      ...(raw !== undefined && { body: raw }),
      ...(body !== undefined && { body: JSON.stringify(body) }),
    });
    const text = await response.text();
    responses.push({ method, path, token, status: response.status, text });
    return { status: response.status, text };
  };
  const sqlAs = (token, query, mode = 'query') => call('POST', '/v1/sql', {
    token,
    body: { query, mode, namespace: ['ops'] },
  });

  // The platform team creates tables the Spark way: credentials in table
  // properties, because that is how the old Hive jobs found their bucket.
  assert.equal((await call('POST', '/v1/namespaces', {
    body: { namespace: ['ops'], properties: {} },
  })).status, 200);
  for (const name of ['vault', 'public_orders', 'broken']) {
    const created = await call('POST', '/v1/namespaces/ops/tables', {
      body: {
        name,
        schema: { type: 'struct', 'schema-id': 0, fields: [
          { id: 1, name: 'id', required: false, type: 'long' },
        ] },
        properties: {
          's3.secret-access-key': secrets.propertyKey,
          'client.secret': secrets.propertyClient,
        },
      },
    });
    assert.equal(created.status, 200, created.text);
  }
  assert.equal((await sqlAs(secrets.adminToken,
    'ALTER TABLE vault SET TBLPROPERTIES (\'token\' = ' +
      `'${secrets.propertyToken}')`, 'execute')).status, 200);
  assert.equal((await sqlAs(secrets.adminToken,
    'INSERT INTO public_orders VALUES (1), (2)', 'execute')).status, 200);

  // Wrong, stale, missing, and Basic credentials.
  for (const headers of [
    { authorization: `Bearer ${secrets.staleToken}` },
    { authorization: `Basic ${basic}` },
    { authorization: `bearer  ${secrets.staleToken} ` },
    { authorization: secrets.staleToken },
  ]) {
    const denied = await call('GET', '/v1/namespaces/ops/tables/vault',
      { token: undefined, headers });
    assert.equal(denied.status, 401);
  }
  assert.equal((await sqlAs(secrets.staleToken, 'SELECT 1')).status, 401);

  // The analyst probes the vault through REST and SQL.
  for (const path of [
    '/v1/namespaces/ops/tables/vault',
    '/v1/namespaces/ops/tables/vault?snapshots=refs',
  ]) {
    assert.equal((await call('GET', path, {
      token: secrets.analystToken,
      headers: { 'x-iceberg-access-delegation': 'vended-credentials' },
    })).status, 403);
  }
  assert.equal((await sqlAs(secrets.analystToken,
    'SELECT * FROM vault')).status, 403);
  assert.equal((await sqlAs(secrets.analystToken,
    'SELECT * FROM vault.snapshots')).status, 403);
  assert.ok([403, 400].includes((await sqlAs(secrets.analystToken,
    'ALTER TABLE vault SET TBLPROPERTIES (\'client.secret\' = ' +
      `'${secrets.propertyClient}')`, 'execute')).status));
  // Commits that fail validation must not echo the properties they carry.
  const commit = await call('POST', '/v1/namespaces/ops/tables/vault', {
    body: {
      requirements: [{ type: 'assert-table-uuid', uuid: randomUUID() }],
      updates: [{ action: 'set-properties', updates: {
        's3.secret-access-key': secrets.propertyKey,
      } }],
    },
  });
  assert.equal(commit.status, 409);
  const missing = await call('POST', '/v1/namespaces/ops/tables/nope', {
    body: { requirements: [], updates: [{ action: 'set-properties',
      updates: { 'client.secret': secrets.propertyClient } }] },
  });
  assert.equal(missing.status, 404);
  assert.equal((await call('GET', '/v1/namespaces/ops/tables/nope'))
    .status, 404);
  assert.equal((await sqlAs(secrets.adminToken,
    'SELECT * FROM nope')).status, 404);
  assert.equal((await sqlAs(secrets.adminToken,
    `SELECT FROM WHERE '${secrets.jsonSecret}'`)).status, 400);

  // Spark's `credential=client_id:client_secret` posts to the catalog's
  // OAuth endpoint, and broken JSON bodies carry secrets too.
  await call('POST', '/v1/oauth/tokens', {
    token: undefined,
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
    raw: 'grant_type=client_credentials&client_id=spark&' +
      `client_secret=${secrets.oauthSecret}&scope=PRINCIPAL_ROLE:ALL`,
  });
  for (const raw of [
    `{"namespace":["x"],"properties":{"client.secret":"${
      secrets.jsonSecret}"`,
    `client.secret=${secrets.jsonSecret}`,
    `{"namespace":["x"],"properties":{"client.secret":${
      secrets.jsonSecret}}}`,
  ]) {
    const broken = await call('POST', '/v1/namespaces', { raw });
    assert.equal(broken.status, 400, broken.text);
  }

  // Vended credentials reach the admin, and the store keeps none of them.
  const key = uuidV7();
  const createRequest = {
    name: 'vended',
    schema: { type: 'struct', 'schema-id': 0, fields: [
      { id: 1, name: 'id', required: false, type: 'long' },
    ] },
  };
  const delegated = {
    'x-iceberg-access-delegation': 'vended-credentials',
    'idempotency-key': key,
  };
  const first = await call('POST', '/v1/namespaces/ops/tables', {
    headers: delegated, body: createRequest,
  });
  assert.equal(first.status, 200, first.text);
  assert.ok(first.text.includes(secrets.vendedSecret),
    'the admin asked for vended credentials');
  const replay = await call('POST', '/v1/namespaces/ops/tables', {
    headers: delegated, body: createRequest,
  });
  assert.equal(replay.status, 200);
  assert.ok(replay.text.includes(secrets.vendedSecret),
    'a replay re-vends credentials');
  // Another principal reusing the key gets neither the response nor the
  // credentials.
  const stolen = await call('POST', '/v1/namespaces/ops/tables', {
    token: secrets.analystToken, headers: delegated, body: createRequest,
  });
  assert.ok([403, 409].includes(stolen.status), stolen.text);
  for (const [entryKey, entry] of store.entries) {
    for (const value of [secrets.vendedSecret, secrets.vendedSession]) {
      assert.ok(!entry.text.includes(value),
        `idempotency entry ${entryKey} stores a vended credential`);
    }
  }

  // Simulate a credential vendor outage.
  const outage = await call('GET', '/v1/namespaces/ops/tables/broken', {
    headers: { 'x-iceberg-access-delegation': 'vended-credentials' },
  });
  assert.equal(outage.status, 503, outage.text);

  // Keycloak in front of a second server, then Keycloak goes down.
  await t.test('345 OIDC tokens and claims stay out of the logs', async () => {
    const provider = await startOidcProvider(t);
    const { createOidcJwtAuthenticator } = await catalogModule();
    const oidcLogs = [];
    const oidc = await startLakehouse(t, {
      logger: (entry) => oidcLogs.push(entry),
      authenticate: await createOidcJwtAuthenticator({
        issuer: provider.issuer, audience: 'iceberg-catalog',
      }),
    });
    const valid = provider.token({ sub: secrets.jwtSubject });
    const tokens = {
      valid,
      expired: provider.token({ sub: secrets.jwtSubject, exp: 1 }),
      otherAudience: provider.token({ sub: secrets.jwtSubject, aud: 'x' }),
      tampered: `${valid.slice(0, -6)}AAAAAA`,
      garbage: `eyJ${secrets.staleToken}.eyJ.x`,
      unknownKid: provider.token({ sub: secrets.jwtSubject },
        { kid: 'rotated-key' }),
    };
    const statuses = {};
    for (const [name, token] of Object.entries(tokens)) {
      if (name === 'unknownKid') {
        provider.state.up = false;
      }
      const response = await fetch(`${oidc.base}/v1/config`, {
        headers: { authorization: `Bearer ${token}` },
      });
      statuses[name] = response.status;
      const text = await response.text();
      for (const part of token.split('.')) {
        assert.ok(part.length < 8 || !text.includes(part),
          `${name}: the response echoes the token`);
      }
    }
    // A key the provider never published fails closed: 401 while JWKS
    // refreshes are on cooldown, 503 when the refresh itself fails.
    assert.ok([401, 503].includes(statuses.unknownKid));
    delete statuses.unknownKid;
    assert.deepEqual(statuses, {
      valid: 200, expired: 401, otherAudience: 401, tampered: 401,
      garbage: 401,
    });
    const logged = JSON.stringify(oidcLogs);
    for (const token of Object.values(tokens)) {
      for (const part of token.split('.')) {
        assert.ok(part.length < 8 || !logged.includes(part),
          'a JWT segment reached the logs');
      }
    }
    assert.ok(!logged.includes(secrets.jwtSubject),
      'a JWT subject reached the logs');
  });

  // The audit: nothing secret in any log line or any error response.
  const logged = JSON.stringify(logs);
  const errorBodies = responses.filter(({ status }) => status >= 400);
  const unauthorized = responses.filter(({ token }) =>
    token !== secrets.adminToken);
  const leaks = [];
  for (const [name, value] of Object.entries(secrets)) {
    const variants = [value, encodeURIComponent(value)];
    if (name === 'basicPassword') {
      variants.push(basic);
    }
    for (const variant of variants) {
      if (logged.includes(variant)) {
        leaks.push(`log: ${name}`);
      }
      for (const { method, path, status, text } of [
        ...errorBodies, ...unauthorized,
      ]) {
        if (text.includes(variant)) {
          leaks.push(`${status} ${method} ${path}: ${name}`);
        }
      }
    }
  }
  assert.deepEqual([...new Set(leaks)], []);
  // Every non-2xx answer still told the client what went wrong.
  for (const { status, text, path } of errorBodies) {
    if (status === 401 && text === '') {
      continue;
    }
    const body = JSON.parse(text);
    assert.equal(typeof body.error?.type, 'string', `${status} ${path}`);
    // REST errors carry the HTTP status as `code`; SQL errors a SQL code.
    assert.equal(body.error?.code, path === '/v1/sql'
      ? body.error.code
      : status, `${status} ${path}`);
    assert.ok(body.error.code, `${status} ${path}`);
  }
  // On-call needs the cause of every 500 in the error log, without a
  // token or credential in it.
  await t.test('345b a credential vendor outage is logged as an error',
    () => {
      const serverErrors = logs.filter(({ level }) => level === 'error');
      assert.ok(serverErrors.some(({ path, message }) =>
        path.endsWith('/tables/broken') &&
        message === 'Storage credential vendor failed'),
      JSON.stringify(logs.filter(({ path }) => path.endsWith('/broken'))));
    });
});

// ---------------------------------------------------------------------------
// Shared plumbing for cases that run their own servers and processes.

/** Cleanup steps that run last-in, first-out, even when a case fails. */
function cleanupStack(t) {
  const steps = [];
  t.after(async () => {
    for (const step of steps.reverse()) {
      try {
        await step();
      } catch {
        // Keep cleaning up; the case already reported its failure.
      }
    }
  });
  return (step) => steps.push(step);
}

function freePort() {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

/** Kills a child process and waits for it to exit. */
async function stopChild(child, signal = 'SIGTERM', graceMs = 10_000) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  const exited = once(child, 'exit');
  child.kill(signal);
  const timer = setTimeout(() => child.kill('SIGKILL'), graceMs);
  await exited;
  clearTimeout(timer);
}

async function binaryExists(path) {
  try {
    await access(path);
    return true;
  } catch {
    return false;
  }
}

// ---------------------------------------------------------------------------
// 346

const postgresBin = process.env.POSTGRES_BIN_DIR ??
  '/usr/lib/postgresql/16/bin';
const postgresSkip = await binaryExists(join(postgresBin, 'initdb'))
  ? false
  : `PostgreSQL binaries not found in ${postgresBin}`;

/** A throwaway PostgreSQL 16 cluster with trust auth on loopback only. */
async function startPostgres(defer) {
  const root = await mkdtemp(join(tmpdir(), 'pg-'));
  defer(() => rm(root, { recursive: true, force: true }));
  const data = join(root, 'data');
  // Unix socket paths are limited to 107 bytes, so keep this one short.
  const socket = join(root, 's');
  await mkdir(socket);
  execFileSync(join(postgresBin, 'initdb'), [
    '-D', data, '-U', 'postgres', '--auth=trust', '--encoding=UTF8',
    '--no-instructions',
  ], { stdio: 'ignore' });
  const port = await freePort();
  const child = spawn(join(postgresBin, 'postgres'), [
    '-D', data, '-p', String(port), '-k', socket,
    '-c', 'listen_addresses=127.0.0.1', '-c', 'max_connections=200',
    '-c', 'fsync=off', '-c', 'synchronous_commit=off',
  ], { stdio: ['ignore', 'ignore', 'pipe'] });
  let stderr = '';
  child.stderr.on('data', (chunk) => {
    stderr = (stderr + chunk).slice(-4_000);
  });
  defer(() => stopChild(child, 'SIGINT'));
  const deadline = Date.now() + 60_000;
  for (;;) {
    try {
      execFileSync(join(postgresBin, 'pg_isready'), [
        '-h', '127.0.0.1', '-p', String(port),
      ], { stdio: 'ignore' });
      break;
    } catch {
      if (child.exitCode !== null || Date.now() > deadline) {
        throw new Error(`PostgreSQL did not start\n${stderr}`);
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
  return { url: `postgres://postgres@127.0.0.1:${port}/postgres` };
}

/** One catalog replica on the shared PostgreSQL database and warehouse. */
async function startPostgresReplica(defer, url, warehouse, extra = {}) {
  const { Pool } = (await import('pg')).default;
  const { createPostgreSQLCatalogServer } = await catalogModule();
  const pool = new Pool({ connectionString: url, max: 10 });
  defer(() => pool.end());
  const errors = [];
  const server = await createPostgreSQLCatalogServer({
    pool,
    warehouse,
    name: 'day-two',
    authenticate: bearerToken(engineerToken),
    sql: { writeEnabled: true },
    pageTokenEncryptionKey: sharedPageTokenKey,
    logger: (entry) => {
      if (entry.level === 'error') {
        errors.push(entry);
      }
    },
    ...extra,
  });
  const { port } = await server.listen(0, '127.0.0.1');
  let closed;
  const close = () => {
    closed ??= server.close();
    return closed;
  };
  defer(close);
  const base = `http://127.0.0.1:${port}`;
  return { base, server, close, pool, errors, ...replicaClient(base) };
}

/** Sends one SQL or REST request with extra headers, returning the text. */
async function send(base, method, path, body, headers = {}) {
  const response = await fetch(`${base}${path}`, {
    method,
    headers: {
      authorization: `Bearer ${engineerToken}`,
      'content-type': 'application/json',
      ...headers,
    },
    ...(body !== undefined && { body: JSON.stringify(body) }),
  });
  return { status: response.status, text: await response.text() };
}

/** Processes a batch with a fresh sink, as a restarted pod would. */
async function processWithRetries(makeSink, records, attempts = 8) {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await makeSink().processBatch(records);
    } catch (error) {
      if (attempt >= attempts) {
        throw error;
      }
    }
  }
}

/** Asserts that the main branch is one linear chain of every snapshot. */
function assertLinearHistory(metadata) {
  const lineage = mainLineage(metadata);
  assert.equal(lineage.length, metadata.snapshots.length,
    'a snapshot fell off the main branch');
  const byId = new Map(metadata.snapshots.map((snapshot) =>
    [String(snapshot['snapshot-id']), snapshot]));
  let previous = -1n;
  for (const id of lineage) {
    const sequence = BigInt(byId.get(id)['sequence-number']);
    assert.ok(sequence > previous, 'sequence numbers must increase');
    previous = sequence;
  }
}

test('346 outgrowing SQLite: PostgreSQL replicas under load',
  { skip: postgresSkip }, async (t) => {
    const defer = cleanupStack(t);
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-pg-'));
    defer(() => rm(directory, { recursive: true, force: true }));
    const postgres = await startPostgres(defer);
    const warehouse = join(directory, 'warehouse');
    const store = memoryIdempotencyStore();
    // Two replicas behind one load balancer: same database, same
    // warehouse, same page-token key, same idempotency store.
    const one = await startPostgresReplica(defer, postgres.url, warehouse, {
      idempotency: { store }, shutdownTimeoutMs: 1_000,
    });
    const two = await startPostgresReplica(defer, postgres.url, warehouse, {
      idempotency: { store },
    });
    const viaOne = await one.connect();
    const viaTwo = await two.connect();
    const namespace = ['pg'];
    const sql = { namespace };
    await viaOne.createNamespace(namespace);
    const orders = { namespace, name: 'orders' };
    await viaTwo.createTable(orders, orderSchema);
    const topic = new Topic('orders', 'orders-pg', 4);
    let produced = 0;
    const pod = (catalog) => () =>
      icebergSink(catalog, orders, topic.source(), orderMapper).sink;
    const counts = async (replica = two) => {
      const { status, rows } = await replica.sql(
        'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
          'FROM orders', sql);
      assert.equal(status, 200);
      return rows[0].map(Number);
    };

    await t.test('346 sink pods on two replicas race into one table',
      async () => {
        for (let round = 0; round < 6; round += 1) {
          const batch = topic.burst(40, () => orderValue(produced++));
          await Promise.all([
            processWithRetries(pod(viaOne),
              batch.filter(({ partition }) => partition < 2)),
            processWithRetries(pod(viaTwo),
              batch.filter(({ partition }) => partition >= 2)),
          ]);
        }
        // A rebalance hands the same records to both pods at once.
        const twice = topic.burst(24, () => orderValue(produced++));
        await Promise.all([
          processWithRetries(pod(viaOne), twice),
          processWithRetries(pod(viaTwo), twice),
        ]);
        assert.deepEqual(await counts(), [produced, produced]);
        assert.deepEqual(await counts(one), [produced, produced]);
        assertLinearHistory((await viaOne.loadTableMetadata(orders))
          .metadata);
      });

    await t.test('346 racing MERGEs on two replicas lose no update',
      async () => {
        assert.equal((await one.sql(
          'CREATE TABLE dim (id BIGINT, value STRING)', sql)).status, 200);
        const merges = [];
        for (let index = 0; index < 12; index += 1) {
          const id = index % 6;
          merges.push({ id, value: `v${index}`,
            replica: index % 2 ? two : one });
        }
        const conflicts = [];
        await Promise.all(merges.map(async ({ id, value, replica }) => {
          for (let attempt = 0; attempt < 20; attempt += 1) {
            const { status, body } = await replica.sql(
              `MERGE INTO dim t USING (SELECT ${id} AS id, '${value}' AS ` +
                'value) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET ' +
                'value = s.value WHEN NOT MATCHED THEN INSERT (id, value) ' +
                'VALUES (s.id, s.value)', { ...sql, mode: 'execute' });
            if (status === 200) {
              return;
            }
            conflicts.push(status);
            assert.ok([409, 503].includes(status), JSON.stringify(body));
          }
          assert.fail(`MERGE for ${id} never landed`);
        }));
        const { rows } = await two.sql(
          'SELECT id, COUNT(*), MIN(value) FROM dim GROUP BY id ORDER BY id',
          sql);
        assert.deepEqual(rows.map(([id, count]) => [Number(id),
          Number(count)]), [0, 1, 2, 3, 4, 5].map((id) => [id, 1]));
        for (const [id, , value] of rows) {
          assert.ok([`v${id}`, `v${Number(id) + 6}`].includes(value));
        }
        assertLinearHistory((await viaTwo.loadTableMetadata(
          { namespace, name: 'dim' })).metadata);
      });

    await t.test('346 page tokens and idempotency keys cross replicas',
      async () => {
        await viaOne.createNamespace(['paging']);
        const names = Array.from({ length: 23 }, (_, index) =>
          `t_${String(index).padStart(2, '0')}`);
        for (const name of names) {
          await (name.endsWith('1') ? viaOne : viaTwo).createTable(
            { namespace: ['paging'], name }, orderSchema);
        }
        const seen = [];
        let token;
        for (let page = 0; page < 10; page += 1) {
          const replica = page % 2 ? two : one;
          const query = `pageSize=5${token === undefined
            ? ''
            : `&pageToken=${encodeURIComponent(token)}`}`;
          const response = await replica.rest('GET',
            `/v1/namespaces/paging/tables?${query}`);
          assert.equal(response.status, 200, JSON.stringify(response.body));
          seen.push(...response.body.identifiers.map(({ name }) => name));
          token = response.body['next-page-token'];
          if (token === undefined || token === null) {
            break;
          }
        }
        assert.deepEqual(seen.sort(), names);

        // A VPN retry lands on the other replica.
        const key = uuidV7();
        const create = { namespace: ['idem'], properties: { team: 'ops' } };
        const first = await send(one.base, 'POST', '/v1/namespaces', create,
          { 'idempotency-key': key });
        const retry = await send(two.base, 'POST', '/v1/namespaces', create,
          { 'idempotency-key': key });
        assert.equal(first.status, 200, first.text);
        assert.deepEqual([retry.status, retry.text],
          [first.status, first.text]);
        const reused = await send(two.base, 'POST', '/v1/namespaces',
          { namespace: ['idem2'] }, { 'idempotency-key': key });
        assert.ok([400, 409, 422].includes(reused.status), reused.text);
        const sqlKey = uuidV7();
        const insert = {
          query: 'INSERT INTO dim VALUES (100, \'once\')',
          mode: 'execute', namespace,
        };
        const sqlFirst = await send(one.base, 'POST', '/v1/sql', insert,
          { 'idempotency-key': sqlKey });
        const sqlRetry = await send(two.base, 'POST', '/v1/sql', insert,
          { 'idempotency-key': sqlKey });
        assert.equal(sqlFirst.status, 200, sqlFirst.text);
        assert.deepEqual([sqlRetry.status, sqlRetry.text],
          [sqlFirst.status, sqlFirst.text]);
        const { rows } = await one.sql(
          'SELECT COUNT(*) FROM dim WHERE id = 100', sql);
        assert.equal(Number(rows[0][0]), 1);
      });

    await t.test('346 a replica shuts down with a commit stuck in a lock',
      async () => {
        const { Client } = (await import('pg')).default;
        const blocker = new Client({ connectionString: postgres.url });
        await blocker.connect();
        defer(() => blocker.end());
        // A long-running admin transaction holds the table's pointer row.
        await blocker.query('BEGIN');
        const locked = await blocker.query(
          'SELECT 1 FROM iceberg_tables WHERE table_name = $1 FOR UPDATE',
          ['orders']);
        assert.equal(locked.rowCount, 1);
        const batch = topic.burst(16, () => orderValue(produced++));
        const stuck = pod(viaOne)().processBatch(batch)
          .then(() => 'committed', (error) => error);
        const waiting = async () => {
          const { rows } = await blocker.query(
            'SELECT COUNT(*)::int AS n FROM pg_stat_activity ' +
              "WHERE wait_event_type = 'Lock' AND pid <> pg_backend_pid()");
          return rows[0].n > 0;
        };
        const deadline = Date.now() + 30_000;
        while (!await waiting()) {
          assert.ok(Date.now() < deadline, 'the commit never reached PG');
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
        // Kubernetes scales replica one down while its commit waits.
        const started = performance.now();
        const closed = await Promise.race([
          one.close().then(() => 'closed', (error) => error),
          new Promise((resolve) => setTimeout(() => resolve('hung'),
            30_000)),
        ]);
        assert.equal(closed, 'closed', 'shutdown hung on a stuck commit');
        assert.ok(performance.now() - started < 30_000);
        await blocker.query('COMMIT');
        await stuck;
        // Wait until replica one's last statement has finished.
        const quiet = Date.now() + 30_000;
        for (;;) {
          const { rows } = await blocker.query(
            'SELECT COUNT(*)::int AS n FROM pg_stat_activity ' +
              "WHERE state IN ('active', 'idle in transaction') " +
              'AND pid <> pg_backend_pid() AND backend_type = ' +
              "'client backend'");
          if (rows[0].n === 0 || Date.now() > quiet) {
            break;
          }
          await new Promise((resolve) => setTimeout(resolve, 50));
        }
        // The pod comes back on replica two and replays from the table.
        await processWithRetries(pod(viaTwo), topic.log);
        assert.deepEqual(await counts(), [produced, produced]);
        const loaded = await viaTwo.loadTableMetadata(orders);
        assert.ok(await exists(loaded.metadataLocation));
        assertLinearHistory(loaded.metadata);
      });
    assert.deepEqual([...one.errors, ...two.errors].map(
      ({ path, status, message }) => ({ path, status, message })), []);
  });

// ---------------------------------------------------------------------------
// 347

/**
 * Starts a SQLite catalog server in a child process on a fixed port, so the
 * test can SIGKILL it the way the OOM killer would and start it again on
 * the same database, warehouse, and port.
 */
async function startChildCatalog(database, warehouse, port, logs) {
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
      logger: (entry) => {
        if (entry.level === 'error') {
          process.stdout.write('LOG ' + JSON.stringify(entry) + '\\n');
        }
      },
    });
    await server.listen(Number(process.argv[4]), '127.0.0.1');
    process.stdout.write('READY\\n');
    process.stdin.on('end', () => server.close().then(() => process.exit(0)));
    process.stdin.resume();
  `;
  const child = spawn(process.execPath, ['--input-type=module', '-e', script,
    database, warehouse, engineerToken, String(port)], {
    env: { ...process.env, EDGE_CATALOG_INDEX: catalogIndexUrl() },
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  let stderr = '';
  child.stderr.on('data', (chunk) => {
    stderr = (stderr + chunk).slice(-4_000);
  });
  await new Promise((resolve, reject) => {
    let buffered = '';
    child.stdout.on('data', (chunk) => {
      buffered += chunk;
      const lines = buffered.split('\n');
      buffered = lines.pop();
      for (const line of lines) {
        if (line === 'READY') {
          resolve();
        } else if (line.startsWith('LOG ')) {
          logs.push(JSON.parse(line.slice(4)));
        }
      }
    });
    child.once('exit', (code) =>
      reject(new Error(`catalog exited with ${code}\n${stderr}`)));
  });
  return child;
}

test('347 the OOM killer during commits', async (t) => {
  const defer = cleanupStack(t);
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-oom-'));
  defer(() => rm(directory, { recursive: true, force: true }));
  const database = join(directory, 'catalog.sqlite');
  const warehouse = join(directory, 'warehouse');
  const port = await freePort();
  const logs = [];
  let child;
  const boot = async () => {
    child = await startChildCatalog(database, warehouse, port, logs);
  };
  const kill = () => stopChild(child, 'SIGKILL');
  defer(() => child && stopChild(child));
  await boot();
  const directBase = `http://127.0.0.1:${port}`;
  const direct = replicaClient(directBase);
  const proxy = await startProxy(t, directBase);
  const admin = await direct.connect();
  const viaProxy = await proxy.connect();
  const namespace = ['ops'];
  const sql = { namespace };
  const events = { namespace, name: 'events' };
  await admin.createNamespace(namespace);
  await admin.createTable(events, orderSchema);
  assert.equal((await direct.sql('CREATE TABLE ledger (marker STRING)',
    sql)).status, 200);
  const topic = new Topic('events', 'events-oom', 3);
  let produced = 0;
  const sink = (catalog) => () =>
    icebergSink(catalog, events, topic.source(), orderMapper).sink;
  const random = seededRandom(347);
  const confirmed = new Set();
  const unknown = new Set();
  const insert = async (marker, client = proxy) => {
    const { status } = await client.sql(
      `INSERT INTO ledger VALUES ('${marker}')`, { ...sql, mode: 'execute' },
    ).catch(() => ({ status: 'lost' }));
    (status === 200 ? confirmed : unknown).add(marker);
  };
  const created = new Map();
  const ledger = async () => {
    const { status, rows } = await direct.sql(
      'SELECT marker, COUNT(*) FROM ledger GROUP BY marker', sql);
    assert.equal(status, 200);
    return new Map(rows.map(([marker, count]) => [marker, Number(count)]));
  };
  const loadEverything = async () => {
    const listed = await direct.rest('GET', '/v1/namespaces/ops/tables');
    assert.equal(listed.status, 200);
    for (const { name } of listed.body.identifiers) {
      const loaded = await direct.rest('GET',
        `/v1/namespaces/ops/tables/${encodeURIComponent(name)}`);
      assert.equal(loaded.status, 200, `${name}: ${loaded.status}`);
      assert.ok(await exists(loaded.body['metadata-location']),
        `${name}: the metadata pointer names a missing file`);
    }
    return listed.body.identifiers.map(({ name }) => name);
  };
  const verify = async () => {
    const tables = await loadEverything();
    for (const name of ['events', 'ledger']) {
      const { status, rows } = await direct.sql(
        `SELECT file_path FROM ${name}.all_files`, sql);
      assert.equal(status, 200);
      for (const [path] of rows) {
        assert.ok(await exists(path), `${name} lost ${path}`);
      }
    }
    // Scratch tables were created whole or not at all; a retried CREATE
    // of a lost one succeeds.
    for (const [name, outcome] of created) {
      if (tables.includes(name)) {
        continue;
      }
      assert.notEqual(outcome, 200, `${name} was created and then lost`);
      assert.equal((await direct.sql(`CREATE TABLE ${name} (id BIGINT)`,
        sql)).status, 200, `${name} cannot be created again`);
    }
    // The sink pod restarts and resumes from the table's checkpoint.
    await processWithRetries(sink(admin), topic.log);
    const { rows } = await direct.sql(
      'SELECT COUNT(*), COUNT(DISTINCT kafka_partition, kafka_offset) ' +
        'FROM events', sql);
    assert.deepEqual(rows[0].map(Number), [produced, produced]);
    // The ledger job checks before it retries an unknown INSERT.
    let markers = await ledger();
    for (const marker of unknown) {
      if (!markers.has(marker)) {
        await insert(marker, direct);
      }
    }
    unknown.clear();
    markers = await ledger();
    for (const [marker, count] of markers) {
      assert.equal(count, 1, `ledger marker ${marker} landed twice`);
    }
    for (const marker of confirmed) {
      assert.equal(markers.get(marker), 1, `${marker} was acknowledged`);
    }
  };

  const modes = ['idle', 'held-commit', 'inflight-commit', 'inflight-sql',
    'inflight-create'];
  for (let round = 0; round < 10; round += 1) {
    const mode = modes[round % modes.length];
    await processWithRetries(sink(viaProxy),
      topic.burst(18, () => orderValue(produced++)));
    await insert(`r${round}-before`);
    const settle = (promise) => promise.then(() => 'ok', (error) => error);
    let pending;
    if (mode === 'idle') {
      await kill();
    } else if (mode === 'held-commit') {
      // The commit is parked in the proxy when the catalog's node dies.
      const gate = proxy.hold((info) => isTableCommit(info, 'events'));
      pending = settle(sink(viaProxy)().processBatch(
        topic.burst(18, () => orderValue(produced++))));
      await gate.arrived;
      await kill();
      gate.release();
    } else {
      const name = `scratch_${round}`;
      const gate = proxy.hold((info) => mode === 'inflight-commit'
        ? isTableCommit(info, 'events')
        : isSql(info, mode === 'inflight-sql' ? /INSERT/u : /CREATE/u));
      if (mode === 'inflight-commit') {
        pending = settle(sink(viaProxy)().processBatch(
          topic.burst(18, () => orderValue(produced++))));
      } else if (mode === 'inflight-sql') {
        pending = insert(`r${round}-inflight`);
      } else {
        pending = proxy.sql(`CREATE TABLE ${name} (id BIGINT)`,
          { ...sql, mode: 'execute' })
          .then(({ status }) => created.set(name, status),
            () => created.set(name, 'lost'));
      }
      await gate.arrived;
      gate.release();
      // The kernel picks its moment: anywhere in the first few
      // milliseconds of the request.
      await new Promise((resolve) => setTimeout(resolve,
        random.integer(0, 30)));
      await kill();
    }
    // Kubernetes restarts the pod while clients are still retrying.
    await boot();
    await pending;
    await verify();
  }

  // The killed commits left files behind; orphan cleanup removes exactly
  // those and nothing a snapshot references.
  const live = new Map();
  for (const name of ['events', 'ledger']) {
    live.set(name, (await direct.sql(
      `SELECT file_path FROM ${name}.all_files`, sql)).rows.map(([p]) => p));
  }
  const before = await filesOnDisk(warehouse);
  for (const name of ['events', 'ledger']) {
    const { status, body } = await direct.sql(
      `CALL system.remove_orphan_files(table => 'ops.${name}', ` +
        'older_than => CURRENT_TIMESTAMP)', { ...sql, mode: 'execute' });
    assert.equal(status, 200, JSON.stringify(body));
  }
  const after = await filesOnDisk(warehouse);
  const removed = [...before].filter((path) => !after.has(path));
  const referenced = new Set([...live.values()].flat()
    .map((path) => fileURLToPath(path)));
  assert.ok(removed.some((path) => path.endsWith('.parquet')),
    'the parked commits left data files to clean up');
  for (const path of removed) {
    assert.ok(!referenced.has(path), `orphan cleanup deleted live ${path}`);
  }
  for (const path of referenced) {
    assert.ok(after.has(path), `${path} is gone`);
  }
  await verify();
  assert.deepEqual(logs.map(({ path, status, message }) =>
    ({ path, status, message })), []);
});

/** Every file below a directory, as a set of absolute paths. */
async function filesOnDisk(root) {
  const entries = await readdir(root, { recursive: true, withFileTypes: true });
  return new Set(entries.filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath ?? entry.path, entry.name)));
}

// ---------------------------------------------------------------------------
// 348

/** Metadata files of a table, oldest first, as the engineer lists them. */
async function metadataFiles(location) {
  const directory = join(fileURLToPath(location), 'metadata');
  return (await readdir(directory))
    .filter((name) => name.endsWith('.metadata.json'))
    .sort()
    .map((name) => join(directory, name));
}

/** A REST or SQL failure an operator can act on: coded, typed, explained. */
function assertCodedFailure({ status, body }, label) {
  assert.ok(status >= 400, `${label}: answered ${status}`);
  const error = body?.error;
  assert.equal(typeof error?.type, 'string', `${label}: no error type`);
  assert.ok(error?.code, `${label}: no error code`);
  assert.equal(typeof error?.message, 'string', `${label}: no message`);
}

test('348 a corrupted metadata pointer', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['ops'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  await catalog.createTable({ namespace, name: 'bystander' }, orderSchema);
  await lake.execute('INSERT INTO bystander VALUES (\'x\', 0, 0, 1, ' +
    '\'c-1\', 10)', sql);
  const bystanderStill = async () => {
    assert.equal((await lake.rest('GET', '/v1/namespaces/ops/tables'))
      .status, 200);
    assert.equal((await lake.rest('GET',
      '/v1/namespaces/ops/tables/bystander')).status, 200);
    assert.deepEqual(await lake.rows('SELECT order_id FROM bystander', sql),
      [[1n]]);
  };
  let topics = 0;
  // Each incident gets a fresh table that a sink has written four times.
  const incident = async (name) => {
    const id = { namespace, name };
    await catalog.createTable(id, orderSchema);
    const topic = new Topic(name, `${name}-${topics += 1}`, 2);
    const sink = () => icebergSink(catalog, id, topic.source(), orderMapper)
      .sink;
    let produced = 0;
    for (let batch = 0; batch < 4; batch += 1) {
      await sink().processBatch(topic.burst(10, () =>
        orderValue(produced++)));
    }
    const loaded = await catalog.loadTableMetadata(id);
    return { id, topic, sink, produced, loaded };
  };
  const load = (name) => lake.rest('GET',
    `/v1/namespaces/ops/tables/${name}`);
  const select = (name) => sqlStatusOf(lake, `SELECT COUNT(*) FROM ${name}`,
    sql);
  // Repair the Java way: register the newest surviving metadata file.
  const repair = async ({ id, loaded }) => {
    const files = await metadataFiles(loaded.metadata.location);
    const current = fileURLToPath(loaded.metadataLocation);
    const previous = files.filter((path) => path < current).at(-1);
    await catalog.registerTable(id, `file://${previous}`,
      { overwrite: true });
    return previous;
  };
  const replayed = async ({ id, topic, sink, produced }) => {
    await sink().processBatch(topic.log);
    assert.deepEqual(await exactlyOnceCounts(lake, id.name, sql),
      [produced, produced]);
  };

  await t.test('348 someone deleted the current metadata.json',
    async (st) => {
    const victim = await incident('deleted');
    await unlink(fileURLToPath(victim.loaded.metadataLocation));
    assertCodedFailure(await load('deleted'), 'load');
    assertCodedFailure(await select('deleted'), 'SQL');
    await bystanderStill();
    // A 404 reads like a dropped table, so the next reflex is CREATE TABLE.
    // The table is still listed, and a new table must not take its name.
    const listed = await lake.rest('GET', '/v1/namespaces/ops/tables');
    assert.ok(listed.body.identifiers.some(({ name }) => name === 'deleted'));
    const recreate = await sqlStatusOf(lake,
      'CREATE TABLE deleted (id BIGINT)', { ...sql, mode: 'execute' });
    const restCreate = await lake.rest('POST', '/v1/namespaces/ops/tables', {
      name: 'deleted', schema: orderSchema,
    });
    assert.ok(recreate.status >= 400 && restCreate.status >= 400,
      'a new table took the name of a broken one');
    await st.test('348f CREATE over a broken table says it already exists',
      () => {
      assert.equal(recreate.status, 409, JSON.stringify(recreate.body));
      assert.equal(restCreate.status, 409, JSON.stringify(restCreate.body));
    });
    // The sink must not write around a table it cannot read.
    await assert.rejects(victim.sink().processBatch(
      victim.topic.burst(5, () => orderValue(victim.produced++))));
    await repair(victim);
    assert.equal((await load('deleted')).status, 200);
    // The fourth batch is gone with the metadata file; the sink resumes
    // from the third batch's checkpoint and replays it.
    assert.deepEqual(await exactlyOnceCounts(lake, 'deleted', sql),
      [30, 30]);
    await replayed(victim);
  });

  await t.test('348 a half-written metadata.json', async (st) => {
    const victim = await incident('truncated');
    const current = fileURLToPath(victim.loaded.metadataLocation);
    await truncate(current, Math.floor((await stat(current)).size / 2));
    const loaded = await load('truncated');
    assertCodedFailure(loaded, 'load');
    assert.match(loaded.body.error.message, /metadata/u);
    const selected = await select('truncated');
    assertCodedFailure(selected, 'SQL');
    await st.test('348b SQL returns a safe diagnostic for broken metadata',
      () => {
      assert.equal(selected.status, 500);
      assert.equal(selected.body.error.message,
        'Stored table metadata is invalid');
    });
    await bystanderStill();
    await repair(victim);
    await replayed(victim);
  });

  await t.test('348 valid JSON from another table', async () => {
    const victim = await incident('swapped');
    const other = await catalog.loadTableMetadata(
      { namespace, name: 'bystander' });
    await writeFile(fileURLToPath(victim.loaded.metadataLocation),
      await readFile(fileURLToPath(other.metadataLocation)));
    // Serving the bystander's rows under this name would be the worst
    // answer of all.
    const loaded = await load('swapped');
    if (loaded.status === 200) {
      assert.equal(loaded.body.metadata['table-uuid'],
        victim.loaded.metadata['table-uuid'],
        'the catalog serves another table under this name');
    } else {
      assertCodedFailure(loaded, 'load');
    }
    const counted = await select('swapped');
    if (counted.status === 200) {
      assert.deepEqual(counted.body.rows, [[{ $type: 'bigint',
        value: '40' }]], 'SQL reads another table under this name');
    }
    await bystanderStill();
    await repair(victim);
    await replayed(victim);
  });

  await t.test('348 a lost manifest list', async (st) => {
    const victim = await incident('lost_list');
    const { metadata } = victim.loaded;
    const headSnapshot = metadata.snapshots.find(({ 'snapshot-id': id }) =>
      id === metadata['current-snapshot-id']);
    const parent = headSnapshot['parent-snapshot-id'];
    await unlink(fileURLToPath(headSnapshot['manifest-list']));
    assertCodedFailure(await select('lost_list'), 'SQL on the head');
    await bystanderStill();
    // Iceberg Java loads the table and rolls back to the parent.
    await st.test('348c a table with a lost manifest list can be rolled back',
      async () => {
      assert.equal((await load('lost_list')).status, 200);
      assert.equal((await sqlStatusOf(lake, 'CALL system.' +
        `rollback_to_snapshot('ops.lost_list', ${parent})`,
      { ...sql, mode: 'execute' })).status, 200);
    });
    assert.deepEqual(await exactlyOnceCounts(lake, 'lost_list', sql),
      [30, 30]);
    await replayed(victim);
  });

  await t.test('348 a lost manifest', async (st) => {
    const victim = await incident('lost_manifest');
    const { metadata } = victim.loaded;
    const headId = metadata['current-snapshot-id'];
    const headSnapshot = metadata.snapshots.find(({ 'snapshot-id': id }) =>
      id === headId);
    const parent = headSnapshot['parent-snapshot-id'];
    const added = await lake.rows('SELECT path FROM lost_manifest.manifests ' +
      `WHERE added_snapshot_id = ${headId}`, sql);
    assert.equal(added.length, 1);
    await unlink(fileURLToPath(added[0][0]));
    assertCodedFailure(await select('lost_manifest'), 'SQL, lost manifest');
    await bystanderStill();
    const metadataLoad = await load('lost_manifest');
    // Iceberg Java still loads the table, reads the parent, and rolls back.
    const travelled = await sqlStatusOf(lake, 'SELECT COUNT(*) FROM ' +
      `lost_manifest VERSION AS OF ${parent}`, sql);
    const rolledBack = await sqlStatusOf(lake, 'CALL system.' +
      `rollback_to_snapshot('ops.lost_manifest', ${parent})`,
    { ...sql, mode: 'execute' });
    await st.test('348d a lost manifest still allows time travel and ' +
      'rollback', () => {
      assert.equal(metadataLoad.status, 200, metadataLoad.body.error?.message);
      assert.equal(travelled.status, 200, JSON.stringify(travelled.body));
      assert.deepEqual(travelled.body.rows,
        [[{ $type: 'bigint', value: '30' }]]);
      assert.equal(rolledBack.status, 200, JSON.stringify(rolledBack.body));
    });
    assert.deepEqual(await exactlyOnceCounts(lake, 'lost_manifest', sql),
      [30, 30]);
    await lake.execute("ALTER TABLE lost_manifest SET TBLPROPERTIES " +
      "('recovered'='true')", sql);
    await replayed(victim);
  });

  await t.test('348 the runbook rollback of a bad batch', async (st) => {
    // The same repair on a healthy table: roll back the last sink batch
    // and let Kafka deliver it again, as Kafka Connect would.
    const victim = await incident('rolled_back');
    const { metadata } = victim.loaded;
    const headSnapshot = metadata.snapshots.find(({ 'snapshot-id': id }) =>
      id === metadata['current-snapshot-id']);
    await lake.execute('CALL system.rollback_to_snapshot(' +
      `'ops.rolled_back', ${headSnapshot['parent-snapshot-id']})`, sql);
    assert.deepEqual(await exactlyOnceCounts(lake, 'rolled_back', sql),
      [30, 30]);
    await st.test('348e the sink replays the batch a rollback removed',
      async () => {
      await replayed(victim);
    });
  });
  // Only the corrupted tables may have logged server errors.
  for (const { path, message } of lake.takeServerErrors()) {
    assert.match(`${path} ${message}`,
      /truncated|lost_|sql.*metadata|Stored table metadata/u);
  }
});

/** `sqlStatus` that also decodes nothing, for coded-failure checks. */
async function sqlStatusOf(lake, query, options) {
  const response = await lake.sqlRequest(query, options);
  const text = await response.text();
  return { status: response.status, body: text ? JSON.parse(text) : {} };
}

// ---------------------------------------------------------------------------
// 349

const seaweedBin = process.env.SEAWEEDFS_BIN ??
  '/home/max/.cache/iceberg-catalog-bench/peers/seaweedfs/weed';
const seaweedSkip = await binaryExists(seaweedBin)
  ? false
  : `SeaweedFS not found at ${seaweedBin}`;

/** A free port whose +10000 gRPC sibling is also usable, for SeaweedFS. */
async function freePortPair() {
  for (;;) {
    const port = await freePort();
    if (port + 10_000 < 65_536) {
      return port;
    }
  }
}

/** SeaweedFS (master, volume, filer, S3 gateway) in one private process. */
async function startSeaweed(defer) {
  const { CreateBucketCommand, S3Client } = await import(
    '@aws-sdk/client-s3');
  const root = await mkdtemp(join(tmpdir(), 'weed-'));
  defer(() => rm(root, { recursive: true, force: true }));
  const s3 = {
    accessKey: 'day-two-access', secretKey: 'day-two-secret',
    region: 'us-east-1', bucket: 'lake',
  };
  const config = join(root, 's3.json');
  await writeFile(config, JSON.stringify({ identities: [{
    name: 'day-two',
    credentials: [{ accessKey: s3.accessKey, secretKey: s3.secretKey }],
    actions: ['Admin', 'Read', 'List', 'Tagging', 'Write'],
  }] }));
  await mkdir(join(root, 'data'));
  const ports = {
    master: await freePortPair(), volume: await freePortPair(),
    filer: await freePortPair(), s3: await freePortPair(),
  };
  const child = spawn(seaweedBin, [
    'server', `-dir=${join(root, 'data')}`, '-ip=127.0.0.1',
    '-ip.bind=127.0.0.1', `-master.port=${ports.master}`,
    `-volume.port=${ports.volume}`, `-filer.port=${ports.filer}`, '-filer',
    '-s3', `-s3.port=${ports.s3}`, `-s3.config=${config}`,
    '-master.volumeSizeLimitMB=64', '-volume.max=0',
  ], { stdio: ['ignore', 'ignore', 'pipe'] });
  let stderr = '';
  child.stderr.on('data', (chunk) => {
    stderr = (stderr + chunk).slice(-4_000);
  });
  defer(() => stopChild(child));
  const endpoint = `http://127.0.0.1:${ports.s3}`;
  const client = new S3Client({
    endpoint, region: s3.region, forcePathStyle: true,
    credentials: { accessKeyId: s3.accessKey, secretAccessKey: s3.secretKey },
  });
  defer(() => client.destroy());
  const deadline = Date.now() + 90_000;
  for (;;) {
    try {
      await client.send(new CreateBucketCommand({ Bucket: s3.bucket }));
      break;
    } catch (error) {
      if (child.exitCode !== null || Date.now() > deadline) {
        throw new Error(`SeaweedFS did not start: ${error}\n${stderr}`);
      }
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
  const options = {
    endpoint, pathStyle: true, region: s3.region,
    credentials: { accessKeyId: s3.accessKey, secretAccessKey: s3.secretKey },
    multipart: { partSizeBytes: 5 * 1024 * 1024 },
  };
  return { ...s3, endpoint, client, options };
}

/** Every object key below an `s3://` location, with sizes and ETags. */
async function listObjects(weed, location) {
  const { ListObjectsV2Command } = await import('@aws-sdk/client-s3');
  const prefix = location.replace(`s3://${weed.bucket}/`, '')
    .replace(/\/?$/u, '/');
  const objects = [];
  let token;
  do {
    const page = await weed.client.send(new ListObjectsV2Command({
      Bucket: weed.bucket, Prefix: prefix, ContinuationToken: token,
    }));
    objects.push(...(page.Contents ?? []));
    token = page.NextContinuationToken;
  } while (token);
  return objects;
}

test('349 object storage instead of a laptop disk',
  { skip: seaweedSkip }, async (t) => {
    const defer = cleanupStack(t);
    const weed = await startSeaweed(defer);
    const { createS3FileIO } = await import('iceberg-typescript/s3');
    const { RestCatalog } = await import('iceberg-typescript/rest');
    const serverIO = createS3FileIO(weed.options);
    const lake = await startLakehouse(t, {
      warehouse: `s3://${weed.bucket}/warehouse`,
      fileIO: serverIO,
    });
    const catalog = await RestCatalog.connect(lake.base, {
      token: engineerToken, s3: weed.options,
    });
    // Names straight from the French marketing team's spreadsheet.
    const namespace = ['raw zone'];
    const sql = { namespace };
    const name = 'ventes_été';
    // Spark quotes identifiers with backticks; double quotes are strings.
    const quoted = '`ventes_été`';
    const id = { namespace, name };
    await catalog.createNamespace(namespace);
    await catalog.createTable(id, orderSchema);
    const { metadata } = await catalog.loadTableMetadata(id);
    assert.match(metadata.location, /^s3:\/\/lake\/warehouse\//u);

    // The sink lands five batches, exactly once, through S3.
    const topic = new Topic('ventes', 'ventes-s3', 3);
    let produced = 0;
    const sink = () => icebergSink(catalog, id, topic.source(), orderMapper)
      .sink;
    for (let batch = 0; batch < 5; batch += 1) {
      await sink().processBatch(topic.burst(30, () =>
        orderValue(produced++)));
    }
    await sink().processBatch(topic.log);
    assert.deepEqual(await exactlyOnceCounts(lake, quoted, sql),
      [produced, produced]);
    // In-process SQL reads the same objects with the client's own keys.
    const session = lake.clientSql(catalog, namespace);
    const local = await session.query(`SELECT COUNT(*) FROM ${quoted}`);
    assert.equal(Number(local.rows[0][0] ?? Object.values(
      local.rows[0])[0]), produced);

    // Merge-on-read DELETE writes delete files to S3.
    await lake.execute(`ALTER TABLE ${quoted} SET TBLPROPERTIES ` +
      '(\'write.delete.mode\' = \'merge-on-read\')', sql);
    const doomed = Number((await lake.rows(
      `SELECT COUNT(*) FROM ${quoted} WHERE customer = 'c-3'`, sql))[0][0]);
    assert.ok(doomed > 0);
    await lake.execute(`DELETE FROM ${quoted} WHERE customer = 'c-3'`, sql);
    const remaining = produced - doomed;
    assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${quoted}`, sql),
      [[BigInt(remaining)]]);
    assert.ok((await lake.rows(
      `SELECT COUNT(*) FROM ${quoted}.files WHERE content = 1`, sql))[0][0]
      > 0n, 'no position delete file was written');

    // Compaction folds data and deletes into fewer objects.
    const filesBefore = (await lake.rows(
      `SELECT COUNT(*) FROM ${quoted}.files`, sql))[0][0];
    await lake.execute(`CALL system.rewrite_data_files(table => ` +
      `'\`raw zone\`.${quoted}')`, sql);
    assert.ok((await lake.rows(`SELECT COUNT(*) FROM ${quoted}.files`,
      sql))[0][0] < filesBefore);
    assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${quoted}`, sql),
      [[BigInt(remaining)]]);

    // About 12 MiB of random payloads (each under the SQL engine's string
    // limit): one data file over 8 MiB, written as a multipart upload.
    await lake.execute('CREATE TABLE blobs (id BIGINT, payload STRING)',
      sql);
    const payloads = Array.from({ length: 16 }, (_, index) => ({
      id: BigInt(index),
      payload: randomBytes(600 * 1024).toString('base64'),
    }));
    await catalog.append({ namespace, name: 'blobs' }, payloads);
    const blobsLocation = (await catalog.loadTableMetadata(
      { namespace, name: 'blobs' })).metadata.location;
    const big = (await listObjects(weed, `${blobsLocation}/data`))
      .filter(({ Key }) => Key.endsWith('.parquet'));
    assert.equal(big.length, 1);
    assert.ok(big[0].Size > 8 * 1024 * 1024, `only ${big[0].Size} bytes`);
    assert.deepEqual(await lake.rows(
      'SELECT COUNT(*), SUM(LENGTH(payload)) FROM blobs', sql),
    [[16n, BigInt(payloads.reduce((sum, { payload }) =>
      sum + payload.length, 0))]]);

    // A stray object from a crashed Spark job, and a sibling table whose
    // name shares the prefix.
    const { PutObjectCommand } = await import('@aws-sdk/client-s3');
    const tableKey = metadata.location.replace(`s3://${weed.bucket}/`, '');
    const stray = `${tableKey}/data/00000-crashed-spark-task.parquet`;
    const sibling = `${tableKey}_old/data/keep-me.parquet`;
    for (const key of [stray, sibling]) {
      await weed.client.send(new PutObjectCommand({
        Bucket: weed.bucket, Key: key, Body: 'PAR1 not really PAR1',
      }));
    }
    const live = (await lake.rows(`SELECT file_path FROM ${quoted}.all_files`,
      sql)).map(([path]) => path);
    await lake.execute('CALL system.remove_orphan_files(table => ' +
      `'\`raw zone\`.${quoted}', older_than => CURRENT_TIMESTAMP)`, sql);
    const keys = new Set((await listObjects(weed,
      `s3://${weed.bucket}/warehouse`)).map(({ Key }) => Key));
    assert.ok(!keys.has(stray), 'the stray object survived');
    assert.ok(keys.has(sibling), 'orphan cleanup crossed into a sibling');
    for (const path of live) {
      assert.ok(keys.has(path.replace(`s3://${weed.bucket}/`, '')),
        `orphan cleanup deleted live ${path}`);
    }
    assert.deepEqual(await lake.rows(`SELECT COUNT(*) FROM ${quoted}`, sql),
      [[BigInt(remaining)]]);

    // DROP ... PURGE empties the table's prefix and nothing else.
    await lake.execute(`DROP TABLE ${quoted} PURGE`, sql);
    const left = await listObjects(weed, metadata.location);
    assert.deepEqual(left.map(({ Key }) => Key), []);
    assert.ok((await listObjects(weed, `s3://${weed.bucket}/${tableKey}_old`))
      .length === 1);
    assert.deepEqual(await lake.rows('SELECT COUNT(*) FROM blobs', sql),
      [[16n]]);
    lake.assertNoServerErrors();
  });

// ---------------------------------------------------------------------------
// 350

test('350 game day: everything at once', async (t) => {
  const { lake, restart } = await startRestartable(t);
  const proxy = await startProxy(t, lake.base);
  const admin = await lake.connect();
  const viaProxy = await proxy.connect();
  const namespace = ['gameday'];
  const sql = { namespace };
  const id = { namespace, name: 'payments' };
  await admin.createNamespace(namespace);
  await admin.createTable(id, orderSchema);
  await lake.execute('ALTER TABLE payments SET TBLPROPERTIES (' +
    '\'write.delete.mode\' = \'merge-on-read\', ' +
    '\'commit.retry.num-retries\' = \'10\')', sql);
  const random = seededRandom(350);
  const topic = new Topic('payments', 'payments-gameday', 3);
  let produced = 0;
  // Customers the privacy team will erase; they only ever pay through
  // partition 0, and stop paying once they are erased.
  let erased = false;
  const produce = () => {
    const partition = random.integer(0, 2);
    const index = produced++;
    const customer = partition === 0 && !erased && random.chance(0.4)
      ? `doomed-${index % 4}`
      : `c-${index % 13}`;
    topic.produce(partition, { order_id: index, customer,
      cents: 100 + index });
  };
  // Two pods share the partitions; the group offset per partition.
  const owners = [0, 0, 1];
  const delivered = [0n, 0n, 0n];
  const pod = () => icebergSink(viaProxy, id, topic.source(), orderMapper)
    .sink;
  const deliver = async (partitions) => {
    const records = topic.log.filter(({ partition, offset }) =>
      partitions.includes(partition) && offset >= delivered[partition]);
    if (records.length === 0) {
      return;
    }
    await processWithRetries(pod, records, 12);
    for (const partition of partitions) {
      delivered[partition] = topic.next[partition];
    }
  };
  const deliverAll = () => Promise.all([0, 1].map((owner) => deliver(
    [0, 1, 2].filter((partition) => owners[partition] === owner))));

  // The dashboard: per-partition offsets on untouched partitions must
  // always be a gap-free prefix, and no Kafka record may ever show twice.
  const dashboard = {
    reads: 0, failures: [], torn: [], running: true, during: 'setup',
  };
  const watcher = (async () => {
    while (dashboard.running) {
      try {
        const response = await lake.sqlRequest(
          'SELECT kafka_partition, COUNT(*), COUNT(DISTINCT kafka_offset), ' +
            'MIN(kafka_offset), MAX(kafka_offset) FROM payments GROUP BY ' +
            'kafka_partition', { ...sql });
        const body = await response.json();
        if (response.status !== 200) {
          dashboard.failures.push({ status: response.status,
            message: body.error?.message, during: dashboard.during });
          continue;
        }
        dashboard.reads += 1;
        for (const [partition, rows, distinct, low, high] of
          body.rows.map((row) => row.map((value) =>
            Number(value?.value ?? value)))) {
          if (rows !== distinct ||
            (partition > 0 && (low !== 0 || high !== rows - 1))) {
            dashboard.torn.push({ partition, rows, distinct, low, high });
          }
        }
      } catch (error) {
        dashboard.failures.push({ status: 'lost', message: error.message,
          during: dashboard.during });
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
    }
  })();

  const faults = [
    undefined, 'lose-response', { status: 504 },
    { status: 503, forward: false }, 'refuse', 'delay',
  ];
  const maintenance = [
    "CALL system.rewrite_data_files(table => 'gameday.payments')",
    "CALL system.expire_snapshots(table => 'gameday.payments', " +
      'older_than => CURRENT_TIMESTAMP, retain_last => 5)',
    "CALL system.rewrite_manifests(table => 'gameday.payments')",
    "CALL system.remove_orphan_files(table => 'gameday.payments', " +
      'older_than => CURRENT_TIMESTAMP)',
  ];
  const actions = [];
  let columns = 0;
  for (let step = 0; step < 60; step += 1) {
    dashboard.during = actions.at(-1) ?? 'start';
    if (step === 30) {
      // Erasure request: catch up, delete the doomed customers with
      // position deletes, and never see them again.
      await deliverAll();
      await lake.execute(
        'DELETE FROM payments WHERE customer LIKE \'doomed-%\'', sql);
      erased = true;
      actions.push('erase');
      continue;
    }
    const roll = random.next();
    if (roll < 0.5) {
      for (let count = random.integer(4, 14); count > 0; count -= 1) {
        produce();
      }
      const fault = random.pick(faults);
      if (fault === 'delay') {
        proxy.delay((info) => isTableCommit(info, 'payments'), 300,
          { times: 2 });
      } else if (fault !== undefined) {
        proxy.fault((info) => isTableCommit(info, 'payments'), fault);
      }
      await deliverAll();
      proxy.clear();
      actions.push(`stream:${JSON.stringify(fault ?? 'none')}`);
    } else if (roll < 0.6) {
      // A rebalance, and the new owners rewind to a stale group offset.
      const partition = random.integer(0, 2);
      owners[partition] = 1 - owners[partition];
      delivered[partition] = BigInt(random.integer(0,
        Number(delivered[partition])));
      actions.push(`rebalance:${partition}`);
    } else if (roll < 0.7) {
      dashboard.during = 'restart';
      await restart();
      actions.push('restart');
    } else if (roll < 0.9) {
      const statement = random.pick(maintenance);
      dashboard.during = statement.slice(12, 40);
      await lake.execute(statement, sql);
      actions.push(`maintenance:${statement.slice(12, 30)}`);
    } else if (columns < 2) {
      columns += 1;
      await lake.execute(
        `ALTER TABLE payments ADD COLUMN note_${columns} STRING`, sql);
      actions.push('ddl');
    }
  }
  await deliverAll();
  dashboard.running = false;
  await watcher;

  // The model: every produced record exactly once, minus the erasure.
  const expected = topic.log
    .filter(({ value }) => !value.customer.startsWith('doomed-'))
    .map(({ partition, offset }) => `${partition}/${offset}`).sort();
  const actual = (await lake.rows(
    'SELECT kafka_partition, kafka_offset FROM payments', sql))
    .map(([partition, offset]) => `${partition}/${offset}`).sort();
  assert.ok(actions.includes('erase'));
  assert.ok(topic.log.some(({ value }) =>
    value.customer.startsWith('doomed-')));
  assert.deepEqual(actual, expected, actions.join(' '));
  for (const path of await liveFiles(lake, 'payments', sql)) {
    assert.ok(await exists(path), `a live file is missing: ${path}`);
  }
  assert.deepEqual(dashboard.torn, [], 'the dashboard saw a torn read');
  assert.ok(dashboard.reads > 20, `only ${dashboard.reads} dashboard reads`);
  // Restarts refuse connections for a moment; nothing else may fail.
  const serverErrors = lake.takeServerErrors();
  const failedReads = dashboard.failures.filter(({ status }) =>
    status !== 'lost');
  await t.test('350b a read racing expire_snapshots is answered', () => {
    assert.deepEqual(failedReads, []);
    assert.deepEqual(serverErrors.map(({ path, status, message }) =>
      ({ path, status, message })), []);
  });
});
