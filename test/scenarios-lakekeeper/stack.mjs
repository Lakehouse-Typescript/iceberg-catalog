// Starts the Lakekeeper stack used by test/scenarios-lakekeeper/*.test.mjs:
// a private PostgreSQL 16 cluster, a SeaweedFS server with its S3 gateway,
// and Lakekeeper (an Iceberg REST catalog) with two S3-backed warehouses.
//
//   LAKEKEEPER_BIN=/path/to/lakekeeper \
//   SEAWEEDFS_BIN=/path/to/weed \
//   POSTGRES_BIN_DIR=/usr/lib/postgresql/16/bin \
//   node test/scenarios-lakekeeper/stack.mjs [state-file]
//
// Every service listens on 127.0.0.1 on a free port and keeps its data in a
// fresh directory under LAKEKEEPER_STACK_ROOT (default: the OS temp dir).
// The script writes endpoints and credentials to the state file, then keeps
// running until SIGINT or SIGTERM. Point the tests at it with
// LAKEKEEPER_STACK=<state-file>.
import { spawn, execFileSync } from 'node:child_process';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3';

const stateFile = process.argv[2] ?? join(tmpdir(), 'lakekeeper-stack.json');
const lakekeeperBin = required('LAKEKEEPER_BIN');
const weedBin = required('SEAWEEDFS_BIN');
const postgresBin = process.env.POSTGRES_BIN_DIR ??
  '/usr/lib/postgresql/16/bin';
const s3 = {
  accessKey: 'lakekeeper-scenarios-access',
  secretKey: 'lakekeeper-scenarios-secret',
  region: 'us-east-1',
  bucket: 'lakekeeper-scenarios',
};
const warehouses = ['scenarios', 'tenant-b'];

function required(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Set ${name}`);
  }
  return value;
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

/** Returns a free port whose +10000 gRPC sibling is also usable. */
async function freePortPair() {
  for (;;) {
    const port = await freePort();
    if (port + 10_000 < 65_536) {
      return port;
    }
  }
}

const children = [];

function start(name, command, args, options = {}) {
  const child = spawn(command, args, {
    stdio: ['ignore', 'pipe', 'pipe'],
    ...options,
  });
  const lines = [];
  const keep = (chunk) => {
    lines.push(...String(chunk).split('\n'));
    lines.splice(0, Math.max(0, lines.length - 200));
  };
  child.stdout.on('data', keep);
  child.stderr.on('data', keep);
  child.logTail = () => lines.slice(-40).join('\n');
  children.push({ name, child });
  return child;
}

async function waitFor(check, child, name, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child && child.exitCode !== null) {
      throw new Error(`${name} exited with ${child.exitCode}\n` +
        child.logTail());
    }
    try {
      if (await check()) {
        return;
      }
    } catch {
      // Not ready yet.
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`${name} did not become ready\n${child?.logTail() ?? ''}`);
}

async function json(url, init = {}) {
  const response = await fetch(url, {
    ...init,
    headers: { 'content-type': 'application/json', ...init.headers },
  });
  const text = await response.text();
  if (!response.ok) {
    throw new Error(
      `${init.method ?? 'GET'} ${url}: ${response.status} ${text}`,
    );
  }
  return text ? JSON.parse(text) : undefined;
}

const base = process.env.LAKEKEEPER_STACK_ROOT ?? tmpdir();
await mkdir(base, { recursive: true });
const root = await mkdtemp(join(base, 'lakekeeper-stack-'));

async function stop() {
  for (const { child } of children.toReversed()) {
    if (child.exitCode === null) {
      child.kill('SIGTERM');
      await new Promise((resolve) => {
        const timer = setTimeout(() => {
          child.kill('SIGKILL');
          resolve();
        }, 10_000);
        child.once('exit', () => {
          clearTimeout(timer);
          resolve();
        });
      });
    }
  }
  await rm(root, { recursive: true, force: true });
  await rm(stateFile, { force: true });
}

for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
  process.once(signal, () => {
    stop().finally(() => process.exit(0));
  });
}
// Last resort when the launcher dies another way: never leave PostgreSQL,
// SeaweedFS, or Lakekeeper running without it.
process.on('exit', () => {
  for (const { child } of children) {
    if (child.exitCode === null) {
      child.kill('SIGKILL');
    }
  }
});

try {
  // PostgreSQL: a throwaway cluster with trust auth on loopback only.
  const pgData = join(root, 'pgdata');
  const pgSocket = join(root, 'pg-socket');
  await mkdir(pgSocket);
  execFileSync(join(postgresBin, 'initdb'), [
    '-D', pgData, '-U', 'postgres', '--auth=trust', '--encoding=UTF8',
    '--no-instructions',
  ], { stdio: 'ignore' });
  const pgPort = await freePort();
  const postgres = start('postgres', join(postgresBin, 'postgres'), [
    '-D', pgData, '-p', String(pgPort), '-k', pgSocket,
    '-c', 'listen_addresses=127.0.0.1', '-c', 'max_connections=200',
    '-c', 'fsync=off', '-c', 'synchronous_commit=off',
  ]);
  await waitFor(() => {
    execFileSync(join(postgresBin, 'pg_isready'), [
      '-h', '127.0.0.1', '-p', String(pgPort),
    ], { stdio: 'ignore' });
    return true;
  }, postgres, 'postgres');
  execFileSync(join(postgresBin, 'createdb'), [
    '-h', '127.0.0.1', '-p', String(pgPort), '-U', 'postgres', 'lakekeeper',
  ]);

  // SeaweedFS: master, volume, filer, and the S3 gateway in one process.
  const s3Config = join(root, 's3.json');
  await writeFile(s3Config, JSON.stringify({
    identities: [{
      name: 'lakekeeper-scenarios',
      credentials: [{ accessKey: s3.accessKey, secretKey: s3.secretKey }],
      actions: ['Admin', 'Read', 'List', 'Tagging', 'Write'],
    }],
  }));
  const seaweedData = join(root, 'seaweed');
  await mkdir(seaweedData);
  const ports = {
    master: await freePortPair(),
    volume: await freePortPair(),
    filer: await freePortPair(),
    s3: await freePortPair(),
  };
  const weed = start('seaweedfs', weedBin, [
    'server', `-dir=${seaweedData}`, '-ip=127.0.0.1', '-ip.bind=127.0.0.1',
    `-master.port=${ports.master}`, `-volume.port=${ports.volume}`,
    `-filer.port=${ports.filer}`, '-filer', '-s3',
    `-s3.port=${ports.s3}`, `-s3.config=${s3Config}`,
    '-master.volumeSizeLimitMB=64', '-volume.max=0',
  ]);
  const s3Endpoint = `http://127.0.0.1:${ports.s3}`;
  const s3Client = new S3Client({
    endpoint: s3Endpoint,
    region: s3.region,
    forcePathStyle: true,
    credentials: { accessKeyId: s3.accessKey, secretAccessKey: s3.secretKey },
  });
  await waitFor(async () => {
    await s3Client.send(new CreateBucketCommand({ Bucket: s3.bucket }));
    return true;
  }, weed, 'seaweedfs', 90_000);

  // Lakekeeper: migrate, serve without authentication, bootstrap.
  const lakekeeperPort = await freePort();
  const metricsPort = await freePort();
  const database = `postgres://postgres@127.0.0.1:${pgPort}/lakekeeper`;
  const baseUri = `http://127.0.0.1:${lakekeeperPort}`;
  const env = {
    ...process.env,
    LAKEKEEPER__PG_DATABASE_URL_READ: database,
    LAKEKEEPER__PG_DATABASE_URL_WRITE: database,
    LAKEKEEPER__PG_ENCRYPTION_KEY: 'lakekeeper-scenarios-not-a-secret',
    LAKEKEEPER__LISTEN_PORT: String(lakekeeperPort),
    LAKEKEEPER__BIND_IP: '127.0.0.1',
    LAKEKEEPER__METRICS_PORT: String(metricsPort),
    LAKEKEEPER__BASE_URI: baseUri,
    RUST_LOG: process.env.RUST_LOG ?? 'warn',
  };
  execFileSync(lakekeeperBin, ['migrate'], { env, stdio: 'ignore' });
  const lakekeeper = start('lakekeeper', lakekeeperBin, ['serve'], { env });
  await waitFor(async () => (await fetch(`${baseUri}/health`)).ok,
    lakekeeper, 'lakekeeper');
  await json(`${baseUri}/management/v1/bootstrap`, {
    method: 'POST',
    body: JSON.stringify({ 'accept-terms-of-use': true }),
  });
  const warehouseIds = {};
  for (const name of warehouses) {
    const created = await json(`${baseUri}/management/v1/warehouse`, {
      method: 'POST',
      body: JSON.stringify({
        'warehouse-name': name,
        'storage-profile': {
          type: 's3',
          bucket: s3.bucket,
          'key-prefix': name,
          region: s3.region,
          endpoint: s3Endpoint,
          'path-style-access': true,
          flavor: 's3-compat',
          'sts-enabled': false,
        },
        'storage-credential': {
          type: 's3',
          'credential-type': 'access-key',
          'aws-access-key-id': s3.accessKey,
          'aws-secret-access-key': s3.secretKey,
        },
        'delete-profile': { type: 'hard' },
      }),
    });
    warehouseIds[name] = created['warehouse-id'] ?? created.id;
  }

  await writeFile(stateFile, `${JSON.stringify({
    root,
    lakekeeper: {
      baseUri,
      catalogUri: `${baseUri}/catalog`,
      version: execFileSync(lakekeeperBin, ['version'], { env })
        .toString().trim(),
      warehouses: warehouseIds,
    },
    s3: { ...s3, endpoint: s3Endpoint },
    postgres: { url: database },
  }, null, 2)}\n`);
  console.log(`Lakekeeper stack ready: ${stateFile}`);
} catch (error) {
  console.error(error);
  await stop();
  process.exit(1);
}
