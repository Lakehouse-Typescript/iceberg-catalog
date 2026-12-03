// Starts the reference stack used by test/reference/*.test.mjs:
// Apache Polaris (Iceberg REST catalog, local FILE storage) and one Spark
// driver with the Iceberg runtime behind a small HTTP SQL shim.
//
//   JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 \
//   ICEBERG_REFERENCE_POLARIS_HOME=/path/to/polaris-bin-1.9.0 \
//   ICEBERG_REFERENCE_SPARK_HOME=/path/to/spark-4.1.4-bin-hadoop3 \
//   ICEBERG_REFERENCE_SPARK_RUNTIME_JAR=/path/to/iceberg-spark-runtime.jar \
//   node test/reference/stack.mjs [state-file]
//
// Omit ICEBERG_REFERENCE_POLARIS_HOME to start Spark alone.
// The script writes the endpoints and bootstrap credentials to the state
// file, then keeps both processes running until it receives SIGINT or
// SIGTERM. Point the tests at it with ICEBERG_REFERENCE_STACK=<state-file>.
import { spawn, execFileSync } from 'node:child_process';
import {
  copyFile, mkdtemp, mkdir, rm, writeFile,
} from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = fileURLToPath(new URL('.', import.meta.url));
const stateFile = process.argv[2] ??
  join(tmpdir(), 'iceberg-reference-stack.json');
const javaHome = process.env.JAVA_HOME;
const polarisHome = process.env.ICEBERG_REFERENCE_POLARIS_HOME;
const sparkHome = required('ICEBERG_REFERENCE_SPARK_HOME');
const runtimeJar = required('ICEBERG_REFERENCE_SPARK_RUNTIME_JAR');
const clientId = 'root';
const clientSecret = 'reference-secret';
const realm = 'POLARIS';
const cores = process.env.ICEBERG_REFERENCE_SPARK_CORES ?? '8';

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

async function waitFor(url, child, name, timeoutMs = 180_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`${name} exited with ${child.exitCode}`);
    }
    try {
      const response = await fetch(url);
      if (response.ok) {
        return;
      }
    } catch {
      // Not listening yet.
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  throw new Error(`${name} did not become ready`);
}

const root = await mkdtemp(join(tmpdir(), 'iceberg-reference-'));
const warehouses = join(root, 'warehouses');
await mkdir(warehouses, { recursive: true });
const children = [];
const env = {
  ...process.env,
  ...(javaHome && { PATH: `${javaHome}/bin:${process.env.PATH}` }),
};

const polarisPort = polarisHome ? await freePort() : undefined;
const polarisManagementPort = polarisHome ? await freePort() : undefined;
const polaris = polarisHome ? spawn(join(polarisHome, 'bin', 'server'), [], {
  env: {
    ...env,
    POLARIS_BOOTSTRAP_CREDENTIALS: `${realm},${clientId},${clientSecret}`,
    POLARIS_JAVA_OPTS: [
      '-Dquarkus.http.host=127.0.0.1',
      `-Dquarkus.http.port=${polarisPort}`,
      '-Dquarkus.management.host=127.0.0.1',
      `-Dquarkus.management.port=${polarisManagementPort}`,
      '-Dquarkus.otel.sdk.disabled=true',
      '-Dquarkus.log.level=WARN',
      '-Dpolaris.readiness.ignore-severe-issues=true',
      '-Dpolaris.features."ALLOW_INSECURE_STORAGE_TYPES"=true',
      '-Dpolaris.features."SUPPORTED_CATALOG_STORAGE_TYPES"=["FILE"]',
      '-Dpolaris.features."DROP_WITH_PURGE_ENABLED"=true',
    ].join(' '),
  },
  stdio: ['ignore', 'pipe', 'pipe'],
}) : undefined;
if (polaris) {
  children.push(polaris);
}

const shimDirectory = join(root, 'shim');
await mkdir(join(shimDirectory, 'classes'), { recursive: true });
const classpath = `${sparkHome}/jars/*:${runtimeJar}`;
const javac = javaHome ? join(javaHome, 'bin', 'javac') : 'javac';
const jar = javaHome ? join(javaHome, 'bin', 'jar') : 'jar';
const shimSource = join(shimDirectory, 'SparkSqlShim.java');
await copyFile(join(here, 'spark-sql-shim.java'), shimSource);
execFileSync(javac, [
  '-nowarn', '-cp', classpath, '-d', join(shimDirectory, 'classes'),
  shimSource,
], { stdio: 'inherit' });
const shimJar = join(shimDirectory, 'shim.jar');
execFileSync(jar, [
  'cf', shimJar, '-C', join(shimDirectory, 'classes'), '.',
]);
const shimPort = await freePort();
const spark = spawn(join(sparkHome, 'bin', 'spark-submit'), [
  '--class', 'SparkSqlShim',
  '--master', `local[${cores}]`,
  '--driver-memory', process.env.ICEBERG_REFERENCE_DRIVER_MEMORY ?? '6g',
  '--driver-java-options', '-Duser.timezone=UTC',
  '--conf', 'spark.driver.bindAddress=127.0.0.1',
  '--conf', `spark.local.dir=${join(root, 'spark-local')}`,
  '--jars', runtimeJar,
  shimJar, String(shimPort), cores,
], {
  env: { ...env, SPARK_LOCAL_IP: '127.0.0.1' },
  stdio: ['ignore', 'pipe', 'pipe'],
});
children.push(spark);

const logs = { polaris: [], spark: [] };
for (const [name, child] of [['polaris', polaris], ['spark', spark]]) {
  if (!child) {
    continue;
  }
  for (const stream of [child.stdout, child.stderr]) {
    stream.setEncoding('utf8');
    stream.on('data', (chunk) => {
      logs[name].push(chunk);
      if (logs[name].length > 2_000) {
        logs[name].splice(0, 1_000);
      }
      if (process.env.ICEBERG_REFERENCE_VERBOSE) {
        process.stderr.write(`[${name}] ${chunk}`);
      }
    });
  }
}

async function stop() {
  for (const child of children) {
    child.kill('SIGTERM');
  }
  await rm(stateFile, { force: true });
  await rm(root, { recursive: true, force: true });
  process.exit(0);
}
process.on('SIGINT', stop);
process.on('SIGTERM', stop);

try {
  const readiness = [
    waitFor(`http://127.0.0.1:${shimPort}/health`, spark, 'Spark shim'),
  ];
  if (polaris && polarisManagementPort !== undefined) {
    readiness.push(waitFor(
      `http://127.0.0.1:${polarisManagementPort}/q/health`, polaris, 'Polaris',
    ));
  }
  await Promise.all(readiness);
} catch (error) {
  process.stderr.write(logs.polaris.join('') + logs.spark.join(''));
  await Promise.all(children.map((child) => child.kill('SIGTERM')));
  throw error;
}
const sparkVersion = await fetch(`http://127.0.0.1:${shimPort}/health`)
  .then((response) => response.json());
const state = {
  ...(polarisPort !== undefined && {
    polaris: `http://127.0.0.1:${polarisPort}`,
    polarisManagement: `http://127.0.0.1:${polarisManagementPort}`,
  }),
  spark: `http://127.0.0.1:${shimPort}`,
  sparkVersion: sparkVersion.spark,
  realm,
  clientId,
  clientSecret,
  warehouses,
  pid: process.pid,
};
await writeFile(stateFile, JSON.stringify(state, null, 2));
process.stdout.write(`REFERENCE_STACK_READY ${stateFile}\n`);
