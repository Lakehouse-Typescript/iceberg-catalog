import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { EventEmitter } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer as createTcpServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Pool } from 'pg';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  createCliFileIORuntime,
  createCliMetricsRuntime,
  createPostgreSQLPool,
  isPostgreSQLDatabase,
  loadCliExtension,
} from '../dist/catalog/cli-runtime.js';
import {
  createCliStorageCredentialVendor,
} from '../dist/catalog/cli-credential-vending.js';
import {
  authenticator,
  readSettings,
  readWarehouseSettings,
} from '../dist/catalog/cli-settings.js';

function cleanEnvironment(overrides = {}) {
  const environment = { ...process.env };
  for (const name of Object.keys(environment)) {
    if (name.startsWith('ICEBERG_')) {
      delete environment[name];
    }
  }
  return {
    ...environment,
    ICEBERG_BEARER_TOKEN:
      'catalog-cli-test-token-0123456789abcdef0123456789',
    ...overrides,
  };
}

function runCli(args = [], overrides = {}) {
  return spawnSync(process.execPath, ['dist/cli.js', ...args], {
    encoding: 'utf8',
    env: cleanEnvironment(overrides),
    timeout: 15_000,
  });
}

async function startAndStopCli(overrides, t, expectedExitCode = 0, args = []) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cli-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const environment = cleanEnvironment({
    ICEBERG_DATABASE: join(directory, 'catalog.sqlite'),
    ICEBERG_WAREHOUSE: join(directory, 'warehouse'),
    ICEBERG_PORT: '0',
    ...overrides,
  });
  if (Object.hasOwn(overrides, 'ICEBERG_WAREHOUSES')) {
    delete environment.ICEBERG_WAREHOUSE;
  }
  const child = spawn(process.execPath, ['dist/cli.js', ...args], {
    env: environment,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8');
  child.stderr.setEncoding('utf8');
  child.stdout.on('data', (chunk) => {
    stdout += chunk;
  });
  child.stderr.on('data', (chunk) => {
    stderr += chunk;
  });
  const closed = new Promise((resolve) => {
    child.once('close', (code, signal) => resolve({ code, signal }));
  });
  try {
    await new Promise((resolve, reject) => {
      const timeout = setTimeout(
        () => finish(new Error('CLI did not start')),
        10_000,
      );
      const finish = (error) => {
        clearTimeout(timeout);
        if (error) {
          reject(error);
        } else {
          resolve();
        }
      };
      child.stdout.on('data', () => {
        if (stdout.includes('Iceberg catalog listening on ')) {
          finish();
        }
      });
      child.once('error', finish);
      child.once('close', (code) => {
        if (!stdout.includes('Iceberg catalog listening on ')) {
          finish(new Error(`CLI exited before listening: ${code} ${stderr}`));
        }
      });
    });
    await new Promise((resolve) => setTimeout(resolve, 25));
    child.kill('SIGTERM');
    const exit = await closed;
    assert.equal(exit.code, expectedExitCode, stderr);
    return expectedExitCode === 0 ? stdout : { stdout, stderr };
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
      await closed;
    }
  }
}

async function unusedTcpPort() {
  const probe = createTcpServer();
  return await new Promise((resolve, reject) => {
    probe.once('error', reject);
    probe.listen(0, '127.0.0.1', () => {
      const address = probe.address();
      if (!address || typeof address === 'string') {
        reject(new Error('Could not determine an available TCP port'));
        return;
      }
      probe.close((error) => error ? reject(error) : resolve(address.port));
    });
  });
}

async function startAndStopWorker(overrides, t) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-worker-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const environment = cleanEnvironment({
    ICEBERG_DATABASE: join(directory, 'catalog.sqlite'),
    ICEBERG_WAREHOUSE: join(directory, 'warehouse'),
    ...overrides,
  });
  if (Object.hasOwn(overrides, 'ICEBERG_WAREHOUSES')) {
    delete environment.ICEBERG_WAREHOUSE;
  }
  const child = spawn(process.execPath, ['dist/cli.js', 'worker'], {
    env: environment,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8');
  child.stderr.setEncoding('utf8');
  child.stdout.on('data', (chunk) => {
    stdout += chunk;
  });
  child.stderr.on('data', (chunk) => {
    stderr += chunk;
  });
  const closed = new Promise((resolve) => {
    child.once('close', (code, signal) => resolve({ code, signal }));
  });
  try {
    await new Promise((resolve, reject) => {
      const timeout = setTimeout(
        () => finish(new Error('Maintenance worker did not start')),
        10_000,
      );
      const finish = (error) => {
        clearTimeout(timeout);
        if (error) {
          reject(error);
        } else {
          resolve();
        }
      };
      child.stdout.on('data', () => {
        if (stdout.includes('Iceberg catalog maintenance worker using ')) {
          finish();
        }
      });
      child.once('error', finish);
      child.once('close', (code) => {
        if (!stdout.includes('Iceberg catalog maintenance worker using ')) {
          finish(new Error(
            `Maintenance worker exited before starting: ${code} ${stderr}`,
          ));
        }
      });
    });
    child.kill('SIGTERM');
    const exit = await closed;
    assert.equal(exit.code, 0, stderr);
    return stdout;
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
    }
  }
}

test('prints configuration errors without a stack trace', () => {
  const result = runCli([], { ICEBERG_BEARER_TOKEN: '' });
  assert.equal(result.status, 1);
  assert.equal(result.stdout, '');
  assert.match(result.stderr, /ICEBERG_BEARER_TOKEN/u);
  assert.doesNotMatch(result.stderr, /\n\s+at /u);
});

test('prints usage for unsupported CLI commands', () => {
  const result = runCli(['inspect']);
  assert.equal(result.status, 1);
  assert.equal(result.stdout, '');
  assert.equal(result.stderr.trim(),
    'Usage: iceberg-catalog [serve | worker]');
});

test('help and version work before loading catalog backends', () => {
  const guard = `
    import { registerHooks } from 'node:module';
    registerHooks({
      resolve(name, context, next) {
        if (name === 'iceberg-typescript' || name === 'pg') {
          throw new Error('Unexpected backend import: ' + name);
        }
        return next(name, context);
      },
    });
  `;
  for (const args of [['--version'], ['--help'], ['worker', '--help']]) {
    const result = spawnSync(process.execPath, [
      '--import', 'data:text/javascript,' + encodeURIComponent(guard),
      'dist/cli.js', ...args,
    ], { encoding: 'utf8', env: cleanEnvironment(), timeout: 15_000 });
    assert.equal(result.status, 0, result.stderr);
    assert.ok(result.stdout.trim());
  }
});

test('serves on the requested port and prints help without starting', async (t) => {
  const version = runCli(['--version']);
  assert.equal(version.status, 0);
  assert.match(version.stdout.trim(), /^\d+\.\d+\.\d+/u);
  const help = runCli(['--help']);
  assert.equal(help.status, 0);
  assert.match(help.stdout, /--port/u);
  const output = await startAndStopCli(
    { ICEBERG_PORT: 'invalid' }, t, 0, ['serve', '--port', '0'],
  );
  assert.match(output, /Iceberg catalog listening on .*:[0-9]+/u);
  const invalid = runCli(['serve', '--port=invalid']);
  assert.equal(invalid.status, 1);
  assert.match(invalid.stderr, /--port must be an integer/u);
});

test('requires an authorization policy with CLI custom authentication', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cli-auth-policy-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const configModule = join(directory, 'auth.mjs');
  await writeFile(
    configModule,
    'export default { authenticate: async () => ({ subject: "reader" }) };',
  );
  const result = runCli([], { ICEBERG_CONFIG_MODULE: configModule });
  assert.equal(result.status, 1);
  assert.match(
    result.stderr,
    /External authentication requires an authorize callback/u,
  );
  assert.doesNotMatch(result.stderr, /\n\s+at /u);

  const oidc = runCli([], {
    ICEBERG_BEARER_TOKEN: '',
    ICEBERG_OIDC_ISSUER: 'http://127.0.0.1:1',
    ICEBERG_OIDC_AUDIENCE: 'catalog',
  });
  assert.equal(oidc.status, 1);
  assert.match(
    oidc.stderr,
    /External authentication requires an authorize callback/u,
  );
});

test('requires a warehouse target for a multi-warehouse worker', () => {
  const result = runCli(['worker'], {
    ICEBERG_WAREHOUSES: JSON.stringify({
      analytics: './warehouse/analytics',
      finance: './warehouse/finance',
    }),
  });
  assert.equal(result.status, 1);
  assert.equal(result.stdout, '');
  assert.match(result.stderr, /ICEBERG_MAINTENANCE_WAREHOUSE/u);
  assert.doesNotMatch(result.stderr, /\n\s+at /u);

  const unknownWarehouse = runCli(['worker'], {
    ICEBERG_WAREHOUSES: JSON.stringify({
      analytics: './warehouse/analytics',
      finance: './warehouse/finance',
    }),
    ICEBERG_MAINTENANCE_WAREHOUSE: 'missing',
  });
  assert.equal(unknownWarehouse.status, 1);
  assert.match(unknownWarehouse.stderr, /must name an entry/u);

  const singleWarehouseSelection = runCli(['worker'], {
    ICEBERG_MAINTENANCE_WAREHOUSE: 'analytics',
  });
  assert.equal(singleWarehouseSelection.status, 1);
  assert.match(singleWarehouseSelection.stderr, /requires ICEBERG_WAREHOUSES/u);

  const emptyDatabase = runCli(['worker'], { ICEBERG_DATABASE: '  ' });
  assert.equal(emptyDatabase.status, 1);
  assert.match(emptyDatabase.stderr, /must be non-empty/u);
});

test('starts and gracefully stops a named SQLite maintenance worker', async (t) => {
  const output = await startAndStopWorker({
    ICEBERG_WAREHOUSES: JSON.stringify({
      analytics: './warehouse/analytics',
      finance: './warehouse/finance',
    }),
    ICEBERG_MAINTENANCE_WAREHOUSE: 'analytics',
  }, t);
  assert.match(output, /maintenance worker using SQLite/u);
  assert.match(output, /maintenance worker stopped/u);
});

test('rejects invalid CLI environment values with specific errors', () => {
  const invalidSettings = [
    [{ ICEBERG_WAREHOUSES: '{' }, /must be a JSON object/u],
    [{ ICEBERG_WAREHOUSES: '{}' }, /at least one warehouse/u],
    [{ ICEBERG_WAREHOUSES: '[]' }, /at least one warehouse/u],
    [{ ICEBERG_WAREHOUSES: '{"bad name":"./warehouse"}' }, /valid names/u],
    [{ ICEBERG_WAREHOUSES: '{"analytics":1}' }, /non-empty paths/u],
    [{ ICEBERG_WAREHOUSES: '{"analytics":" "}' }, /non-empty paths/u],
    [
      {
        ICEBERG_WAREHOUSES: '{"analytics":"./warehouse"}',
        ICEBERG_WAREHOUSE: './warehouse',
      },
      /Set either ICEBERG_WAREHOUSES/u,
    ],
    [
      {
        ICEBERG_WAREHOUSES: '{"analytics":"./warehouse"}',
        ICEBERG_CATALOG_PREFIX: 'catalog',
      },
      /set by ICEBERG_WAREHOUSES/u,
    ],
    [
      {
        ICEBERG_WAREHOUSES: '{"analytics":"./warehouse"}',
        ICEBERG_DEFAULT_WAREHOUSE: 'finance',
      },
      /must name an entry/u,
    ],
    [{ ICEBERG_HOST: '  ' }, /ICEBERG_HOST must be/u],
    [
      { ICEBERG_DATABASE: '  ' },
      /configured warehouse path must be non-empty/u,
    ],
    [
      { ICEBERG_WAREHOUSE: '  ' },
      /configured warehouse path must be non-empty/u,
    ],
    [{ ICEBERG_CATALOG_PREFIX: 'catalog/path' }, /single URL path segment/u],
    [{ ICEBERG_CATALOG_PREFIX: '' }, /single URL path segment/u],
    [{ ICEBERG_SQL_ENABLED: 'yes' }, /ICEBERG_SQL_ENABLED must be/u],
    [{ ICEBERG_SQL_WRITES: '1' }, /ICEBERG_SQL_WRITES must be/u],
    [{ ICEBERG_CREDENTIAL_VENDING: 'yes' }, /CREDENTIAL_VENDING must be/u],
    [{ ICEBERG_PORT: '1.5' }, /ICEBERG_PORT must be an integer/u],
    [{ ICEBERG_PORT: '65536' }, /ICEBERG_PORT must be an integer/u],
    [
      { ICEBERG_PORT: '99999999999999999999' },
      /ICEBERG_PORT must be an integer/u,
    ],
    [{ ICEBERG_MAX_REQUEST_BYTES: '0' }, /ICEBERG_MAX_REQUEST_BYTES/u],
    [{ ICEBERG_REST_MAX_PAGE_SIZE: '100001' }, /REST_MAX_PAGE_SIZE/u],
    [{ ICEBERG_SQL_MAX_QUEUED_REQUESTS: '-1' }, /SQL_MAX_QUEUED_REQUESTS/u],
    [
      { ICEBERG_SQLITE_BUSY_TIMEOUT_MS: '-1' },
      /ICEBERG_SQLITE_BUSY_TIMEOUT_MS/u,
    ],
    [{ ICEBERG_POSTGRES_POOL_MAX: '0' }, /ICEBERG_POSTGRES_POOL_MAX/u],
    [{ ICEBERG_POSTGRES_POOL_MAX: '1.5' }, /ICEBERG_POSTGRES_POOL_MAX/u],
    [{ ICEBERG_POSTGRES_POOL_IDLE_TIMEOUT_MS: '-1' }, /POOL_IDLE_TIMEOUT/u],
    [
      { ICEBERG_POSTGRES_POOL_CONNECTION_TIMEOUT_MS: 'many' },
      /ICEBERG_POSTGRES_POOL_CONNECTION_TIMEOUT_MS/u,
    ],
  ];

  for (const [settings, message] of invalidSettings) {
    const result = runCli([], settings);
    assert.equal(result.status, 1, JSON.stringify(settings));
    assert.match(result.stderr, message);
    assert.doesNotMatch(result.stderr, /\n\s+at /u);
  }

  const unknown = runCli(['unknown']);
  assert.equal(unknown.status, 1);
  assert.match(unknown.stderr, /Usage: iceberg-catalog/u);
});

test('scopes cross-namespace recovery to selected CLI warehouses', () => {
  assert.equal(readSettings({}).allowCrossNamespaceRegistration, false);
  assert.equal(readSettings({
    ICEBERG_ALLOW_CROSS_NAMESPACE_REGISTRATION: 'true',
  }).allowCrossNamespaceRegistration, true);
  const warehouses = {
    ICEBERG_WAREHOUSES: '{"analytics":"./analytics","finance":"./finance"}',
  };
  assert.deepEqual(readSettings({
    ...warehouses, ICEBERG_CROSS_NAMESPACE_REGISTRATION_WAREHOUSES: 'analytics',
  }).crossNamespaceRegistrationWarehouses, new Set(['analytics']));
  assert.throws(() => readSettings({
    ...warehouses, ICEBERG_CROSS_NAMESPACE_REGISTRATION_WAREHOUSES: 'other',
  }), /must list names from ICEBERG_WAREHOUSES/u);
});

test('starts and gracefully stops a configured single-warehouse server', async (t) => {
  const output = await startAndStopCli({
    ICEBERG_HOST: '127.0.0.1',
    ICEBERG_ALLOWED_HOSTS: 'localhost, 127.0.0.1, ',
    ICEBERG_MAX_REQUEST_BYTES: '1024',
    ICEBERG_SQL_MAX_REQUEST_BYTES: '2048',
    ICEBERG_REST_DEFAULT_PAGE_SIZE: '10',
    ICEBERG_REST_MAX_PAGE_SIZE: '20',
    ICEBERG_REQUEST_TIMEOUT_MS: '5000',
    ICEBERG_SHUTDOWN_TIMEOUT_MS: '1000',
    ICEBERG_MAX_VALIDATED_SNAPSHOTS: '25',
    ICEBERG_SQL_TIMEOUT_MS: '1500',
    ICEBERG_SQL_MAX_CONCURRENT_REQUESTS: '2',
    ICEBERG_SQL_MAX_QUEUED_REQUESTS: '0',
    ICEBERG_SQL_ENABLED: 'false',
    ICEBERG_SQL_WRITES: 'true',
  }, t);
  assert.match(output, /Iceberg catalog listening on 127\.0\.0\.1:/u);
});

test('starts and gracefully stops the configured multi-warehouse server', async (t) => {
  const output = await startAndStopCli({
    ICEBERG_WAREHOUSES: JSON.stringify({
      analytics: './warehouse/analytics',
      finance: './warehouse/finance',
    }),
    ICEBERG_DEFAULT_WAREHOUSE: 'analytics',
  }, t);
  assert.match(output, /Iceberg catalog listening on 127\.0\.0\.1:/u);
});

test('starts a multi-warehouse server without a selected default', async (t) => {
  const output = await startAndStopCli({
    ICEBERG_WAREHOUSES: JSON.stringify({
      analytics: './warehouse/analytics',
      finance: './warehouse/finance',
    }),
  }, t);
  assert.match(output, /Iceberg catalog listening on 127\.0\.0\.1:/u);
});

test('starts with extension callbacks and exposes its metrics endpoint',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-cli-configured-extension-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const configModule = join(directory, 'extension.mjs');
    await writeFile(configModule, [
      'export default {',
      '  authenticate: async () => ({ subject: "cli-test" }),',
      '  authorize: async () => true,',
      '  loadStorageCredentials: async () => [],',
      '  signStorageRequest: async () => ({ headers: {} }),',
      '  reportMetrics: async () => {},',
      '};',
    ].join('\n'));
    const metricsPort = await unusedTcpPort();

    const output = await startAndStopCli({
      ICEBERG_CONFIG_MODULE: configModule,
      ICEBERG_CATALOG_PREFIX: 'analytics',
      ICEBERG_ALLOWED_HOSTS: 'localhost,127.0.0.1',
      ICEBERG_METRICS_PORT: String(metricsPort),
    }, t);

    assert.match(
      output,
      new RegExp(
        `Prometheus metrics at http://127\\.0\\.0\\.1:${metricsPort}/metrics`,
        'u',
      ),
    );
  },
);

test('routes CLI PostgreSQL server and worker startup paths', () => {
  const database = 'postgresql://catalog:secret@127.0.0.1:1/catalog';
  const settings = {
    ICEBERG_DATABASE: database,
    ICEBERG_POSTGRES_POOL_CONNECTION_TIMEOUT_MS: '50',
  };

  const single = runCli([], settings);
  assert.equal(single.status, 1);
  assert.match(
    single.stderr,
    /ECONNREFUSED|connect timed out|Connection terminated/iu,
  );

  const multi = runCli([], {
    ...settings,
    ICEBERG_WAREHOUSES: JSON.stringify({
      analytics: './warehouse/analytics',
      finance: './warehouse/finance',
    }),
  });
  assert.equal(multi.status, 1);
  assert.match(
    multi.stderr,
    /ECONNREFUSED|connect timed out|Connection terminated/iu,
  );

  const worker = runCli(['worker'], {
    ...settings,
    ICEBERG_WAREHOUSE: './warehouse',
  });
  assert.equal(worker.status, 1);
  assert.match(worker.stdout, /maintenance worker using PostgreSQL/u);
  assert.match(worker.stdout, /maintenance worker stopped/u);
  assert.match(
    worker.stderr,
    /ECONNREFUSED|connect timed out|Connection terminated/iu,
  );
});

test('reports startup and shutdown cleanup failures', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cli-cleanup-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const database = 'postgresql://catalog:secret@127.0.0.1:1/catalog';
  const settings = {
    ICEBERG_DATABASE: database,
    ICEBERG_POSTGRES_POOL_CONNECTION_TIMEOUT_MS: '50',
  };
  const multiFailureModule = join(directory, 'multi-failure.mjs');
  await writeFile(multiFailureModule, [
    'export default {',
    '  close: async () => { throw new Error("storage cleanup failed"); },',
    '  meterProvider: {',
    '    getMeter: () => ({}),',
    '    shutdown: async () => { throw new Error("metrics cleanup failed"); },',
    '  },',
    '};',
  ].join('\n'));
  const failedStartup = runCli([], {
    ...settings,
    ICEBERG_CONFIG_MODULE: multiFailureModule,
  });
  assert.equal(failedStartup.status, 1);
  assert.match(failedStartup.stderr, /Catalog startup and cleanup failed/u);

  const errorModule = join(directory, 'shutdown-error.mjs');
  await writeFile(errorModule, [
    'export default { close: async () => {',
    '  throw new Error("shutdown failed"); } };',
  ].join('\n'));
  const errorShutdown = await startAndStopCli({
    ICEBERG_CONFIG_MODULE: errorModule,
  }, t, 1);
  assert.match(
    errorShutdown.stderr,
    /Failed to close catalog resources: shutdown failed/u,
  );

  const valueModule = join(directory, 'shutdown-value.mjs');
  await writeFile(valueModule, [
    'export default { close: async () => { throw "shutdown failed"; } };',
  ].join('\n'));
  const valueShutdown = await startAndStopCli({
    ICEBERG_CONFIG_MODULE: valueModule,
  }, t, 1);
  assert.match(
    valueShutdown.stderr,
    /Failed to close catalog resources: Unknown error/u,
  );
});

test('loads static and factory CLI extensions and rejects invalid exports', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-cli-extension-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const context = {
    environment: { ICEBERG_TEST: 'true' },
    database: 'catalog.sqlite',
    warehouses: [{ id: 'primary', location: './warehouse' }],
  };
  assert.deepEqual(await loadCliExtension(undefined, context), {});

  const staticModule = join(directory, 'static.mjs');
  await writeFile(staticModule, 'export default { authorize() {} };');
  const staticConfig = await loadCliExtension(staticModule, context);
  assert.equal(typeof staticConfig.authorize, 'function');

  const authorizationManagementModule = join(
    directory,
    'authorization-management.mjs',
  );
  await writeFile(authorizationManagementModule,
    'export default { authorizationManagement: { authorize() {} } };');
  const authorizationManagementConfig = await loadCliExtension(
    authorizationManagementModule,
    context,
  );
  assert.equal(
    typeof authorizationManagementConfig.authorizationManagement.authorize,
    'function',
  );

  const factoryModule = join(directory, 'factory.mjs');
  await writeFile(
    factoryModule,
    'export const configure = (context) => ({ database: context.database });',
  );
  assert.deepEqual(await loadCliExtension(factoryModule, context), {
    database: 'catalog.sqlite',
  });

  const invalidFactoryValue = join(directory, 'invalid-value.mjs');
  await writeFile(invalidFactoryValue, 'export default 42;');
  await assert.rejects(
    loadCliExtension(invalidFactoryValue, context),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const invalidFactoryResult = join(directory, 'invalid-result.mjs');
  await writeFile(invalidFactoryResult, 'export default () => null;');
  await assert.rejects(
    loadCliExtension(invalidFactoryResult, context),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const invalidShape = join(directory, 'invalid-shape.mjs');
  await writeFile(invalidShape, 'export default { close: true };');
  await assert.rejects(
    loadCliExtension(invalidShape, context),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const invalidFileIO = join(directory, 'invalid-file-io.mjs');
  await writeFile(invalidFileIO, 'export default { fileIO: {} };');
  await assert.rejects(
    loadCliExtension(invalidFileIO, context),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const invalidMeterProvider = join(directory, 'invalid-meter-provider.mjs');
  await writeFile(
    invalidMeterProvider,
    'export default { meterProvider: { getMeter() {}, shutdown: true } };',
  );
  await assert.rejects(
    loadCliExtension(invalidMeterProvider, context),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const invalidAuthorizationManagement = join(
    directory,
    'invalid-authorization-management.mjs',
  );
  await writeFile(invalidAuthorizationManagement,
    'export default { authorizationManagement: { authorize: true } };');
  await assert.rejects(
    loadCliExtension(invalidAuthorizationManagement, context),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test('validates CLI settings and authentication choices together', async () => {
  const defaults = readSettings({});
  assert.equal(defaults.host, '127.0.0.1');
  assert.equal(defaults.port, 8181);
  assert.equal(defaults.restDefaultPageSize, 100);
  assert.equal(defaults.sqlMaxQueuedRequests, 32);
  assert.equal(defaults.allowedHosts, undefined);
  assert.equal(defaults.sqliteBusyTimeoutMs, 5_000);
  assert.equal(defaults.postgresPoolMax, 10);
  assert.equal(defaults.postgresPoolIdleTimeoutMs, 10_000);
  assert.equal(defaults.postgresPoolConnectionTimeoutMs, 0);

  const configured = readSettings({
    ICEBERG_WAREHOUSES: '{"primary":"s3://bucket/warehouse"}',
    ICEBERG_DEFAULT_WAREHOUSE: 'primary',
    ICEBERG_PORT: '0',
    ICEBERG_MAX_REQUEST_BYTES: '1024',
    ICEBERG_SQL_MAX_REQUEST_BYTES: '2048',
    ICEBERG_REST_MAX_PAGE_SIZE: '17',
    ICEBERG_REST_DEFAULT_PAGE_SIZE: '10',
    ICEBERG_REQUEST_TIMEOUT_MS: '5000',
    ICEBERG_SHUTDOWN_TIMEOUT_MS: '3000',
    ICEBERG_MAX_VALIDATED_SNAPSHOTS: '25',
    ICEBERG_SQL_TIMEOUT_MS: '1500',
    ICEBERG_SQL_MAX_CONCURRENT_REQUESTS: '2',
    ICEBERG_SQL_MAX_QUEUED_REQUESTS: '0',
    ICEBERG_ALLOWED_HOSTS: ' first.example, , second.example ',
    ICEBERG_CREDENTIAL_VENDING: 'false',
    ICEBERG_SQL_ENABLED: 'true',
    ICEBERG_SQL_WRITES: 'false',
    ICEBERG_SQLITE_BUSY_TIMEOUT_MS: '2500',
    ICEBERG_POSTGRES_POOL_MAX: '24',
    ICEBERG_POSTGRES_POOL_IDLE_TIMEOUT_MS: '20000',
    ICEBERG_POSTGRES_POOL_CONNECTION_TIMEOUT_MS: '3000',
  });
  assert.equal(configured.restDefaultPageSize, 10);
  assert.equal(configured.port, 0);
  assert.equal(configured.maxRequestBytes, 1_024);
  assert.equal(configured.sqlMaxRequestBytes, 2_048);
  assert.equal(configured.requestTimeoutMs, 5_000);
  assert.equal(configured.shutdownTimeoutMs, 3_000);
  assert.equal(configured.maxValidatedSnapshots, 25);
  assert.equal(configured.sqlTimeoutMs, 1_500);
  assert.equal(configured.sqlMaxConcurrentRequests, 2);
  assert.equal(configured.sqlMaxQueuedRequests, 0);
  assert.equal(configured.sqlEnabled, true);
  assert.equal(configured.sqlWrites, false);
  assert.deepEqual(
    configured.allowedHosts,
    ['first.example', 'second.example'],
  );
  assert.equal(configured.sqliteBusyTimeoutMs, 2_500);
  assert.equal(configured.postgresPoolMax, 24);
  assert.equal(configured.postgresPoolIdleTimeoutMs, 20_000);
  assert.equal(configured.postgresPoolConnectionTimeoutMs, 3_000);
  assert.deepEqual(readWarehouseSettings({}, undefined), {
    warehouse: './warehouse',
    warehouses: undefined,
    defaultWarehouse: undefined,
  });
  assert.throws(
    () => readWarehouseSettings({ ICEBERG_WAREHOUSES: '{"primary":"/w"}' },
      'catalog'),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(
    () => readSettings({ ICEBERG_CREDENTIAL_VENDING: 'yes' }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  const disabledSQL = readSettings({
    ICEBERG_SQL_ENABLED: 'false',
    ICEBERG_SQL_WRITES: 'true',
    ICEBERG_ALLOWED_HOSTS: ' , ',
  });
  assert.equal(disabledSQL.sqlEnabled, false);
  assert.equal(disabledSQL.sqlWrites, true);
  assert.deepEqual(disabledSQL.allowedHosts, []);
  const invalidDirectSettings = [
    { ICEBERG_WAREHOUSES: 'invalid-json' },
    { ICEBERG_WAREHOUSES: '[]' },
    { ICEBERG_WAREHOUSES: '{"bad/name":"/warehouse"}' },
    { ICEBERG_WAREHOUSES: '{"primary":1}' },
    { ICEBERG_DEFAULT_WAREHOUSE: 'primary' },
    {
      ICEBERG_WAREHOUSES: '{"primary":"/warehouse"}',
      ICEBERG_WAREHOUSE: '/other',
    },
    { ICEBERG_HOST: '  ' },
    { ICEBERG_DATABASE: '  ' },
    { ICEBERG_WAREHOUSE: '  ' },
    { ICEBERG_CATALOG_PREFIX: '' },
    { ICEBERG_CATALOG_PREFIX: 'catalog?next=other' },
    { ICEBERG_SQL_ENABLED: 'on' },
    { ICEBERG_SQL_WRITES: 'on' },
    { ICEBERG_CREDENTIAL_VENDING: 'on' },
    { ICEBERG_PORT: 'not-a-number' },
    { ICEBERG_PORT: '99999999999999999999' },
    { ICEBERG_PORT: '65536' },
    { ICEBERG_REST_MAX_PAGE_SIZE: '0' },
    { ICEBERG_POSTGRES_POOL_MAX: '1025' },
    { ICEBERG_POSTGRES_POOL_IDLE_TIMEOUT_MS: 'not-a-number' },
    { ICEBERG_POSTGRES_POOL_CONNECTION_TIMEOUT_MS: '-1' },
  ];
  for (const environment of invalidDirectSettings) {
    assert.throws(
      () => readSettings(environment),
      { icebergCode: 'INVALID_ARGUMENT' },
      JSON.stringify(environment),
    );
  }

  const tokenSettings = {
    ...defaults,
    token: 'catalog-cli-test-secret-0123456789abcdef',
  };
  assert.equal(typeof await authenticator(tokenSettings, {}), 'function');
  const extensionAuthenticator = async () => ({ subject: 'extension' });
  assert.equal(
    await authenticator(tokenSettings, {
      authenticate: extensionAuthenticator,
    }),
    extensionAuthenticator,
  );
  await assert.rejects(authenticator(defaults, {}), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  await assert.rejects(authenticator({
    ...tokenSettings,
    oidcIssuer: 'https://issuer.example',
  }, {}), { icebergCode: 'INVALID_ARGUMENT' });
  await assert.rejects(authenticator({
    ...tokenSettings,
    oidcIssuer: 'https://issuer.example',
    oidcAudience: 'catalog',
  }, {}), { icebergCode: 'INVALID_ARGUMENT' });
});

test('routes and closes CLI storage and metrics adapters', async () => {
  assert.equal(isPostgreSQLDatabase('postgres://localhost/catalog'), true);
  assert.equal(isPostgreSQLDatabase('postgresql://localhost/catalog'), true);
  assert.equal(isPostgreSQLDatabase('./catalog.sqlite'), false);
  const postgres = createPostgreSQLPool('postgresql://127.0.0.1/catalog', {
    max: 24,
    idleTimeoutMillis: 20_000,
    connectionTimeoutMillis: 3_000,
  });
  assert.equal(typeof postgres.pool.connect, 'function');
  assert.equal(typeof postgres.pool.query, 'function');
  assert.equal(typeof postgres.pool.queryNamed, 'function');
  await postgres.close();

  const localRuntime = createCliFileIORuntime({}, {});
  assert.equal(await localRuntime.forWarehouse({
    id: 'relative',
    location: './warehouse',
  }), localFileIO);
  assert.equal(await localRuntime.forWarehouse({
    id: 'file',
    location: 'file:///tmp/warehouse',
  }), localFileIO);
  await localRuntime.close();

  const customIO = {
    async read() { return new Uint8Array(); },
    async write() {},
    async delete() {},
  };
  const warehouseCalls = [];
  let extensionCloses = 0;
  const customRuntime = createCliFileIORuntime({}, {
    async fileIOForWarehouse(warehouse) {
      warehouseCalls.push(warehouse.id);
      return customIO;
    },
    async close() { extensionCloses += 1; },
  });
  assert.equal(await customRuntime.forWarehouse({
    id: 'one',
    location: 's3://bucket/one',
  }), customIO);
  assert.equal(await customRuntime.forWarehouse({
    id: 'two',
    location: 's3://bucket/two',
  }), customIO);
  assert.deepEqual(warehouseCalls, ['one', 'two']);
  await customRuntime.close();
  assert.equal(extensionCloses, 1);

  const sharedRuntime = createCliFileIORuntime({}, { fileIO: customIO });
  assert.equal(await sharedRuntime.forWarehouse({
    id: 'shared',
    location: 's3://bucket/shared',
  }), customIO);
  await sharedRuntime.close();

  await assert.rejects(
    createCliFileIORuntime({}, {}).forWarehouse({
      id: 'unsupported',
      location: 'ftp://server/warehouse',
    }),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  await assert.rejects(
    createCliFileIORuntime({ ICEBERG_R2_ACCOUNT_ID: 'account' }, {})
      .forWarehouse({ id: 'r2', location: 's3://bucket/warehouse' }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const cloudRuntime = createCliFileIORuntime({
    AWS_ACCESS_KEY_ID: 'access',
    AWS_SECRET_ACCESS_KEY: 'secret',
    AWS_REGION: 'us-east-1',
    ICEBERG_S3_ENDPOINT: 'http://127.0.0.1:9',
    ICEBERG_S3_PATH_STYLE: 'true',
    ICEBERG_GCS_ACCESS_TOKEN: 'token',
    ICEBERG_AZURE_SAS_TOKEN: 'sas',
  }, {});
  const s3IO = await cloudRuntime.forWarehouse({
    id: 's3',
    location: 's3://bucket/warehouse',
  });
  assert.equal(await cloudRuntime.forWarehouse({
    id: 's3a',
    location: 's3a://bucket/other',
  }), s3IO);
  assert.ok(await cloudRuntime.forWarehouse({
    id: 'gs',
    location: 'gs://bucket',
  }));
  assert.ok(await cloudRuntime.forWarehouse({
    id: 'azure',
    location: 'abfs://container@account.dfs.core.windows.net/warehouse',
  }));
  await cloudRuntime.close();

  const defaultAwsRuntime = createCliFileIORuntime({
    AWS_DEFAULT_REGION: 'eu-central-1',
    AWS_ACCESS_KEY_ID: 'access',
    AWS_SECRET_ACCESS_KEY: 'secret',
    AWS_SESSION_TOKEN: 'session',
  }, {});
  assert.ok(await defaultAwsRuntime.forWarehouse({
    id: 's3n',
    location: 's3n://bucket/warehouse',
  }));
  await defaultAwsRuntime.close();

  const ambientAwsRuntime = createCliFileIORuntime({}, {});
  assert.ok(await ambientAwsRuntime.forWarehouse({
    id: 'ambient-s3',
    location: 's3://bucket/warehouse',
  }));
  await ambientAwsRuntime.close();

  const endpointR2Runtime = createCliFileIORuntime({
    ICEBERG_R2_ENDPOINT: 'http://127.0.0.1:9',
    ICEBERG_R2_ACCESS_KEY_ID: 'access',
    ICEBERG_R2_SECRET_ACCESS_KEY: 'secret',
    AWS_SESSION_TOKEN: 'session',
  }, {});
  assert.ok(await endpointR2Runtime.forWarehouse({
    id: 'r2-endpoint',
    location: 's3://bucket/warehouse',
  }));
  await endpointR2Runtime.close();

  const accountR2Runtime = createCliFileIORuntime({
    ICEBERG_R2_ACCOUNT_ID: '12345678901234567890123456789012',
    ICEBERG_R2_ACCESS_KEY_ID: 'access',
    ICEBERG_R2_SECRET_ACCESS_KEY: 'secret',
  }, {});
  assert.ok(await accountR2Runtime.forWarehouse({
    id: 'r2-account',
    location: 's3://bucket/warehouse',
  }));
  await accountR2Runtime.close();

  const fallbackCloudRuntime = createCliFileIORuntime({}, {});
  assert.ok(await fallbackCloudRuntime.forWarehouse({
    id: 'gcs-adc',
    location: 'gs://bucket/warehouse',
  }));
  assert.ok(await fallbackCloudRuntime.forWarehouse({
    id: 'azure-identity',
    location: 'abfss://container@account.dfs.core.windows.net/warehouse',
  }));
  await fallbackCloudRuntime.close();

  const failingClose = createCliFileIORuntime({}, {
    async close() {
      throw new Error('extension cleanup failed');
    },
  });
  await assert.rejects(failingClose.close(), /extension cleanup failed/u);

  const aggregateClose = createCliFileIORuntime({}, {
    close() {
      throw new Error('extension cleanup failed');
    },
  });
  const aggregateS3 = await aggregateClose.forWarehouse({
    id: 'aggregate-s3',
    location: 's3://bucket/warehouse',
  });
  aggregateS3.destroy = async () => {
    throw new Error('storage cleanup failed');
  };
  await assert.rejects(aggregateClose.close(), AggregateError);

  const noMetrics = createCliMetricsRuntime({}, {});
  assert.equal(noMetrics.endpoint, undefined);
  await noMetrics.close();
  assert.throws(() => createCliMetricsRuntime({
    ICEBERG_METRICS_HOST: '  ',
  }, {}), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => createCliMetricsRuntime({
    ICEBERG_METRICS_PORT: '0',
  }, {}), { icebergCode: 'INVALID_ARGUMENT' });
  let providerShutdowns = 0;
  const customProvider = {
    getMeter() { return {}; },
    async shutdown() { providerShutdowns += 1; },
  };
  const customMetrics = createCliMetricsRuntime({}, {
    meterProvider: customProvider,
  });
  assert.equal(customMetrics.endpoint, undefined);
  await customMetrics.close();
  assert.equal(providerShutdowns, 1);
  const providerWithoutShutdown = createCliMetricsRuntime({}, {
    meterProvider: { getMeter() { return {}; } },
  });
  await providerWithoutShutdown.close();

  const probe = createTcpServer();
  const port = await new Promise((resolve, reject) => {
    probe.once('error', reject);
    probe.listen(0, '127.0.0.1', () => {
      const address = probe.address();
      if (!address || typeof address === 'string') {
        reject(new Error('Could not determine an available metrics port'));
        return;
      }
      probe.close((error) => error ? reject(error) : resolve(address.port));
    });
  });
  const prometheusMetrics = createCliMetricsRuntime({
    ICEBERG_METRICS_PORT: String(port),
  }, {});
  assert.equal(prometheusMetrics.endpoint,
    `http://127.0.0.1:${port}/metrics`);
  await prometheusMetrics.close();
});

test('forwards PostgreSQL pool and client queries and logs client errors', async () => {
  const prototype = Pool.prototype;
  const originalMethods = {
    query: prototype.query,
    connect: prototype.connect,
    end: prototype.end,
    on: prototype.on,
  };
  const calls = [];
  let handlePoolError;
  let stderr = '';
  const originalWrite = process.stderr.write;
  const client = Object.assign(new EventEmitter(), {
    async query(...args) {
      calls.push(['client.query', ...args]);
      return { rows: [] };
    },
    release(destroy) {
      calls.push(['client.release', destroy]);
    },
  });
  try {
    prototype.query = async function (...args) {
      calls.push(['pool.query', ...args]);
      return { rows: [] };
    };
    prototype.connect = async function () {
      calls.push(['pool.connect']);
      return client;
    };
    prototype.end = async function () {
      calls.push(['pool.end']);
    };
    prototype.on = function (event, listener) {
      if (event === 'error') {
        handlePoolError = listener;
      }
      return originalMethods.on.call(this, event, listener);
    };
    process.stderr.write = (chunk) => {
      stderr += chunk;
      return true;
    };

    const adapter = createPostgreSQLPool(
      'postgresql://127.0.0.1/catalog',
    );
    await adapter.pool.query('pool sql', [1]);
    await adapter.pool.queryNamed('pool named', 'select $1', [2]);
    await adapter.pool.queryNamed('pool unnamed', 'select 1');
    const connection = await adapter.pool.connect();
    await connection.query('client sql', [3]);
    await connection.queryNamed('client named', 'select $1', [4]);
    await connection.queryNamed('client unnamed', 'select 1');
    const disconnected = Object.assign(new Error('server restarted'), {
      code: '57P01',
    });
    client.emit('error', disconnected);
    await assert.rejects(
      connection.query('after disconnect'),
      (error) => error === disconnected,
    );
    await assert.rejects(connection.queryNamed('after disconnect', 'select 1'),
      (error) => error === disconnected);
    connection.release();
    handlePoolError(new Error('client disconnected'));
    handlePoolError(Object.assign(new Error('client reset'), {
      code: 'ECONNRESET',
    }));
    await adapter.close();

    assert.deepEqual(calls, [
      ['pool.query', 'pool sql', [1]],
      ['pool.query', {
        name: 'pool named',
        text: 'select $1',
        values: [2],
      }],
      ['pool.query', { name: 'pool unnamed', text: 'select 1' }],
      ['pool.connect'],
      ['client.query', 'client sql', [3]],
      ['client.query', {
        name: 'client named',
        text: 'select $1',
        values: [4],
      }],
      ['client.query', { name: 'client unnamed', text: 'select 1' }],
      ['client.release', true],
      ['pool.end'],
    ]);
    assert.match(stderr, /PostgreSQL pool client error\n/u);
    assert.match(stderr, /PostgreSQL pool client error \(ECONNRESET\)/u);
    assert.match(stderr, /PostgreSQL pool client error \(57P01\)/u);
  } finally {
    prototype.query = originalMethods.query;
    prototype.connect = originalMethods.connect;
    prototype.end = originalMethods.end;
    prototype.on = originalMethods.on;
    process.stderr.write = originalWrite;
  }
});

test('selects CLI credential vendors and consolidates their cleanup cases', async () => {
  const extensionVendor = async () => ['extension'];
  const extension = createCliStorageCredentialVendor({}, [], {
    loadStorageCredentials: extensionVendor,
  });
  assert.equal(extension.vendor, extensionVendor);
  assert.deepEqual(await extension.vendor({}), ['extension']);
  await extension.close();

  const disabled = createCliStorageCredentialVendor({}, [], {});
  assert.equal(disabled.vendor, undefined);
  await disabled.close();
  assert.throws(() => createCliStorageCredentialVendor({
    ICEBERG_CREDENTIAL_VENDING: 'invalid',
  }, [], {}), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => createCliStorageCredentialVendor({
    ICEBERG_CREDENTIAL_VENDING: 'true',
  }, [{ id: 's3', location: 's3://bucket/warehouse' }], {}), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => createCliStorageCredentialVendor({
    ICEBERG_CREDENTIAL_VENDING: 'true',
    ICEBERG_S3_CREDENTIAL_ROLE_ARN: 'arn:aws:iam::123456789012:role/catalog',
    ICEBERG_S3_ENDPOINT: 'http://127.0.0.1:9',
  }, [{ id: 's3', location: 's3://bucket/warehouse' }], {}), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });

  const builtIns = createCliStorageCredentialVendor({
    ICEBERG_CREDENTIAL_VENDING: 'true',
    ICEBERG_S3_CREDENTIAL_ROLE_ARN: 'arn:aws:iam::123456789012:role/catalog',
  }, [
    { id: 's3', location: 's3://bucket/warehouse' },
    { id: 'gs', location: 'gs://bucket/warehouse' },
    {
      id: 'azure',
      location: 'abfss://container@account.dfs.core.windows.net/warehouse',
    },
  ], {});
  const context = {
    metadata: { location: 's3://bucket/warehouse/table' },
    request: {
      signal: new AbortController().signal,
      headers: new Headers(),
      url: 'http://catalog/v1/tables/table',
    },
  };
  for (const location of [
    's3://bucket/warehouse/table',
    'gs://bucket/warehouse/table',
    'abfs://container@account.dfs.core.windows.net/table',
    'https://example.test/table',
  ]) {
    assert.deepEqual(await builtIns.vendor({
      ...context,
      metadata: { location },
    }), []);
  }
  await builtIns.close();
});
