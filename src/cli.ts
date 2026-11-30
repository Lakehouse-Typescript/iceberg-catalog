#!/usr/bin/env node
import { bearerToken } from './auth.js';
import { createSQLiteCatalogServer } from './backends.js';

const environment = process.env;
const token = environment.ICEBERG_BEARER_TOKEN;
const prefix = environment.ICEBERG_CATALOG_PREFIX;
const host = environment.ICEBERG_HOST ?? '127.0.0.1';
const database = environment.ICEBERG_DATABASE ?? './catalog.sqlite';
const warehouse = environment.ICEBERG_WAREHOUSE ?? './warehouse';
if (!host.trim()) {
  throw new Error('ICEBERG_HOST must be a non-empty host name');
}
if (!database.trim() || !warehouse.trim()) {
  throw new Error('ICEBERG_DATABASE and ICEBERG_WAREHOUSE must be non-empty');
}

function integerSetting(
  name: string,
  fallback: number | undefined,
  minimum: number,
  maximum: number,
): number | undefined {
  const raw = environment[name];
  if (raw === undefined) {
    return fallback;
  }
  if (!/^\d+$/u.test(raw)) {
    throw new Error(`${name} must be an integer from ${minimum} to ${maximum}`);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${name} must be an integer from ${minimum} to ${maximum}`);
  }
  return value;
}

if (!token) {
  throw new Error('ICEBERG_BEARER_TOKEN must be set before starting the catalog');
}
const port = integerSetting('ICEBERG_PORT', 8181, 0, 65535)!;
const maxRequestBytes = integerSetting(
  'ICEBERG_MAX_REQUEST_BYTES',
  undefined,
  1,
  1_073_741_824,
);
const sqlMaxRequestBytes = integerSetting(
  'ICEBERG_SQL_MAX_REQUEST_BYTES',
  undefined,
  1,
  1_073_741_824,
);
const sqlTimeoutMs = integerSetting(
  'ICEBERG_SQL_TIMEOUT_MS',
  30_000,
  1,
  2_147_483_647,
)!;
const sqlMaxConcurrentRequests = integerSetting(
  'ICEBERG_SQL_MAX_CONCURRENT_REQUESTS',
  8,
  1,
  1024,
)!;
if (prefix !== undefined && (!prefix || /[/?#]/u.test(prefix))) {
  throw new Error('ICEBERG_CATALOG_PREFIX must be a single URL path segment');
}
for (const key of ['ICEBERG_SQL_ENABLED', 'ICEBERG_SQL_WRITES']) {
  const value = environment[key];
  if (value !== undefined && value !== 'true' && value !== 'false') {
    throw new Error(`${key} must be true or false`);
  }
}
const server = await createSQLiteCatalogServer({
  database,
  warehouse,
  ...(maxRequestBytes !== undefined && { maxRequestBytes }),
  ...(environment.ICEBERG_ALLOWED_HOSTS !== undefined && {
    allowedHosts: environment.ICEBERG_ALLOWED_HOSTS.split(',')
      .map((host) => host.trim())
      .filter(Boolean),
  }),
  sql: {
    enabled: environment.ICEBERG_SQL_ENABLED !== 'false',
    writeEnabled: environment.ICEBERG_SQL_WRITES === 'true',
    timeoutMs: sqlTimeoutMs,
    maxConcurrentRequests: sqlMaxConcurrentRequests,
    ...(sqlMaxRequestBytes !== undefined && {
      maxRequestBytes: sqlMaxRequestBytes,
    }),
  },
  authenticate: bearerToken(token),
  ...(prefix && { prefix }),
});

let address: Awaited<ReturnType<typeof server.listen>>;
try {
  address = await server.listen(port, host);
} catch (error) {
  await server.close();
  throw error;
}
process.stdout.write(
  `Iceberg catalog listening on ${address.address}:${address.port}\n`,
);

let closing = false;
const close = async () => {
  if (closing) {
    return;
  }
  closing = true;
  process.off('SIGINT', close);
  process.off('SIGTERM', close);
  try {
    await server.close();
  } catch (error) {
    const message = error instanceof Error ? error.message : 'Unknown error';
    process.stderr.write(`Failed to close catalog: ${message}\n`);
    process.exitCode = 1;
  }
};
process.once('SIGINT', close);
process.once('SIGTERM', close);
