// Shared helpers for the opt-in JVM-migration workflows (cases 121-150).
//
// These workflows replay a data engineer's first weeks on the TypeScript
// stack after years of Spark, Iceberg Java, Polaris, Lakekeeper, Kafka
// Connect, and Flink. They reuse the pipeline harness: a real SQLite-backed
// catalog server on a loopback port, the `iceberg-typescript` REST client,
// server-side and in-process `iceberg-sql`, and the real `lakehouse-kafka`
// Iceberg sink.
//
// The same overrides apply: ICEBERG_CATALOG_DIST, LAKEHOUSE_KAFKA_TS_DIST,
// and DELTA_LAKE_TS_DIST select other builds.
import assert from 'node:assert/strict';
import { access, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  createSQLiteCatalogServer,
  createSQLiteMultiWarehouseServer,
  startLakehouse,
} from '../scenarios-pipelines/pipeline.mjs';

export * from '../scenarios-pipelines/pipeline.mjs';

// The sink repository is being renamed from lakehouse-kafka-ts to
// lakehouse-kafka; accept either checkout until the move is done.
async function kafkaRepositoryRoot() {
  for (const name of ['lakehouse-kafka', 'lakehouse-kafka-ts']) {
    const root = new URL(`../../../${name}/`, import.meta.url);
    try {
      await access(fileURLToPath(new URL('test/support/fake-kafka.mjs',
        root)));
      return root;
    } catch {
      // Try the next name.
    }
  }
  throw new Error('No lakehouse-kafka checkout next to iceberg-catalog');
}

export const {
  DeterministicTopic,
  FakeKafkaJsConsumer,
} = await import(new URL('test/support/fake-kafka.mjs',
  await kafkaRepositoryRoot()).href);

/** Iceberg keeps snapshots younger than five days unless told otherwise. */
export const farFuture = "TIMESTAMP '2999-01-01 00:00:00'";

/** The metadata pointer of a table, which every failed change must keep. */
export async function pointer(catalog, id) {
  return (await catalog.loadTableMetadata(id)).metadataLocation;
}

export async function metadataOf(catalog, id) {
  return (await catalog.loadTableMetadata(id)).metadata;
}

export async function head(catalog, id) {
  return (await metadataOf(catalog, id))['current-snapshot-id'];
}

/**
 * Asserts that each statement fails with the given HTTP status and SQL error
 * code and that none of them moves the table's metadata pointer.
 */
export async function rejectsWithoutSideEffects(
  lake, catalog, id, statements, expected, options = {},
) {
  const before = await pointer(catalog, id);
  for (const statement of statements) {
    const { status, error } = await lake.sqlFailure(statement, {
      mode: 'execute', ...options,
    });
    assert.equal(status, expected.status, `${statement}: ${error?.message}`);
    assert.equal(error.sqlCode, expected.code, statement);
    if (expected.message) {
      assert.match(error.message, expected.message, statement);
    }
  }
  assert.equal(await pointer(catalog, id), before,
    'a rejected statement changed the table');
}

/** Iceberg partition fields as `[name, transform]` pairs. */
export function specFields(metadata, specId = metadata['default-spec-id']) {
  const spec = metadata['partition-specs']
    .find((candidate) => candidate['spec-id'] === specId);
  return spec.fields.map(({ name, transform }) => [name, transform]);
}

export async function exists(location) {
  try {
    await access(location.startsWith('file:')
      ? fileURLToPath(location)
      : location);
    return true;
  } catch {
    return false;
  }
}

/** Every file below a table location, as plain paths. */
export async function filesUnder(location) {
  const root = fileURLToPath(location);
  const entries = await readdir(root, { recursive: true, withFileTypes: true });
  return entries.filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath ?? entry.path, entry.name))
    .sort();
}

/** Sink failure codes, including the per-sink errors of a fan-out failure. */
export function sinkErrors(error) {
  return [...(error?.statuses?.values?.() ?? [])]
    .map((status) => status.error?.code ?? status.error?.message);
}

/** A two-warehouse server, as a Polaris or Lakekeeper user would run one. */
export function startTwoWarehouses(t) {
  return startLakehouse(t, (directory) => ({
    createServer: createSQLiteMultiWarehouseServer,
    defaultWarehouse: 'analytics',
    warehouses: {
      analytics: { warehouse: join(directory, 'analytics') },
      finance: { warehouse: join(directory, 'finance') },
    },
    authorizationManagement: { authorize: async () => true },
  }));
}

/**
 * A catalog that can restart in place on the same database and port, like
 * the pipeline harness's, but with extra server options (for example a
 * page-token key shared across restarts).
 */
export async function startRestartable(t, extra = {}) {
  let current;
  let port;
  let saved;
  const wrapper = {
    async listen(requestedPort, host) {
      const address = await current.listen(port ?? requestedPort, host);
      port = address.port;
      return address;
    },
    async close() {
      if (current) {
        const closing = current;
        current = undefined;
        await closing.close();
      }
    },
    async restart(overrides = {}) {
      await wrapper.close();
      saved = { ...saved, ...overrides };
      current = await createSQLiteCatalogServer(saved);
      await current.listen(port, '127.0.0.1');
    },
  };
  const lake = await startLakehouse(t, {
    ...extra,
    createServer: async (options) => {
      saved = options;
      current = await createSQLiteCatalogServer(options);
      return wrapper;
    },
  });
  return { lake, restart: wrapper.restart };
}
