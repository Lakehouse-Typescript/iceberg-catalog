import assert from 'node:assert/strict';
import test from 'node:test';
import { IcebergError } from 'iceberg-typescript';
import { createMetadata, stringifyIcebergJson } from
  'iceberg-typescript/metadata';
import { functionRouteContext } from './server/support.mjs';
import { HttpError } from '../dist/shared/http-utils.js';
import {
  namespaceRegisterRoute,
} from '../dist/catalog/rest/namespace-registration.js';

const metadataLocation =
  'file:///warehouse/analytics/events/metadata/v1.metadata.json';
const metadata = createMetadata(
  'file:///warehouse/analytics/events',
  { type: 'struct', 'schema-id': 0, fields: [] },
  { formatVersion: 2 },
);
const metadataBytes = Buffer.from(stringifyIcebergJson(metadata));

function registrationContext({
  body = { name: 'events', 'metadata-location': metadataLocation },
  catalog: catalogOverrides = {},
  fileIO,
  method = 'POST',
  serverOptions = {},
  onError = () => {},
} = {}) {
  const catalog = {
    name: 'test-catalog',
    warehouse: '/warehouse',
    async listTableLocations() {
      return [];
    },
    async listNamespaces() {
      return [];
    },
    async listDeletedTabularsPage() {
      return { values: [], nextPageToken: null };
    },
    async softDeleteTabular() {},
    async loadNamespace() {
      return {};
    },
    async registerTable(_id, location, options) {
      await options.validate(metadata, location);
      return { metadata, metadataLocation: location };
    },
    ...catalogOverrides,
  };
  const route = functionRouteContext(
    catalog,
    ['namespaces', 'analytics', 'register'],
    {
      method,
      url: 'http://catalog/v1/namespaces/analytics/register',
      body,
    },
  );
  const responseHeaders = new Map();
  route.context.response.setHeader = (name, value) => {
    responseHeaders.set(name.toLowerCase(), value);
  };
  route.context.response.getHeader = (name) =>
    responseHeaders.get(name.toLowerCase());
  route.context.options.fileIO = fileIO ?? {
    async readBounded() {
      return metadataBytes;
    },
  };
  Object.assign(route.context.options, serverOptions);
  route.context.validateTable = async () => {};
  route.context.onError = onError;
  return route.context;
}

function hasStatus(status) {
  return (error) => error instanceof HttpError && error.status === status;
}

test('rejects non-boolean overwrite and preflight namespace overlaps', async () => {
  await assert.rejects(
    namespaceRegisterRoute(registrationContext({
      body: {
        name: 'events',
        overwrite: 'yes',
        'metadata-location': metadataLocation,
      },
    }), ['analytics']),
    hasStatus(400),
  );

  const overlappingNamespace = registrationContext({
    catalog: {
      async listNamespaceLocations() {
        return [{
          namespace: ['other'],
          location: 'file:///warehouse/analytics',
        }];
      },
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(overlappingNamespace, ['analytics']),
    (error) => error instanceof HttpError &&
      error.message === 'Namespace locations cannot overlap',
  );

  const wrongMethod = registrationContext({ method: 'GET' });
  assert.equal(await namespaceRegisterRoute(wrongMethod, ['analytics']),
    undefined);

  const missingNamespace = registrationContext({
    catalog: {
      async loadNamespace() {
        throw new IcebergError('CATALOG_NOT_FOUND', 'namespace disappeared');
      },
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(missingNamespace, ['analytics']),
    (error) => error instanceof HttpError && error.status === 404,
  );
});

test('reads registration metadata only from bounded byte sources', async () => {
  const cases = [
    {
      name: 'missing metadata',
      size: undefined,
      status: 404,
    },
    {
      name: 'invalid metadata size',
      size: 10,
      status: 503,
    },
    {
      name: 'negative metadata size',
      size: -1n,
      status: 503,
    },
    {
      name: 'oversized metadata size',
      size: 64n * 1024n * 1024n + 1n,
      status: 413,
    },
    {
      name: 'truncated range response',
      size: 1n,
      readRange: async () => Buffer.from('too long'),
      status: 503,
    },
    {
      name: 'non-byte range response',
      size: 1n,
      readRange: async () => ({ byteLength: 1 }),
      status: 503,
    },
  ];
  for (const scenario of cases) {
    const fileIO = {
      async size() {
        return scenario.size;
      },
      async readRange() {
        return await scenario.readRange?.() ?? metadataBytes;
      },
    };
    await assert.rejects(
      namespaceRegisterRoute(registrationContext({ fileIO }), ['analytics']),
      hasStatus(scenario.status),
      scenario.name,
    );
  }

  const invalidBytes = registrationContext({
    fileIO: { async readBounded() { return {}; } },
  });
  await assert.rejects(
    namespaceRegisterRoute(invalidBytes, ['analytics']),
    hasStatus(503),
  );

  const unbounded = registrationContext({ fileIO: {} });
  await assert.rejects(
    namespaceRegisterRoute(unbounded, ['analytics']),
    hasStatus(503),
  );

  class OversizedBytes extends Uint8Array {
    get byteLength() {
      return 64 * 1024 * 1024 + 1;
    }
  }
  const oversizedBytes = registrationContext({
    fileIO: { async readBounded() { return new OversizedBytes(1); } },
  });
  await assert.rejects(
    namespaceRegisterRoute(oversizedBytes, ['analytics']),
    hasStatus(413),
  );

  const limitedBytes = registrationContext({
    fileIO: {
      async readBounded() {
        throw new IcebergError('DATA_SIZE_LIMIT', 'metadata is too large');
      },
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(limitedBytes, ['analytics']),
    hasStatus(413),
  );

  const rangeReadCount = { value: 0 };
  const boundedByRange = registrationContext({
    fileIO: {
      async size() {
        return BigInt(metadataBytes.byteLength);
      },
      async readRange() {
        rangeReadCount.value += 1;
        return metadataBytes;
      },
    },
  });
  await namespaceRegisterRoute(boundedByRange, ['analytics']);
  assert.equal(rangeReadCount.value, 1);
});

test('reports failures while releasing an existing registration reservation', async () => {
  const releaseFailure = new Error('reservation release failed');
  const reported = [];
  const context = registrationContext({
    catalog: {
      async loadStagedTableMetadata() {
        return metadata;
      },
      async releaseTableLocationReservation() {
        throw releaseFailure;
      },
    },
    onError(error) {
      reported.push(error);
    },
  });
  await namespaceRegisterRoute(context, ['analytics']);
  assert.equal(context.response.status, 200);
  assert.deepEqual(reported, [releaseFailure]);
});

test('requires deletion history and maps response failures after registration', async () => {
  const noHistory = registrationContext({
    catalog: {
      softDeleteTabular: undefined,
      listDeletedTabularsPage: undefined,
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(noHistory, ['analytics']),
    (error) => error instanceof HttpError && error.status === 501,
  );

  const failedResponse = registrationContext({
    serverOptions: {
      async loadTableEnrichment() {
        throw new Error('response enrichment failed');
      },
    },
  });
  await assert.rejects(
    namespaceRegisterRoute(failedResponse, ['analytics']),
    (error) => error instanceof HttpError &&
      error.errorType === 'CommitStateUnknownException',
  );
});
