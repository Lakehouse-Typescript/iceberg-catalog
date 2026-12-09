import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from 'iceberg-typescript/metadata';
import {
  functionRouteContext,
} from './server/support.mjs';
import {
  commitStateUnknownError,
  committedTableResponseWithoutCredentials,
  internalIdempotencyCredentialHeader,
  requestedVendedCredentials,
  sendTableResponseWithStorageCredentials,
  tableResponseWithStorageCredentials,
} from '../dist/catalog/rest/storage-vending.js';

const identifier = { namespace: ['analytics'], name: 'events' };
const metadata = createMetadata(
  'file:///warehouse/analytics/events',
  { type: 'struct', 'schema-id': 0, fields: [] },
  { formatVersion: 2 },
);
const metadataLocation =
  'file:///warehouse/analytics/events/metadata/v1.metadata.json';

function contextFor(restrictions, onError = () => {}) {
  const route = functionRouteContext({}, [
    'namespaces',
    'analytics',
    'tables',
    'events',
  ], {
    method: 'GET',
    url: 'http://catalog/v1/namespaces/analytics/tables/events',
    headers: { 'x-iceberg-access-delegation': 'vended-credentials' },
  });
  const responseHeaders = new Map();
  route.context.response.setHeader = (name, value) => {
    responseHeaders.set(name.toLowerCase(), value);
  };
  route.context.response.getHeader = (name) =>
    responseHeaders.get(name.toLowerCase());
  route.context.options.prefix = '/catalog';
  route.context.options.loadTableEnrichment = async () => ({
    readRestrictions: restrictions,
  });
  route.context.options.loadStorageCredentials = async () => [];
  route.context.onError = onError;
  return route.context;
}

test('vends credentials only when read restrictions allow it', async () => {
  const seenErrors = [];
  let credentialRequests = 0;
  const unrestricted = contextFor(undefined, (error) => {
    seenErrors.push(error);
  });
  unrestricted.options.loadStorageCredentials = async () => {
    credentialRequests += 1;
    return [];
  };
  const unrestrictedResponse = await tableResponseWithStorageCredentials(
    unrestricted,
    identifier,
    metadata,
    metadataLocation,
  );
  assert.equal(unrestrictedResponse.hasVendedCredentials, false);
  assert.equal(credentialRequests, 1);
  assert.equal(seenErrors.length, 1);
  assert.equal(unrestricted.response.getHeader('cache-control'), undefined);

  for (const restrictions of [
    ['restricted'],
    { other: true },
    { 'required-column-projections': ['secret'] },
    { 'required-row-filter': false },
  ]) {
    const restricted = contextFor(restrictions);
    let restrictedVendorCalls = 0;
    restricted.options.loadStorageCredentials = async () => {
      restrictedVendorCalls += 1;
      return [];
    };
    const response = await tableResponseWithStorageCredentials(
      restricted,
      identifier,
      metadata,
      metadataLocation,
    );
    assert.equal(response.hasVendedCredentials, false);
    assert.equal(restrictedVendorCalls, 0);
  }
});

test('accepts empty and always-true restriction forms', async () => {
  for (const restrictions of [
    {},
    { 'required-column-projections': [] },
    { 'required-row-filter': null },
    { 'required-row-filter': true },
    { 'required-row-filter': { type: 'true' } },
  ]) {
    const context = contextFor(restrictions);
    const response = await tableResponseWithStorageCredentials(
      context,
      identifier,
      metadata,
      metadataLocation,
    );
    assert.equal(response.hasVendedCredentials, false);
  }
});

test('does not let credential logging failures mask a saved response', async () => {
  const context = contextFor(undefined, () => {
    throw new Error('logger failed');
  });
  const response = await tableResponseWithStorageCredentials(
    context,
    identifier,
    metadata,
    metadataLocation,
  );
  assert.equal(response.hasVendedCredentials, false);
  assert.equal(response.body.metadata.location, metadata.location);
});

test('builds committed responses and marks idempotent credential responses', async () => {
  const context = contextFor(undefined);
  const committed = committedTableResponseWithoutCredentials(
    context,
    metadata,
  );
  assert.equal(committed.hasVendedCredentials, false);
  assert.equal(committed.etag, undefined);
  assert.equal(committed.body.metadata.location, metadata.location);
  const committedWithLocation = committedTableResponseWithoutCredentials(
    context,
    metadata,
    metadataLocation,
  );
  assert.ok(committedWithLocation.etag);
  assert.equal(context.response.getHeader('etag'), committedWithLocation.etag);
  assert.equal(commitStateUnknownError().status, 500);

  context.idempotency = {};
  context.idempotencyRequest = { key: 'key' };
  context.options.loadStorageCredentials = async () => {
    throw new Error('idempotent response should not call vendor');
  };
  const response = await tableResponseWithStorageCredentials(
    context,
    identifier,
    metadata,
    metadataLocation,
  );
  assert.equal(response.hasVendedCredentials, true);
  assert.equal(context.response.getHeader('cache-control'), 'no-store');
  const marker = context.response.getHeader(
    internalIdempotencyCredentialHeader,
  );
  assert.deepEqual(JSON.parse(Buffer.from(marker, 'base64url').toString()), {
    identifier,
    access: 'read-only',
  });
});

test('sends table responses and only requests credentials when delegated', async () => {
  const context = contextFor(undefined);
  context.options.signStorageRequest = true;
  const loadCalls = [];
  context.options.loadStorageCredentials = async ({ request, access }) => {
    loadCalls.push([request.url, access]);
    return [{
      prefix: 's3://bucket/analytics',
      config: { 's3.session-token': 'temporary' },
    }];
  };
  assert.equal(requestedVendedCredentials(context), true);
  await sendTableResponseWithStorageCredentials(
    context,
    identifier,
    metadata,
    metadataLocation,
  );
  assert.equal(context.response.status, 200);
  assert.equal(
    JSON.parse(context.response.body).config['s3.remote-signing-enabled'],
    'true',
  );
  assert.equal(loadCalls.length, 1);
  assert.equal(loadCalls[0][1], 'read-write');
  assert.equal(requestedVendedCredentials(context), true);

  context.request.headers['x-iceberg-access-delegation'] = 'none';
  assert.equal(requestedVendedCredentials(context), false);
  const unrequested = await tableResponseWithStorageCredentials(
    context,
    identifier,
    metadata,
    metadataLocation,
  );
  assert.equal(unrequested.hasVendedCredentials, false);
  assert.equal(loadCalls.length, 1);
});
