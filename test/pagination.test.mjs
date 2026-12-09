import {
  createCipheriv,
  createHash,
  randomBytes,
} from 'node:crypto';
import assert from 'node:assert/strict';
import test from 'node:test';
import { compareKeyParts } from '../dist/shared/key-order.js';
import { LruMap } from '../dist/shared/lru-map.js';
import {
  createPageSnapshotCache,
  isNamespace,
  isTableIdentifier,
  paginated,
} from '../dist/catalog/rest/pagination.js';

function encryptedPageToken(value, secret) {
  const key = createHash('sha256').update(secret).digest();
  const iv = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', key, iv);
  cipher.setAAD(Buffer.from('iceberg-catalog-page-token:v1'));
  const ciphertext = Buffer.concat([
    cipher.update(JSON.stringify(value), 'utf8'),
    cipher.final(),
  ]);
  return [
    'v1',
    iv.toString('base64url'),
    cipher.getAuthTag().toString('base64url'),
    ciphertext.toString('base64url'),
  ].join('.');
}

test('does not repeat root catalog authorization on a later backend page', async () => {
  const context = 'namespaces:[]';
  const pageSnapshots = createPageSnapshotCache();
  const firstPage = await paginated(
    pageSnapshots,
    new URL('http://catalog.local/v1/namespaces?pageToken=&pageSize=1'),
    async () => {
      throw new Error('backend page loader should be used');
    },
    context,
    isNamespace,
    (namespace) => namespace,
    undefined,
    async ({ pageToken }) => {
      assert.equal(pageToken, '');
      return { values: [['first']], nextPageToken: 'backend-next' };
    },
  );
  assert.ok(firstPage.nextPageToken);
  assert.equal(firstPage.nextPageToken.includes('backend-next'), false);
  let emptyChecks = 0;
  const access = {
    async isAllowed() {
      return false;
    },
    async onEmpty() {
      emptyChecks += 1;
    },
  };
  const loadPage = async ({ pageToken }) => {
    assert.equal(pageToken, 'backend-next');
    return { values: [['hidden']], nextPageToken: null };
  };
  const result = await paginated(
    pageSnapshots,
    new URL(
      `http://catalog.local/v1/namespaces?pageToken=${firstPage.nextPageToken}`,
    ),
    async () => {
      throw new Error('backend page loader should be used');
    },
    context,
    isNamespace,
    (namespace) => namespace,
    access,
    loadPage,
  );
  assert.deepEqual(result.values, []);
  assert.equal(emptyChecks, 0);
});

test('skips hidden-only backend pages without exposing empty page counts',
  async () => {
    const pageTokens = [];
    const result = await paginated(
      createPageSnapshotCache(),
      new URL('http://catalog.local/v1/namespaces?pageToken=&pageSize=1'),
      async () => [],
      'namespaces:[]',
      isNamespace,
      (namespace) => namespace,
      {
        async isAllowed(namespace) {
          return namespace[0] === 'public';
        },
        async onEmpty() {},
      },
      async ({ pageToken }) => {
        pageTokens.push(pageToken);
        if (pageToken === '') {
          return { values: [['hidden-one']], nextPageToken: 'hidden-1' };
        }
        if (pageToken === 'hidden-1') {
          return { values: [['hidden-two']], nextPageToken: 'hidden-2' };
        }
        return { values: [['public']], nextPageToken: null };
      },
    );

    assert.deepEqual(pageTokens, ['', 'hidden-1', 'hidden-2']);
    assert.deepEqual(result.values, [['public']]);
    assert.equal(result.nextPageToken, null);
  });

test('encrypts hidden catalog names in page tokens and supports a shared key', async () => {
  const encryptionKey = 'a-stable-test-page-token-key-with-at-least-32-bytes';
  const context = 'namespaces:[]';
  const access = {
    async isAllowed(namespace) {
      return namespace[0] !== 'hidden-finance';
    },
    async onEmpty() {},
  };
  const firstPage = await paginated(
    createPageSnapshotCache(encryptionKey),
    new URL('http://catalog.local/v1/namespaces?pageToken=&pageSize=2'),
    async () => [['public'], ['hidden-finance'], ['z-last']],
    context,
    isNamespace,
    (namespace) => namespace,
    access,
  );
  assert.deepEqual(firstPage.values, [['public']]);
  assert.ok(firstPage.nextPageToken);
  assert.equal(firstPage.nextPageToken.includes('hidden-finance'), false);
  assert.equal(firstPage.nextPageToken.includes('finance'), false);

  const secondPage = await paginated(
    createPageSnapshotCache(encryptionKey),
    new URL(
      `http://catalog.local/v1/namespaces?pageToken=${firstPage.nextPageToken}`,
    ),
    async () => [['public'], ['hidden-finance'], ['z-last']],
    context,
    isNamespace,
    (namespace) => namespace,
    access,
  );
  assert.deepEqual(secondPage.values, [['z-last']]);

  await assert.rejects(
    paginated(
      createPageSnapshotCache('another-stable-page-token-key-32-bytes'),
      new URL(
        `http://catalog.local/v1/namespaces?pageToken=${
          firstPage.nextPageToken
        }`,
      ),
      async () => [['hidden-finance'], ['public']],
      context,
      isNamespace,
      (namespace) => namespace,
      access,
    ),
    { status: 400 },
  );
});

test('consolidates page token and backend page validation cases', async () => {
  const values = [['a'], ['b']];
  const cache = createPageSnapshotCache();
  const context = 'namespaces:[]';
  const keyOf = (namespace) => namespace;
  const invoke = (query, options = {}) => paginated(
    options.cache ?? cache,
    new URL(`http://catalog.local/v1/namespaces${query}`),
    async () => {
      options.onLoad?.();
      return options.values ?? values;
    },
    options.context ?? context,
    isNamespace,
    keyOf,
    options.access,
    options.loadPage,
    options.limits,
  );

  assert.throws(() => createPageSnapshotCache('short'), { name: 'TypeError' });
  for (const query of [
    '?pageSize=0',
    '?page-size=1.5',
    '?pageSize=9007199254740992',
    '?pageToken=malformed',
  ]) {
    await assert.rejects(invoke(query), { status: 400 });
  }

  const secret = 'a-stable-test-page-token-key-with-at-least-32-bytes';
  const signedCache = createPageSnapshotCache(secret);
  for (const cursor of [
    { context, key: 42 },
    { context, key: ['a'], snapshotId: 42 },
    { context, key: ['a'], backendPageToken: 'cursor' },
  ]) {
    const token = encryptedPageToken(cursor, secret);
    await assert.rejects(
      invoke(`?pageToken=${encodeURIComponent(token)}`, {
        cache: signedCache,
      }),
      { status: 400 },
    );
  }
  await assert.rejects(
    invoke('?pageToken=v1.eA.YQ.YQ', { cache: signedCache }),
    { status: 400 },
  );

  const first = await invoke('?page-token=&page-size=1');
  assert.deepEqual(first.values, [['a']]);
  const second = await invoke(
    `?page-token=${encodeURIComponent(first.nextPageToken)}&page-size=1`,
  );
  assert.deepEqual(second.values, [['b']]);
  await assert.rejects(
    invoke(
      `?pageToken=${encodeURIComponent(first.nextPageToken)}`,
      { context: 'other-namespaces:[]' },
    ),
    { status: 400 },
  );

  for (const invalidate of [
    (snapshot) => { snapshot.expiresAt = 0; },
    (snapshot) => { snapshot.context = 'stale-context'; },
    (snapshot) => { snapshot.values = [42]; },
  ]) {
    const snapshotCache = createPageSnapshotCache();
    let loads = 0;
    const firstPage = await invoke('?pageToken=&pageSize=1', {
      cache: snapshotCache,
      onLoad: () => { loads += 1; },
    });
    const snapshotId = snapshotCache.keys().next().value;
    assert.ok(snapshotId);
    const snapshot = snapshotCache.get(snapshotId);
    assert.ok(snapshot);
    invalidate(snapshot);

    const resumedPage = await invoke(
      `?pageToken=${encodeURIComponent(firstPage.nextPageToken)}`,
      {
        cache: snapshotCache,
        onLoad: () => { loads += 1; },
      },
    );
    assert.deepEqual(resumedPage.values, [['b']]);
    assert.equal(loads, 2);
  }

  const bounded = await invoke('?pageToken=&pageSize=10', {
    cache: createPageSnapshotCache(),
    limits: { maxPageSize: 1 },
  });
  assert.deepEqual(bounded.values, [['a']]);

  const ordered = await invoke('?pageToken=&pageSize=1', {
    cache: createPageSnapshotCache(),
    values: [['b'], ['a']],
  });
  assert.deepEqual(ordered.values, [['a']]);

  const noTokenPageSize = await invoke('?pageSize=1', {
    cache: createPageSnapshotCache(),
  });
  assert.deepEqual(noTokenPageSize.values, values);
  assert.equal(noTokenPageSize.nextPageToken, null);

  const tableIdentifiers = [
    { namespace: ['analytics'], name: 'events' },
    { namespace: ['finance'], name: 'payroll' },
  ];
  const tablePage = await paginated(
    createPageSnapshotCache(),
    new URL(
      'http://catalog.local/v1/namespaces/analytics/tables' +
        '?pageToken=&pageSize=1',
    ),
    async () => tableIdentifiers,
    'tables:analytics',
    isTableIdentifier,
    (identifier) => [...identifier.namespace, identifier.name],
  );
  assert.deepEqual(tablePage.values, [tableIdentifiers[0]]);

  const uncachedSnapshots = new LruMap(0);
  const uncachedFirstPage = await paginated(
    uncachedSnapshots,
    new URL('http://catalog.local/v1/namespaces?pageToken=&pageSize=1'),
    async () => values,
    context,
    isNamespace,
    keyOf,
  );
  const uncachedSecondPage = await paginated(
    uncachedSnapshots,
    new URL(
      `http://catalog.local/v1/namespaces?pageToken=${
        uncachedFirstPage.nextPageToken
      }`,
    ),
    async () => values,
    context,
    isNamespace,
    keyOf,
  );
  assert.deepEqual(uncachedSecondPage.values, [['b']]);

  let emptyChecks = 0;
  const deniedAccess = {
    async isAllowed() {
      return false;
    },
    async onEmpty() {
      emptyChecks += 1;
    },
  };
  const hiddenOnly = await invoke('?pageToken=&pageSize=1', {
    cache: createPageSnapshotCache(),
    values: [['hidden']],
    access: deniedAccess,
  });
  assert.deepEqual(hiddenOnly.values, []);
  assert.equal(hiddenOnly.nextPageToken, null);
  assert.equal(emptyChecks, 1);

  const backendCache = createPageSnapshotCache();
  const backendFirst = await invoke('?pageToken=&pageSize=1', {
    cache: backendCache,
    context: 'backend-namespaces:[]',
    loadPage: async () => ({
      values: [['a']],
      nextPageToken: 'backend-cursor',
    }),
  });
  await assert.rejects(
    invoke(
      `?pageToken=${encodeURIComponent(backendFirst.nextPageToken)}`,
      { cache: backendCache, context: 'backend-namespaces:[]' },
    ),
    { status: 400 },
  );
  await assert.rejects(
    invoke('?pageToken=&pageSize=1', {
      cache: createPageSnapshotCache(),
      loadPage: async () => ({ values: [1], nextPageToken: null }),
    }),
    { status: 500 },
  );
  const emptyBackendPage = await invoke('?pageToken=&pageSize=1', {
    cache: createPageSnapshotCache(),
    access: deniedAccess,
    loadPage: async () => ({ values: [], nextPageToken: null }),
  });
  assert.deepEqual(emptyBackendPage.values, []);
  assert.equal(emptyBackendPage.nextPageToken, null);
  assert.equal(emptyChecks, 2);
});

test('orders tuple prefixes before longer tuples with empty parts', () => {
  assert.equal(compareKeyParts([], []), 0);
  assert.equal(compareKeyParts(['a'], ['b']), -1);
  assert.equal(compareKeyParts(['b'], ['a']), 1);
  assert.equal(compareKeyParts(['a'], ['a', '']), -1);
  assert.equal(compareKeyParts(['a', ''], ['a']), 1);
  assert.equal(compareKeyParts(['a', 'b'], ['a', 'b']), 0);

  const sparseLeft = ['a', undefined, 'z'];
  const sparseRight = ['a', 'b', 'z'];
  assert.equal(compareKeyParts(sparseLeft, sparseRight), -1);
  assert.equal(compareKeyParts(sparseRight, ['a', undefined, 'z']), 1);
});
