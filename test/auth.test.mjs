import assert from 'node:assert/strict';
import {
  constants,
  generateKeyPairSync,
  sign,
} from 'node:crypto';
import { createServer } from 'node:http';
import test from 'node:test';
import {
  bearerToken,
  createOidcJwtAuthenticator,
} from '../dist/catalog/auth.js';
import {
  createOidcJwtVerifier,
  isSupportedOidcJwtAlgorithm,
} from '../dist/catalog/oidc-jwt-crypto.js';
import { HttpError } from '../dist/shared/http-utils.js';
import {
  delegatedAuthorization,
  delegatedCatalogAction,
  enrichTableLocation,
  validatedRestCatalog,
} from '../dist/catalog/server/delegated-rest.js';

function signedJwt(payload, protectedHeader, privateKey) {
  const encodedHeader = Buffer.from(JSON.stringify(protectedHeader))
    .toString('base64url');
  const encodedPayload = Buffer.from(JSON.stringify(payload))
    .toString('base64url');
  const signingInput = encodedHeader + '.' + encodedPayload;
  const signature = sign(
    'RSA-SHA256',
    Buffer.from(signingInput),
    privateKey,
  ).toString('base64url');
  return signingInput + '.' + signature;
}

function encodedJwtSegment(value) {
  return Buffer.from(JSON.stringify(value)).toString('base64url');
}

function signedOidcJwt(algorithm, payload, protectedHeader, privateKey) {
  const encodedHeader = encodedJwtSegment({
    alg: algorithm,
    ...protectedHeader,
  });
  const encodedPayload = typeof payload === 'string'
    ? Buffer.from(payload).toString('base64url')
    : encodedJwtSegment(payload);
  const signingInput = encodedHeader + '.' + encodedPayload;
  const hash = algorithm.startsWith('Ed')
    ? null
    : `sha${algorithm.slice(-3)}`;
  let key = privateKey;
  if (algorithm.startsWith('PS')) {
    key = {
      key: privateKey,
      padding: constants.RSA_PKCS1_PSS_PADDING,
      saltLength: constants.RSA_PSS_SALTLEN_DIGEST,
    };
  } else if (algorithm.startsWith('ES')) {
    key = { key: privateKey, dsaEncoding: 'ieee-p1363' };
  }
  const signature = sign(hash, Buffer.from(signingInput), key)
    .toString('base64url');
  return signingInput + '.' + signature;
}

function publicJwk(keyPair, algorithm, kid) {
  return {
    ...keyPair.publicKey.export({ format: 'jwk' }),
    alg: algorithm,
    kid,
    use: 'sig',
    key_ops: ['verify'],
  };
}

function validOidcClaims(issuer, nowSeconds = Math.floor(Date.now() / 1000)) {
  return {
    iss: issuer,
    aud: 'iceberg',
    sub: 'reader',
    exp: nowSeconds + 60,
  };
}

test('supports fully specified EdDSA JOSE algorithm names', async () => {
  const definitions = [
    {
      algorithm: 'Ed25519',
      kid: 'ed25519',
      pair: generateKeyPairSync('ed25519'),
    },
    {
      algorithm: 'Ed448',
      kid: 'ed448',
      pair: generateKeyPairSync('ed448'),
    },
  ];
  const jwks = {
    keys: definitions.map(({ algorithm, kid, pair }) =>
      publicJwk(pair, algorithm, kid)
    ),
  };
  const issuer = 'https://issuer.example';
  await withMockedFetch(async (input) => {
    const pathname = new URL(input).pathname;
    const body = pathname === '/.well-known/openid-configuration'
      ? { issuer, jwks_uri: issuer + '/jwks' }
      : jwks;
    return new Response(JSON.stringify(body), {
      status: 200,
      headers: { 'content-type': 'application/json' },
    });
  }, async () => {
    const verifier = createOidcJwtVerifier(
      new URL(issuer + '/jwks'),
      {
        issuer,
        audience: 'iceberg',
        algorithms: definitions.map(({ algorithm }) => algorithm),
        clockToleranceSeconds: 0,
        jwksTimeoutMs: 1000,
      },
    );
    for (const { algorithm, kid, pair } of definitions) {
      assert.equal(isSupportedOidcJwtAlgorithm(algorithm), true);
      const token = signedOidcJwt(
        algorithm,
        validOidcClaims(issuer),
        { kid },
        pair.privateKey,
      );
      const verified = await verifier(token);
      assert.equal(verified?.payload.sub, 'reader');
    }

    const authenticate = await createOidcJwtAuthenticator({
      issuer,
      audience: 'iceberg',
    });
    for (const { algorithm, kid, pair } of definitions) {
      const token = signedOidcJwt(
        algorithm,
        validOidcClaims(issuer),
        { kid, typ: 'at+jwt' },
        pair.privateKey,
      );
      const identity = await authenticate({
        headers: { authorization: 'Bearer ' + token },
      });
      assert.equal(identity?.subject, issuer + '#reader');
    }

    const encodedHeader = encodedJwtSegment({ alg: 'Ed448', kid: 'ed448' });
    const encodedPayload = encodedJwtSegment(validOidcClaims(issuer));
    const shortEd448Signature = `${encodedHeader}.${encodedPayload}.` +
      Buffer.from([1, 2, 3]).toString('base64url');
    assert.equal(await verifier(shortEd448Signature), undefined);
  });
});

async function withMockedFetch(handler, action) {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = handler;
  try {
    return await action();
  } finally {
    globalThis.fetch = originalFetch;
  }
}

test('matches only the configured bearer token', () => {
  assert.throws(() => bearerToken(''), /cannot be empty/u);
  assert.throws(() => bearerToken('too-short'), /32 bytes/u);
  const authenticate = bearerToken(
    'catalog-secret-0123456789abcdef0123456789abcdef',
  );

  for (const authorization of [
    undefined,
    'Basic catalog-secret',
    'Bearer',
    'Bearer wrong-secret',
  ]) {
    assert.equal(
      authenticate({ headers: { authorization } }),
      undefined,
    );
  }
  assert.deepEqual(
    authenticate({
      headers: {
        authorization:
          'Bearer catalog-secret-0123456789abcdef0123456789abcdef',
      },
    }),
    { subject: 'bearer-token' },
  );
});

test('maps only known delegated REST actions to catalog permissions', () => {
  assert.equal(delegatedCatalogAction('table.data.read'), 'read');
  assert.equal(delegatedCatalogAction('table.scan.fetch'), 'read');
  assert.equal(delegatedCatalogAction('table.data.write'), 'write');
  assert.equal(delegatedCatalogAction('table.scan.cancel'), 'write');
  assert.equal(delegatedCatalogAction('table.unrecognized'), undefined);
});

test('validates and adapts delegated REST catalog methods', async () => {
  for (const catalog of [undefined, null, [], { listNamespaces() {} }]) {
    assert.throws(
      () => validatedRestCatalog(catalog, async () => {}),
      { icebergCode: 'UNSUPPORTED_FEATURE' },
    );
  }

  const calls = [];
  const namespace = ['analytics'];
  let loadError;
  let validationError;
  const catalog = {
    name: 'delegated-test',
    listNamespaces(parent, options) {
      calls.push(['listNamespaces', this === catalog, parent, options]);
      return [namespace];
    },
    dropTable(identifier, purge) {
      calls.push(['dropTable', this === catalog, identifier, purge]);
      return true;
    },
    loadTable(identifier, options) {
      calls.push(['loadTable', identifier, options]);
      if (loadError) {
        throw loadError;
      }
      return { metadata: { location: 'file:///warehouse/events' } };
    },
    listTables() {
      return this === catalog ? ['bound'] : ['unbound'];
    },
  };
  for (const method of [
    'createNamespace',
    'loadNamespace',
    'updateNamespaceProperties',
    'dropNamespace',
    'tableOrViewExists',
    'createTable',
    'prepareTableMetadata',
    'commitTableMetadata',
    'commitTableMetadataTransaction',
    'renameTable',
    'registerTable',
  ]) {
    catalog[method] = async () => {};
  }
  const validations = [];
  const delegated = validatedRestCatalog(catalog, async (...args) => {
    validations.push(args);
    if (validationError) {
      throw validationError;
    }
  });
  assert.equal(await delegated.dropTable({ name: 'events' }, false), true);
  assert.equal(await delegated.dropTable({ name: 'events' }, true), true);
  const listedNamespaces = await delegated.listNamespaces(['analytics']);
  assert.deepEqual(listedNamespaces, [['analytics']]);
  assert.notStrictEqual(listedNamespaces[0], namespace);
  assert.deepEqual(await delegated.listTables(), ['bound']);
  const table = await delegated.loadTable(
    { namespace: ['analytics'], name: 'events' },
    { marker: true },
  );
  assert.equal(table.metadata.location, 'file:///warehouse/events');
  assert.equal(validations.length, 1);
  assert.throws(() => delegated.listViews(),
    /does not implement REST method listViews/u);
  assert.equal(delegated.name, 'delegated-test');

  validationError = new HttpError(413, 'metadata too large');
  await assert.rejects(
    delegated.loadTable({ namespace, name: 'events' }),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
  validationError = new HttpError(400, 'metadata invalid');
  await assert.rejects(
    delegated.loadTable({ namespace, name: 'events' }),
    validationError,
  );
  loadError = new Error('catalog load failed');
  await assert.rejects(
    delegated.loadTable({ namespace, name: 'events' }),
    loadError,
  );
  assert.deepEqual(calls.filter(([method]) => method === 'dropTable').map(
    ([, , , purge]) => purge,
  ), [false, true]);
  assert.equal(calls.some(([method, bound]) =>
    method === 'listNamespaces' && bound), true);
});

test('maps delegated REST authorization and enriches loaded table locations', async () => {
  const identifier = { namespace: ['analytics'], name: 'events' };
  assert.equal(await delegatedAuthorization(async () => {}, {
    action: 'table.read',
  }), false);
  assert.equal(await delegatedAuthorization(async () => {}, {
    action: 'table.unknown', identifier,
  }), false);
  assert.equal(await delegatedAuthorization(async () => {}, {
    action: 'table.scan.fetch', identifier,
  }), true);
  assert.equal(await delegatedAuthorization(async () => {
    throw new HttpError(403, 'denied');
  }, { action: 'table.read', identifier }), false);
  const failure = new Error('authorization unavailable');
  await assert.rejects(
    delegatedAuthorization(async () => { throw failure; }, {
      action: 'table.read', identifier,
    }),
    failure,
  );

  const signing = [];
  const signAuthorization = await delegatedAuthorization(async (action) => {
    signing.push(action);
    if (action === 'read') {
      throw new HttpError(403, 'read denied');
    }
  }, { action: 'table.sign', identifier });
  assert.equal(signAuthorization, true);
  assert.deepEqual(signing, ['read', 'write']);
  assert.equal(await delegatedAuthorization(async () => {
    throw new HttpError(403, 'denied');
  }, { action: 'table.sign', identifier }), false);

  const unchanged = new Response('{}', { status: 404 });
  assert.strictEqual(await enrichTableLocation(
    new Request('http://catalog/v1/namespaces/a/tables/t'),
    unchanged,
  ), unchanged);
  const nonLoad = new Response('{}');
  assert.strictEqual(await enrichTableLocation(
    new Request('http://catalog/v1/namespaces/a/tables/t', {
      method: 'POST',
    }),
    nonLoad,
  ), nonLoad);
  for (const body of ['not json', '{}', '{"metadata":{"location":3}}']) {
    const response = new Response(body, { headers: { 'content-length': '7' } });
    assert.strictEqual(await enrichTableLocation(
      new Request('http://catalog/v1/namespaces/a/tables/t'),
      response,
    ), response);
  }

  const response = new Response(JSON.stringify({
    metadata: { location: 's3://warehouse/events' },
    config: { owner: 'team', 'table-location': 'old' },
  }), {
    headers: {
      'content-length': '1',
      'x-preserved': 'yes',
    },
  });
  const enriched = await enrichTableLocation(
    new Request('http://catalog/v1/namespaces/a/tables/t'),
    response,
  );
  assert.deepEqual((await enriched.json()).config, {
    owner: 'team',
    'table-location': 's3://warehouse/events',
  });
  assert.equal(enriched.headers.has('content-length'), false);
  assert.equal(enriched.headers.get('x-preserved'), 'yes');
});

test('rejects invalid OIDC authentication settings before discovery', async () => {
  const base = {
    issuer: 'https://issuer.example',
    audience: 'iceberg',
  };
  const invalidSettings = [
    [{ issuer: 'not-a-url' }, /absolute URL/u],
    [{ issuer: ' https://issuer.example' }, /surrounding whitespace/u],
    [{ issuer: 'http://issuer.example' }, /must use HTTPS/u],
    [{ issuer: 'https://user:secret@issuer.example' }, /must use HTTPS/u],
    [{ issuer: 'https://issuer.example/#fragment' }, /must use HTTPS/u],
    [{ issuer: 'https://issuer.example/?query=1' }, /must use HTTPS/u],
    [{ audience: '' }, /audience/u],
    [{ audience: [] }, /audience/u],
    [{ audience: ['iceberg', ''] }, /audience/u],
    [{ algorithms: [] }, /algorithms/u],
    [{ algorithms: ['HS256'] }, /algorithms/u],
    [{ clockToleranceSeconds: -1 }, /clockToleranceSeconds/u],
    [{ clockToleranceSeconds: 301 }, /clockToleranceSeconds/u],
    [{ jwksTimeoutMs: 0 }, /jwksTimeoutMs/u],
    [{ jwksTimeoutMs: 30_001 }, /jwksTimeoutMs/u],
    [{ claimMapping: [] }, /claimMapping/u],
    [{ claimMapping: { ' ': 'sub' } }, /claimMapping/u],
    [{ claimMapping: { role: '' } }, /claimMapping/u],
  ];

  for (const [override, expected] of invalidSettings) {
    await assert.rejects(
      createOidcJwtAuthenticator({ ...base, ...override }),
      expected,
    );
  }
});

test('rejects unavailable OIDC discovery responses', async () => {
  const issuer = 'https://issuer.example';
  const jsonHeaders = { 'content-type': 'application/json' };
  const unavailableResponses = [
    async () => { throw new Error('network failure'); },
    async () => new Response('{}', { status: 503, headers: jsonHeaders }),
    async () => new Response('{}', {
      headers: { 'content-type': 'text/plain' },
    }),
    async () => new Response('{', { headers: jsonHeaders }),
    async () => new Response('[]', { headers: jsonHeaders }),
    async () => new Response(JSON.stringify({
      issuer: 'https://other.example',
      jwks_uri: issuer + '/keys',
    }), { headers: jsonHeaders }),
    async () => new Response(JSON.stringify({ issuer }), {
      headers: jsonHeaders,
    }),
    async () => new Response(JSON.stringify({
      issuer,
      jwks_uri: 'http://remote.example/keys',
    }), { headers: jsonHeaders }),
  ];
  await withMockedFetch(
    async () => unavailableResponses.shift()(),
    async () => {
    for (let index = 0; index < 8; index += 1) {
      await assert.rejects(
        createOidcJwtAuthenticator({ issuer, audience: 'iceberg' }),
        { icebergCode: 'SERVICE_UNAVAILABLE' },
      );
    }
  });
});

test('authenticates mapped OIDC identities and rejects invalid bearer forms', async () => {
  const issuer = 'http://LOCALHOST:8080/tenant/';
  const keyPair = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const keys = [publicJwk(keyPair, 'RS256', 'local-key')];
  let jwksRequests = 0;
  let failJwks = false;
  await withMockedFetch(async (input) => {
    const url = new URL(input);
    if (url.pathname.endsWith('/.well-known/openid-configuration')) {
      return new Response(JSON.stringify({
        issuer,
        jwks_uri: 'http://[::1]:8080/keys',
      }), { headers: { 'content-type': 'application/json' } });
    }
    jwksRequests += 1;
    if (failJwks) {
      throw new Error('JWKS service offline');
    }
    return new Response(JSON.stringify({ keys }), {
      headers: { 'content-type': 'application/json' },
    },
  );
  }, async () => {
    const authenticate = await createOidcJwtAuthenticator({
      issuer,
      audience: ['other', 'iceberg'],
      algorithms: ['RS256'],
      clockToleranceSeconds: 0,
      claimMapping: {
        email: 'email',
        missing: 'missing',
        numeric: 'count',
      },
    });
    for (const authorization of [
      undefined,
      'Basic token',
      'Bearer',
      'Bearer token with-space',
    ]) {
      assert.equal(
        await authenticate({ headers: { authorization } }),
        undefined,
      );
    }

    const now = Math.floor(Date.now() / 1000);
    const payload = {
      ...validOidcClaims(issuer, now),
      aud: ['other', 'iceberg'],
      email: 'reader@example.com',
      count: 3,
    };
    const tokenForType = (typ, claims = payload) => signedOidcJwt(
      'RS256',
      claims,
      { kid: 'local-key', ...(typ !== undefined && { typ }) },
      keyPair.privateKey,
    );
    const validIdentity = await authenticate({
      headers: { authorization: `Bearer ${tokenForType('AT+JWT')}` },
    });
    assert.equal(validIdentity.subject, issuer + '#reader');
    assert.deepEqual(validIdentity.attributes, { email: 'reader@example.com' });
    assert.equal(Object.isFrozen(validIdentity.attributes), true);
    assert.equal(Object.isFrozen(validIdentity.claims), true);

    for (const typ of ['JWT', undefined]) {
      assert.equal(await authenticate({
        headers: { authorization: `Bearer ${tokenForType(typ)}` },
      }), undefined);
    }
    const identityWithoutMappedValues = await authenticate({
      headers: {
        authorization: `Bearer ${tokenForType('application/at+jwt', {
          ...payload,
          email: undefined,
        })}`,
      },
    });
    assert.equal(identityWithoutMappedValues.attributes, undefined);
    assert.equal(jwksRequests, 1);

    failJwks = true;
    const unavailableAuthenticator = await createOidcJwtAuthenticator({
      issuer,
      audience: 'iceberg',
      algorithms: ['RS256'],
    });
    await assert.rejects(unavailableAuthenticator({
      headers: { authorization: `Bearer ${tokenForType('at+jwt')}` },
    }), { status: 503 });
  });
});

test('verifies every supported asymmetric OIDC JWT signature algorithm', async () => {
  const algorithms = [
    'RS256', 'RS384', 'RS512', 'PS256', 'PS384', 'PS512',
    'ES256', 'ES384', 'ES512', 'EdDSA',
  ];
  for (const algorithm of algorithms) {
    assert.equal(isSupportedOidcJwtAlgorithm(algorithm), true);
  }
  assert.equal(isSupportedOidcJwtAlgorithm('HS256'), false);

  const rsa = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const ec256 = generateKeyPairSync('ec', { namedCurve: 'prime256v1' });
  const ec384 = generateKeyPairSync('ec', { namedCurve: 'secp384r1' });
  const ec512 = generateKeyPairSync('ec', { namedCurve: 'secp521r1' });
  const ed25519 = generateKeyPairSync('ed25519');
  const ed448 = generateKeyPairSync('ed448');
  const keyPairs = new Map([
    ['RS256', rsa], ['RS384', rsa], ['RS512', rsa],
    ['PS256', rsa], ['PS384', rsa], ['PS512', rsa],
    ['ES256', ec256], ['ES384', ec384], ['ES512', ec512],
    ['Ed25519', ed25519], ['Ed448', ed448],
  ]);
  const keys = [
    ...algorithms.map((algorithm) => publicJwk(
      keyPairs.get(algorithm.startsWith('Ed') ? 'Ed25519' : algorithm),
      algorithm,
      algorithm,
    )),
    publicJwk(ed448, 'EdDSA', 'Ed448'),
  ];
  const issuer = 'https://issuer.example';
  const verifier = createOidcJwtVerifier(
    new URL('https://issuer.example/keys'),
    {
      issuer,
      audience: 'iceberg',
      algorithms,
      clockToleranceSeconds: 0,
      jwksTimeoutMs: 1_000,
    },
  );
  let fetchCount = 0;
  await withMockedFetch(async () => {
    fetchCount += 1;
    return new Response(JSON.stringify({ keys }), {
      headers: { 'content-type': 'application/jwk-set+json' },
    });
  }, async () => {
    for (const algorithm of algorithms) {
      const token = signedOidcJwt(
        algorithm,
        validOidcClaims(issuer),
        { kid: algorithm },
        keyPairs.get(algorithm.startsWith('Ed') ? 'Ed25519' : algorithm)
          .privateKey,
      );
      assert.equal((await verifier(token))?.payload.sub, 'reader', algorithm);
    }
    const ed448Token = signedOidcJwt(
      'EdDSA',
      validOidcClaims(issuer),
      { kid: 'Ed448' },
      ed448.privateKey,
    );
    assert.equal((await verifier(ed448Token))?.payload.sub, 'reader');
  });
  assert.equal(fetchCount, 1);
});

test('covers OIDC JWT parsing, key filtering, and claim validation', async () => {
  const keyPair = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const signingJwk = publicJwk(keyPair, 'RS256', 'known-key');
  const keys = [
    null,
    { ...signingJwk, use: 'enc' },
    { ...signingJwk, alg: 'PS256' },
    { ...signingJwk, kid: 1 },
    { ...signingJwk, key_ops: 'verify' },
    { ...signingJwk, key_ops: ['sign'] },
    { ...signingJwk, d: 'private' },
    { ...signingJwk, kty: 'EC' },
    { ...signingJwk, n: undefined },
    signingJwk,
  ];
  const issuer = 'https://issuer.example';
  const now = Math.floor(Date.now() / 1000);
  const verifier = createOidcJwtVerifier(
    new URL('https://issuer.example/keys'),
    {
      issuer,
      audience: ['other', 'iceberg'],
      algorithms: ['RS256'],
      clockToleranceSeconds: 5,
      jwksTimeoutMs: 1_000,
    },
  );
  let fetchCount = 0;
  await withMockedFetch(async () => {
    fetchCount += 1;
    return new Response(JSON.stringify({ keys }), {
      headers: { 'content-type': 'application/json; charset=utf-8' },
    });
  }, async () => {
    const header = encodedJwtSegment({ alg: 'RS256', kid: 'known-key' });
    const payload = encodedJwtSegment(validOidcClaims(issuer, now));
    const validSignature = sign(
      'sha256',
      Buffer.from(`${header}.${payload}`),
      keyPair.privateKey,
    ).toString('base64url');
    const malformedTokens = [
      'not-a-jwt',
      'a..c',
      `A.${payload}.${validSignature}`,
      `${Buffer.from([0xff]).toString('base64url')}.` +
        `${payload}.${validSignature}`,
      `${Buffer.from('{').toString('base64url')}.${payload}.${validSignature}`,
      `${encodedJwtSegment([])}.${payload}.${validSignature}`,
      `${header}.${encodedJwtSegment([])}.${validSignature}`,
      `${header}.${payload}.%`,
      `${header}.${payload}.`,
      ...[
        { alg: 'RS256', kid: 'known-key', crit: [] },
        { alg: 'RS256', kid: 'known-key', b64: true },
        { alg: 1, kid: 'known-key' },
        { alg: 'RS256', kid: 1 },
        { alg: 'RS256', kid: '' },
      ].map((invalidHeader) =>
        `${encodedJwtSegment(invalidHeader)}.${payload}.${validSignature}`),
    ];
    for (const token of malformedTokens) {
      assert.equal(await verifier(token), undefined);
    }
    const unsupported = signedOidcJwt(
      'HS256',
      validOidcClaims(issuer, now),
      { kid: 'known-key' },
      keyPair.privateKey,
    );
    assert.equal(await verifier(unsupported), undefined);
    assert.equal(fetchCount, 0);

    const invalidClaims = [
      { iss: 'https://other.example' },
      { aud: 1 },
      { aud: ['iceberg', 1] },
      { aud: ['unmatched'] },
      { aud: [] },
      { exp: undefined },
      { exp: 'later' },
      { exp: now - 5 },
      { nbf: 'now' },
      { nbf: now + 10 },
      { sub: undefined },
      { sub: '' },
      { sub: 'r'.repeat(256) },
      { sub: 'réader' },
    ];
    for (const overrides of invalidClaims) {
      const token = signedOidcJwt(
        'RS256',
        { ...validOidcClaims(issuer, now), ...overrides },
        { kid: 'known-key' },
        keyPair.privateKey,
      );
      assert.equal(await verifier(token), undefined, JSON.stringify(overrides));
    }
    const nonFiniteExp = signedOidcJwt(
      'RS256',
      `{"iss":"${issuer}","aud":"iceberg","sub":"reader","exp":1e999}`,
      { kid: 'known-key' },
      keyPair.privateKey,
    );
    assert.equal(await verifier(nonFiniteExp), undefined);
    const nonFiniteNbf = signedOidcJwt(
      'RS256',
      `{"iss":"${issuer}","aud":"iceberg","sub":"reader",` +
        `"exp":${now + 60},"nbf":1e999}`,
      { kid: 'known-key' },
      keyPair.privateKey,
    );
    assert.equal(await verifier(nonFiniteNbf), undefined);

    const tolerated = signedOidcJwt(
      'RS256',
      {
        ...validOidcClaims(issuer, now),
        aud: ['iceberg'],
        exp: now - 2,
        nbf: now + 2,
      },
      {},
      keyPair.privateKey,
    );
    assert.equal((await verifier(tolerated))?.payload.sub, 'reader');
  });
  assert.equal(fetchCount, 1);
});

test('refreshes and coalesces OIDC JWKS downloads', async () => {
  const oldKey = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const newKey = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const oldJwk = publicJwk(oldKey, 'RS256', 'old-key');
  const newJwk = publicJwk(newKey, 'RS256', 'new-key');
  const issuer = 'https://issuer.example';
  const previousNow = Date.now;
  let now = previousNow();
  Date.now = () => now;
  let fetchCount = 0;
  let availableKeys = [oldJwk];
  try {
    await withMockedFetch(async () => {
      fetchCount += 1;
      return new Response(JSON.stringify({ keys: availableKeys }), {
        headers: { 'content-type': 'application/json' },
      });
    }, async () => {
      const verifier = createOidcJwtVerifier(
        new URL('https://issuer.example/keys'),
        {
          issuer,
          audience: 'iceberg',
          algorithms: ['RS256'],
          clockToleranceSeconds: 0,
          jwksTimeoutMs: 1_000,
        },
      );
      const token = (keyPair, kid) => signedOidcJwt(
        'RS256',
        validOidcClaims(issuer, Math.floor(now / 1000) + 10_000),
        { kid },
        keyPair.privateKey,
      );
      assert.equal((await verifier(token(oldKey, 'old-key')))?.payload.sub,
        'reader');
      assert.equal(await verifier(token(newKey, 'new-key')), undefined);
      assert.equal(fetchCount, 1);

      now += 31_000;
      availableKeys = [newJwk];
      assert.equal((await verifier(token(newKey, 'new-key')))?.payload.sub,
        'reader');
      assert.equal(fetchCount, 2);

      now += 600_001;
      assert.equal((await verifier(token(newKey, 'new-key')))?.payload.sub,
        'reader');
      assert.equal(fetchCount, 3);

      now += 600_001;
      globalThis.fetch = async () => {
        fetchCount += 1;
        throw new Error('temporary JWKS outage');
      };
      assert.equal((await verifier(token(newKey, 'new-key')))?.payload.sub,
        'reader');
      assert.equal(fetchCount, 4);

      let releaseResponse;
      const responseReady = new Promise((resolve) => {
        releaseResponse = resolve;
      });
      fetchCount = 0;
      const concurrentVerifier = createOidcJwtVerifier(
        new URL('https://issuer.example/concurrent-keys'),
        {
          issuer,
          audience: 'iceberg',
          algorithms: ['RS256'],
          clockToleranceSeconds: 0,
          jwksTimeoutMs: 1_000,
        },
      );
      globalThis.fetch = async () => {
        fetchCount += 1;
        await responseReady;
        return new Response(JSON.stringify({ keys: [newJwk] }), {
          headers: { 'content-type': 'application/json' },
        });
      };
      const concurrentToken = token(newKey, 'new-key');
      const first = concurrentVerifier(concurrentToken);
      const second = concurrentVerifier(concurrentToken);
      assert.equal(fetchCount, 1);
      releaseResponse();
      assert.deepEqual(
        (await Promise.all([first, second])).map((identity) =>
          identity?.payload.sub),
        ['reader', 'reader'],
      );

      fetchCount = 0;
      const staleVerifier = createOidcJwtVerifier(
        new URL('https://issuer.example/stale-concurrent-keys'),
        {
          issuer,
          audience: 'iceberg',
          algorithms: ['RS256'],
          clockToleranceSeconds: 0,
          jwksTimeoutMs: 1_000,
        },
      );
      globalThis.fetch = async () => {
        fetchCount += 1;
        return new Response(JSON.stringify({ keys: [newJwk] }), {
          headers: { 'content-type': 'application/json' },
        });
      };
      const staleToken = token(newKey, 'new-key');
      assert.equal((await staleVerifier(staleToken))?.payload.sub, 'reader');
      assert.equal(fetchCount, 1);
      now += 600_001;

      let releaseFailure;
      let markRefreshStarted;
      const refreshStarted = new Promise((resolve) => {
        markRefreshStarted = resolve;
      });
      const failedRefresh = new Promise((resolve) => {
        releaseFailure = resolve;
      });
      globalThis.fetch = async () => {
        fetchCount += 1;
        markRefreshStarted();
        await failedRefresh;
        throw new Error('temporary JWKS outage');
      };
      fetchCount = 0;
      const joined = [
        staleVerifier(staleToken),
        staleVerifier(staleToken),
      ];
      await refreshStarted;
      assert.equal(fetchCount, 1);
      releaseFailure();
      const joinedResults = await Promise.allSettled(joined);
      assert.deepEqual(joinedResults.map((result) =>
        result.status === 'fulfilled' ? result.value?.payload.sub : 'rejected'),
      ['reader', 'reader']);
    });
  } finally {
    Date.now = previousNow;
  }
});

test('rejects unusable OIDC JWKS responses and signing keys', async () => {
  const keyPair = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const token = signedOidcJwt(
    'RS256',
    validOidcClaims('https://issuer.example'),
    { kid: 'key' },
    keyPair.privateKey,
  );
  const createVerifier = () => createOidcJwtVerifier(
    new URL('https://issuer.example/keys'),
    {
      issuer: 'https://issuer.example',
      audience: 'iceberg',
      algorithms: ['RS256'],
      clockToleranceSeconds: 0,
      jwksTimeoutMs: 1_000,
    },
  );
  const jsonHeaders = { 'content-type': 'application/json' };
  const unavailableResponses = [
    async () => { throw new Error('network failure'); },
    async () => new Response('{}', { status: 503, headers: jsonHeaders }),
    async () => new Response('{}', {
      headers: { 'content-type': 'text/plain' },
    }),
    async () => new Response('{', { headers: jsonHeaders }),
    async () => new Response('[]', { headers: jsonHeaders }),
    async () => new Response('{"keys":null}', { headers: jsonHeaders }),
  ];
  await withMockedFetch(
    async () => unavailableResponses.shift()(),
    async () => {
      for (let index = 0; index < 6; index += 1) {
        await assert.rejects(createVerifier()(token), (error) =>
          error.name === 'OidcJwksUnavailable');
      }
    },
  );

  const smallRsa = generateKeyPairSync('rsa', { modulusLength: 1024 });
  for (const key of [
    { ...publicJwk(keyPair, 'RS256', 'key'), n: 'invalid-modulus' },
    publicJwk(smallRsa, 'RS256', 'key'),
  ]) {
    await withMockedFetch(
      async () => new Response(JSON.stringify({ keys: [key] }), {
        headers: { 'content-type': 'application/json' },
      }),
      async () => {
        await assert.rejects(createVerifier()(token), (error) =>
          error.name === 'OidcJwksUnavailable');
      },
    );
  }
});

test('rejects JWTs with unsupported critical headers as unauthenticated', async (t) => {
  const { publicKey, privateKey } = generateKeyPairSync('rsa', {
    modulusLength: 2048,
  });
  const publicJwk = publicKey.export({ format: 'jwk' });
  const { publicKey: secondPublicKey } = generateKeyPairSync('rsa', {
    modulusLength: 2048,
  });
  const secondPublicJwk = secondPublicKey.export({ format: 'jwk' });
  const provider = await new Promise((resolve, reject) => {
    let issuerUrl;
    const server = createServer((request, response) => {
      response.setHeader('content-type', 'application/json');
      if (request.url === '/.well-known/openid-configuration') {
        response.end(JSON.stringify({
          issuer: issuerUrl,
          jwks_uri: issuerUrl + '/jwks',
        }));
        return;
      }
      if (request.url === '/jwks') {
        response.end(JSON.stringify({
          keys: [
            { ...publicJwk, alg: 'RS256', kid: 'test-key', use: 'sig' },
            {
              ...secondPublicJwk,
              alg: 'RS256',
              kid: 'second-key',
              use: 'sig',
            },
          ],
        }));
        return;
      }
      response.writeHead(404);
      response.end();
    });
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      if (!address || typeof address === 'string') {
        reject(new Error('OIDC test server did not listen'));
        return;
      }
      issuerUrl = 'http://127.0.0.1:' + address.port;
      resolve({
        issuer: issuerUrl,
        server,
      });
    });
  });
  const { server, issuer: issuerUrl } = provider;
  t.after(async () => {
    await new Promise((resolve, reject) =>
      server.close((error) => error ? reject(error) : resolve()));
  });
  const authenticate = await createOidcJwtAuthenticator({
    issuer: issuerUrl,
    audience: 'iceberg',
  });
  const token = signedJwt({
    iss: issuerUrl,
    aud: 'iceberg',
    sub: 'reader',
    iat: Math.floor(Date.now() / 1000),
    exp: Math.floor(Date.now() / 1000) + 120,
  }, {
    alg: 'RS256',
    typ: 'at+jwt',
    kid: 'test-key',
    crit: ['unsupported'],
    unsupported: true,
  }, privateKey);

  assert.equal(
    await authenticate({
      headers: { authorization: 'Bearer ' + token },
    }),
    undefined,
  );

  const now = Math.floor(Date.now() / 1000);
  const tokenForType = (typ) => signedJwt({
    iss: issuerUrl,
    aud: 'iceberg',
    sub: 'reader',
    iat: now,
    exp: now + 120,
  }, {
    alg: 'RS256',
    kid: 'test-key',
    ...(typ !== undefined && { typ }),
  }, privateKey);
  for (const typ of ['JWT', undefined]) {
    assert.equal(
      await authenticate({
        headers: { authorization: 'Bearer ' + tokenForType(typ) },
      }),
      undefined,
    );
  }
  for (const typ of ['at+jwt', 'application/at+jwt']) {
    const identity = await authenticate({
      headers: { authorization: 'Bearer ' + tokenForType(typ) },
    });
    assert.equal(identity?.subject, issuerUrl + '#reader');
  }
  const tokenWithoutKeyId = signedJwt({
    iss: issuerUrl,
    aud: 'iceberg',
    sub: 'reader',
    iat: now,
    exp: now + 120,
  }, { alg: 'RS256', typ: 'at+jwt' }, privateKey);
  assert.equal(
    await authenticate({
      headers: { authorization: 'Bearer ' + tokenWithoutKeyId },
    }),
    undefined,
  );
});
