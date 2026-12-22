import {
  constants as cryptoConstants,
  createPublicKey,
  verify as verifySignature,
} from 'node:crypto';
import { isRecord } from '../shared/value-utils.js';

const supportedOidcJwtAlgorithms = new Set([
  'RS256',
  'PS256',
  'ES256',
  'ES384',
  'ES512',
  'EdDSA',
  'Ed25519',
  'Ed448',
  'RS384',
  'RS512',
  'PS384',
  'PS512',
]);
const oidcEcCurves: Readonly<Record<string, string>> = {
  ES256: 'P-256',
  ES384: 'P-384',
  ES512: 'P-521',
};
const jwksCacheMaxAgeMs = 600_000;
const jwksRefreshCooldownMs = 30_000;
const jwksStaleMaxAgeMs = 3_600_000;

interface OidcJwtVerificationOptions {
  issuer: string;
  audience: string | readonly string[];
  algorithms: readonly string[];
  clockToleranceSeconds: number;
  jwksTimeoutMs: number;
}

interface ParsedOidcJwt {
  protectedHeader: Record<string, unknown>;
  payload: Record<string, unknown>;
  signingInput: Buffer;
  signature: Buffer;
}

export interface VerifiedOidcJwt {
  protectedHeader: Record<string, unknown>;
  payload: Record<string, unknown>;
}

class OidcJwksUnavailable extends Error {
  constructor() {
    super('Unable to resolve OIDC signing keys');
    this.name = 'OidcJwksUnavailable';
  }
}

export function isSupportedOidcJwtAlgorithm(algorithm: string): boolean {
  return supportedOidcJwtAlgorithms.has(algorithm);
}

function decodeBase64UrlSegment(segment: string): Buffer | undefined {
  if (!/^[A-Za-z0-9_-]+$/u.test(segment)) {
    return;
  }
  const decoded = Buffer.from(segment, 'base64url');
  if (decoded.toString('base64url') !== segment) {
    return;
  }
  return decoded;
}

function decodeJsonRecord(
  segment: string,
): Record<string, unknown> | undefined {
  const decoded = decodeBase64UrlSegment(segment);
  if (!decoded) {
    return;
  }
  try {
    const value: unknown = JSON.parse(
      new TextDecoder('utf-8', { fatal: true }).decode(decoded),
    );
    return isRecord(value) ? value : undefined;
  } catch {
    return;
  }
}

function parseOidcJwt(token: string): ParsedOidcJwt | undefined {
  const segments = token.split('.');
  if (
    segments.length !== 3 ||
    !segments[0] || !segments[1] || !segments[2]
  ) {
    return;
  }
  const protectedHeader = decodeJsonRecord(segments[0]);
  const payload = decodeJsonRecord(segments[1]);
  const signature = decodeBase64UrlSegment(segments[2]);
  if (!protectedHeader || !payload || !signature) {
    return;
  }
  if (
    Object.hasOwn(protectedHeader, 'crit') ||
    Object.hasOwn(protectedHeader, 'b64') ||
    typeof protectedHeader.alg !== 'string' ||
    (protectedHeader.kid !== undefined &&
      (typeof protectedHeader.kid !== 'string' ||
        protectedHeader.kid.length === 0))
  ) {
    return;
  }
  return {
    protectedHeader,
    payload,
    signingInput: Buffer.from(`${segments[0]}.${segments[1]}`),
    signature,
  };
}

function jwkCanVerify(
  jwk: Record<string, unknown>,
  algorithm: string,
): boolean {
  if (jwk.use !== undefined && jwk.use !== 'sig') {
    return false;
  }
  if (jwk.alg !== undefined && jwk.alg !== algorithm) {
    return false;
  }
  if (Object.hasOwn(jwk, 'kid') && typeof jwk.kid !== 'string') {
    return false;
  }
  if (
    jwk.key_ops !== undefined &&
    (!Array.isArray(jwk.key_ops) || !jwk.key_ops.includes('verify'))
  ) {
    return false;
  }
  return true;
}

function matchesEdDsaCurve(algorithm: string, curve: unknown): boolean {
  if (algorithm === 'Ed25519') {
    return curve === 'Ed25519';
  }
  if (algorithm === 'Ed448') {
    return curve === 'Ed448';
  }
  return algorithm === 'EdDSA' &&
    (curve === 'Ed25519' || curve === 'Ed448');
}

function jwkAllowsVerification(
  jwk: Record<string, unknown>,
  algorithm: string,
): boolean {
  if (!jwkCanVerify(jwk, algorithm)) {
    return false;
  }
  if (algorithm.startsWith('RS') || algorithm.startsWith('PS')) {
    return jwk.kty === 'RSA' && typeof jwk.n === 'string' &&
      typeof jwk.e === 'string' &&
      !['d', 'p', 'q', 'dp', 'dq', 'qi', 'oth', 'k'].some((name) =>
        Object.hasOwn(jwk, name));
  }
  if (algorithm.startsWith('ES')) {
    return jwk.kty === 'EC' && jwk.crv === oidcEcCurves[algorithm] &&
      typeof jwk.x === 'string' && typeof jwk.y === 'string' &&
      !Object.hasOwn(jwk, 'd');
  }
  return jwk.kty === 'OKP' &&
    matchesEdDsaCurve(algorithm, jwk.crv) &&
    typeof jwk.x === 'string' && !Object.hasOwn(jwk, 'd');
}

function matchingJwks(
  keys: readonly unknown[],
  protectedHeader: Record<string, unknown>,
  algorithm: string,
): Record<string, unknown>[] {
  return keys.filter((key): key is Record<string, unknown> => {
    if (!isRecord(key) || !jwkAllowsVerification(key, algorithm)) {
      return false;
    }
    return protectedHeader.kid === undefined || key.kid === protectedHeader.kid;
  });
}

async function fetchRemoteJwks(
  uri: URL,
  timeoutMs: number,
): Promise<readonly unknown[]> {
  let response: Response;
  try {
    response = await fetch(uri, {
      headers: { accept: 'application/json, application/jwk-set+json' },
      signal: AbortSignal.timeout(timeoutMs),
      redirect: 'error',
    });
  } catch {
    throw new OidcJwksUnavailable();
  }
  if (response.status !== 200) {
    throw new OidcJwksUnavailable();
  }
  const contentType = response.headers.get('content-type')
    ?.split(';', 1)[0]
    ?.trim()
    .toLowerCase();
  if (
    contentType !== 'application/json' &&
    contentType !== 'application/jwk-set+json'
  ) {
    throw new OidcJwksUnavailable();
  }
  let value: unknown;
  try {
    value = await response.json();
  } catch {
    throw new OidcJwksUnavailable();
  }
  if (!isRecord(value) || !Array.isArray(value.keys)) {
    throw new OidcJwksUnavailable();
  }
  return value.keys;
}

function createRemoteJwksResolver(uri: URL, timeoutMs: number) {
  let cachedKeys: readonly unknown[] | undefined;
  let cachedAt = 0;
  let lastFetchAttemptAt = 0;
  let pendingFetch: Promise<readonly unknown[]> | undefined;

  async function loadKeys(forceRefresh: boolean): Promise<readonly unknown[]> {
    const now = Date.now();
    if (
      cachedKeys && !forceRefresh && now - cachedAt < jwksCacheMaxAgeMs
    ) {
      return cachedKeys;
    }
    if (now - lastFetchAttemptAt < jwksRefreshCooldownMs) {
      if (cachedKeys && now - cachedAt < jwksStaleMaxAgeMs) {
        return cachedKeys;
      }
      throw new OidcJwksUnavailable();
    }
    if (pendingFetch) {
      try {
        return await pendingFetch;
      } catch (error) {
        if (cachedKeys && Date.now() - cachedAt < jwksStaleMaxAgeMs) {
          return cachedKeys;
        }
        throw error;
      }
    }
    const currentFetch = fetchRemoteJwks(uri, timeoutMs);
    pendingFetch = currentFetch;
    try {
      const keys = await currentFetch;
      cachedKeys = keys;
      cachedAt = Date.now();
      lastFetchAttemptAt = cachedAt;
      return keys;
    } catch (error) {
      lastFetchAttemptAt = Date.now();
      if (cachedKeys && lastFetchAttemptAt - cachedAt < jwksStaleMaxAgeMs) {
        return cachedKeys;
      }
      throw error;
    } finally {
      if (pendingFetch === currentFetch) {
        pendingFetch = undefined;
      }
    }
  }

  return async function resolveKey(
    protectedHeader: Record<string, unknown>,
    algorithm: string,
  ): Promise<Record<string, unknown> | undefined> {
    let keys = await loadKeys(false);
    let matches = matchingJwks(keys, protectedHeader, algorithm);
    if (matches.length === 0) {
      keys = await loadKeys(true);
      matches = matchingJwks(keys, protectedHeader, algorithm);
    }
    return matches.length === 1 ? matches[0] : undefined;
  };
}

function importOidcPublicKey(
  jwk: Record<string, unknown>,
  algorithm: string,
) {
  let key:
    | { kty: 'RSA'; n: string; e: string }
    | { kty: 'EC'; crv: string; x: string; y: string }
    | { kty: 'OKP'; crv: string; x: string };
  if (algorithm.startsWith('RS') || algorithm.startsWith('PS')) {
    key = {
      kty: 'RSA',
      n: requiredJwkString(jwk, 'n'),
      e: requiredJwkString(jwk, 'e'),
    };
  } else if (algorithm.startsWith('ES')) {
    key = {
      kty: 'EC',
      crv: requiredJwkString(jwk, 'crv'),
      x: requiredJwkString(jwk, 'x'),
      y: requiredJwkString(jwk, 'y'),
    };
  } else {
    key = {
      kty: 'OKP',
      crv: requiredJwkString(jwk, 'crv'),
      x: requiredJwkString(jwk, 'x'),
    };
  }
  const publicKey = createPublicKey({ key, format: 'jwk' });
  if (
    (algorithm.startsWith('RS') || algorithm.startsWith('PS')) &&
    (publicKey.asymmetricKeyDetails?.modulusLength ?? 0) < 2048
  ) {
    throw new TypeError('OIDC RSA signing keys must be at least 2048 bits');
  }
  return publicKey;
}

function requiredJwkString(
  jwk: Record<string, unknown>,
  name: string,
): string {
  const value = jwk[name];
  if (typeof value !== 'string') {
    throw new TypeError('Invalid OIDC signing key');
  }
  return value;
}

function oidcJwtHash(algorithm: string): string | undefined {
  if (algorithm.endsWith('256')) {
    return 'sha256';
  }
  if (algorithm.endsWith('384')) {
    return 'sha384';
  }
  if (algorithm.endsWith('512')) {
    return 'sha512';
  }
  return;
}

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) &&
    value.every((item: unknown) => typeof item === 'string');
}

function verifyOidcJwtSignature(
  algorithm: string,
  publicKey: ReturnType<typeof createPublicKey>,
  signingInput: Buffer,
  signature: Buffer,
): boolean {
  if (
    algorithm === 'EdDSA' || algorithm === 'Ed25519' ||
    algorithm === 'Ed448'
  ) {
    const keyType = publicKey.asymmetricKeyType;
    if (
      (algorithm === 'Ed25519' && keyType !== 'ed25519') ||
      (algorithm === 'Ed448' && keyType !== 'ed448')
    ) {
      return false;
    }
    const expectedLength = keyType === 'ed448' ? 114 : 64;
    if (signature.length !== expectedLength) {
      return false;
    }
    return verifySignature(null, signingInput, publicKey, signature);
  }
  const hash = oidcJwtHash(algorithm);
  if (!hash) {
    return false;
  }
  if (algorithm.startsWith('PS')) {
    return verifySignature(hash, signingInput, {
      key: publicKey,
      padding: cryptoConstants.RSA_PKCS1_PSS_PADDING,
      saltLength: cryptoConstants.RSA_PSS_SALTLEN_DIGEST,
    }, signature);
  }
  if (algorithm.startsWith('ES')) {
    return verifySignature(hash, signingInput, {
      key: publicKey,
      dsaEncoding: 'ieee-p1363',
    }, signature);
  }
  return verifySignature(hash, signingInput, publicKey, signature);
}

function oidcJwtClaimsMatch(
  payload: Record<string, unknown>,
  settings: OidcJwtVerificationOptions,
): boolean {
  if (payload.iss !== settings.issuer) {
    return false;
  }
  let tokenAudiences: readonly string[] | undefined;
  if (typeof payload.aud === 'string') {
    tokenAudiences = [payload.aud];
  } else if (isStringArray(payload.aud)) {
    tokenAudiences = payload.aud;
  }
  const expectedAudiences = typeof settings.audience === 'string'
    ? [settings.audience]
    : settings.audience;
  if (
    !tokenAudiences ||
    !expectedAudiences.some((audience) => tokenAudiences.includes(audience))
  ) {
    return false;
  }
  const nowSeconds = Date.now() / 1000;
  if (
    typeof payload.exp !== 'number' || !Number.isFinite(payload.exp) ||
    payload.exp <= nowSeconds - (settings.clockToleranceSeconds ?? 0) ||
    (Object.hasOwn(payload, 'nbf') &&
      (typeof payload.nbf !== 'number' || !Number.isFinite(payload.nbf) ||
        payload.nbf > nowSeconds + (settings.clockToleranceSeconds ?? 0)))
  ) {
    return false;
  }
  return typeof payload.sub === 'string' && payload.sub.length > 0 &&
    payload.sub.length <= 255 && Array.from(payload.sub).every((character) => {
      const codePoint = character.codePointAt(0);
      return codePoint !== undefined && codePoint <= 0x7f;
    });
}

export function createOidcJwtVerifier(
  jwksUri: URL,
  settings: OidcJwtVerificationOptions,
): (token: string) => Promise<VerifiedOidcJwt | undefined> {
  const resolveKey = createRemoteJwksResolver(
    jwksUri,
    settings.jwksTimeoutMs,
  );
  return async function verify(token: string) {
    const jwt = parseOidcJwt(token);
    if (!jwt) {
      return;
    }
    const algorithm = jwt.protectedHeader.alg;
    if (
      typeof algorithm !== 'string' ||
      !supportedOidcJwtAlgorithms.has(algorithm) ||
      !settings.algorithms.includes(algorithm)
    ) {
      return;
    }
    const jwk = await resolveKey(jwt.protectedHeader, algorithm);
    if (!jwk) {
      return;
    }
    let publicKey: ReturnType<typeof createPublicKey>;
    try {
      publicKey = importOidcPublicKey(jwk, algorithm);
    } catch {
      throw new OidcJwksUnavailable();
    }
    let signatureIsValid = false;
    try {
      signatureIsValid = verifyOidcJwtSignature(
        algorithm,
        publicKey,
        jwt.signingInput,
        jwt.signature,
      );
    } catch {
      return;
    }
    if (!signatureIsValid || !oidcJwtClaimsMatch(jwt.payload, settings)) {
      return;
    }
    return {
      protectedHeader: jwt.protectedHeader,
      payload: jwt.payload,
    };
  };
}
