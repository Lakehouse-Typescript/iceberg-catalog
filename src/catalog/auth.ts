import { createHash, timingSafeEqual } from 'node:crypto';
import { IcebergError } from 'iceberg-typescript';
import type { Authenticate, OidcJwtAuthenticatorOptions } from './types.js';
import {
  createOidcJwtVerifier,
  isSupportedOidcJwtAlgorithm,
  type VerifiedOidcJwt,
} from './oidc-jwt-crypto.js';
import { HttpError } from '../shared/http-utils.js';
import { isRecord } from '../shared/value-utils.js';

const defaultOidcJwtAlgorithms = [
  'RS256',
  'PS256',
  'ES256',
  'ES384',
  'ES512',
  'EdDSA',
  'Ed25519',
  'Ed448',
];
const defaultOidcAccessTokenTypes = [
  'at+jwt',
  'application/at+jwt',
];
const discoveryTimeoutMs = 5_000;

interface ValidatedOidcJwtOptions {
  issuer: string;
  issuerUrl: URL;
  audience: string | string[];
  algorithms: string[];
  clockToleranceSeconds: number;
  jwksTimeoutMs: number;
  acceptedTokenTypes: ReadonlySet<string>;
  claimMapping: Readonly<Record<string, string>>;
}

function isLoopbackHost(hostname: string): boolean {
  const normalizedHostname = hostname.toLowerCase();
  return normalizedHostname === 'localhost' ||
    normalizedHostname === '127.0.0.1' ||
    normalizedHostname === '[::1]';
}

function isNonEmptyStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.length > 0 &&
    value.every((item: unknown) =>
      typeof item === 'string' && item.length > 0);
}

function validateOidcJwtClaimMapping(
  value: unknown,
): Readonly<Record<string, string>> {
  if (value === undefined) {
    return Object.freeze({});
  }
  if (!isRecord(value)) {
    throw new TypeError(
      'claimMapping must map principal attribute names to claim names',
    );
  }
  const claimMapping: Record<string, string> = {};
  for (const [attribute, claim] of Object.entries(value)) {
    if (!attribute.trim() || typeof claim !== 'string' || !claim.trim()) {
      throw new TypeError('claimMapping names must be non-empty strings');
    }
    claimMapping[attribute] = claim;
  }
  return Object.freeze(claimMapping);
}

function trustedHttpsUrl(
  value: string,
  label: string,
  allowLoopbackHttp: boolean,
): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new TypeError(`${label} must be an absolute URL`);
  }
  if (
    (url.protocol !== 'https:' && !(
      allowLoopbackHttp && url.protocol === 'http:' &&
      isLoopbackHost(url.hostname)
    )) ||
    !url.hostname || url.username || url.password || url.hash ||
    value.includes('#') ||
    (label === 'issuer' && value.includes('?'))
  ) {
    throw new TypeError(
      `${label} must use HTTPS and contain no credentials or fragment`,
    );
  }
  return url;
}

function validateOidcJwtOptions(
  options: OidcJwtAuthenticatorOptions,
): ValidatedOidcJwtOptions {
  if (typeof options.issuer !== 'string' || !options.issuer.trim()) {
    throw new TypeError('issuer must be a non-empty URL');
  }
  if (options.issuer !== options.issuer.trim()) {
    throw new TypeError('issuer must not contain surrounding whitespace');
  }
  const issuerUrl = trustedHttpsUrl(options.issuer, 'issuer', true);
  if (
    (typeof options.audience === 'string' && !options.audience) ||
    (typeof options.audience !== 'string' &&
      !isNonEmptyStringArray(options.audience))
  ) {
    throw new TypeError('audience must contain at least one non-empty value');
  }
  const audience = typeof options.audience === 'string'
    ? options.audience
    : [...options.audience];
  const configuredAlgorithms = options.algorithms ?? defaultOidcJwtAlgorithms;
  if (
    !isNonEmptyStringArray(configuredAlgorithms) ||
    configuredAlgorithms.some((algorithm) =>
      !isSupportedOidcJwtAlgorithm(algorithm))
  ) {
    throw new TypeError(
      'algorithms must contain supported asymmetric JWT algorithms',
    );
  }
  const clockToleranceSeconds = options.clockToleranceSeconds ?? 5;
  if (!Number.isSafeInteger(clockToleranceSeconds) ||
    clockToleranceSeconds < 0 || clockToleranceSeconds > 300) {
    throw new TypeError('clockToleranceSeconds must be from 0 to 300');
  }
  const jwksTimeoutMs = options.jwksTimeoutMs ?? 5_000;
  if (!Number.isSafeInteger(jwksTimeoutMs) ||
    jwksTimeoutMs < 1 || jwksTimeoutMs > 30_000) {
    throw new TypeError('jwksTimeoutMs must be from 1 to 30000');
  }
  const acceptedTypes = options.acceptedTokenTypes ??
    defaultOidcAccessTokenTypes;
  if (!isNonEmptyStringArray(acceptedTypes)) {
    throw new TypeError(
      'acceptedTokenTypes must contain at least one non-empty value',
    );
  }
  return {
    issuer: options.issuer,
    issuerUrl,
    audience,
    algorithms: [...configuredAlgorithms],
    clockToleranceSeconds,
    jwksTimeoutMs,
    acceptedTokenTypes: new Set(acceptedTypes.map((type) =>
      type.toLowerCase())),
    claimMapping: validateOidcJwtClaimMapping(options.claimMapping),
  };
}

async function discoverJwksUri(
  issuer: string,
  issuerUrl: URL,
): Promise<URL> {
  const issuerPath = issuerUrl.pathname.replace(/\/+$/u, '');
  const discoveryUrl = new URL(
    `${issuerPath}/.well-known/openid-configuration`,
    issuerUrl.origin,
  );
  let response: Response;
  try {
    response = await fetch(discoveryUrl, {
      headers: { accept: 'application/json' },
      signal: AbortSignal.timeout(discoveryTimeoutMs),
      redirect: 'error',
    });
  } catch (cause) {
    throw new IcebergError(
      'SERVICE_UNAVAILABLE',
      'Unable to retrieve OIDC provider configuration',
      { cause },
    );
  }
  if (response.status !== 200) {
    throw new IcebergError(
      'SERVICE_UNAVAILABLE',
      'OIDC provider configuration returned an unexpected status',
    );
  }
  const contentType = response.headers.get('content-type')
    ?.split(';', 1)[0]
    ?.trim()
    .toLowerCase();
  if (contentType !== 'application/json') {
    throw new IcebergError(
      'SERVICE_UNAVAILABLE',
      'OIDC provider configuration must use application/json',
    );
  }
  let configuration: unknown;
  try {
    configuration = await response.json();
  } catch (cause) {
    throw new IcebergError(
      'SERVICE_UNAVAILABLE',
      'OIDC provider configuration is not valid JSON',
      { cause },
    );
  }
  if (!isRecord(configuration) || configuration.issuer !== issuer ||
    typeof configuration.jwks_uri !== 'string') {
    throw new IcebergError(
      'SERVICE_UNAVAILABLE',
      'OIDC provider configuration does not match the configured issuer',
    );
  }
  try {
    const allowLoopbackHttp = issuerUrl.protocol === 'http:' &&
      isLoopbackHost(issuerUrl.hostname);
    return trustedHttpsUrl(
      configuration.jwks_uri,
      'jwks_uri',
      allowLoopbackHttp,
    );
  } catch (cause) {
    throw new IcebergError(
      'SERVICE_UNAVAILABLE',
      'OIDC provider configuration contains an invalid jwks_uri',
      { cause },
    );
  }
}

function bearerValue(request: Parameters<Authenticate>[0]): string | undefined {
  const authorization = request.headers.authorization;
  if (typeof authorization !== 'string') {
    return;
  }
  const match = /^Bearer[\t ]+([^\s]+)$/iu.exec(authorization);
  return match?.[1];
}

export function bearerToken(token: string): Authenticate {
  if (!token) {
    throw new TypeError('Bearer token cannot be empty');
  }
  const expected = createHash('sha256').update(token).digest();
  return (request) => {
    const authorization = request.headers.authorization;
    if (typeof authorization !== 'string') {
      return;
    }
    const match = /^Bearer\s+(.+)$/iu.exec(authorization);
    if (!match?.[1]) {
      return;
    }
    const supplied = createHash('sha256').update(match[1]).digest();
    if (!timingSafeEqual(supplied, expected)) {
      return;
    }
    return { subject: 'bearer-token' };
  };
}

export async function createOidcJwtAuthenticator(
  options: OidcJwtAuthenticatorOptions,
): Promise<Authenticate> {
  const settings = validateOidcJwtOptions(options);
  const jwksUri = await discoverJwksUri(settings.issuer, settings.issuerUrl);
  const verifyToken = createOidcJwtVerifier(jwksUri, settings);
  return async (request) => {
    const token = bearerValue(request);
    if (!token) {
      return;
    }
    let jwt: VerifiedOidcJwt | undefined;
    try {
      jwt = await verifyToken(token);
    } catch {
      throw new HttpError(
        503,
        'OIDC token verification is unavailable',
        'ServiceUnavailableException',
      );
    }
    if (
      !jwt ||
      typeof jwt.protectedHeader.typ !== 'string' ||
      !settings.acceptedTokenTypes.has(jwt.protectedHeader.typ.toLowerCase())
    ) {
      return;
    }
    const subject = jwt.payload.sub;
    if (typeof subject !== 'string') {
      return;
    }
    const mappedAttributes: [string, string][] = [];
    for (const [attribute, claim] of Object.entries(settings.claimMapping)) {
      const value = jwt.payload[claim];
      if (Object.hasOwn(jwt.payload, claim) && typeof value === 'string') {
        mappedAttributes.push([attribute, value]);
      }
    }
    return {
      subject,
      ...(mappedAttributes.length > 0 && {
        attributes: Object.freeze(Object.fromEntries(mappedAttributes)),
      }),
      claims: Object.freeze({ ...jwt.payload }),
    };
  };
}
