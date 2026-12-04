import {
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes,
} from 'node:crypto';
import { IcebergError } from 'iceberg-typescript';
import { HttpError } from '../../shared/http-utils.js';
import { isRecord, isStringArray } from '../../shared/value-utils.js';

const pageTokenVersion = 'v1';
const pageTokenAad = Buffer.from('iceberg-catalog-page-token:v1');
const processPageTokenKey = randomBytes(32);
const pageTokenKeys = new WeakMap<object, Buffer>();

interface SnapshotPageCursor {
  readonly key: readonly string[];
  readonly snapshotId?: string;
}

interface BackendPageCursor {
  readonly backendPageToken: string;
}

export type PageCursor = SnapshotPageCursor | BackendPageCursor;

export function createPageTokenKey(encryptionKey?: string): Buffer {
  if (
    encryptionKey !== undefined &&
    (typeof encryptionKey !== 'string' || Buffer.byteLength(encryptionKey) < 32)
  ) {
    throw new TypeError(
      'pageTokenEncryptionKey must contain at least 32 bytes',
    );
  }
  return encryptionKey === undefined
    ? processPageTokenKey
    : createHash('sha256').update(encryptionKey).digest();
}

export function registerPageTokenKey(cache: object, key: Buffer): void {
  pageTokenKeys.set(cache, key);
}

export function pageTokenKey(cache: object): Buffer {
  return pageTokenKeys.get(cache) ?? processPageTokenKey;
}

export function pageToken(
  context: string,
  key: readonly string[],
  snapshotId: string | undefined,
  encryptionKey: Buffer,
): string {
  return encryptPageToken({
    context,
    key,
    ...(snapshotId && { snapshotId }),
  }, encryptionKey);
}

export function backendPageToken(
  context: string,
  token: string,
  encryptionKey: Buffer,
): string {
  return encryptPageToken({
    context,
    backendPageToken: token,
  }, encryptionKey);
}

export function parsePageToken(
  token: string,
  context: string,
  encryptionKey: Buffer,
): PageCursor {
  let parsed: unknown;
  try {
    parsed = decryptPageToken(token, encryptionKey);
  } catch {
    throw new HttpError(400, 'Invalid page-token');
  }
  if (!isRecord(parsed) || parsed.context !== context) {
    throw new HttpError(400, 'Invalid page-token');
  }
  if (
    isStringArray(parsed.key) && parsed.backendPageToken === undefined &&
    (parsed.snapshotId === undefined || typeof parsed.snapshotId === 'string')
  ) {
    return {
      key: parsed.key,
      ...(typeof parsed.snapshotId === 'string' && {
        snapshotId: parsed.snapshotId,
      }),
    };
  }
  if (
    typeof parsed.backendPageToken === 'string' &&
    parsed.key === undefined && parsed.snapshotId === undefined
  ) {
    return { backendPageToken: parsed.backendPageToken };
  }
  throw new HttpError(400, 'Invalid page-token');
}

function encryptPageToken(value: unknown, key: Buffer): string {
  const iv = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', key, iv);
  cipher.setAAD(pageTokenAad);
  const ciphertext = Buffer.concat([
    cipher.update(JSON.stringify(value), 'utf8'),
    cipher.final(),
  ]);
  return [
    pageTokenVersion,
    iv.toString('base64url'),
    cipher.getAuthTag().toString('base64url'),
    ciphertext.toString('base64url'),
  ].join('.');
}

function decryptPageToken(token: string, key: Buffer): unknown {
  const [version, encodedIv, encodedTag, encodedCiphertext, extra] =
    token.split('.');
  if (
    version !== pageTokenVersion || !encodedIv || !encodedTag ||
    !encodedCiphertext || extra !== undefined
  ) {
    throw new HttpError(400, 'Invalid page-token');
  }
  const iv = Buffer.from(encodedIv, 'base64url');
  const tag = Buffer.from(encodedTag, 'base64url');
  const ciphertext = Buffer.from(encodedCiphertext, 'base64url');
  if (iv.byteLength !== 12 || tag.byteLength !== 16 || !ciphertext.length) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid page-token encoding');
  }
  const decipher = createDecipheriv('aes-256-gcm', key, iv);
  decipher.setAAD(pageTokenAad);
  decipher.setAuthTag(tag);
  const plaintext = Buffer.concat([
    decipher.update(ciphertext),
    decipher.final(),
  ]).toString('utf8');
  return JSON.parse(plaintext);
}
