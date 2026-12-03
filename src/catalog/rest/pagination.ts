import {
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes,
} from 'node:crypto';
import { compareKeyParts } from '../../shared/key-order.js';
import { LruMap } from '../../shared/lru-map.js';
import { filterAuthorized } from '../access-control.js';
import { IcebergError } from 'iceberg-typescript';
import type { Namespace, TableIdentifier } from 'iceberg-typescript/sql';
import type {
  CatalogPage,
  CatalogPageRequest,
  CatalogRestLimits,
  IcebergCatalogBackend,
} from '../types.js';
import { canonicalStorageLocation } from '../locations.js';
import { HttpError } from '../../shared/http-utils.js';
import { isRecord, isStringArray } from '../../shared/value-utils.js';

const maximumPageSnapshots = 64;
const maximumCachedPageEntries = 100_000;
const maximumCachedPageBytes = 16 * 1024 * 1024;
const pageSnapshotLifetimeMs = 5 * 60_000;
const pageTokenVersion = 'v1';
const pageTokenAad = Buffer.from('iceberg-catalog-page-token:v1');
const processPageTokenKey = randomBytes(32);
const defaultPageSize = 100;
const maximumPageSize = 1000;

interface PageSnapshot {
  context: string;
  values: readonly unknown[];
  expiresAt: number;
}

interface SnapshotPageCursor {
  key: readonly string[];
  snapshotId?: string;
}

interface BackendPageCursor {
  backendPageToken: string;
}

type PageCursor = SnapshotPageCursor | BackendPageCursor;

type PageLoader<T> = (
  request: CatalogPageRequest,
) => CatalogPage<T> | Promise<CatalogPage<T>>;

export interface PageAccess<T> {
  isAllowed(item: T): Promise<boolean>;
  onEmpty(): Promise<void>;
}

interface PageRequest {
  token: string | null;
  size: number;
}

interface PageResult<T> {
  values: T[];
  nextPageToken: string | null;
}

export type PageSnapshotCache = LruMap<string, PageSnapshot>;
const pageTokenKeys = new WeakMap<PageSnapshotCache, Buffer>();

export function catalogPageContext(
  catalog: Pick<IcebergCatalogBackend, 'name' | 'warehouse'>,
  listing: string,
): string {
  return JSON.stringify([
    catalog.name,
    canonicalStorageLocation(catalog.warehouse),
    listing,
  ]);
}

function estimatedStringArrayBytes(values: readonly string[]): number {
  return 32 + values.length * 8 + values.reduce(
    (bytes, value) => bytes + value.length * 2,
    0,
  );
}

function estimatedPageSnapshotBytes(
  snapshot: PageSnapshot,
  key: string,
): number {
  let bytes = 96 + key.length * 2 + snapshot.context.length * 2 +
    snapshot.values.length * 8;
  for (const value of snapshot.values) {
    if (isNamespace(value)) {
      bytes += estimatedStringArrayBytes(value);
    } else if (isTableIdentifier(value)) {
      bytes += 64 + value.name.length * 2 +
        estimatedStringArrayBytes(value.namespace);
    } else {
      bytes += 64;
    }
  }
  return bytes;
}

export function createPageSnapshotCache(
  encryptionKey?: string,
): PageSnapshotCache {
  if (
    encryptionKey !== undefined &&
    (typeof encryptionKey !== 'string' || Buffer.byteLength(encryptionKey) < 32)
  ) {
    throw new TypeError(
      'pageTokenEncryptionKey must contain at least 32 bytes',
    );
  }
  const cache = new LruMap(
    maximumPageSnapshots,
    maximumCachedPageEntries,
    (snapshot) => snapshot.values.length,
    maximumCachedPageBytes,
    estimatedPageSnapshotBytes,
  );
  pageTokenKeys.set(
    cache,
    encryptionKey === undefined
      ? processPageTokenKey
      : createHash('sha256').update(encryptionKey).digest(),
  );
  return cache;
}

function tokenKey(pageSnapshots: PageSnapshotCache): Buffer {
  return pageTokenKeys.get(pageSnapshots) ?? processPageTokenKey;
}

export function isNamespace(candidate: unknown): candidate is Namespace {
  return isStringArray(candidate);
}

export function isTableIdentifier(
  candidate: unknown,
): candidate is TableIdentifier {
  return isRecord(candidate) && isStringArray(candidate.namespace) &&
    typeof candidate.name === 'string';
}

function cachedPageSnapshot<T>(
  pageSnapshots: PageSnapshotCache,
  id: string | undefined,
  context: string,
  isValue: (candidate: unknown) => candidate is T,
): readonly T[] | undefined {
  if (!id) {
    return;
  }
  const snapshot = pageSnapshots.get(id);
  if (!snapshot) {
    return;
  }
  if (snapshot.expiresAt <= Date.now()) {
    pageSnapshots.delete(id);
    return;
  }
  if (snapshot.context !== context) {
    return;
  }
  pageSnapshots.set(id, {
    ...snapshot,
    expiresAt: Date.now() + pageSnapshotLifetimeMs,
  });
  return isPageValueArray(snapshot.values, isValue)
    ? snapshot.values
    : undefined;
}

function isPageValueArray<T>(
  values: readonly unknown[],
  isValue: (candidate: unknown) => candidate is T,
): values is readonly T[] {
  return values.every(isValue);
}

function pageSize(
  rawPageSize: string | null,
  limits: CatalogRestLimits | undefined,
): number {
  const maximum = limits?.maxPageSize ?? maximumPageSize;
  if (rawPageSize === null) {
    return Math.min(limits?.defaultPageSize ?? defaultPageSize, maximum);
  }
  const parsedPageSize = Number(rawPageSize);
  if (!Number.isSafeInteger(parsedPageSize) || parsedPageSize < 1) {
    throw new HttpError(400, 'page-size must be a positive safe integer');
  }
  return Math.min(parsedPageSize, maximum);
}

function readPageRequest(
  url: URL,
  limits: CatalogRestLimits | undefined,
): PageRequest | undefined {
  const hasToken = url.searchParams.has('pageToken') ||
    url.searchParams.has('page-token');
  const hasSize = url.searchParams.has('pageSize') ||
    url.searchParams.has('page-size');
  const sizeValue = url.searchParams.has('pageSize')
    ? url.searchParams.get('pageSize')
    : url.searchParams.get('page-size');
  if (!hasToken) {
    if (hasSize) {
      return { token: '', size: pageSize(sizeValue, limits) };
    }
    return;
  }
  const token = url.searchParams.has('pageToken')
    ? url.searchParams.get('pageToken')
    : url.searchParams.get('page-token');
  return { token, size: pageSize(sizeValue, limits) };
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
  try {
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
  } catch {
    throw new HttpError(400, 'Invalid page-token');
  }
}

function parsePageToken(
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
  if (isStringArray(parsed.key) &&
    parsed.backendPageToken === undefined &&
    (parsed.snapshotId === undefined ||
      typeof parsed.snapshotId === 'string')) {
    return {
      key: parsed.key,
      ...(typeof parsed.snapshotId === 'string' && {
        snapshotId: parsed.snapshotId,
      }),
    };
  }
  if (typeof parsed.backendPageToken === 'string' &&
    parsed.key === undefined && parsed.snapshotId === undefined) {
    return { backendPageToken: parsed.backendPageToken };
  }
  throw new HttpError(400, 'Invalid page-token');
}

function pageToken(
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

function backendPageToken(
  context: string,
  token: string,
  encryptionKey: Buffer,
): string {
  return encryptPageToken({
    context,
    backendPageToken: token,
  }, encryptionKey);
}

function sortedSnapshot<T>(
  values: readonly T[],
  keyOf: (item: T) => readonly string[],
): readonly T[] {
  let previous: readonly string[] | undefined;
  for (const item of values) {
    const key = keyOf(item);
    if (previous !== undefined && compareKeyParts(previous, key) > 0) {
      return [...values].sort((left, right) =>
        compareKeyParts(keyOf(left), keyOf(right)));
    }
    previous = key;
  }
  return values;
}

function firstAfter<T>(
  values: readonly T[],
  key: readonly string[],
  keyOf: (item: T) => readonly string[],
): number {
  let low = 0;
  let high = values.length;
  while (low < high) {
    const middle = low + Math.floor((high - low) / 2);
    const item = values[middle];
    if (item === undefined) {
      return low;
    }
    if (compareKeyParts(keyOf(item), key) > 0) {
      high = middle;
    } else {
      low = middle + 1;
    }
  }
  return low;
}

async function allValues<T>(
  loadValues: () => Promise<readonly T[]>,
  access: PageAccess<T> | undefined,
): Promise<PageResult<T>> {
  const values = await loadValues();
  const visible = access
    ? await filterAuthorized(values, access.isAllowed)
    : values;
  if (access && !visible.length) {
    await access.onEmpty();
  }
  return { values: [...visible], nextPageToken: null };
}

async function pageValues<T>(
  pageSnapshots: PageSnapshotCache,
  context: string,
  request: PageRequest,
  loadValues: () => Promise<readonly T[]>,
  isValue: (candidate: unknown) => candidate is T,
  keyOf: (item: T) => readonly string[],
  access: PageAccess<T> | undefined,
  encryptionKey: Buffer,
): Promise<PageResult<T>> {
  const parsedCursor = request.token === null || request.token === ''
    ? undefined
    : parsePageToken(
      request.token,
      context,
      encryptionKey,
    );
  if (parsedCursor && 'backendPageToken' in parsedCursor) {
    throw new HttpError(400, 'Invalid page-token');
  }
  const cursor = parsedCursor;
  const cached = cachedPageSnapshot(
    pageSnapshots,
    cursor?.snapshotId,
    context,
    isValue,
  );
  const snapshot = cached ?? sortedSnapshot(await loadValues(), keyOf);
  let snapshotId = cached ? cursor?.snapshotId : undefined;
  if (!cached) {
    snapshotId = cursor?.snapshotId ??
      randomBytes(16).toString('base64url');
    pageSnapshots.set(snapshotId, {
      context,
      values: [...snapshot],
      expiresAt: Date.now() + pageSnapshotLifetimeMs,
    });
    if (!pageSnapshots.has(snapshotId)) {
      snapshotId = undefined;
    }
  }
  const start = cursor ? firstAfter(snapshot, cursor.key, keyOf) : 0;
  let candidates: readonly T[] = [];
  let authorized: readonly T[] = [];
  let end = start;
  do {
    candidates = snapshot.slice(end, end + request.size);
    end += candidates.length;
    authorized = access
      ? await filterAuthorized(candidates, access.isAllowed)
      : candidates;
  } while (access && !authorized.length && end < snapshot.length);
  if (
    access && !authorized.length && !cursor && end === snapshot.length
  ) {
    await access.onEmpty();
  }
  const lastCandidate = candidates.at(-1);
  const hasNextPage = end < snapshot.length;
  return {
    values: [...authorized],
    nextPageToken: hasNextPage && lastCandidate !== undefined
      ? pageToken(context, keyOf(lastCandidate), snapshotId, encryptionKey)
      : null,
  };
}

async function backendPageValues<T>(
  context: string,
  request: PageRequest,
  cursor: string,
  loadPage: PageLoader<T>,
  isValue: (candidate: unknown) => candidate is T,
  access: PageAccess<T> | undefined,
  encryptionKey: Buffer,
): Promise<PageResult<T>> {
  let pageToken = cursor;
  const seenTokens = new Set([cursor]);
  while (true) {
    const page = await loadPage({
      pageToken,
      pageSize: request.size,
    });
    if (!isPageValueArray(page.values, isValue)) {
      throw new HttpError(500, 'Catalog returned an invalid page');
    }
    const values = access
      ? await filterAuthorized(page.values, access.isAllowed)
      : [...page.values];
    if (access && values.length === 0 && page.nextPageToken !== null) {
      if (seenTokens.has(page.nextPageToken)) {
        throw new HttpError(500, 'Catalog page listing did not advance');
      }
      seenTokens.add(page.nextPageToken);
      pageToken = page.nextPageToken;
      continue;
    }
    if (access && !cursor && !values.length) {
      await access.onEmpty();
    }
    return {
      values,
      nextPageToken: page.nextPageToken === null
        ? null
        : backendPageToken(context, page.nextPageToken, encryptionKey),
    };
  }
}

export async function paginated<T>(
  pageSnapshots: PageSnapshotCache,
  url: URL,
  loadValues: () => Promise<readonly T[]>,
  context: string,
  isValue: (candidate: unknown) => candidate is T,
  keyOf: (item: T) => readonly string[],
  access?: PageAccess<T>,
  loadPage?: PageLoader<T>,
  limits?: CatalogRestLimits,
): Promise<PageResult<T>> {
  const request = readPageRequest(url, limits);
  if (!request) {
    return allValues(loadValues, access);
  }
  const encryptionKey = tokenKey(pageSnapshots);
  if (loadPage) {
    const cursor = request.token === null || request.token === ''
      ? undefined
      : parsePageToken(request.token, context, encryptionKey);
    if (!cursor || 'backendPageToken' in cursor) {
      return backendPageValues(
        context,
        request,
        cursor?.backendPageToken ?? '',
        loadPage,
        isValue,
        access,
        encryptionKey,
      );
    }
  }
  return pageValues(
    pageSnapshots,
    context,
    request,
    loadValues,
    isValue,
    keyOf,
    access,
    encryptionKey,
  );
}
