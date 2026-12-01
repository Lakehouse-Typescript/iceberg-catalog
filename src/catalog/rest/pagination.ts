import { compareKeyParts } from '../../shared/key-order.js';
import { LruMap } from '../../shared/lru-map.js';
import { filterAuthorized } from '../access-control.js';
import type { Namespace, TableIdentifier } from 'iceberg-typescript/sql';
import type { CatalogPage, CatalogPageRequest } from '../types.js';
import { HttpError } from '../../shared/http-utils.js';
import { isRecord, isStringArray } from '../../shared/value-utils.js';

const maximumPageSnapshots = 64;
const maximumCachedPageEntries = 100_000;
const maximumCachedPageBytes = 16 * 1024 * 1024;
const pageSnapshotLifetimeMs = 5 * 60_000;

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

export function createPageSnapshotCache(): PageSnapshotCache {
  return new LruMap(
    maximumPageSnapshots,
    maximumCachedPageEntries,
    (snapshot) => snapshot.values.length,
    maximumCachedPageBytes,
    estimatedPageSnapshotBytes,
  );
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

function pageSize(rawPageSize: string | null): number {
  if (rawPageSize === null) {
    return 100;
  }
  const parsedPageSize = Number(rawPageSize);
  if (!Number.isSafeInteger(parsedPageSize) || parsedPageSize < 1) {
    throw new HttpError(400, 'page-size must be a positive safe integer');
  }
  return Math.min(parsedPageSize, 1000);
}

function readPageRequest(url: URL): PageRequest | undefined {
  const hasToken = url.searchParams.has('pageToken') ||
    url.searchParams.has('page-token');
  const hasSize = url.searchParams.has('pageSize') ||
    url.searchParams.has('page-size');
  const sizeValue = url.searchParams.has('pageSize')
    ? url.searchParams.get('pageSize')
    : url.searchParams.get('page-size');
  if (!hasToken) {
    if (hasSize) {
      pageSize(sizeValue);
    }
    return;
  }
  const token = url.searchParams.has('pageToken')
    ? url.searchParams.get('pageToken')
    : url.searchParams.get('page-token');
  return { token, size: pageSize(sizeValue) };
}

function parsePageToken(token: string, context: string): PageCursor {
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(token, 'base64url').toString('utf8'));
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
  snapshotId?: string,
): string {
  return Buffer.from(JSON.stringify({
    context,
    key,
    ...(snapshotId && { snapshotId }),
  }), 'utf8').toString('base64url');
}

function backendPageToken(context: string, token: string): string {
  return Buffer.from(JSON.stringify({
    context,
    backendPageToken: token,
  }), 'utf8').toString('base64url');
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
  access?: PageAccess<T>,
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
  access?: PageAccess<T>,
): Promise<PageResult<T>> {
  const parsedCursor = request.token === null || request.token === ''
    ? undefined
    : parsePageToken(request.token, context);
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
  const start = cursor ? firstAfter(snapshot, cursor.key, keyOf) : 0;
  const candidates = snapshot.slice(start, start + request.size);
  const authorized = access
    ? await filterAuthorized(candidates, access.isAllowed)
    : candidates;
  if (access && !cursor && !authorized.length) {
    await access.onEmpty();
  }
  const lastCandidate = candidates.at(-1);
  const hasNextPage = start + candidates.length < snapshot.length;
  return {
    values: [...authorized],
    nextPageToken: hasNextPage && lastCandidate !== undefined
      ? pageToken(context, keyOf(lastCandidate))
      : null,
  };
}

async function backendPageValues<T>(
  context: string,
  request: PageRequest,
  cursor: string,
  loadPage: PageLoader<T>,
  isValue: (candidate: unknown) => candidate is T,
  access?: PageAccess<T>,
): Promise<PageResult<T>> {
  const page = await loadPage({
    pageToken: cursor,
    pageSize: request.size,
  });
  if (!isPageValueArray(page.values, isValue)) {
    throw new HttpError(500, 'Catalog returned an invalid page');
  }
  const values = access
    ? await filterAuthorized(page.values, access.isAllowed)
    : [...page.values];
  if (access && !values.length && page.nextPageToken === null) {
    await access.onEmpty();
  }
  return {
    values,
    nextPageToken: page.nextPageToken === null
      ? null
      : backendPageToken(context, page.nextPageToken),
  };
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
): Promise<PageResult<T>> {
  const request = readPageRequest(url);
  if (!request) {
    return allValues(loadValues, access);
  }
  if (loadPage) {
    const cursor = request.token === null || request.token === ''
      ? undefined
      : parsePageToken(request.token, context);
    if (!cursor || 'backendPageToken' in cursor) {
      return backendPageValues(
        context,
        request,
        cursor?.backendPageToken ?? '',
        loadPage,
        isValue,
        access,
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
  );
}
