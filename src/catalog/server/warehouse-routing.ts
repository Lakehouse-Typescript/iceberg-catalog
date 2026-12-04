import type { IncomingMessage } from 'node:http';
import { HttpError } from '../../shared/http-utils.js';
import {
  assertNoEmptyPathSegments,
  decodeSegment,
} from '../rest/route-utils.js';

const unprefixedRestRoutes = new Set([
  'config',
  'namespaces',
  'tables',
  'transactions',
  'views',
  'oauth',
]);

export function routeIdForRequest(
  request: IncomingMessage,
  defaultWarehouse: string,
  catalogNames: ReadonlyMap<string, string>,
): string {
  let url: URL;
  try {
    url = new URL(request.url ?? '/', 'http://catalog.local');
  } catch {
    throw new HttpError(
      400,
      'Invalid request URL',
      'BadRequestException',
    );
  }
  assertNoEmptyPathSegments(url.pathname);
  const segments = url.pathname.split('/').filter(Boolean);
  return configWarehouseId(request, url, segments, defaultWarehouse) ??
    managementWarehouseId(url, segments, catalogNames, defaultWarehouse) ??
    restWarehouseId(segments, defaultWarehouse);
}

export interface WarehouseRouteContext {
  readonly id: string;
  readonly defaultId: string;
  readonly registryManaged?: boolean;
}

export function isValidWarehouseRouteId(value: string): boolean {
  return /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/u.test(value) &&
    value !== '.' && value !== '..';
}

export function validateWarehouseConfigSelection(
  route: WarehouseRouteContext | undefined,
  request: IncomingMessage,
  url: URL,
): void {
  const segments = url.pathname.split('/').filter(Boolean);
  if (
    !route || request.method !== 'GET' || segments.length !== 2 ||
    segments[0] !== 'v1' || segments[1] !== 'config'
  ) {
    return;
  }
  const references = url.searchParams.getAll('warehouse');
  if (references.length > 1) {
    throw new HttpError(
      400,
      'Warehouse parameter must be provided once',
      'BadRequestException',
    );
  }
  const requestedWarehouse = references[0] ?? route.defaultId;
  if (route.registryManaged) {
    return;
  }
  if (requestedWarehouse !== route.id) {
    throw new HttpError(404, 'Warehouse not found', 'NotFoundException');
  }
}

export function warehouseReferenceForRequest(
  request: IncomingMessage,
): string | undefined {
  let url: URL;
  try {
    url = new URL(request.url ?? '/', 'http://catalog.local');
  } catch {
    return;
  }
  const segments = url.pathname.split('/').filter(Boolean);
  return configWarehouseReference(request, url, segments) ??
    restWarehouseReference(segments) ??
    managementWarehouseReference(url, segments);
}

export function isWarehouseManagementActionRequest(
  request: IncomingMessage,
): boolean {
  let url: URL;
  try {
    url = new URL(request.url ?? '/', 'http://catalog.local');
  } catch {
    return false;
  }
  const segments = url.pathname.split('/').filter(Boolean);
  return segments[0] === 'management' && segments[1] === 'v1' &&
    segments[2] === 'warehouse' && segments[3] !== undefined &&
    segments.length === 5 && isWarehouseAction(segments[4]);
}

export function warehouseManagementActionReference(
  request: IncomingMessage,
): string | undefined {
  if (
    request.method !== 'POST' ||
    !isWarehouseManagementActionRequest(request)
  ) {
    return;
  }
  let url: URL;
  try {
    url = new URL(request.url ?? '/', 'http://catalog.local');
  } catch {
    return;
  }
  const reference = url.pathname.split('/').filter(Boolean)[3];
  return reference === undefined ? undefined : decodeReference(reference);
}

function configWarehouseReference(
  request: IncomingMessage,
  url: URL,
  segments: readonly string[],
): string | undefined {
  if (
    request.method === 'GET' && segments.length === 2 &&
    segments[0] === 'v1' && segments[1] === 'config'
  ) {
    const references = url.searchParams.getAll('warehouse');
    return references.length === 1 && references[0]
      ? references[0]
      : undefined;
  }
}

function restWarehouseReference(
  segments: readonly string[],
): string | undefined {
  if (segments[0] === 'v1' && segments.length >= 3 && segments[1]) {
    if (!unprefixedRestRoutes.has(segments[1])) {
      return decodeReference(segments[1]);
    }
    return undefined;
  }
}

function managementWarehouseReference(
  url: URL,
  segments: readonly string[],
): string | undefined {
  if (segments[0] !== 'management' || segments[1] !== 'v1') {
    return undefined;
  }
  return catalogManagementWarehouseReference(segments) ??
    auditManagementWarehouseReference(url, segments) ??
    warehouseManagementWarehouseReference(segments);
}

function catalogManagementWarehouseReference(
  segments: readonly string[],
): string | undefined {
  if (segments[2] === 'catalog' && segments[3] && segments.length >= 5) {
    return decodeReference(segments[3]);
  }
}

function auditManagementWarehouseReference(
  url: URL,
  segments: readonly string[],
): string | undefined {
  if (segments[2] === 'audit-events') {
    const references = url.searchParams.getAll('catalogId');
    return references.length === 1 && references[0]
      ? references[0]
      : undefined;
  }
}

function warehouseManagementWarehouseReference(
  segments: readonly string[],
): string | undefined {
  if (
    segments[2] === 'warehouse' && segments[3] && segments.length >= 5 &&
    !isWarehouseAction(segments[4])
  ) {
    return decodeReference(segments[3]);
  }
}

function isWarehouseAction(value: string | undefined): boolean {
  return value === 'rename' || value === 'activate' || value === 'deactivate';
}

function configWarehouseId(
  request: IncomingMessage,
  url: URL,
  segments: readonly string[],
  defaultWarehouse: string,
): string | undefined {
  if (
    request.method !== 'GET' || segments.length !== 2 ||
    segments[0] !== 'v1' || segments[1] !== 'config'
  ) {
    return;
  }
  const references = url.searchParams.getAll('warehouse');
  return references.length === 1
    ? references[0] ?? defaultWarehouse
    : defaultWarehouse;
}

function managementWarehouseId(
  url: URL,
  segments: readonly string[],
  catalogNames: ReadonlyMap<string, string>,
  defaultWarehouse: string,
): string | undefined {
  if (segments[0] !== 'management' || segments[1] !== 'v1') {
    return;
  }
  if (segments[2] === 'warehouse' || segments[2] === 'catalog') {
    return routeIdForManagementName(
      segments[3],
      catalogNames,
      defaultWarehouse,
    );
  }
  if (segments[2] !== 'audit-events') {
    return;
  }
  const references = url.searchParams.getAll('catalogId');
  return references.length === 1
    ? catalogNames.get(references[0] ?? '') ?? defaultWarehouse
    : undefined;
}

function routeIdForManagementName(
  encodedName: string | undefined,
  catalogNames: ReadonlyMap<string, string>,
  defaultWarehouse: string,
): string {
  if (!encodedName) {
    return defaultWarehouse;
  }
  try {
    return catalogNames.get(decodeSegment(encodedName)) ?? defaultWarehouse;
  } catch {
    return defaultWarehouse;
  }
}

function restWarehouseId(
  segments: readonly string[],
  defaultWarehouse: string,
): string {
  return segments[0] === 'v1' && segments[1]
    ? segments[1]
    : defaultWarehouse;
}

function decodeReference(value: string): string | undefined {
  try {
    return decodeSegment(value);
  } catch {
    return;
  }
}
