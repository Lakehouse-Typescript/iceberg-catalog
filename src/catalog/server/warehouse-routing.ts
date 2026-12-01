import type { IncomingMessage } from 'node:http';
import { HttpError } from '../../shared/http-utils.js';
import { decodeSegment } from '../rest/route-utils.js';

export function routeIdForRequest(
  request: IncomingMessage,
  defaultWarehouse: string,
  catalogNames: ReadonlyMap<string, string>,
): string {
  const url = new URL(request.url ?? '/', 'http://catalog.local');
  const segments = url.pathname.split('/').filter(Boolean);
  return configWarehouseId(request, url, segments, defaultWarehouse) ??
    managementWarehouseId(url, segments, catalogNames, defaultWarehouse) ??
    restWarehouseId(segments, defaultWarehouse);
}

export interface WarehouseRouteContext {
  readonly id: string;
  readonly defaultId: string;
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
  if (requestedWarehouse !== route.id) {
    throw new HttpError(404, 'Warehouse not found', 'NotFoundException');
  }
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
