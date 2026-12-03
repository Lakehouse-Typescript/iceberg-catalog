import type { Namespace } from 'iceberg-typescript/sql';
import type { NamespaceRouteContext } from './context.js';
import { assertSafeIdentifier } from '../locations.js';
import {
  HttpError,
  assertJsonContentType,
  readBody,
} from '../../shared/http-utils.js';
import {
  decodeSegment,
  identifier,
  loadValidatedTable,
} from './route-utils.js';
import {
  forwardServerRestRequest,
  sendServerRestResponse,
} from './server-rest-bridge.js';

type ScanOperation = 'plan' | 'read-plan' | 'cancel-plan' | 'fetch-tasks';

function scanOperation(
  path: readonly string[],
  method: string,
  deferred: boolean,
): ScanOperation | undefined {
  if (
    path.length === 5 && path[2] === 'tables' && path[4] === 'plan' &&
    method === 'POST'
  ) {
    return 'plan';
  }
  if (
    deferred && path.length === 6 && path[2] === 'tables' &&
    path[4] === 'plan' && path[5]
  ) {
    if (method === 'GET') {
      return 'read-plan';
    }
    if (method === 'DELETE') {
      return 'cancel-plan';
    }
  }
  if (
    deferred && path.length === 5 && path[2] === 'tables' &&
    path[4] === 'tasks' && method === 'POST'
  ) {
    return 'fetch-tasks';
  }
  return;
}

function assertScanCapableTable(table: unknown): void {
  if (
    table === null || typeof table !== 'object' ||
    !('planFiles' in table) || typeof table.planFiles !== 'function'
  ) {
    throw new HttpError(
      406,
      'This catalog backend does not support server-side scan planning',
      'UnsupportedOperationException',
    );
  }
}

export async function namespaceScanPlanningRoute(
  context: NamespaceRouteContext,
  namespace: Namespace,
): Promise<boolean> {
  const { path, request, options } = context;
  const scanPlanning = options.scanPlanning || undefined;
  if (!scanPlanning) {
    return false;
  }
  const operation = scanOperation(
    path,
    request.method ?? 'GET',
    scanPlanning.store !== undefined,
  );
  if (!operation) {
    return false;
  }

  const tableName = path[3];
  if (tableName === undefined) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  const id = identifier(namespace, decodeSegment(tableName));
  assertSafeIdentifier(id);
  await context.authorize(
    operation === 'cancel-plan' ? 'write' : 'read',
    { kind: 'table', identifier: id },
  );

  if (operation === 'plan') {
    const table = await loadValidatedTable(
      options.catalog,
      id,
      context.signal,
      context.validateTable,
    );
    assertScanCapableTable(table);
  }

  const body = operation === 'plan' || operation === 'fetch-tasks'
    ? await readJsonScanBody(request, context.maximumBytes, context.signal)
    : undefined;
  await sendServerRestResponse(
    context,
    await forwardServerRestRequest(context, body),
  );
  return true;
}

async function readJsonScanBody(
  request: NamespaceRouteContext['request'],
  maximumBytes: number,
  signal: AbortSignal,
): Promise<Buffer> {
  assertJsonContentType(request);
  return await readBody(request, maximumBytes, signal);
}
