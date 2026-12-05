import { assertSafeIdentifier } from '../locations.js';
import { HttpError, readJson } from '../../shared/http-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  decodeSegment,
  empty,
  identifier,
  loadTableHandle,
} from './route-utils.js';
import { parseMetricsReport } from './metrics-report.js';
import { createServerFetchRequest } from './server-rest-bridge.js';

export async function namespaceMetricsRoute(
  context: NamespaceRouteContext,
  namespace: string[],
): Promise<boolean> {
  const { path, request, options } = context;
  if (
    path.length !== 5 || path[2] !== 'tables' || path[4] !== 'metrics' ||
    request.method !== 'POST'
  ) {
    return false;
  }
  const reportMetrics = options.reportMetrics;
  if (!reportMetrics) {
    throw new HttpError(
      406,
      'Metrics reporting is not enabled',
      'UnsupportedOperationException',
    );
  }
  const tableName = path[3];
  if (tableName === undefined) {
    throw new HttpError(404, 'Route not found', 'NotFoundException');
  }
  const id = identifier(namespace, decodeSegment(tableName));
  assertSafeIdentifier(id);
  await context.authorize('write', { kind: 'table', identifier: id });
  const body = await readJson(
    request,
    context.maximumBytes,
    true,
    context.signal,
  );
  const report = parseMetricsReport(body);
  await loadTableHandle(options.catalog, id, context.signal);
  await reportMetrics({
    request: createServerFetchRequest(context),
    identifier: id,
    report,
    signal: context.signal,
  });
  empty(context.response);
  return true;
}
