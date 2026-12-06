import { HttpError, readJson } from '../../shared/http-utils.js';
import type { NamespaceRouteContext } from './context.js';
import {
  empty,
  identifierFromPath,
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
  const id = identifierFromPath(namespace, path[3]);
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
