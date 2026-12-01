import type { IncomingMessage } from 'node:http';
import { TLSSocket } from 'node:tls';
import { metrics } from '@opentelemetry/api';

const meter = metrics.getMeter('iceberg-catalog');
const requestDuration = meter.createHistogram(
  'http.server.request.duration',
  {
    unit: 's',
    description: 'Duration of HTTP server requests.',
  },
);
const activeRequests = meter.createUpDownCounter(
  'http.server.active_requests',
  {
    unit: '{request}',
    description: 'Number of active HTTP server requests.',
  },
);
const failedRequests = meter.createCounter(
  'iceberg.catalog.server.failed_requests',
  {
    unit: '{request}',
    description: 'HTTP requests with a server error or interrupted response.',
  },
);
const activeSqlRequests = meter.createUpDownCounter(
  'iceberg.catalog.sql.active_requests',
  {
    unit: '{request}',
    description: 'SQL requests currently executing.',
  },
);
const queuedSqlRequests = meter.createUpDownCounter(
  'iceberg.catalog.sql.queued_requests',
  {
    unit: '{request}',
    description: 'SQL requests waiting for an execution slot.',
  },
);
const rejectedSqlRequests = meter.createCounter(
  'iceberg.catalog.sql.queue_rejections',
  {
    unit: '{request}',
    description: 'SQL requests rejected because the queue is full.',
  },
);

const knownHttpMethods = new Set([
  'CONNECT',
  'DELETE',
  'GET',
  'HEAD',
  'OPTIONS',
  'PATCH',
  'POST',
  'PUT',
  'TRACE',
]);

export function startCatalogRequestMetrics(
  request: IncomingMessage,
): (
  statusCode: number | undefined,
  durationMs: number,
  failed: boolean,
) => void {
  const attributes = {
    'http.request.method': httpMethod(request.method),
    'url.scheme': request.socket instanceof TLSSocket ? 'https' : 'http',
  };
  activeRequests.add(1, attributes);
  let recorded = false;
  return (statusCode, durationMs, failed) => {
    if (recorded) {
      return;
    }
    recorded = true;
    requestDuration.record(Math.max(0, durationMs) / 1000, {
      ...attributes,
      ...(statusCode !== undefined && {
        'http.response.status_code': statusCode,
      }),
    });
    activeRequests.add(-1, attributes);
    if (failed) {
      failedRequests.add(1, attributes);
    }
  };
}

export function adjustCatalogSqlActiveRequests(delta: number): void {
  activeSqlRequests.add(delta);
}

export function adjustCatalogSqlQueuedRequests(delta: number): void {
  queuedSqlRequests.add(delta);
}

export function recordCatalogSqlQueueRejection(): void {
  rejectedSqlRequests.add(1);
}

function httpMethod(value: string | undefined): string {
  const method = value ?? '';
  return knownHttpMethods.has(method) ? method : '_OTHER';
}
