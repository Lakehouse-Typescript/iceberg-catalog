import type { IncomingMessage } from 'node:http';
import { TLSSocket } from 'node:tls';
import { metrics } from '@opentelemetry/api';
import type { Counter, Histogram, UpDownCounter } from '@opentelemetry/api';

interface CatalogMetricInstruments {
  requestDuration: Histogram;
  activeRequests: UpDownCounter;
  failedRequests: Counter;
  activeSqlRequests: UpDownCounter;
  queuedSqlRequests: UpDownCounter;
  rejectedSqlRequests: Counter;
}

type MeterProvider = ReturnType<typeof metrics.getMeterProvider>;
const instrumentsByProvider = new WeakMap<
  MeterProvider,
  CatalogMetricInstruments
>();

function catalogMetricInstruments(): CatalogMetricInstruments {
  const provider = metrics.getMeterProvider();
  const existing = instrumentsByProvider.get(provider);
  if (existing) {
    return existing;
  }
  const meter = provider.getMeter('iceberg-catalog');
  const instruments: CatalogMetricInstruments = {
    requestDuration: meter.createHistogram(
      'http.server.request.duration',
      {
        unit: 's',
        description: 'Duration of HTTP server requests.',
        advice: {
          explicitBucketBoundaries: [
            0.005,
            0.01,
            0.025,
            0.05,
            0.075,
            0.1,
            0.25,
            0.5,
            0.75,
            1,
            2.5,
            5,
            10,
          ],
        },
      },
    ),
    activeRequests: meter.createUpDownCounter(
      'http.server.active_requests',
      {
        unit: '{request}',
        description: 'Number of active HTTP server requests.',
      },
    ),
    failedRequests: meter.createCounter(
      'iceberg.catalog.server.failed_requests',
      {
        unit: '{request}',
        description: 'Server errors and interrupted HTTP responses.',
      },
    ),
    activeSqlRequests: meter.createUpDownCounter(
      'iceberg.catalog.sql.active_requests',
      {
        unit: '{request}',
        description: 'SQL requests currently executing.',
      },
    ),
    queuedSqlRequests: meter.createUpDownCounter(
      'iceberg.catalog.sql.queued_requests',
      {
        unit: '{request}',
        description: 'SQL requests waiting for an execution slot.',
      },
    ),
    rejectedSqlRequests: meter.createCounter(
      'iceberg.catalog.sql.queue_rejections',
      {
        unit: '{request}',
        description: 'SQL requests rejected because the queue is full.',
      },
    ),
  };
  instrumentsByProvider.set(provider, instruments);
  return instruments;
}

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
  const instruments = catalogMetricInstruments();
  const attributes = {
    'http.request.method': httpMethod(request.method),
    'url.scheme': request.socket instanceof TLSSocket ||
        Reflect.get(request.socket, 'encrypted') === true
      ? 'https'
      : 'http',
  };
  instruments.activeRequests.add(1, attributes);
  let recorded = false;
  return (statusCode, durationMs, failed) => {
    if (recorded) {
      return;
    }
    recorded = true;
    instruments.requestDuration.record(Math.max(0, durationMs) / 1000, {
      ...attributes,
      ...(statusCode !== undefined && {
        'http.response.status_code': statusCode,
      }),
    });
    instruments.activeRequests.add(-1, attributes);
    if (failed) {
      instruments.failedRequests.add(1, attributes);
    }
  };
}

export function adjustCatalogSqlActiveRequests(delta: number): void {
  catalogMetricInstruments().activeSqlRequests.add(delta);
}

export function adjustCatalogSqlQueuedRequests(delta: number): void {
  catalogMetricInstruments().queuedSqlRequests.add(delta);
}

export function recordCatalogSqlQueueRejection(): void {
  catalogMetricInstruments().rejectedSqlRequests.add(1);
}

function httpMethod(value: string | undefined): string {
  const method = value ?? '';
  return knownHttpMethods.has(method) ? method : '_OTHER';
}
