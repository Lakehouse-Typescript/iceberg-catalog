import { metrics } from '@opentelemetry/api';
import type { Counter, Histogram } from '@opentelemetry/api';

interface MetadataValidationMetricInstruments {
  readonly duration: Histogram;
  readonly cacheLookups: Counter;
}

type MeterProvider = ReturnType<typeof metrics.getMeterProvider>;
const instrumentsByProvider = new WeakMap<
  MeterProvider,
  MetadataValidationMetricInstruments
>();

function metadataValidationMetricInstruments():
  MetadataValidationMetricInstruments {
  const provider = metrics.getMeterProvider();
  const existing = instrumentsByProvider.get(provider);
  if (existing) {
    return existing;
  }
  const meter = provider.getMeter('iceberg-catalog');
  const instruments: MetadataValidationMetricInstruments = {
    duration: meter.createHistogram(
      'iceberg.catalog.metadata.validation.duration',
      {
        unit: 's',
        description: 'Elapsed time for table metadata validation requests.',
        advice: {
          explicitBucketBoundaries: [
            0.005,
            0.01,
            0.025,
            0.05,
            0.1,
            0.25,
            0.5,
            1,
            2.5,
            5,
            10,
            30,
            60,
          ],
        },
      },
    ),
    cacheLookups: meter.createCounter(
      'iceberg.catalog.metadata.validation.cache_lookups',
      {
        unit: '{lookup}',
        description: 'In-memory metadata validation cache lookups.',
      },
    ),
  };
  instrumentsByProvider.set(provider, instruments);
  return instruments;
}

export function recordMetadataValidationDuration(
  durationMs: number,
  outcome: 'success' | 'error',
): void {
  metadataValidationMetricInstruments().duration.record(
    Math.max(0, durationMs) / 1_000,
    { outcome },
  );
}

export function recordMetadataValidationCacheLookup(hit: boolean): void {
  metadataValidationMetricInstruments().cacheLookups.add(1, {
    result: hit ? 'hit' : 'miss',
  });
}

export async function withMetadataValidationMetrics<T>(
  operation: () => Promise<T>,
): Promise<T> {
  const startedAt = performance.now();
  try {
    const result = await operation();
    recordMetadataValidationDuration(performance.now() - startedAt, 'success');
    return result;
  } catch (error) {
    recordMetadataValidationDuration(performance.now() - startedAt, 'error');
    throw error;
  }
}
