import type {
  RestMetricResult,
  RestMetricsReport,
} from 'iceberg-typescript/rest';
import { HttpError, requiredString } from '../../shared/http-utils.js';
import {
  isRecord,
  isStringArray,
  isUnknownArray,
} from '../../shared/value-utils.js';

export function parseMetricsReport(value: unknown): RestMetricsReport {
  if (!isRecord(value)) {
    throw new HttpError(400, 'Expected a metrics report object');
  }
  const metrics = parseMetrics(value.metrics);
  const metadata = value.metadata === undefined
    ? undefined
    : parseStringMap(value.metadata, 'report metadata');
  const common = {
    'table-name': requiredString(value['table-name'], 'report table name'),
    'snapshot-id': longValue(value['snapshot-id'], 'report snapshot ID'),
    metrics,
    ...(metadata === undefined ? {} : { metadata }),
  };
  const reportType = requiredString(value['report-type'], 'report type');
  if (reportType === 'scan-report') {
    const filter = value.filter;
    if (typeof filter !== 'boolean' && !isRecord(filter)) {
      throw new HttpError(
        400,
        'scan report filter must be an object or boolean',
      );
    }
    const fieldIds = value['projected-field-ids'];
    if (!isUnknownArray(fieldIds)) {
      throw new HttpError(400, 'projected-field-ids must be an array');
    }
    return {
      ...common,
      'report-type': 'scan-report',
      filter,
      'schema-id': safeInteger(value['schema-id'], 'report schema ID'),
      'projected-field-ids': fieldIds.map((fieldId) =>
        safeInteger(fieldId, 'projected field ID')),
      'projected-field-names': parseStringArray(
        value['projected-field-names'],
        'projected field names',
      ),
    };
  }
  if (reportType === 'commit-report') {
    return {
      ...common,
      'report-type': 'commit-report',
      'sequence-number': longValue(
        value['sequence-number'],
        'report sequence number',
      ),
      operation: requiredString(value.operation, 'report operation'),
    };
  }
  throw new HttpError(
    406,
    'Unsupported metrics report type',
    'UnsupportedOperationException',
  );
}

function parseMetrics(value: unknown): Record<string, RestMetricResult> {
  if (!isRecord(value)) {
    throw new HttpError(400, 'report metrics must be an object');
  }
  const metrics = new Map<string, RestMetricResult>();
  for (const [name, candidate] of Object.entries(value)) {
    if (!isRecord(candidate)) {
      throw new HttpError(400, `metric ${name} must be an object`);
    }
    if (Object.hasOwn(candidate, 'unit')) {
      metrics.set(name, {
        unit: requiredString(candidate.unit, `metric ${name} unit`),
        value: longValue(candidate.value, `metric ${name} value`),
      });
      continue;
    }
    metrics.set(name, {
      'time-unit': requiredString(
        candidate['time-unit'],
        `metric ${name} time unit`,
      ),
      count: longValue(candidate.count, `metric ${name} count`),
      'total-duration': longValue(
        candidate['total-duration'],
        `metric ${name} total duration`,
      ),
    });
  }
  return Object.fromEntries(metrics);
}

function parseStringMap(
  value: unknown,
  label: string,
): Record<string, string> {
  if (!isRecord(value)) {
    throw new HttpError(400, `${label} must be an object`);
  }
  const result = new Map<string, string>();
  for (const [key, candidate] of Object.entries(value)) {
    if (typeof candidate !== 'string') {
      throw new HttpError(400, `${label} values must be strings`);
    }
    result.set(key, candidate);
  }
  return Object.fromEntries(result);
}

function parseStringArray(value: unknown, label: string): string[] {
  if (!isStringArray(value)) {
    throw new HttpError(400, `${label} must be an array of strings`);
  }
  return value;
}

function longValue(value: unknown, label: string): bigint | number {
  if (typeof value === 'bigint') {
    return value;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return value;
  }
  throw new HttpError(400, `${label} must be an integer`);
}

function safeInteger(value: unknown, label: string): number {
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return value;
  }
  if (
    typeof value === 'bigint' &&
    value >= BigInt(Number.MIN_SAFE_INTEGER) &&
    value <= BigInt(Number.MAX_SAFE_INTEGER)
  ) {
    return Number(value);
  }
  throw new HttpError(400, `${label} must be a safe integer`);
}
