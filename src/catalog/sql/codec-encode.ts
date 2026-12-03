import {
  formatDate,
  formatDecimal,
  formatTimestamp,
} from 'iceberg-sql';
import { isRecord } from '../../shared/value-utils.js';
import {
  hasExactKeys,
  maximumSqlDecimalScale,
} from './codec-common.js';

function encodeNonFiniteNumber(number: number): unknown | undefined {
  if (Object.is(number, -0)) {
    return { $type: 'double', value: '-0' };
  }
  if (Number.isFinite(number)) {
    return;
  }
  let encodedValue: string;
  if (Number.isNaN(number)) {
    encodedValue = 'NaN';
  } else if (number > 0) {
    encodedValue = 'Infinity';
  } else {
    encodedValue = '-Infinity';
  }
  return { $type: 'double', value: encodedValue };
}

function isTimestampValue(
  record: Record<string, unknown>,
): record is Record<string, unknown> & {
  kind: 'timestamp';
  epochNanoseconds: bigint;
  withTimeZone: boolean;
} {
  return record.kind === 'timestamp' &&
    typeof record.epochNanoseconds === 'bigint' &&
    typeof record.withTimeZone === 'boolean' &&
    (hasExactKeys(record, ['kind', 'epochNanoseconds', 'withTimeZone']) ||
      (record.formatZone === true && hasExactKeys(record, [
        'kind', 'epochNanoseconds', 'withTimeZone', 'formatZone',
      ])));
}

function encodeStructuredValue(
  record: Record<string, unknown>,
): unknown | undefined {
  if (record.kind === 'decimal' &&
    hasExactKeys(record, ['kind', 'coefficient', 'scale'])) {
    if (typeof record.coefficient !== 'bigint' ||
      typeof record.scale !== 'number' ||
      !Number.isSafeInteger(record.scale) || record.scale < 0 ||
      record.scale > maximumSqlDecimalScale) {
      throw new TypeError('SQL decimal scale is outside the supported range');
    }
    return {
      $type: 'decimal',
      value: formatDecimal({
        kind: 'decimal',
        coefficient: record.coefficient,
        scale: record.scale,
      }),
    };
  }
  if (
    record.kind === 'struct' && isRecord(record.fields) &&
    hasExactKeys(record, ['kind', 'fields'])
  ) {
    return {
      kind: 'struct',
      fields: Object.fromEntries(
        Object.entries(record.fields).map(([key, fieldValue]) => [
          key,
          encodeSqlValue(fieldValue),
        ]),
      ),
    };
  }
  if (
    record.kind === 'date' && typeof record.day === 'number' &&
    hasExactKeys(record, ['kind', 'day'])
  ) {
    return {
      $type: 'date',
      value: formatDate({ kind: 'date', day: record.day }),
    };
  }
  if (
    record.kind === 'time' && typeof record.microseconds === 'bigint' &&
    hasExactKeys(record, ['kind', 'microseconds'])
  ) {
    return {
      $type: 'time',
      microseconds: record.microseconds.toString(),
    };
  }
  if (
    record.kind === 'binary' && record.bytes instanceof Uint8Array &&
    hasExactKeys(record, ['kind', 'bytes'])
  ) {
    return {
      $type: 'binary',
      base64: Buffer.from(record.bytes).toString('base64'),
    };
  }
  if (isTimestampValue(record)) {
    return {
      $type: 'timestamp',
      value: formatTimestamp({
        kind: 'timestamp',
        epochNanoseconds: record.epochNanoseconds,
        withTimeZone: record.withTimeZone,
      }),
      withTimeZone: record.withTimeZone,
    };
  }
}

function encodeMapValue(map: Map<unknown, unknown>): unknown {
  return {
    $type: 'map',
    entries: [...map].map(([key, mapValue]) => [
      encodeSqlValue(key),
      encodeSqlValue(mapValue),
    ]),
  };
}

function encodeRecordValue(record: Record<string, unknown>): unknown {
  const entries: [string, unknown][] = Object.entries(record).map(([
    key,
    propertyValue,
  ]) => [key, encodeSqlValue(propertyValue)]);
  return Object.hasOwn(record, '$type')
    ? { $type: 'record', entries }
    : Object.fromEntries(entries);
}

export function encodeSqlValue(runtimeValue: unknown): unknown {
  if (typeof runtimeValue === 'number') {
    const nonFinite = encodeNonFiniteNumber(runtimeValue);
    if (nonFinite !== undefined) {
      return nonFinite;
    }
  }
  if (typeof runtimeValue === 'bigint') {
    return { $type: 'bigint', value: runtimeValue.toString() };
  }
  if (isRecord(runtimeValue)) {
    const structured = encodeStructuredValue(runtimeValue);
    if (structured !== undefined) {
      return structured;
    }
  }
  if (runtimeValue instanceof Uint8Array) {
    return {
      $type: 'binary',
      base64: Buffer.from(runtimeValue).toString('base64'),
    };
  }
  if (runtimeValue instanceof Date) {
    return {
      $type: 'timestamp',
      value: runtimeValue.toISOString(),
      withTimeZone: true,
    };
  }
  if (Array.isArray(runtimeValue)) {
    return runtimeValue.map(encodeSqlValue);
  }
  if (runtimeValue instanceof Map) {
    return encodeMapValue(runtimeValue);
  }
  if (isRecord(runtimeValue)) {
    return encodeRecordValue(runtimeValue);
  }
  return runtimeValue;
}
