import { HttpError, isRecord } from '../http-utils.js';
import {
  binary,
  date,
  formatDate,
  formatTimestamp,
  timestamp,
} from 'iceberg-sql';

function hasExactKeys(
  value: Record<string, unknown>,
  keys: readonly string[],
): boolean {
  return Object.keys(value).length === keys.length &&
    keys.every((key) => Object.hasOwn(value, key));
}

function decodeBase64(value: string): Buffer {
  if (
    !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u
      .test(value)
  ) {
    throw new HttpError(400, 'Invalid binary SQL parameter');
  }
  return Buffer.from(value, 'base64');
}

export function decodeSqlValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(decodeSqlValue);
  }
  if (!isRecord(value)) {
    return value;
  }
  if (
    value.$type === 'bigint' && typeof value.value === 'string' &&
    hasExactKeys(value, ['$type', 'value'])
  ) {
    try {
      return BigInt(value.value);
    } catch {
      throw new HttpError(400, 'Invalid bigint SQL parameter');
    }
  }
  if (
    value.$type === 'binary' && typeof value.base64 === 'string' &&
    hasExactKeys(value, ['$type', 'base64'])
  ) {
    return binary(decodeBase64(value.base64));
  }
  if (
    value.$type === 'date' && typeof value.value === 'string' &&
    hasExactKeys(value, ['$type', 'value'])
  ) {
    return date(value.value);
  }
  if (
    value.$type === 'timestamp' && typeof value.value === 'string' &&
    hasExactKeys(value, ['$type', 'value', 'withTimeZone']) &&
    typeof value.withTimeZone === 'boolean'
  ) {
    return timestamp(value.value, value.withTimeZone);
  }
  if (
    value.$type === 'double' && typeof value.value === 'string' &&
    hasExactKeys(value, ['$type', 'value'])
  ) {
    if (value.value === 'NaN') {
      return Number.NaN;
    }
    if (value.value === 'Infinity') {
      return Number.POSITIVE_INFINITY;
    }
    if (value.value === '-Infinity') {
      return Number.NEGATIVE_INFINITY;
    }
    throw new HttpError(400, 'Invalid double SQL parameter');
  }
  if (
    value.$type === 'map' && Array.isArray(value.entries) &&
    hasExactKeys(value, ['$type', 'entries'])
  ) {
    const entries: [unknown, unknown][] = [];
    for (const entry of value.entries) {
      if (!Array.isArray(entry) || entry.length !== 2) {
        throw new HttpError(400, 'Invalid map SQL parameter');
      }
      entries.push([decodeSqlValue(entry[0]), decodeSqlValue(entry[1])]);
    }
    return new Map(entries);
  }
  return Object.fromEntries(
    Object.entries(value).map(([key, entry]) => [key, decodeSqlValue(entry)]),
  );
}

export function encodeSqlValue(value: unknown): unknown {
  if (typeof value === 'number' && !Number.isFinite(value)) {
    return {
      $type: 'double',
      value: Number.isNaN(value)
        ? 'NaN'
        : value > 0
        ? 'Infinity'
        : '-Infinity',
    };
  }
  if (typeof value === 'bigint') {
    return { $type: 'bigint', value: value.toString() };
  }
  if (
    isRecord(value) && value.kind === 'date' &&
    typeof value.day === 'number'
  ) {
    return {
      $type: 'date',
      value: formatDate({ kind: 'date', day: value.day }),
    };
  }
  if (
    isRecord(value) && value.kind === 'binary' &&
    value.bytes instanceof Uint8Array
  ) {
    return {
      $type: 'binary',
      base64: Buffer.from(value.bytes).toString('base64'),
    };
  }
  if (
    isRecord(value) && value.kind === 'timestamp' &&
    typeof value.epochNanoseconds === 'bigint' &&
    typeof value.withTimeZone === 'boolean'
  ) {
    return {
      $type: 'timestamp',
      value: formatTimestamp({
        kind: 'timestamp',
        epochNanoseconds: value.epochNanoseconds,
        withTimeZone: value.withTimeZone,
      }),
      withTimeZone: value.withTimeZone,
    };
  }
  if (value instanceof Uint8Array) {
    return { $type: 'binary', base64: Buffer.from(value).toString('base64') };
  }
  if (value instanceof Date) {
    return {
      $type: 'timestamp',
      value: value.toISOString(),
      withTimeZone: true,
    };
  }
  if (Array.isArray(value)) {
    return value.map(encodeSqlValue);
  }
  if (value instanceof Map) {
    return {
      $type: 'map',
      entries: [...value].map(([key, entry]) => [
        encodeSqlValue(key),
        encodeSqlValue(entry),
      ]),
    };
  }
  if (isRecord(value)) {
    return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => [key, encodeSqlValue(entry)]),
    );
  }
  return value;
}
