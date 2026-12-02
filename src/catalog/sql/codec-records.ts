import { HttpError } from '../../shared/http-utils.js';
import {
  isRecord,
  isUnknownArray,
  unknownEntries,
} from '../../shared/value-utils.js';
import {
  maximumSqlDecimalPrecision,
  maximumSqlDecimalScale,
} from './codec-common.js';
import { time, type SqlValue } from 'iceberg-sql';

type SqlValueConverter = (candidate: unknown, depth: number) => SqlValue;
type DecimalConverter = (
  value: string | bigint,
  scale?: number,
) => SqlValue;

function decimalDigits(value: string | bigint): number {
  const digits = String(value).replace(/^[+-]/u, '').replace(/^0+/u, '');
  return digits.length || 1;
}

function sqlMapEntries(
  encodedEntries: unknown[],
  depth: number,
  convert: SqlValueConverter,
): SqlValue {
  const entries: [SqlValue, SqlValue][] = [];
  for (const pair of encodedEntries) {
    if (!isUnknownArray(pair) || pair.length !== 2) {
      throw new HttpError(400, 'Invalid map SQL parameter');
    }
    entries.push([
      convert(pair[0], depth + 1),
      convert(pair[1], depth + 1),
    ]);
  }
  return { kind: 'map', entries };
}

function sqlRecordDecimal(
  record: Record<string, unknown>,
  convertDecimal: DecimalConverter,
): SqlValue {
  if (!(typeof record.coefficient === 'bigint' ||
      (typeof record.coefficient === 'string' &&
        /^-?\d+$/u.test(record.coefficient))) ||
    typeof record.scale !== 'number' ||
    !Number.isSafeInteger(record.scale) || record.scale < 0 ||
    record.scale > maximumSqlDecimalScale) {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
  if (
    typeof record.coefficient === 'string' &&
    decimalDigits(record.coefficient) > maximumSqlDecimalPrecision
  ) {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
  try {
    return convertDecimal(BigInt(record.coefficient), record.scale);
  } catch {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
}

function sqlRecordDate(record: Record<string, unknown>): SqlValue | undefined {
  if (typeof record.day !== 'number') {
    return;
  }
  if (!Number.isSafeInteger(record.day) || Math.abs(record.day) > 100_000_000) {
    throw new HttpError(400, 'Invalid date SQL parameter');
  }
  return { kind: 'date', day: record.day };
}

function sqlRecordTimeValue(
  record: Record<string, unknown>,
): SqlValue | undefined {
  const value = record.microseconds;
  if (!(typeof value === 'bigint' ||
      (typeof value === 'string' && /^-?\d+$/u.test(value)))) {
    return;
  }
  try {
    return time(BigInt(value));
  } catch {
    throw new HttpError(400, 'Invalid time SQL parameter');
  }
}

function sqlRecordVariantValue(
  record: Record<string, unknown>,
): SqlValue {
  if (
    record.metadata instanceof Uint8Array &&
    record.value instanceof Uint8Array
  ) {
    return {
      kind: 'variant',
      metadata: record.metadata,
      value: record.value,
    };
  }
  throw new HttpError(400, 'Invalid variant SQL parameter');
}

function sqlRecordTimestamp(
  record: Record<string, unknown>,
): SqlValue | undefined {
  if (typeof record.epochNanoseconds !== 'bigint' ||
    typeof record.withTimeZone !== 'boolean') {
    return;
  }
  return {
    kind: 'timestamp',
    epochNanoseconds: record.epochNanoseconds,
    withTimeZone: record.withTimeZone,
  };
}

function sqlRecordStruct(
  record: Record<string, unknown>,
  depth: number,
  convert: SqlValueConverter,
): SqlValue | undefined {
  if (!isRecord(record.fields)) {
    return;
  }
  return {
    kind: 'struct',
    fields: Object.fromEntries(unknownEntries(record.fields).map(
      ([fieldName, fieldValue]) => [fieldName, convert(fieldValue, depth + 1)],
    )),
  };
}

function sqlRecordList(
  record: Record<string, unknown>,
  depth: number,
  convert: SqlValueConverter,
): SqlValue | undefined {
  if (!isUnknownArray(record.elements)) {
    return;
  }
  return {
    kind: 'list',
    elements: record.elements.map((item) => convert(item, depth + 1)),
  };
}

function sqlRecordMap(
  record: Record<string, unknown>,
  depth: number,
  convert: SqlValueConverter,
): SqlValue | undefined {
  if (!isUnknownArray(record.entries)) {
    return;
  }
  return sqlMapEntries(record.entries, depth, convert);
}

function sqlRecordVariant(
  record: Record<string, unknown>,
  depth: number,
  convert: SqlValueConverter,
  convertDecimal: DecimalConverter,
): SqlValue | undefined {
  switch (record.kind) {
    case 'date':
      return sqlRecordDate(record);
    case 'decimal':
      return sqlRecordDecimal(record, convertDecimal);
    case 'time':
      return sqlRecordTimeValue(record);
    case 'binary':
      return record.bytes instanceof Uint8Array
        ? { kind: 'binary', bytes: record.bytes }
        : undefined;
    case 'variant':
      return sqlRecordVariantValue(record);
    case 'interval':
    case 'file':
      throw new HttpError(400, `Unsupported ${record.kind} SQL parameter`);
    case 'timestamp':
      return sqlRecordTimestamp(record);
    case 'struct':
      return sqlRecordStruct(record, depth, convert);
    case 'list':
      return sqlRecordList(record, depth, convert);
    case 'map':
      return sqlRecordMap(record, depth, convert);
  }
}

export function sqlRecordValue(
  record: Record<string, unknown>,
  depth: number,
  convert: SqlValueConverter,
  convertDecimal: DecimalConverter,
): SqlValue {
  const variant = sqlRecordVariant(record, depth, convert, convertDecimal);
  if (variant !== undefined) {
    return variant;
  }
  return {
    kind: 'struct',
    fields: Object.fromEntries(unknownEntries(record).map(
      ([fieldName, fieldValue]) => [fieldName, convert(fieldValue, depth + 1)],
    )),
  };
}
