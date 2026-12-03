import { HttpError } from '../../shared/http-utils.js';
import {
  isRecord,
  isUnknownArray,
  unknownEntries,
} from '../../shared/value-utils.js';
import {
  hasExactKeys,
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
  const metadata = sqlBinaryBytes(record.metadata);
  const value = sqlBinaryBytes(record.value);
  if (!metadata || !value) {
    throw new HttpError(400, 'Invalid variant SQL parameter');
  }
  return { kind: 'variant', metadata, value };
}

function sqlBinaryBytes(value: unknown): Uint8Array | undefined {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (isRecord(value) && value.kind === 'binary' &&
    value.bytes instanceof Uint8Array) {
    return value.bytes;
  }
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
    ...(record.formatZone === true && { formatZone: true }),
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

function isSqlRecordTimestamp(record: Record<string, unknown>): boolean {
  return hasExactKeys(record, [
    'kind',
    'epochNanoseconds',
    'withTimeZone',
  ]) || (record.formatZone === true && record.withTimeZone === true &&
    hasExactKeys(record, [
      'kind',
      'epochNanoseconds',
      'withTimeZone',
      'formatZone',
    ]));
}

function sqlRecordVariant(
  record: Record<string, unknown>,
  depth: number,
  convert: SqlValueConverter,
  convertDecimal: DecimalConverter,
): SqlValue | undefined {
  switch (record.kind) {
    case 'date':
      return hasExactKeys(record, ['kind', 'day'])
        ? sqlRecordDate(record)
        : undefined;
    case 'decimal':
      return hasExactKeys(record, ['kind', 'coefficient', 'scale'])
        ? sqlRecordDecimal(record, convertDecimal)
        : undefined;
    case 'time':
      return hasExactKeys(record, ['kind', 'microseconds'])
        ? sqlRecordTimeValue(record)
        : undefined;
    case 'binary':
      return hasExactKeys(record, ['kind', 'bytes']) &&
          record.bytes instanceof Uint8Array
        ? { kind: 'binary', bytes: record.bytes }
        : undefined;
    case 'variant':
      return hasExactKeys(record, ['kind', 'metadata', 'value'])
        ? sqlRecordVariantValue(record)
        : undefined;
    case 'interval':
      if (!hasExactKeys(record, ['kind', 'type', 'value'])) {
        return;
      }
      throw new HttpError(400, 'Unsupported interval SQL parameter');
    case 'file':
      if (!hasExactKeys(record, [
        'kind',
        'uri',
        'offset',
        'size',
        'content_type',
        'checksum',
        'inline',
      ])) {
        return;
      }
      throw new HttpError(400, `Unsupported ${record.kind} SQL parameter`);
    case 'timestamp':
      return isSqlRecordTimestamp(record)
        ? sqlRecordTimestamp(record)
        : undefined;
    case 'struct':
      return hasExactKeys(record, ['kind', 'fields'])
        ? sqlRecordStruct(record, depth, convert)
        : undefined;
    case 'list':
      return hasExactKeys(record, ['kind', 'elements'])
        ? sqlRecordList(record, depth, convert)
        : undefined;
    case 'map':
      return hasExactKeys(record, ['kind', 'entries'])
        ? sqlRecordMap(record, depth, convert)
        : undefined;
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
