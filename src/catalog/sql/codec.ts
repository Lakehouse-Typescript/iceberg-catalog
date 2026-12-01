import { HttpError } from '../../shared/http-utils.js';
import {
  isRecord,
  isUnknownArray,
  unknownEntries,
} from '../../shared/value-utils.js';
import {
  hasExactKeys,
  maximumSqlDecimalScale,
} from './codec-common.js';
import {
  binary,
  date,
  decimal,
  time,
  timestamp,
  type SqlRow,
  type SqlValue,
} from 'iceberg-sql';

const maximumSqlValueDepth = 64;

function checkedDecimal(value: string | bigint, scale?: number) {
  const decoded = scale === undefined ? decimal(value) : decimal(value, scale);
  if (decoded.scale > maximumSqlDecimalScale) {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
  return decoded;
}

function isUnknownMap(candidate: unknown): candidate is Map<unknown, unknown> {
  return candidate instanceof Map;
}

function decodeBase64(encodedValue: string): Buffer {
  if (
    !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u
      .test(encodedValue)
  ) {
    throw new HttpError(400, 'Invalid binary SQL parameter');
  }
  return Buffer.from(encodedValue, 'base64');
}

interface DecodedValue {
  readonly matched: boolean;
  readonly value?: unknown;
}

const noDecodedValue: DecodedValue = { matched: false };

function decodeBigintTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'bigint') {
    return noDecodedValue;
  }
  if (typeof tag.value !== 'string' ||
    !/^-?(?:0|[1-9]\d*)$/u.test(tag.value) ||
    !hasExactKeys(tag, ['$type', 'value'])) {
    throw new HttpError(400, 'Invalid bigint SQL parameter');
  }
  try {
    return { matched: true, value: BigInt(tag.value) };
  } catch {
    throw new HttpError(400, 'Invalid bigint SQL parameter');
  }
}

function decodeBinaryTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'binary' || typeof tag.base64 !== 'string' ||
    !hasExactKeys(tag, ['$type', 'base64'])) {
    return noDecodedValue;
  }
  return { matched: true, value: binary(decodeBase64(tag.base64)) };
}

function decodeDateTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'date' || typeof tag.value !== 'string' ||
    !hasExactKeys(tag, ['$type', 'value'])) {
    return noDecodedValue;
  }
  return { matched: true, value: date(tag.value) };
}

function decodeDecimalTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'decimal' || typeof tag.value !== 'string' ||
    !hasExactKeys(tag, ['$type', 'value'])) {
    return noDecodedValue;
  }
  try {
    return { matched: true, value: checkedDecimal(tag.value) };
  } catch {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
}

function decodeTimeTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'time') {
    return noDecodedValue;
  }
  if (typeof tag.microseconds !== 'string' ||
    !/^-?(?:0|[1-9]\d*)$/u.test(tag.microseconds) ||
    !hasExactKeys(tag, ['$type', 'microseconds'])) {
    throw new HttpError(400, 'Invalid time SQL parameter');
  }
  try {
    return { matched: true, value: time(BigInt(tag.microseconds)) };
  } catch {
    throw new HttpError(400, 'Invalid time SQL parameter');
  }
}

function decodeTimestampTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'timestamp' || typeof tag.value !== 'string' ||
    !hasExactKeys(tag, ['$type', 'value', 'withTimeZone']) ||
    typeof tag.withTimeZone !== 'boolean') {
    return noDecodedValue;
  }
  return {
    matched: true,
    value: timestamp(tag.value, tag.withTimeZone),
  };
}

function decodeDoubleTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'double' || typeof tag.value !== 'string' ||
    !hasExactKeys(tag, ['$type', 'value'])) {
    return noDecodedValue;
  }
  switch (tag.value) {
    case 'NaN':
      return { matched: true, value: Number.NaN };
    case 'Infinity':
      return { matched: true, value: Number.POSITIVE_INFINITY };
    case '-Infinity':
      return { matched: true, value: Number.NEGATIVE_INFINITY };
    case '-0':
      return { matched: true, value: -0 };
    default:
      throw new HttpError(400, 'Invalid double SQL parameter');
  }
}

function decodeScalarTag(tag: Record<string, unknown>): DecodedValue {
  for (const decode of [
    decodeBigintTag,
    decodeBinaryTag,
    decodeDateTag,
    decodeDecimalTag,
    decodeTimeTag,
    decodeTimestampTag,
    decodeDoubleTag,
  ]) {
    const decoded = decode(tag);
    if (decoded.matched) {
      return decoded;
    }
  }
  return noDecodedValue;
}

function decodeMapTag(
  tag: Record<string, unknown>,
  depth: number,
): DecodedValue {
  if (
    tag.$type !== 'map' || !isUnknownArray(tag.entries) ||
    !hasExactKeys(tag, ['$type', 'entries'])
  ) {
    return noDecodedValue;
  }
  const entries: [unknown, unknown][] = [];
  for (const pair of tag.entries) {
    if (!isUnknownArray(pair) || pair.length !== 2) {
      throw new HttpError(400, 'Invalid map SQL parameter');
    }
    entries.push([
      decodeSqlValueAtDepth(pair[0], depth + 1),
      decodeSqlValueAtDepth(pair[1], depth + 1),
    ]);
  }
  return { matched: true, value: new Map(entries) };
}

function decodeTaggedValue(
  tag: Record<string, unknown>,
  depth: number,
): DecodedValue {
  const scalar = decodeScalarTag(tag);
  return scalar.matched ? scalar : decodeMapTag(tag, depth);
}

function decodeSqlValueAtDepth(
  encodedValue: unknown,
  depth: number,
): unknown {
  if (depth > maximumSqlValueDepth) {
    throw new HttpError(
      400,
      'SQL parameter nesting exceeds the supported depth',
    );
  }
  if (isUnknownArray(encodedValue)) {
    return encodedValue.map((nestedValue) =>
      decodeSqlValueAtDepth(nestedValue, depth + 1));
  }
  if (!isRecord(encodedValue)) {
    return encodedValue;
  }
  const decoded = decodeTaggedValue(encodedValue, depth);
  if (decoded.matched) {
    return decoded.value;
  }
  return Object.fromEntries(
    Object.entries(encodedValue).map(([key, propertyValue]) => [
      key,
      decodeSqlValueAtDepth(propertyValue, depth + 1),
    ]),
  );
}

export function decodeSqlValue(encodedValue: unknown): unknown {
  return decodeSqlValueAtDepth(encodedValue, 0);
}

function sqlMapValue(map: Map<unknown, unknown>, depth: number): SqlValue {
  const entries: [SqlValue, SqlValue][] = [];
  for (const [key, mapValue] of map) {
    entries.push([toSqlValue(key, depth + 1), toSqlValue(mapValue, depth + 1)]);
  }
  return { kind: 'map', entries };
}

function sqlMapEntries(encodedEntries: unknown[], depth: number): SqlValue {
  const entries: [SqlValue, SqlValue][] = [];
  for (const pair of encodedEntries) {
    if (!isUnknownArray(pair) || pair.length !== 2) {
      throw new HttpError(400, 'Invalid map SQL parameter');
    }
    entries.push([
      toSqlValue(pair[0], depth + 1),
      toSqlValue(pair[1], depth + 1),
    ]);
  }
  return { kind: 'map', entries };
}

function sqlRecordDecimal(record: Record<string, unknown>): SqlValue {
  if (!(typeof record.coefficient === 'bigint' ||
      (typeof record.coefficient === 'string' &&
        /^-?\d+$/u.test(record.coefficient))) ||
    typeof record.scale !== 'number' ||
    !Number.isSafeInteger(record.scale) || record.scale < 0 ||
    record.scale > maximumSqlDecimalScale) {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
  try {
    return checkedDecimal(BigInt(record.coefficient), record.scale);
  } catch {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
}

function sqlRecordVariant(
  record: Record<string, unknown>,
  depth: number,
): SqlValue | undefined {
  switch (record.kind) {
    case 'date': {
      if (typeof record.day !== 'number') {
        return;
      }
      if (!Number.isSafeInteger(record.day) ||
        Math.abs(record.day) > 100_000_000) {
        throw new HttpError(400, 'Invalid date SQL parameter');
      }
      return { kind: 'date', day: record.day };
    }
    case 'decimal':
      return sqlRecordDecimal(record);
    case 'time':
      if (
        typeof record.microseconds === 'bigint' ||
        (typeof record.microseconds === 'string' &&
          /^-?\d+$/u.test(record.microseconds))
      ) {
        try {
          return time(BigInt(record.microseconds));
        } catch {
          throw new HttpError(400, 'Invalid time SQL parameter');
        }
      }
      return;
    case 'binary':
      return record.bytes instanceof Uint8Array
        ? { kind: 'binary', bytes: record.bytes }
        : undefined;
    case 'variant':
      if (record.metadata instanceof Uint8Array &&
        record.value instanceof Uint8Array) {
        return {
          kind: 'variant',
          metadata: record.metadata,
          value: record.value,
        };
      }
      return;
    case 'timestamp':
      if (typeof record.epochNanoseconds === 'bigint' &&
        typeof record.withTimeZone === 'boolean') {
        return {
          kind: 'timestamp',
          epochNanoseconds: record.epochNanoseconds,
          withTimeZone: record.withTimeZone,
        };
      }
      return;
    case 'struct':
      if (isRecord(record.fields)) {
        return {
          kind: 'struct',
          fields: Object.fromEntries(unknownEntries(record.fields).map(
            ([fieldName, fieldValue]) => [
              fieldName,
              toSqlValue(fieldValue, depth + 1),
            ],
          )),
        };
      }
      return;
    case 'list':
      return isUnknownArray(record.elements)
        ? {
          kind: 'list',
          elements: record.elements.map((item) =>
            toSqlValue(item, depth + 1)),
        }
        : undefined;
    case 'map':
      return isUnknownArray(record.entries)
        ? sqlMapEntries(record.entries, depth)
        : undefined;
  }
}

function sqlRecordValue(
  record: Record<string, unknown>,
  depth: number,
): SqlValue {
  const variant = sqlRecordVariant(record, depth);
  if (variant !== undefined) {
    return variant;
  }
  return {
    kind: 'struct',
    fields: Object.fromEntries(unknownEntries(record).map(
      ([fieldName, fieldValue]) => [
        fieldName,
        toSqlValue(fieldValue, depth + 1),
      ],
    )),
  };
}

function toSqlValue(candidate: unknown, depth = 0): SqlValue {
  if (depth > maximumSqlValueDepth) {
    throw new HttpError(
      400,
      'SQL parameter nesting exceeds the supported depth',
    );
  }
  if (candidate === null || typeof candidate === 'boolean' ||
    typeof candidate === 'number' || typeof candidate === 'bigint' ||
    typeof candidate === 'string') {
    return candidate;
  }
  if (isUnknownMap(candidate)) {
    return sqlMapValue(candidate, depth);
  }
  if (isUnknownArray(candidate)) {
    return {
      kind: 'list',
      elements: candidate.map((item) => toSqlValue(item, depth + 1)),
    };
  }
  if (!isRecord(candidate)) {
    throw new HttpError(400, 'Unsupported SQL parameter value');
  }
  return sqlRecordValue(candidate, depth);
}

export function decodeSqlParameters(
  encodedParameters: readonly unknown[],
): SqlRow {
  return encodedParameters.map((encodedParameter) =>
    toSqlValue(decodeSqlValue(encodedParameter)));
}


export { encodeSqlValue } from './codec-encode.js';
