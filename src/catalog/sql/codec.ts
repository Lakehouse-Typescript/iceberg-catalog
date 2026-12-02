import { HttpError } from '../../shared/http-utils.js';
import {
  isRecord,
  isUnknownArray,
} from '../../shared/value-utils.js';
import {
  maximumSqlDecimalPrecision,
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
import { sqlRecordValue } from './codec-records.js';

const maximumSqlValueDepth = 64;

function decimalDigits(value: string | bigint): number {
  const digits = String(value).replace(/^[+-]/u, '').replace(/^0+/u, '');
  return digits.length || 1;
}

function assertBoundedDecimalText(value: string): void {
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:e([+-]?\d+))?$/iu.exec(value);
  if (!match || !(match[2] || match[3])) {
    return;
  }
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? 0);
  const scale = fraction.length - exponent;
  const significantDigits = `${match[2]}${fraction}`
    .replace(/^0+/u, '').length;
  const precision = significantDigits === 0
    ? 1
    : significantDigits + Math.max(0, -scale);
  if (
    !Number.isSafeInteger(scale) || scale > maximumSqlDecimalScale ||
    precision > maximumSqlDecimalPrecision
  ) {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
}

function checkedDecimal(value: string | bigint, scale?: number) {
  if (typeof value === 'string') {
    assertBoundedDecimalText(value);
  } else if (decimalDigits(value) > maximumSqlDecimalPrecision) {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
  }
  const decoded = scale === undefined ? decimal(value) : decimal(value, scale);
  if (
    decoded.scale > maximumSqlDecimalScale ||
    decimalDigits(decoded.coefficient) > maximumSqlDecimalPrecision
  ) {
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
const supportedSqlParameterTags = new Set([
  'bigint',
  'binary',
  'date',
  'decimal',
  'double',
  'map',
  'record',
  'time',
  'timestamp',
]);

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
  if (tag.$type !== 'binary') {
    return noDecodedValue;
  }
  if (typeof tag.base64 !== 'string' ||
    !hasExactKeys(tag, ['$type', 'base64'])) {
    throw new HttpError(400, 'Invalid binary SQL parameter');
  }
  return { matched: true, value: binary(decodeBase64(tag.base64)) };
}

function decodeDateTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'date') {
    return noDecodedValue;
  }
  if (typeof tag.value !== 'string' ||
    !hasExactKeys(tag, ['$type', 'value'])) {
    throw new HttpError(400, 'Invalid date SQL parameter');
  }
  return { matched: true, value: date(tag.value) };
}

function decodeDecimalTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'decimal') {
    return noDecodedValue;
  }
  if (typeof tag.value !== 'string' ||
    !hasExactKeys(tag, ['$type', 'value'])) {
    throw new HttpError(400, 'Invalid decimal SQL parameter');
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
  if (tag.$type !== 'timestamp') {
    return noDecodedValue;
  }
  if (typeof tag.value !== 'string' ||
    !hasExactKeys(tag, ['$type', 'value', 'withTimeZone']) ||
    typeof tag.withTimeZone !== 'boolean') {
    throw new HttpError(400, 'Invalid timestamp SQL parameter');
  }
  return {
    matched: true,
    value: timestamp(tag.value, tag.withTimeZone),
  };
}

function decodeDoubleTag(tag: Record<string, unknown>): DecodedValue {
  if (tag.$type !== 'double') {
    return noDecodedValue;
  }
  if (typeof tag.value !== 'string' ||
    !hasExactKeys(tag, ['$type', 'value'])) {
    throw new HttpError(400, 'Invalid double SQL parameter');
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
  if (tag.$type !== 'map') {
    return noDecodedValue;
  }
  if (!isUnknownArray(tag.entries) ||
    !hasExactKeys(tag, ['$type', 'entries'])) {
    throw new HttpError(400, 'Invalid map SQL parameter');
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

function decodeRecordTag(
  tag: Record<string, unknown>,
  depth: number,
): DecodedValue {
  if (tag.$type !== 'record') {
    return noDecodedValue;
  }
  if (!isUnknownArray(tag.entries) ||
    !hasExactKeys(tag, ['$type', 'entries'])) {
    throw new HttpError(400, 'Invalid record SQL parameter');
  }
  const entries: [string, unknown][] = [];
  for (const pair of tag.entries) {
    if (!isUnknownArray(pair) || pair.length !== 2 ||
      typeof pair[0] !== 'string') {
      throw new HttpError(400, 'Invalid record SQL parameter');
    }
    entries.push([
      pair[0],
      decodeSqlValueAtDepth(pair[1], depth + 1),
    ]);
  }
  return { matched: true, value: Object.fromEntries(entries) };
}

function decodeTaggedValue(
  tag: Record<string, unknown>,
  depth: number,
): DecodedValue {
  if (
    Object.hasOwn(tag, '$type') &&
    (typeof tag.$type !== 'string' ||
      !supportedSqlParameterTags.has(tag.$type))
  ) {
    throw new HttpError(400, 'Unknown SQL parameter type');
  }
  const scalar = decodeScalarTag(tag);
  if (scalar.matched) {
    return scalar;
  }
  const map = decodeMapTag(tag, depth);
  return map.matched ? map : decodeRecordTag(tag, depth);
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
    return sqlRecordValue(candidate, depth, toSqlValue, checkedDecimal);
}

export function decodeSqlParameters(
  encodedParameters: readonly unknown[],
): SqlRow {
  return encodedParameters.map((encodedParameter) =>
    toSqlValue(decodeSqlValue(encodedParameter)));
}


export { encodeSqlValue } from './codec-encode.js';
