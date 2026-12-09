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
const minimumSqlBigint = -(1n << 63n);
const maximumSqlBigint = (1n << 63n) - 1n;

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
    const value = BigInt(tag.value);
    if (value < minimumSqlBigint || value > maximumSqlBigint) {
      throw new RangeError('bigint parameter is outside signed 64-bit range');
    }
    return { matched: true, value };
  } catch {
    throw new HttpError(400, 'Invalid bigint SQL parameter');
  }
}

function daysFromCivil(year: bigint, month: number, day: number): bigint {
  const adjustedYear = year - (month <= 2 ? 1n : 0n);
  const era = adjustedYear >= 0n
    ? adjustedYear / 400n
    : (adjustedYear - 399n) / 400n;
  const yearOfEra = adjustedYear - era * 400n;
  const monthOfYear = BigInt(month) + (month > 2 ? -3n : 9n);
  const dayOfYear = (153n * monthOfYear + 2n) / 5n + BigInt(day) - 1n;
  const dayOfEra = yearOfEra * 365n + yearOfEra / 4n - yearOfEra / 100n +
    dayOfYear;
  return era * 146_097n + dayOfEra - 719_468n;
}

function decodeExpandedDate(
  value: string,
): ReturnType<typeof date> | undefined {
  const match = /^([+-])(\d{6,})-(\d{2})-(\d{2})$/u.exec(value);
  if (!match) {
    return;
  }
  const [, sign, digits, monthText, dayText] = match;
  if (
    sign === undefined || digits === undefined || monthText === undefined ||
    dayText === undefined
  ) {
    return;
  }
  const month = Number(monthText);
  const day = Number(dayText);
  let year = BigInt(digits);
  if ((sign === '+' && year <= 9_999n) ||
    (sign === '-' && year === 0n)) {
    throw new HttpError(400, 'Invalid date SQL parameter');
  }
  if (sign === '-') {
    year = -year;
  }
  const leap = year % 4n === 0n &&
    (year % 100n !== 0n || year % 400n === 0n);
  const monthLengths = [
    31, leap ? 29 : 28, 31, 30, 31, 30,
    31, 31, 30, 31, 30, 31,
  ];
  const monthLength = monthLengths[month - 1];
  if (monthLength === undefined || day < 1 || day > monthLength) {
    throw new HttpError(400, 'Invalid date SQL parameter');
  }
  const epochDay = daysFromCivil(year, month, day);
  if (epochDay < BigInt(Number.MIN_SAFE_INTEGER) ||
    epochDay > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new HttpError(400, 'Invalid date SQL parameter');
  }
  return date(Number(epochDay));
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
  try {
    return { matched: true, value: date(tag.value) };
  } catch {
    try {
      const expanded = decodeExpandedDate(tag.value);
      if (expanded) {
        return { matched: true, value: expanded };
      }
    } catch {
      // Normalize parser and calendar errors to the SQL parameter contract.
    }
    throw new HttpError(400, 'Invalid date SQL parameter');
  }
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
  const requiredKeys = ['$type', 'value', 'withTimeZone'];
  const hasFormatZoneMarker = tag.formatZone === true &&
    hasExactKeys(tag, [...requiredKeys, 'formatZone']);
  if (typeof tag.value !== 'string' ||
    !(hasExactKeys(tag, requiredKeys) || hasFormatZoneMarker) ||
    typeof tag.withTimeZone !== 'boolean') {
    throw new HttpError(400, 'Invalid timestamp SQL parameter');
  }
  const text = tag.withTimeZone &&
      !/(?:Z|[+-]\d{2}:\d{2}(?::\d{2})?)$/iu.test(tag.value)
    ? `${tag.value}Z`
    : tag.value;
  return {
    matched: true,
    value: timestamp(text, tag.withTimeZone),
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
  const value = new Map<unknown, unknown>();
  for (const pair of tag.entries) {
    if (!isUnknownArray(pair) || pair.length !== 2) {
      throw new HttpError(400, 'Invalid map SQL parameter');
    }
    const key = decodeSqlValueAtDepth(pair[0], depth + 1);
    if (value.has(key)) {
      throw new HttpError(400, 'Duplicate map key in SQL parameter');
    }
    value.set(key, decodeSqlValueAtDepth(pair[1], depth + 1));
  }
  return { matched: true, value };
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
  if (typeof candidate === 'bigint') {
    if (candidate < minimumSqlBigint || candidate > maximumSqlBigint) {
      throw new HttpError(400, 'Invalid bigint SQL parameter');
    }
    return candidate;
  }
  if (candidate === null || typeof candidate === 'boolean' ||
    typeof candidate === 'number' || typeof candidate === 'string') {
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
