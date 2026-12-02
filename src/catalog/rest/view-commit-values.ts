import { IcebergError } from 'iceberg-typescript';
import { isRecord, isStringArray } from '../../shared/value-utils.js';

export function invalid(message: string): never {
  throw new IcebergError('INVALID_ARGUMENT', message);
}

export function record(value: unknown, label: string): Record<string, unknown> {
  if (!isRecord(value)) {
    return invalid(`${label} must be an object`);
  }
  return value;
}

export function text(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    return invalid(`${label} must be a non-empty string`);
  }
  return value;
}

export function integer(
  value: unknown,
  label: string,
  allowLastAdded = false,
): number {
  if (
    typeof value !== 'number' || !Number.isSafeInteger(value) ||
    (allowLastAdded && value === -1)
  ) {
    if (allowLastAdded && value === -1) {
      return -1;
    }
    return invalid(`${label} must be an integer`);
  }
  if (value < 0 || value > 2_147_483_647) {
    return invalid(`${label} is out of range`);
  }
  return value;
}

export function longValue(value: unknown, label: string): bigint {
  if (typeof value === 'bigint') {
    return value;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return BigInt(value);
  }
  if (typeof value === 'string' && /^-?\d+$/u.test(value)) {
    try {
      return BigInt(value);
    } catch {
      return invalid(`${label} must be an integer`);
    }
  }
  return invalid(`${label} must be an integer`);
}

export function stringArray(value: unknown, label: string): string[] {
  if (!isStringArray(value) || value.some((part) => !part.trim())) {
    return invalid(`${label} must be an array of non-empty strings`);
  }
  return [...value];
}

