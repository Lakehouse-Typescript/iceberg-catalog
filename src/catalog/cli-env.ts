import { IcebergError } from 'iceberg-typescript';

export function booleanSetting(
  environment: NodeJS.ProcessEnv,
  name: string,
  fallback: boolean,
): boolean {
  const value = environment[name];
  if (value === undefined) {
    return fallback;
  }
  if (value === 'true') {
    return true;
  }
  if (value === 'false') {
    return false;
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `${name} must be true or false`,
  );
}

export function integerSetting(
  environment: NodeJS.ProcessEnv,
  name: string,
  fallback: number,
  minimum: number,
  maximum: number,
): number;
export function integerSetting(
  environment: NodeJS.ProcessEnv,
  name: string,
  fallback: undefined,
  minimum: number,
  maximum: number,
): number | undefined;
export function integerSetting(
  environment: NodeJS.ProcessEnv,
  name: string,
  fallback: number | undefined,
  minimum: number,
  maximum: number,
): number | undefined;
export function integerSetting(
  environment: NodeJS.ProcessEnv,
  name: string,
  fallback: number | undefined,
  minimum: number,
  maximum: number,
): number | undefined {
  const value = environment[name];
  if (value === undefined) {
    return fallback;
  }
  const parsed = Number(value);
  if (!/^\d+$/u.test(value) || !Number.isSafeInteger(parsed) ||
    parsed < minimum || parsed > maximum) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${name} must be an integer from ${minimum} to ${maximum}`,
    );
  }
  return parsed;
}
