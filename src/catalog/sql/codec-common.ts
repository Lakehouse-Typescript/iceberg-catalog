export const maximumSqlDecimalScale = 38;
export const maximumSqlDecimalPrecision = 38;

export function hasExactKeys(
  record: Record<string, unknown>,
  keys: readonly string[],
): boolean {
  return Object.keys(record).length === keys.length &&
    keys.every((key) => Object.hasOwn(record, key));
}
