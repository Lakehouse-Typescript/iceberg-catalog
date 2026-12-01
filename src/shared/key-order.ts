export function compareKeyParts(
  left: readonly string[],
  right: readonly string[],
): number {
  const commonLength = Math.min(left.length, right.length);
  for (let index = 0; index < commonLength; index += 1) {
    const a = left[index] ?? '';
    const b = right[index] ?? '';
    if (a !== b) {
      return a < b ? -1 : 1;
    }
  }
  if (left.length === right.length) {
    return 0;
  }
  return left.length < right.length ? -1 : 1;
}
