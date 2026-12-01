export function isRecord(
  candidate: unknown,
): candidate is Record<string, unknown> {
  return typeof candidate === 'object' && candidate !== null &&
    !Array.isArray(candidate);
}

export function isUnknownArray(candidate: unknown): candidate is unknown[] {
  return Array.isArray(candidate);
}

export function isStringArray(candidate: unknown): candidate is string[] {
  return isUnknownArray(candidate) && candidate.every(
    (part) => typeof part === 'string',
  );
}

export function unknownEntries(record: object): [string, unknown][] {
  return Object.entries(record);
}
